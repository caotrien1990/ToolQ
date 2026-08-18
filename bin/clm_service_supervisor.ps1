# clm_service_supervisor.ps1 - keep the core ToolQ services alive 24/7.
#
# Piggybacks the 15-minute ToolQ_QnightResident task (see QnightResidentRunner.ps1),
# which already revives the q_agent gateway via QAgentWatchdog.ps1. This adds the four
# services that previously had NO supervisor and stayed down after any mid-session
# crash until the next logon:
#     :8082 librarian API      :8089 BGE-M3 embed      :8093 BGE reranker
#     :8094 BGE-M3 sparse encoder (Phase A restore - CLM_SPARSE still default OFF,
#           no production retrieval wiring yet; supervised so the service is alive
#           when Phase B flips the flag).
#
# Design: probe each; relaunch a DOWN service through its own idempotent launcher.
# These services are meant to run continuously - qpause / qsleep only pause the distill
# LOOP, never the service processes - so there is nothing to gate here. When everything
# is healthy this no-ops in well under a second (three fast /health probes).
#
# :8082 is restarted through the sanctioned HighIL kill+relaunch task. That task also
# cycles the gateway ports (8188/8090/8092); the gateway is brought back by the
# QAgentWatchdog.ps1 step that QnightResidentRunner.ps1 runs right after this script.
#
# 2026-08-08 (health-fix): the supervisor now parses the q_agent gateway /health
# payload (not just 2xx). An upstream_LTNAI outage flips the gateway to
# degraded=true while the LOCAL process stays alive - we must NOT restart the
# local process for that; restart is reserved for local-down. Upstream-down is
# logged as a DEGRADED warning so soak audits can count it.
$ErrorActionPreference = "Continue"
$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$LogDir  = Join-Path $MemHome "logs"
$Log     = Join-Path $LogDir "service_supervisor.log"
New-Item -ItemType Directory -Force $LogDir | Out-Null

function Write-Sup([string]$m) {
  try { Add-Content -LiteralPath $Log -Value ("[{0}] {1}" -f (Get-Date -Format "s"), $m) -Encoding utf8 } catch { }
}

# PID currently listening on a port, or "none". Used to prove a restart really
# replaced the process instead of reporting success on the same dead PID.
function Get-PortOwnerPid([int]$Port) {
  try {
    $c = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue |
         Select-Object -First 1
    if ($c) { return [string]$c.OwningProcess }
  } catch { }
  return "none"
}

# LOCAL liveness only: process serves HTTP 2xx. Returned as bool for restart gates.
function Test-Up([int]$Port) {
  try {
    $r = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/health" -f $Port) -TimeoutSec 4 -UseBasicParsing
    return ($r.StatusCode -ge 200 -and $r.StatusCode -lt 300)
  } catch { return $false }
}

# FULL q_agent gateway payload parse: returns a structured object so callers can
# distinguish LOCAL down (restart) from UPSTREAM down (log a warning, no restart).
function Get-GwHealth([int]$Port) {
  $result = [ordered]@{
    local_up              = $false
    upstream_ok           = $null   # $true / $false / $null(unknown-at-startup)
    upstream_stale        = $false
    upstream_error_class  = $null
    degraded              = $false
    error                 = $null
  }
  try {
    $r = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/health" -f $Port) -TimeoutSec 4 -UseBasicParsing
    if ($r.StatusCode -ge 200 -and $r.StatusCode -lt 300) {
      $result.local_up = $true
      try {
        $body = $r.Content | ConvertFrom-Json
        if ($body.PSObject.Properties.Name -contains 'upstream_ok') {
          if ($null -ne $body.upstream_ok) { $result.upstream_ok = [bool]$body.upstream_ok }
        }
        $result.upstream_stale = [bool]$body.upstream_stale
        $result.degraded       = [bool]$body.degraded
        if ($body.upstream_error_class) { $result.upstream_error_class = "$($body.upstream_error_class)" }
        if ($body.upstream_last_error) {
          $e = "$($body.upstream_last_error)"
          $result.error = $e.Substring(0, [Math]::Min(120, $e.Length))
        }
      } catch { $result.error = "payload_parse_failed" }
    }
  } catch { $result.error = "$($_.Exception.GetType().Name)" }
  return $result
}

if (-not (Test-Up 8082)) {
  Write-Sup "DOWN :8082 librarian-api -> schtasks /run ClaudeMemLibrarianApiHighIL"
  try { schtasks /run /tn "ClaudeMemLibrarianApiHighIL" | Out-Null }
  catch { Write-Sup "restart 8082 FAILED: $($_.Exception.Message)" }
}
if (-not (Test-Up 8089)) {
  Write-Sup "DOWN :8089 bge-m3-embed -> start_bge_m3.bat"
  try { & (Join-Path $MemHome "qsleep\bin\start_bge_m3.bat") | Out-Null }
  catch { Write-Sup "restart 8089 FAILED: $($_.Exception.Message)" }
}
if (-not (Test-Up 8093)) {
  Write-Sup "DOWN :8093 bge-reranker -> start_bge_reranker.bat"
  try { & (Join-Path $MemHome "qsleep\bin\start_bge_reranker.bat") | Out-Null }
  catch { Write-Sup "restart 8093 FAILED: $($_.Exception.Message)" }
}
if (-not (Test-Up 8094)) {
  Write-Sup "DOWN :8094 bge-m3-sparse -> start_bge_m3_sparse.bat"
  try { & (Join-Path $MemHome "qsleep\bin\start_bge_m3_sparse.bat") | Out-Null }
  catch { Write-Sup "restart 8094 FAILED: $($_.Exception.Message)" }
}

# q_agent gateways (8188 cloud drop-in, 8090 generation): 3-state check.
# - local_up = $false           -> DOWN, restart per the port-owner map below
# - local_up + upstream_ok=$false -> DEGRADED, do NOT restart; log so soak can count it
# - local_up + upstream_ok=$true  -> healthy
#
# FixQ-2615 (ISSUE-04): this block used to delegate BOTH ports to
# QAgentWatchdog.ps1, but that watchdog only ever probes and restarts :8090
# (QAgentWatchdog.ps1 L13/L35/L44/L57). :8188 therefore had no actual owner and
# stayed down until someone ran a launcher by hand. Ownership is now explicit:
# this supervisor owns :8188 via start_qwen.bat, the watchdog keeps :8090.
$PortOwners = @{
  8188 = @{ owner = 'supervisor';      launcher = 'qsleep\bin\start_qwen.bat' }
  8090 = @{ owner = 'QAgentWatchdog';  launcher = $null }
}
# Restart-storm guard: at most one restart attempt per port per window. A model
# that is legitimately loading must not be killed by a second attempt.
$RestartStateDir = Join-Path $MemHome "logs"
$RestartBackoffSec = 300

function Test-RestartAllowed([int]$Port) {
  $stamp = Join-Path $RestartStateDir ("supervisor_restart_{0}.stamp" -f $Port)
  try {
    if (Test-Path -LiteralPath $stamp) {
      $age = (Get-Date) - (Get-Item -LiteralPath $stamp).LastWriteTime
      if ($age.TotalSeconds -lt $RestartBackoffSec) { return $false }
    }
  } catch { }
  try {
    New-Item -ItemType Directory -Force $RestartStateDir | Out-Null
    Set-Content -LiteralPath $stamp -Value (Get-Date -Format "s") -Encoding utf8
  } catch { }
  return $true
}

foreach ($gwPort in 8188, 8090) {
  $gw = Get-GwHealth $gwPort
  $spec = $PortOwners[$gwPort]
  if (-not $gw.local_up) {
    if ($spec.owner -ne 'supervisor') {
      Write-Sup ("DOWN :{0} q_agent gateway local ({1} owns restart)" -f $gwPort, $spec.owner)
      continue
    }
    $pidBefore = Get-PortOwnerPid $gwPort
    if (-not (Test-RestartAllowed $gwPort)) {
      Write-Sup ("DOWN :{0} restart SUPPRESSED by {1}s backoff pid_before={2}" -f $gwPort, $RestartBackoffSec, $pidBefore)
      continue
    }
    $launcher = Join-Path $MemHome $spec.launcher
    Write-Sup ("DOWN :{0} q_agent gateway local -> {1} (supervisor owns restart) pid_before={2}" -f $gwPort, $spec.launcher, $pidBefore)
    if (-not (Test-Path -LiteralPath $launcher)) {
      Write-Sup ("restart {0} FAILED: launcher missing {1}" -f $gwPort, $launcher)
      continue
    }
    # start_qwen.bat already waits up to 120 s for identity readiness. Calling it
    # inline would block this supervisor for minutes on every sweep (it is run on
    # a schedule), so dispatch it detached and record the launch; the NEXT sweep
    # observes the outcome and the backoff stamp prevents a restart storm.
    try {
      $spawn = Start-Process -FilePath "cmd.exe" `
                             -ArgumentList @("/c", "`"$launcher`"") `
                             -WindowStyle Hidden -PassThru
      Write-Sup ("restart {0} dispatched launcher_pid={1} pid_before={2} (readiness verified next sweep)" -f `
                 $gwPort, $spawn.Id, $pidBefore)
      Set-Content -LiteralPath (Join-Path $RestartStateDir ("supervisor_restart_{0}.pending" -f $gwPort)) `
                  -Value $pidBefore -Encoding utf8
    } catch {
      Write-Sup ("restart {0} FAILED: {1}" -f $gwPort, $_.Exception.Message)
    }
  } elseif ($gw.upstream_ok -eq $false) {
    $errSnippet = if ($gw.error) { $gw.error } else { '?' }
    $errClass   = if ($gw.upstream_error_class) { $gw.upstream_error_class } else { 'unknown' }
    Write-Sup ("DEGRADED :{0} upstream=LTNAI_DOWN class={1} err={2} (no restart - local process alive)" -f $gwPort, $errClass, $errSnippet)
  } else {
    # Close the loop on a restart this supervisor dispatched earlier: without
    # this the log would only ever show the attempt, never the recovery.
    $pending = Join-Path $RestartStateDir ("supervisor_restart_{0}.pending" -f $gwPort)
    if (Test-Path -LiteralPath $pending) {
      Write-Sup ("restart {0} result success=true pid_after={1} (recovery confirmed)" -f `
                 $gwPort, (Get-PortOwnerPid $gwPort))
      Remove-Item -LiteralPath $pending -Force -ErrorAction SilentlyContinue
    }
  }
}

# Bounded log: never let this audit file grow without limit.
try {
  $lines = @(Get-Content -LiteralPath $Log -ErrorAction SilentlyContinue)
  if ($lines.Count -gt 1200) { $lines[($lines.Count - 800)..($lines.Count - 1)] | Set-Content -LiteralPath $Log -Encoding utf8 }
} catch { }
