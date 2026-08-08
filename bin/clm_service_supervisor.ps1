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
# cycles the gateway ports (8088/8090/8092); the gateway is brought back by the
# QAgentWatchdog.ps1 step that QnightResidentRunner.ps1 runs right after this script.
#
# 2026-08-08 (health-fix): the supervisor now parses the q_agent gateway /health
# payload (not just 2xx). An upstream_LTNAI outage flips the gateway to
# degraded=true while the LOCAL process stays alive — we must NOT restart the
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

# q_agent gateways (8088 cloud drop-in, 8090 generation): 3-state check.
# - local_up = $false           -> DOWN, restart path is owned by QAgentWatchdog.ps1 (log only here)
# - local_up + upstream_ok=$false -> DEGRADED, do NOT restart; log so soak can count it
# - local_up + upstream_ok=$true  -> healthy
foreach ($gwPort in 8088, 8090) {
  $gw = Get-GwHealth $gwPort
  if (-not $gw.local_up) {
    Write-Sup ("DOWN :{0} q_agent gateway local (QAgentWatchdog owns restart)" -f $gwPort)
  } elseif ($gw.upstream_ok -eq $false) {
    $errSnippet = if ($gw.error) { $gw.error } else { '?' }
    $errClass   = if ($gw.upstream_error_class) { $gw.upstream_error_class } else { 'unknown' }
    Write-Sup ("DEGRADED :{0} upstream=LTNAI_DOWN class={1} err={2} (no restart — local process alive)" -f $gwPort, $errClass, $errSnippet)
  }
}

# Bounded log: never let this audit file grow without limit.
try {
  $lines = @(Get-Content -LiteralPath $Log -ErrorAction SilentlyContinue)
  if ($lines.Count -gt 1200) { $lines[($lines.Count - 800)..($lines.Count - 1)] | Set-Content -LiteralPath $Log -Encoding utf8 }
} catch { }
