# Q:S HighIL task action. Runs through Task Scheduler at RunLevel=Highest.
# A named mutex keeps overlapping restart requests from killing a runner that is
# still starting. The mutex remains held until /health succeeds or times out.
# Exit codes: 0 ok / duplicate / stop-once, 2 runner missing, 3 health timeout, 4 port still owned after kill, 5 exception, 6 port query failed before kill, 7 port release never proven after kill.
$ErrorActionPreference = 'Stop'

$Home2  = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$Runner = Join-Path $InstallRoot 'bin\clm_librarian_api_runner.ps1'
$LogDir = Join-Path $Home2 'logs'
$Log    = Join-Path $LogDir 'q_s_restart.log'
$MutexName = 'Global\ToolQ.QS.TaskAction.8082'
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

function Log([string]$m) {
  $stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
  $line = "[$stamp][task_action] $m`r`n"
  $utf8 = [System.Text.UTF8Encoding]::new($false)
  try {
    [System.IO.File]::AppendAllText($Log, $line, $utf8)
  } catch {
    # The shared restart log can be held open by another process. Never drop the line:
    # write it to a per-pid fallback beside it, whose first line records why.
    $reason = $_.Exception
    while ($reason.InnerException) { $reason = $reason.InnerException }
    $fallback = Join-Path $LogDir ("q_s_restart.fallback.{0}.log" -f $PID)
    try {
      if (-not (Test-Path -LiteralPath $fallback)) {
        $head = "[{0}][task_action] primary log unwritable: {1} hresult=0x{2:X8} {3}`r`n" -f $stamp, $Log, $reason.HResult, $reason.Message
        [System.IO.File]::AppendAllText($fallback, $head, $utf8)
        [Console]::Error.WriteLine(("[task_action] primary log unwritable (hresult=0x{0:X8}); logging to {1}" -f $reason.HResult, $fallback))
      }
      [System.IO.File]::AppendAllText($fallback, $line, $utf8)
    } catch {
      [Console]::Error.WriteLine("[task_action] log lost (primary and fallback unwritable): $($_.Exception.Message) | $m")
    }
  }
}

$mutex = $null
$ownsMutex = $false
try {
  $mutex = [System.Threading.Mutex]::new($false, $MutexName)
  try {
    $ownsMutex = $mutex.WaitOne(0)
  } catch [System.Threading.AbandonedMutexException] {
    $ownsMutex = $true
    Log 'recovered abandoned restart mutex'
  }

  if (-not $ownsMutex) {
    Log 'duplicate restart suppressed: another task action is still active'
    exit 0
  }

  Log 'invoked (HighIL single-flight kill+relaunch)'
  . (Join-Path $PSScriptRoot 'clm_port_identity.ps1')

  # Q:S owns only the librarian API. Model and gateway services have independent
  # lifecycle owners and must survive an API recycle.
  $restartPorts = @(8082)

  # Kill the current API listener. The shared helper tells "none" from a failed
  # query: a failed query is UNKNOWN, never an empty port, so it can neither skip
  # the kill nor launch a second API next to a live one.
  $pids = New-Object System.Collections.Generic.List[int]
  foreach ($port in $restartPorts) {
    $ownerText = Get-PortOwnerPid $port
    if ($ownerText -eq 'query_failed') {
      Log "FATAL PORT_QUERY_FAILED before kill on :$port; nothing killed, nothing launched"
      exit 6
    }
    if ($ownerText -ne 'none' -and [int]$ownerText -ne 0) { $pids.Add([int]$ownerText) }
  }

  $owners = $pids | Sort-Object -Unique
  Log "restart-port listeners found: $($owners -join ', ')"
  foreach ($ownerPid in $owners) {
    try {
      Stop-Process -Id $ownerPid -Force -ErrorAction Stop
      Log "killed PID $ownerPid (restart ports)"
    } catch {
      Log "kill PID $ownerPid failed: $($_.Exception.Message)"
    }
  }
  # Race-fix (2026-08-19): server 35B dang generate co the cham release port sau kill.
  # Poll + re-kill nhieu vong thay vi kill 1 lan roi FATAL ngay (loi cu: sleep 600ms).
  # A failed query never counts as a released port: only a real "none" ends the wait.
  $leftover = @()
  $released = $false
  for ($attempt = 1; $attempt -le 15; $attempt++) {
    Start-Sleep -Milliseconds 800
    $remaining = New-Object System.Collections.Generic.List[int]
    $queryFailed = $false
    foreach ($port in $restartPorts) {
      $ownerText = Get-PortOwnerPid $port
      if ($ownerText -eq 'query_failed') { $queryFailed = $true }
      elseif ($ownerText -ne 'none' -and [int]$ownerText -ne 0) { $remaining.Add([int]$ownerText) }
    }
    $leftover = @($remaining | Sort-Object -Unique)
    if ($queryFailed) { Log "port query failed after kill (attempt $attempt); release not proven, polling again" }
    elseif ($leftover.Count -eq 0) { $released = $true; break }
    # con listener -> kill lai (force) roi cho vong sau
    foreach ($ownerPid in $leftover) {
      try { Stop-Process -Id $ownerPid -Force -ErrorAction Stop; Log "re-killed PID $ownerPid (attempt $attempt)" }
      catch { Log "re-kill PID $ownerPid failed (attempt $attempt): $($_.Exception.Message)" }
    }
  }
  if (-not $released) {
    if ($leftover.Count -gt 0) {
      Log "FATAL restart ports still owned after 15 retries: $($leftover -join ', ')"
      exit 4
    }
    Log 'FATAL PORT_QUERY_FAILED after kill: release never proven by a real empty query; not launching'
    exit 7
  }

  $stopOnce = Join-Path $Home2 'qsleep\ledger\q_s_stop_once.flag'
  if (Test-Path -LiteralPath $stopOnce) {
    Remove-Item -LiteralPath $stopOnce -Force
    Log 'one-shot stop requested; listener stopped without relaunch'
    exit 0
  }

  if (-not (Test-Path -LiteralPath $Runner)) {
    Log "FATAL missing runner: $Runner"
    exit 2
  }

  # PowerShell 5.1 joins an ArgumentList array without preserving quotes. Use a
  # single string so a runner path containing spaces remains one -File value.
  $runnerArgs = '-WindowStyle Hidden -NoProfile -ExecutionPolicy Bypass -File "' + $Runner + '"'
  $runnerProcess = Start-Process -FilePath 'powershell.exe' -ArgumentList $runnerArgs -WindowStyle Hidden -PassThru
  Log "runner launched hidden+detached bootstrap_pid=$($runnerProcess.Id)"

  # Holding the mutex through readiness closes the race where a second task
  # action used to kill the newly launched process before it bound the port.
  $healthy = $false
  for ($i = 0; $i -lt 75; $i++) {
    Start-Sleep -Seconds 1
    try {
      $health = Invoke-RestMethod -Uri 'http://127.0.0.1:8082/health' -TimeoutSec 2
      if ($health -and $health.ok) {
        $healthy = $true
        break
      }
    } catch {
      # Expected while the API is still importing and opening its database.
    }
  }

  if (-not $healthy) {
    Log 'FATAL runner launched but /health did not become ready within 75s'
    exit 3
  }

  Log 'runner health ready; model services left untouched; releasing single-flight mutex'
  exit 0
} catch {
  Log "FATAL task action exception: $($_.Exception.Message)"
  exit 5
} finally {
  if ($ownsMutex -and $null -ne $mutex) {
    try { $mutex.ReleaseMutex() } catch { Log "mutex release failed: $($_.Exception.Message)" }
  }
  if ($null -ne $mutex) {
    try { $mutex.Dispose() } catch { }
  }
}
