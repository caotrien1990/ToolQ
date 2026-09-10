# Q:S HighIL task action. Runs through Task Scheduler at RunLevel=Highest.
# A named mutex keeps overlapping restart requests from killing a runner that is
# still starting. The mutex remains held until /health succeeds or times out.
$ErrorActionPreference = 'Stop'

$Home2  = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$Runner = Join-Path $Home2 'bin\clm_librarian_api_runner.ps1'
$LogDir = Join-Path $Home2 'logs'
$Log    = Join-Path $LogDir 'q_s_restart.log'
$MutexName = 'Global\ToolQ.QS.TaskAction.8082'
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

function Log([string]$m) {
  try {
    $stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
    [System.IO.File]::AppendAllText(
      $Log,
      "[$stamp][task_action] $m`r`n",
      [System.Text.UTF8Encoding]::new($false)
    )
  } catch {
    # Logging is best-effort: contention on the audit log must never abort restart.
    Write-Warning "[task_action] log failure: $($_.Exception.Message)"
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

  # Restart scope: the librarian API owns :8082; the q_agent staging API owns
  # :8088 (gateway) / :8090 (health) / :8092 (staging). Killing only the 8082
  # listener used to leave the old pythonw q_agent process (one PID holds all
  # three ports) alive, so q_agent code/config changes never got loaded.
  $restartPorts = @(8082, 8088, 8090, 8092)

  # Kill every current listener on the restart ports. Merge the native API and
  # netstat fallback, then de-duplicate so one PID is never killed twice.
  $pids = New-Object System.Collections.Generic.List[int]
  foreach ($port in $restartPorts) {
    Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
      Select-Object -ExpandProperty OwningProcess |
      ForEach-Object { if ($_ -and $_ -ne 0) { $pids.Add([int]$_) } }
  }
  foreach ($line in @(netstat -ano 2>$null | Select-String -Pattern ':(8082|8088|8090|8092)\s')) {
    $cols = ($line.ToString().Trim() -split '\s+')
    if ($cols.Length -ge 4 -and $cols[3] -eq 'LISTENING') {
      $pidValue = $cols[-1]
      if ($pidValue -match '^\d+$' -and [int]$pidValue -ne 0) {
        $pids.Add([int]$pidValue)
      }
    }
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
  $leftover = @()
  for ($attempt = 1; $attempt -le 15; $attempt++) {
    Start-Sleep -Milliseconds 800
    $remaining = New-Object System.Collections.Generic.List[int]
    foreach ($port in $restartPorts) {
      Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
        Select-Object -ExpandProperty OwningProcess |
        ForEach-Object { if ($_ -and $_ -ne 0) { $remaining.Add([int]$_) } }
    }
    $leftover = @($remaining | Sort-Object -Unique)
    if ($leftover.Count -eq 0) { break }
    # con listener -> kill lai (force) roi cho vong sau
    foreach ($ownerPid in $leftover) {
      try { Stop-Process -Id $ownerPid -Force -ErrorAction Stop; Log "re-killed PID $ownerPid (attempt $attempt)" }
      catch { Log "re-kill PID $ownerPid failed (attempt $attempt): $($_.Exception.Message)" }
    }
  }
  if ($leftover.Count -gt 0) {
    Log "FATAL restart ports still owned after 15 retries: $($leftover -join ', ')"
    exit 4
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

  try {
    $qHome = Join-Path $Home2 'q_agent'
    $qPyw  = Join-Path $env:APPDATA 'uv\python\cpython-3.11-windows-x86_64-none\pythonw.exe'
    if (-not (Test-Path -LiteralPath $qPyw)) { $qPyw = 'pythonw.exe' }
    $env:PYTHONUTF8 = '1'; $env:PYTHONIOENCODING = 'utf-8'
    $qArgs = '-m q_agent --home "' + $qHome + '" --port 8092'
    $qProc = Start-Process -FilePath $qPyw -ArgumentList $qArgs -WorkingDirectory $Home2 -WindowStyle Hidden -PassThru
    Log "q_agent launched detached pid=$($qProc.Id)"
    $qReady = $false
    for ($j = 0; $j -lt 40; $j++) { Start-Sleep -Seconds 1; try { $qh = Invoke-RestMethod -Uri 'http://127.0.0.1:8090/health' -TimeoutSec 2; if ($qh -and $qh.ok) { $qReady = $true; break } } catch { } }
    if ($qReady) { Log 'q_agent :8090 ready' } else { Log 'WARNING q_agent :8090 not ready 40s' }
  } catch { Log "WARNING q_agent relaunch failed: $($_.Exception.Message)" }

  Log 'runner health ready; releasing single-flight mutex'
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
