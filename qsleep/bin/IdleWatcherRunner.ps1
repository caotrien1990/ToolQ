# FixQ-2607 - hidden launcher for the idle GPU-mode watcher.
#
# The ToolQ_IdleWatcher task used to run hermes-agent\venv\Scripts\python.exe directly.
# That is a console-subsystem binary launched interactively, so Task Scheduler gave it
# a visible console at logon which then sat on the desktop for the whole session. The
# watcher polls every POLL=30s, so it was also the loudest source of tasklist flashes
# before the CREATE_NO_WINDOW fix in idle_watcher.py.
$ErrorActionPreference = "Stop"

$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent (Split-Path -Parent $PSScriptRoot) }
$InstallRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$env:CLAUDE_MEM_HOME = $MemHome
# Kill/restart probing is opt-in; the scheduled task must default fail-closed.
if (-not $env:QWATCHDOG) { $env:QWATCHDOG = "0" }
$Script = Join-Path $InstallRoot "qsleep\bin\idle_watcher.py"

# Base CPython that the venv stub merely wraps; fall back to PATH python if absent.
$Py = "C:\Users\ADMIN\AppData\Roaming\uv\python\cpython-3.11-windows-x86_64-none\python.exe"
if (-not (Test-Path -LiteralPath $Py)) { $Py = (Get-Command python -ErrorAction Stop).Source }

# Quote the script path: Start-Process joins -ArgumentList with spaces and does NOT
# quote, so an unquoted "D:\0. TRIEN\..." would reach python as "D:\0.".
# idle_watcher.py holds its own singleton lock, so a duplicate launch just exits.
Start-Process -FilePath $Py -ArgumentList @('"' + $Script + '"') `
  -WorkingDirectory (Split-Path -Parent $Script) `
  -WindowStyle Hidden