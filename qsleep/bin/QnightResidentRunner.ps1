# FixQ-2607 - hidden launcher for the Qnight resident.
#
# Before: scheduled task ToolQ_QnightResident ran QnightResidentDaemon.bat directly
# (Hidden=False), so Task Scheduler opened a cmd.exe console every 15 minutes. The
# .bat then invoked the PATH-resolved `pythonw`, which on this machine resolves to
# hermes-agent\venv\Scripts\pythonw.exe - a byte-identical COPY of python.exe whose
# PE subsystem is 3 (console). That stub allocated its own console AND re-spawned the
# base console python.exe as a child, which is why every CREATE_NO_WINDOW inside the
# Python code failed to suppress the window: the flag never reached the grandchild.
#
# Now: go straight to the base interpreter, window hidden from t=0. stdout stays a
# valid (hidden) console handle so the resident's print() calls cannot raise.
$ErrorActionPreference = "Stop"

$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent (Split-Path -Parent $PSScriptRoot) }
$InstallRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$env:CLAUDE_MEM_HOME = $MemHome
$Script = Join-Path $InstallRoot "qsleep\bin\clm_qnight_resident.py"

# Base CPython that the venv stub merely wraps; fall back to PATH python if absent.
$Py = "C:\Users\ADMIN\AppData\Roaming\uv\python\cpython-3.11-windows-x86_64-none\python.exe"
if (-not (Test-Path -LiteralPath $Py)) { $Py = (Get-Command python -ErrorAction Stop).Source }

# The resident holds its own singleton lock, so a duplicate launch just exits.
# Quote the script path: Start-Process joins -ArgumentList with spaces and does NOT
# quote, so an unquoted "D:\0. TRIEN\..." reaches python as the argument "D:\0." and
# the launch dies instantly behind the hidden window.
Start-Process -FilePath $Py -ArgumentList @('"' + $Script + '"') `
  -WorkingDirectory (Split-Path -Parent $Script) `
  -WindowStyle Hidden

# Run supervisor out-of-process so a slow recovery cannot pin the 15-minute task instance.
$Supervisor = Join-Path $InstallRoot "bin\clm_service_supervisor.ps1"
try {
    $supervisorArgs = @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", ('"{0}"' -f $Supervisor))
    Start-Process -FilePath "powershell.exe" -ArgumentList $supervisorArgs -WindowStyle Hidden | Out-Null
} catch {
    # A supervisor failure must never stop the QNight resident from launching.
}

# Phase -1.1 (2026-08-27): QAgentWatchdog.ps1 is retired as a live restarter.
# ToolQ_QnightResident used to invoke it every 15 minutes; that second health
# loop restarted the same :8090 PID on upstream LTNAI errors the supervisor
# already classified as DEGRADED (local alive). Supervisor is the only SOT.
# The .ps1 stays on disk until a DESTRUCTIVE 2-TURN deletes it; do not call it.
