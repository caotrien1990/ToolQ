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
$env:CLAUDE_MEM_HOME = $MemHome
$Script = Join-Path $MemHome "qsleep\bin\clm_qnight_resident.py"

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

# Keep the three services that have no supervisor of their own alive: :8082 API,
# :8089 embed, :8093 reranker. Same 15-minute piggyback rationale as the gateway
# watchdog below; the script no-ops in well under a second when all three are healthy.
try {
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $MemHome "bin\clm_service_supervisor.ps1") | Out-Null
} catch {
    # A supervisor failure must never stop the QNight resident from launching.
}

# FixQ-2607: piggyback the q_agent liveness check on this 15-minute task instead of
# adding another scheduled task. q_agent owns :8188/:8090/:8092 in one process and had
# NO supervisor at all — when it died, every cloud path of ToolQ went down silently and
# stayed down. The watchdog no-ops in well under a second when :8090 is healthy.
try {
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "QAgentWatchdog.ps1") | Out-Null
} catch {
    # Never let a watchdog failure stop the QNight resident from launching.
}
