$ErrorActionPreference = "Stop"

# Runner cho ToolQ_ModelSyncWatchdog: goi python qsleep\bin\model_sync_watchdog.py.
# Propagate child exit code so Scheduled Task can surface sync failures.
$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$env:CLAUDE_MEM_HOME = $ClaudeMemHome
$WatchdogScript = Join-Path $InstallRoot "qsleep\bin\model_sync_watchdog.py"

$Python = (Get-Command python -ErrorAction Stop).Source
$env:PYTHONIOENCODING = "utf-8"

& $Python $WatchdogScript
exit $LASTEXITCODE
