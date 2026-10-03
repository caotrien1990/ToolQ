# ModelSyncWatchdog install - Windows Scheduled Task.
# Sync qnight_backend -> qgen + qnight/default provider config; qsleep stays isolated.
# Task runs the PowerShell runner directly so Python failures reach LastTaskResult.
param(
  [string]$TaskName = "ToolQ_ModelSyncWatchdog",
  [int]$EveryMinutes = 15
)
$ErrorActionPreference = "Stop"

$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$BinDir = Join-Path $InstallRoot "bin"
$Runner = Join-Path $BinDir 'clm_model_sync_watchdog_runner.ps1'
if (-not (Test-Path -LiteralPath $Runner)) { throw 'Missing task runner: $Runner' }
$PowerShell = (Get-Command powershell.exe -ErrorAction Stop).Source
$RunnerArgs = '-NoProfile -NonInteractive -ExecutionPolicy Bypass -File "{0}"' -f $Runner

$action = New-ScheduledTaskAction -Execute $PowerShell -Argument $RunnerArgs -WorkingDirectory $BinDir
$trigger = New-ScheduledTaskTrigger -Once -At (Get-Date) `
           -RepetitionInterval (New-TimeSpan -Minutes $EveryMinutes)
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
  -Settings $settings -Description "ToolQ model config sync watchdog (qnight->qgen+store, qsleep->store)" -Force
Write-Host "Registered task '$TaskName' every $EveryMinutes min. Remove: Unregister-ScheduledTask -TaskName $TaskName -Confirm:`$false"
