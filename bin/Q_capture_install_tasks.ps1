param(
  [switch]$PrintOnly
)

$ErrorActionPreference = "Stop"

$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$BinDir = Join-Path $InstallRoot "bin"
$HiddenRunner = Join-Path $BinDir "clm_run_hidden.vbs"
$BackupDir = Join-Path $ClaudeMemHome "logs\scheduler-action-backups"
if (-not $PrintOnly) { New-Item -ItemType Directory -Force -Path $BackupDir | Out-Null }

function Set-QCaptureTaskAction {
  param(
    [Parameter(Mandatory=$true)][string]$TaskName,
    [Parameter(Mandatory=$true)][string]$RunnerName
  )

  $Runner = Join-Path $BinDir $RunnerName
  if (-not (Test-Path -LiteralPath $HiddenRunner)) { throw "Missing hidden runner: $HiddenRunner" }
  if (-not (Test-Path -LiteralPath $Runner)) { throw "Missing task runner: $Runner" }

  # B12: build the action BEFORE any scheduler contact so -PrintOnly can print it.
  # /wait makes clm_run_hidden.vbs wait for the runner and WScript.Quit its exit
  # code, so LastTaskResult shows a failed capture/distill instead of the
  # fire-and-forget always-0. Both runners already `exit` their child's code.
  $Action = New-ScheduledTaskAction -Execute "wscript.exe" -Argument "`"$HiddenRunner`" `"$Runner`" /wait" -WorkingDirectory $BinDir
  if ($PrintOnly) {
    [pscustomobject]@{
      task_name         = $TaskName
      execute           = $Action.Execute
      arguments         = $Action.Arguments
      working_directory = $BinDir
    } | ConvertTo-Json
    return
  }
  $Task = Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop
  $BackupPath = Join-Path $BackupDir ("{0}_{1}.json" -f $TaskName, (Get-Date -Format "yyyyMMdd_HHmmss"))
  $Task.Actions | Select-Object Execute,Arguments,WorkingDirectory | ConvertTo-Json -Depth 8 |
    Out-File -LiteralPath $BackupPath -Encoding utf8
  Set-ScheduledTask -TaskName $TaskName -Action $Action | Out-Null
  Write-Host "[OK] $TaskName action -> $Runner"
  Write-Host "     backup -> $BackupPath"
}

Set-QCaptureTaskAction -TaskName "ClaudeMemLibrarianCapture" -RunnerName "clm_librarian_capture_runner.ps1"
Set-QCaptureTaskAction -TaskName "ClaudeMemLibrarianDistill" -RunnerName "clm_librarian_distill_runner.ps1"
