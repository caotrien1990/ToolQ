# ToolQ_IdleWatcher_install_task.ps1 -- SINGLE SOURCE OF TRUTH (SOT) for task \ToolQ_IdleWatcher.
# WHY the SOT is an XML TEMPLATE: the previous installer (bin\ToolQ_AutoStart_install_task.ps1)
# shipped a regression because New-ScheduledTaskSettingsSet silently defaults
# StopIfGoingOnBatteries=TRUE and its -PrintOnly pinned only chosen fields; here -PrintOnly
# prints the EXACT XML that would be registered, so no cmdlet default can hide.
# Reproduces the live task (Export-ScheduledTask, measured 2026-09-28, version 1.3) EXACTLY,
# with these deliberate differences only:
#   (a) no RegistrationInfo Date/Author and no LogonTrigger StartBoundary (registration-time facts);
#   (b) added RegistrationInfo Description;
#   (c) Principal UserId = current user's SID computed at run time, never hardcoded.
# WHY no ExecutionTimeLimit: qsleep\bin\IdleWatcherRunner.ps1 is fire-and-forget (Start-Process
#   at L23, then the runner exits) and idle_watcher.py holds its own singleton lock, so there is
#   no long-lived process to bound; the live task has no ExecutionTimeLimit element either.
# WHY DisallowStartIfOnBatteries/StopIfGoingOnBatteries stay true: this SOT reproduces the live
#   task as measured; any change to the battery flags is a separate decision, not part of it.
# Usage: powershell -NoProfile -ExecutionPolicy Bypass -File <this> [-PrintOnly]
#   -PrintOnly = print the exact task XML to stdout, exit 0, register NOTHING.
param(
    [switch]$PrintOnly
)

$ErrorActionPreference = 'Stop'

$TaskName = 'ToolQ_IdleWatcher'
# Repo-root idiom reused from bin\ToolQ_AutoStart_install_task.ps1 L16-17: paths hang off
# $PSScriptRoot (this file lives in bin\), so the repo root is the parent of $PSScriptRoot.
$RepoRoot = Split-Path -Parent $PSScriptRoot
$Vbs      = Join-Path $PSScriptRoot 'clm_run_hidden.vbs'
$Runner   = Join-Path $RepoRoot 'qsleep\bin\IdleWatcherRunner.ps1'

# Fail loud BEFORE building anything: registering a task that points at a missing file is
# worse than not registering at all.
if (-not (Test-Path -LiteralPath $Vbs))    { throw "Missing action helper: $Vbs" }
if (-not (Test-Path -LiteralPath $Runner)) { throw "Missing runner: $Runner" }

# Run-time SID, never hardcoded: the live task stores UserId as a SID, and the SID keeps the
# binding correct even if the account is renamed.
$UserSid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value

# XML text nodes require & and < to be escaped (SecurityElement::Escape handles &, <, >, quotes);
# these paths hold only spaces and dots, so the escaped form is byte-identical to the live export.
$VbsEsc    = [Security.SecurityElement]::Escape($Vbs)
$RunnerEsc = [Security.SecurityElement]::Escape($Runner)

$Xml = @"
<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.3" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>Starts qsleep idle_watcher.py at logon via hidden wscript. SOT: bin\ToolQ_IdleWatcher_install_task.ps1. Logon Delay PT1M (D: re-mounts ~9s after resume-logon).</Description>
    <URI>\ToolQ_IdleWatcher</URI>
  </RegistrationInfo>
  <Principals>
    <Principal id="Author">
      <UserId>$UserSid</UserId>
      <LogonType>InteractiveToken</LogonType>
    </Principal>
  </Principals>
  <Settings>
    <DisallowStartIfOnBatteries>true</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>true</StopIfGoingOnBatteries>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <IdleSettings>
      <Duration>PT10M</Duration>
      <WaitTimeout>PT1H</WaitTimeout>
      <StopOnIdleEnd>true</StopOnIdleEnd>
      <RestartOnIdle>false</RestartOnIdle>
    </IdleSettings>
    <UseUnifiedSchedulingEngine>true</UseUnifiedSchedulingEngine>
  </Settings>
  <Triggers>
    <LogonTrigger>
      <Delay>PT1M</Delay>
    </LogonTrigger>
  </Triggers>
  <Actions Context="Author">
    <Exec>
      <Command>wscript.exe</Command>
      <Arguments>"$VbsEsc" "$RunnerEsc"</Arguments>
    </Exec>
  </Actions>
</Task>
"@

if ($PrintOnly) {
    Write-Output $Xml
    exit 0
}

# No Read-Host, no self-elevation: this branch must be runnable non-interactively.
$Registered = Register-ScheduledTask -TaskName $TaskName -Xml $Xml -Force
Write-Output "[OK] Registered task '$TaskName'. State=$($Registered.State)"
exit 0
