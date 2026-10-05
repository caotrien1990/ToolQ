# ToolQ_AutoStart_install_task.ps1 -- SINGLE SOURCE OF TRUTH for task \ToolQ-AutoStart.
# WHY no ExecutionTimeLimit (PT0S): the chain ToolQStartupRunner.ps1 -> toolq_startup.bat ->
# Q_S.bat -> start_qwen.bat waits up to 36x10s = 360s for Qwen, longer than the measured
# PT5M limit; 0 of 7 logons since 2026-09-16 wrote the runner's 'toolq_startup exit=' stamp.
# WHY logon Delay PT1M: at the resume-logon 2026-09-28 11:24:06 the task fired ~9s BEFORE
# D: re-mounted (Ntfs 98 at 11:24:15), so wscript could not find the D: script (WSH popup).
# Usage: powershell -NoProfile -ExecutionPolicy Bypass -File <this> [-PrintOnly]
#   -PrintOnly = build the task objects, print ONE JSON contract object, exit 0, register NOTHING.
param(
    [switch]$PrintOnly
)

$ErrorActionPreference = 'Stop'

$TaskName = 'ToolQ-AutoStart'
$Vbs      = Join-Path $PSScriptRoot 'clm_run_hidden.vbs'
$Runner   = Join-Path $PSScriptRoot 'ToolQStartupRunner.ps1'
$UserId   = "$env:USERDOMAIN\$env:USERNAME"

# Reproduce the measured 2026-09-28 task EXCEPT the two WHY fixes above:
#   ExecutionTimeLimit PT5M -> PT0S (none);  logon trigger Delay (none) -> PT1M.
# NOTE: 'no limit' MUST be (New-TimeSpan -Hours 0) -- bare 'New-TimeSpan 0' binds 0 to
# -Start (DateTime year 1) and yields a ~2000-year span, NOT PT0S (measured 2026-09-28).
# WHY -DontStopIfGoingOnBatteries: New-ScheduledTaskSettingsSet defaults StopIfGoingOnBatteries=TRUE, the measured task had FALSE (XML diff 2026-09-28).
# B12: /wait makes clm_run_hidden.vbs wait for ToolQStartupRunner.ps1 and WScript.Quit
# its exit code, so a failed toolq_startup.bat surfaces as LastTaskResult != 0 instead of
# the fire-and-forget always-0. The runner is bounded-long (it exits when the startup
# chain returns, and the chain waits up to 36x10s for Qwen) and ExecutionTimeLimit is
# PT0S, so Task Scheduler never kills the wait; the task shows Running until startup ends.
$Action = New-ScheduledTaskAction -Execute 'wscript.exe' `
    -Argument ('"{0}" "{1}" /wait' -f $Vbs, $Runner)
$Trigger = New-ScheduledTaskTrigger -AtLogOn -User $UserId
$Trigger.Delay = 'PT1M'
$Settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -RestartCount 0 `
    -ExecutionTimeLimit (New-TimeSpan -Hours 0)
$Principal = New-ScheduledTaskPrincipal -UserId $UserId -LogonType Interactive -RunLevel Highest

if ($PrintOnly) {
    $etl = $Settings.ExecutionTimeLimit
    if ($etl -is [TimeSpan]) { $etl = [System.Xml.XmlConvert]::ToString($etl) }
    $info = [ordered]@{
        execute                        = $Action.Execute
        arguments                      = $Action.Arguments
        trigger_type                   = $Trigger.CimClass.CimClassName
        trigger_user                   = $Trigger.UserId
        trigger_delay                  = $Trigger.Delay
        execution_time_limit           = "$etl"
        start_when_available           = [bool]$Settings.StartWhenAvailable
        multiple_instances             = "$($Settings.MultipleInstances)"
        disallow_start_if_on_batteries = [bool]$Settings.DisallowStartIfOnBatteries
        stop_if_going_on_batteries     = [bool]$Settings.StopIfGoingOnBatteries
        run_level                      = "$($Principal.RunLevel)"
        logon_type                     = "$($Principal.LogonType)"
    }
    $info | ConvertTo-Json
    exit 0
}

if (-not (Test-Path $Vbs))    { throw "Missing action helper: $Vbs" }
if (-not (Test-Path $Runner)) { throw "Missing runner: $Runner" }

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
           ).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin) { throw 'Registering \ToolQ-AutoStart needs an elevated (Administrator) shell. Use -PrintOnly to inspect without registering.' }

$Task = New-ScheduledTask -Action $Action -Trigger $Trigger -Principal $Principal -Settings $Settings `
    -Description 'Auto-start ToolQ servers (Qwen :8088, bge-m3 :8089, Q API :8082) on login via hidden wscript. SOT: bin\ToolQ_AutoStart_install_task.ps1. No ExecutionTimeLimit (Qwen wait up to 360s > old PT5M); logon Delay PT1M (D: re-mounts ~9s after resume-logon).'
Register-ScheduledTask -TaskName $TaskName -InputObject $Task -Force | Out-Null
Write-Output "[OK] Registered task '$TaskName' (AtLogOn +PT1M, ExecutionTimeLimit PT0S, RunLevel Highest, MultipleInstances IgnoreNew)."
exit 0
