# Q:S HighIL installer — mirror of install_orchestrator_admin_task.ps1 ([A:S]).
# Goal: register a Task Scheduler entry 'ClaudeMemLibrarianApiHighIL' that runs the
# clm-librarian-api at RunLevel=Highest (HighIL) so Q_S.bat can kill/restart the
# service WITHOUT a UAC prompt every time. Run this ONCE (accept the UAC prompt).
#
# HOW TO RUN: right-click this file > "Run with PowerShell" (it self-elevates once).
# Non-interactive: powershell -NoProfile -ExecutionPolicy Bypass -File <this> [-PrintOnly] [-NoPause]
#   -PrintOnly = build the task object, print ONE JSON contract, exit 0, register NOTHING
#                (no elevation, no Test-Path, no Unregister/Register, no HKCU change).
#   -NoPause   = never Read-Host and never self-elevate (e.g. [A] run_ps1_script at High IL);
#                a non-elevated shell exits 1 instead of raising a UAC prompt.
param(
    [switch]$PrintOnly,
    [switch]$NoPause
)

# --- AUTO-ELEVATE: relaunch as admin if not already (one-time UAC) ---
$identity  = [System.Security.Principal.WindowsIdentity]::GetCurrent()
$principal = New-Object System.Security.Principal.WindowsPrincipal($identity)
if (-not $PrintOnly -and -not $principal.IsInRole([System.Security.Principal.WindowsBuiltInRole]::Administrator)) {
    if ($NoPause) {
        Write-Host "[LOI] Can shell Administrator (vd [A] run_ps1_script High IL). -NoPause khong tu nang quyen." -ForegroundColor Red
        exit 1
    }
    Write-Host "[*] Can quyen Administrator de tao Task Scheduler entry. Dang yeu cau UAC..." -ForegroundColor Cyan
    try {
        Start-Process powershell.exe -Verb RunAs -ArgumentList @(
            '-NoExit','-NoProfile','-ExecutionPolicy','Bypass','-File',"`"$PSCommandPath`"")
    } catch {
        Write-Host "[LOI] Khong yeu cau UAC duoc: $($_.Exception.Message)" -ForegroundColor Red
        Read-Host "Nhan Enter de thoat"
    }
    exit
}

try {
    $ErrorActionPreference = 'Stop'

    $taskName    = 'ClaudeMemLibrarianApiHighIL'
    $home2       = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
    $InstallRoot = Split-Path -Parent $PSScriptRoot
    $actionPs1   = Join-Path $InstallRoot 'bin\Q_S_task_action.ps1'
    $runner      = Join-Path $InstallRoot 'bin\clm_librarian_api_runner.ps1'

    $argStr   = '-WindowStyle Hidden -NoProfile -ExecutionPolicy Bypass -File "' + $actionPs1 + '"'
    $action   = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument $argStr -WorkingDirectory (Join-Path $InstallRoot 'bin')
    $princ    = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Highest
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Hours 0)
    $trigger  = New-ScheduledTaskTrigger -AtLogOn
    # WHY Delay PT1M: at the resume-logon 2026-09-28 11:24:06 logon tasks fired ~9s BEFORE D: re-mounted (Ntfs 98 at 11:24:15), and this action lives on D:.
    # PT1M matches \ToolQ-AutoStart; Q_S.bat's schtasks /run is single-flight (named mutex + IgnoreNew), so both firing at +1min is safe.
    $trigger.Delay = 'PT1M'
    $task     = New-ScheduledTask -Action $action -Trigger $trigger -Principal $princ -Settings $settings -Description "Q:S clm-librarian-api at HighIL so Q_S.bat can kill/restart port 8082 without per-call UAC. SOT: bin\Q_S_install_task.ps1. Logon Delay PT1M (D: re-mounts ~9s after resume-logon)."

    # -PrintOnly: print the contract of the task object that would be registered, then exit
    # BEFORE any Write-Host / Test-Path / Unregister / Register / HKCU. Read $task, never $trigger:
    # New-ScheduledTask COPIES the trigger (a Delay set after it is not on $task, measured 2026-09-28).
    if ($PrintOnly) {
        $etl = $task.Settings.ExecutionTimeLimit
        if ($etl -is [TimeSpan]) { $etl = [System.Xml.XmlConvert]::ToString($etl) }
        $info = [ordered]@{
            task_name                      = $taskName
            execute                        = $task.Actions[0].Execute
            arguments                      = $task.Actions[0].Arguments
            working_directory              = $task.Actions[0].WorkingDirectory
            trigger_type                   = $task.Triggers[0].CimClass.CimClassName
            trigger_user                   = $task.Triggers[0].UserId
            trigger_delay                  = $task.Triggers[0].Delay
            execution_time_limit           = "$etl"
            start_when_available           = [bool]$task.Settings.StartWhenAvailable
            multiple_instances             = "$($task.Settings.MultipleInstances)"
            disallow_start_if_on_batteries = [bool]$task.Settings.DisallowStartIfOnBatteries
            stop_if_going_on_batteries     = [bool]$task.Settings.StopIfGoingOnBatteries
            run_level                      = "$($task.Principal.RunLevel)"
            logon_type                     = "$($task.Principal.LogonType)"
            user_id                        = $task.Principal.UserId
            description                    = $task.Description
        }
        $info | ConvertTo-Json
        exit 0
    }

    Write-Host "=== Install HighIL task for Q:S (clm-librarian-api) ===" -ForegroundColor Cyan
    Write-Host "  Task name : $taskName"
    Write-Host "  Action    : $actionPs1"
    Write-Host "  User      : $env:USERNAME"

    if (-not (Test-Path $actionPs1)) { throw "Missing action script: $actionPs1" }
    if (-not (Test-Path $runner))    { throw "Missing runner: $runner" }

    # Idempotent re-create.
    $existing = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
    if ($existing) {
        Write-Host "[*] Task ton tai, xoa de tao lai..." -ForegroundColor Yellow
        Unregister-ScheduledTask -TaskName $taskName -Confirm:$false
    }

    Register-ScheduledTask -TaskName $taskName -InputObject $task | Out-Null
    Write-Host "[OK] Da tao task '$taskName' (RunLevel=Highest, AtLogOn)." -ForegroundColor Green

    # Disable the medium-IL HKCU Run starter so we do NOT get a double 8082 start.
    # Reversible: value is backed up, not destroyed.
    $runKey = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
    $old = (Get-ItemProperty -Path $runKey -ErrorAction SilentlyContinue).ClaudeMemLibrarianApi
    if ($old) {
        # STT-10: preserve the ORIGINAL registry value type in the backup so a later
        # restore recreates the same kind (e.g. ExpandString) rather than forcing String.
        $origKind = 'String'
        try { $origKind = [string]((Get-Item -Path $runKey).GetValueKind('ClaudeMemLibrarianApi')) } catch {}
        New-ItemProperty -Path $runKey -Name 'ClaudeMemLibrarianApi_preHighIL_backup' -Value $old -PropertyType $origKind -Force | Out-Null
        Remove-ItemProperty -Path $runKey -Name 'ClaudeMemLibrarianApi' -Force
        Write-Host "[OK] Da disable HKCU Run 'ClaudeMemLibrarianApi' (backup: ClaudeMemLibrarianApi_preHighIL_backup)." -ForegroundColor Green
        Write-Host "     Hoan tac: doi ten value backup ve 'ClaudeMemLibrarianApi'." -ForegroundColor DarkGray
    } else {
        Write-Host "[i] Khong thay HKCU Run 'ClaudeMemLibrarianApi' (co the da disable truoc do)." -ForegroundColor DarkGray
    }

    Write-Host ""
    Write-Host "Tu gio: chay Q_S.bat (KHONG can UAC) -> tu kill+restart 8082 qua task HighIL." -ForegroundColor Cyan
    Write-Host "Go bo task: Unregister-ScheduledTask -TaskName $taskName -Confirm:`$false" -ForegroundColor DarkGray
    if (-not $NoPause) { Read-Host "Hoan tat. Nhan Enter de dong" }
    exit 0
}
catch {
    Write-Host "[LOI] $($_.Exception.Message)" -ForegroundColor Red
    Write-Host $_.ScriptStackTrace -ForegroundColor DarkGray
    if (-not $NoPause) { Read-Host "Nhan Enter de dong" }
    exit 1
}
