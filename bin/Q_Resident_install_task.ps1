param([switch]$PrintOnly, [switch]$NoPause)

# ToolQ_QnightResident installer — every 15min trigger (24/7 stability).
# Goal: register Task Scheduler 'ToolQ_QnightResident' that launches the resident
# daemon (clm_qnight_resident.py) every 15 minutes. Singleton lock inside the daemon
# dedupes overlapping launches, so if the daemon is alive the new trigger exits in <1s;
# if the daemon was killed, the next 15min trigger relaunches it.
#
# RunLevel=Highest so it matches the existing task principal and survives restarts.
# HOW TO RUN: right-click this file > "Run with PowerShell" (it self-elevates once).

# --- AUTO-ELEVATE: relaunch as admin if not already (one-time UAC) ---
$identity  = [System.Security.Principal.WindowsIdentity]::GetCurrent()
$principal = New-Object System.Security.Principal.WindowsPrincipal($identity)
if (-not $PrintOnly -and -not $principal.IsInRole([System.Security.Principal.WindowsBuiltInRole]::Administrator)) {
    if ($NoPause) { Write-Error 'Administrator rights required'; exit 1 }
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

    $taskName = 'ToolQ_QnightResident'
    $InstallRoot = Split-Path -Parent $PSScriptRoot
    $hiddenRunner = Join-Path $InstallRoot 'bin\clm_run_hidden.vbs'
    $residentRunner = Join-Path $InstallRoot 'qsleep\bin\QnightResidentRunner.ps1'
    $workingDirectory = Join-Path $InstallRoot 'qsleep\bin'
    $arguments = '"{0}" "{1}"' -f $hiddenRunner, $residentRunner
    if ($PrintOnly) {
        [ordered]@{ task_name = $taskName; execute = 'wscript.exe'; arguments = $arguments; working_directory = $workingDirectory } | ConvertTo-Json -Compress
        exit 0
    }

    Write-Host "=== Install QnightResident task (every 15min, 24/7 stability) ===" -ForegroundColor Cyan
    Write-Host "  Task name : $taskName"
    Write-Host "  Action    : wscript.exe $arguments"
    Write-Host "  User      : $env:USERNAME"
    Write-Host "  Trigger   : every 15 minutes (indefinite)"

    if (-not (Test-Path $hiddenRunner)) { throw "Missing hidden launcher: $hiddenRunner" }
    if (-not (Test-Path $residentRunner)) { throw "Missing resident runner: $residentRunner" }

    # Idempotent re-create (preserve nothing — full reinstall with new trigger).
    $existing = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
    if ($existing) {
        Write-Host "[*] Task ton tai, xoa de tao lai voi trigger 15min..." -ForegroundColor Yellow
        Unregister-ScheduledTask -TaskName $taskName -Confirm:$false
    }

    $action   = New-ScheduledTaskAction -Execute 'wscript.exe' -Argument $arguments -WorkingDirectory $workingDirectory
    $princ    = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Highest
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Hours 0)
    $trigger  = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 15) -RepetitionDuration ([TimeSpan]::FromDays(9999))
    $task     = New-ScheduledTask -Action $action -Trigger $trigger -Principal $princ -Settings $settings -Description "Qnight resident daemon every 15min. Singleton lock dedupes overlaps; relaunches within 15min if killed."
    Register-ScheduledTask -TaskName $taskName -InputObject $task | Out-Null
    Write-Host "[OK] Da tao task '$taskName' (RunLevel=Highest, every 15min)." -ForegroundColor Green

    Write-Host ""
    Write-Host "Tu gio: resident daemon tu chay moi 15min. Neu dang chay -> singleton exit ngay (<1s)." -ForegroundColor Cyan
    Write-Host "Neu daemon bi kill -> 15min sau tu relaunch. Coverage 24/7." -ForegroundColor Cyan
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
