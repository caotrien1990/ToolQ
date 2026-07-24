# QSleep cron install — Windows Scheduled Task (deploy-step, chạy thủ công khi muốn bật)
# Cron CHỈ KICK kick_qsleep.py; loop chạy ngoài cron (tránh Hermes 3-phút hard-interrupt).
# kick_qsleep.main() tự gate (idle/VRAM/RAM/lock) → chỉ chạy 1 cụm khi PC rảnh.
param(
  [string]$PythonExe = "python",
  [string]$KickScript = "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\kick_qsleep.py",
  [string]$TaskName = "QSleep_Kick",
  [int]$EveryMinutes = 30
)
$action  = New-ScheduledTaskAction -Execute $PythonExe -Argument "`"$KickScript`""
# Chạy mỗi $EveryMinutes phút, vô thời hạn; chỉ khi PC idle (gate nội bộ vẫn double-check).
$trigger = New-ScheduledTaskTrigger -Once -At (Get-Date) `
            -RepetitionInterval (New-TimeSpan -Minutes $EveryMinutes)
$settings = New-ScheduledTaskSettingsSet -RunOnlyIfIdle -IdleDuration (New-TimeSpan -Minutes 5) `
            -IdleWaitTimeout (New-TimeSpan -Minutes 60) -StartWhenAvailable
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
  -Settings $settings -Description "QSleep idle-time memory distill kick (candidate-only)" -Force
Write-Host "Registered task '$TaskName' every $EveryMinutes min (idle-gated). Remove: Unregister-ScheduledTask -TaskName $TaskName -Confirm:`$false"
