# FW v15 §2/§8 step 1 - the four watcher job tasks, CREATED DISABLED.
#
# Default = PRINT ONLY: builds every definition and prints one JSON object per
# task, with ZERO scheduler contact (the Q_capture_install_tasks.ps1 -PrintOnly
# precedent). -Register is the explicit, separately-approved step that creates
# the tasks; it NEVER enables them and NEVER overwrites an existing task.
#
# Enablement is gradual (§2/§8): step 2 enables Job 3 (purge, hourly) and removes
# the monolith's purge call sites; step 3 enables Jobs 1+2 only after its gate
# passes, and disables the monolith task. Nothing in this script enables a task.
#
# Schedules (§2 table + SE): Job 1 every 10 min, Job 2 every 10 min offset 5 min,
# Job 3 hourly, and the SE weekly reconciler every Sunday 02:00. The 5-minute
# offset is what the 240s claim deadline is derived from (300s - 60s margin, §2
# lock topology).
param(
  [switch]$Register
)
$ErrorActionPreference = "Stop"

$BinDir = $PSScriptRoot
$HiddenRunner = Join-Path $BinDir "clm_run_hidden.vbs"
if (-not (Test-Path -LiteralPath $HiddenRunner)) { throw "Missing hidden runner: $HiddenRunner" }

function New-FWJobTask {
  param(
    [Parameter(Mandatory=$true)][string]$TaskName,
    [Parameter(Mandatory=$true)][ValidateSet("inventory","processor","purge")][string]$Job,
    [Parameter(Mandatory=$true)][string]$Description,
    [string]$RunnerName = "",
    [switch]$FullRescan,
    [int]$WeeklySundayHour = -1,
    [int]$IntervalMinutes = 0,
    [int]$OffsetMinutes = 0
  )
  # SE: the weekly reconciler needs its OWN wrapper, because clm_run_hidden.vbs
  # forwards ONLY the script path (contract pinned by bin/clm_activation_scripts_
  # test.py), so a -FullRescan switch cannot ride through the shared launcher.
  # The default stays the per-job wrapper the three repeating tasks already use.
  if (-not $RunnerName) { $RunnerName = "clm_folder_watcher_job_{0}.ps1" -f $Job }
  $Runner = Join-Path $BinDir $RunnerName
  if (-not (Test-Path -LiteralPath $Runner)) { throw "Missing job wrapper: $Runner" }

  # /wait makes clm_run_hidden.vbs wait for the wrapper and WScript.Quit its exit
  # code, so LastTaskResult reports THIS job's result (§10 monitors every task).
  $argLine = '"{0}" "{1}" /wait' -f $HiddenRunner, $Runner
  $Action = New-ScheduledTaskAction -Execute "wscript.exe" -Argument $argLine -WorkingDirectory $BinDir

  # Two trigger shapes, one code path. $WeeklySundayHour >= 0 means a WEEKLY task.
  $weekly = $WeeklySundayHour -ge 0
  if ($weekly) {
    # A weekly trigger carries NO Repetition element (measured: $Trigger.Repetition
    # is $null), so the printed interval/duration are null for it. The cmdlet also
    # normalises -At to UTC (measured: local 02:00 at UTC+7 -> ...T19:00:00Z), so
    # BOTH the local wall-clock start and the raw trigger boundary are printed:
    # pinning only one would break on another operator timezone.
    $now = Get-Date
    $delta = (7 + [int][System.DayOfWeek]::Sunday - [int]$now.DayOfWeek) % 7
    $start = $now.Date.AddDays($delta).AddHours($WeeklySundayHour)
    $Trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Sunday -At $start
    $daysOfWeek = "Sunday"
    $intervalPrint = $null
    $durationPrint = $null
  } else {
    $start = (Get-Date).Date.AddMinutes($OffsetMinutes)
    $interval = New-TimeSpan -Minutes $IntervalMinutes
    $duration = New-TimeSpan -Days 3650
    $Trigger = New-ScheduledTaskTrigger -Once -At $start -RepetitionInterval $interval -RepetitionDuration $duration
    # Indefinite repetition, exactly like the live monolith task (no Duration
    # element in its exported XML). A 10-year cap would silently stop the job.
    try { $Trigger.Repetition.Duration = "" } catch { }
    $daysOfWeek = $null
    $intervalPrint = ("PT{0}M" -f $IntervalMinutes)
    $durationPrint = $Trigger.Repetition.Duration
  }
  # -Disable = CREATED DISABLED (§8 step 1), set on the definition BEFORE
  # registration so there is no instant at which the task exists enabled.
  # Battery policy: the live monolith task disallows start on batteries and
  # stops when going on batteries - those are the cmdlet DEFAULTS (the switches
  # are the inverted -AllowStartIfOnBatteries / -DontStopIfGoingOnBatteries).
  $Settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -Disable
  $userId = '{0}\{1}' -f $env:USERDOMAIN, $env:USERNAME
  $Principal = New-ScheduledTaskPrincipal -UserId $userId -LogonType Interactive
  $Task = New-ScheduledTask -Action $Action -Trigger $Trigger -Settings $Settings -Principal $Principal -Description $Description
  if (-not $Register) {
    [pscustomobject]@{
      task_name              = $TaskName
      job                    = $Job
      full_rescan            = [bool]$FullRescan
      schedule               = $(if ($weekly) { "weekly" } else { "repetition" })
      days_of_week           = $daysOfWeek
      enabled                = [bool]$Task.Settings.Enabled
      execute                = $Action.Execute
      arguments              = $Action.Arguments
      working_directory      = $BinDir
      start_boundary         = $start.ToString("s")
      trigger_start_boundary = $Trigger.StartBoundary
      repetition_interval    = $intervalPrint
      repetition_duration    = $durationPrint
      multiple_instances     = "IgnoreNew"
      logon_type             = "Interactive"
    } | ConvertTo-Json
    return
  }

  if (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue) {
    throw "$TaskName already exists; this script creates, it never overwrites. Change an existing task only as a separately approved step."
  }
  Register-ScheduledTask -TaskName $TaskName -InputObject $Task | Out-Null
  $state = (Get-ScheduledTask -TaskName $TaskName).State
  if ($state -ne 'Disabled') {
    Disable-ScheduledTask -TaskName $TaskName | Out-Null
    $state = (Get-ScheduledTask -TaskName $TaskName).State
  }
  [pscustomobject]@{ task_name = $TaskName; job = $Job; registered = $true; state = $state } | ConvertTo-Json
}

$descInventory = "FW v15 Job 1 (inventory): diff-only walk, submits work items to the durable queue. 240s walk deadline + one folder slice inside the 300s run budget. Shared folder_watcher lease with Job 2. Created disabled (step 1); enable at step 3 after its gate passes."
$descProcessor = "FW v15 Job 2 (processor): bounded batch pop + collapse + reaper over the durable queue. 240s batch claim deadline, 300s run budget = true hold. Shared folder_watcher lease with Job 1. Created disabled (step 1); enable at step 3 after its gate passes."
$descPurge = "FW v15 Job 3 (purge): run_maintenance_purges, chunked DELETEs + CLM_PURGE_MAX_SEC sub-budget + resumable cursor, own folder_watcher_purge lease, qnight wait-then-skip gate. Created disabled (step 1); enable at step 2."
# SE (claim:16) - the weekly reconciler. Without this task --full-rescan exists in
# the FW but nothing ever passes it, so the §5 rescan bound (§10) has no schedule.
$descFullRescan = "FW v15 Job 1 weekly reconciler (SE): the same --job inventory entry point plus --full-rescan, which drives the shared §5 steps 4-7 code as a RECONCILER rather than a diff pass. Weekly Sunday 02:00, inside Job 1 policy (300s run budget, 240s walk deadline), resumable from the inventory cursor. Shares the folder_watcher lease with Jobs 1+2. Created disabled (step 1); enable at step 3 with Jobs 1+2."

New-FWJobTask -TaskName "ClaudeMemLibrarianFWInventory" -Job "inventory" -IntervalMinutes 10 -OffsetMinutes 0 -Description $descInventory
New-FWJobTask -TaskName "ClaudeMemLibrarianFWProcessor" -Job "processor" -IntervalMinutes 10 -OffsetMinutes 5 -Description $descProcessor
New-FWJobTask -TaskName "ClaudeMemLibrarianFWPurge" -Job "purge" -IntervalMinutes 60 -OffsetMinutes 0 -Description $descPurge
New-FWJobTask -TaskName "ClaudeMemLibrarianFWFullRescan" -Job "inventory" -RunnerName "clm_folder_watcher_job_inventory_rescan.ps1" -FullRescan -WeeklySundayHour 2 -Description $descFullRescan
