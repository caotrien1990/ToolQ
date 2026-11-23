# clm_folder_watcher_runner.ps1 - scheduled task runner for folder watcher
# Runs every 10 min via Windows Task Scheduler "ClaudeMemLibrarianFolderWatch"
# FW v15 §2: -Job selects ONE of the three scheduled jobs. Empty = the legacy
# monolith task (unchanged). The value is passed to the FW as --job; env-var
# dispatch is forbidden by the plan because it is invisible in the Task UI.
param(
    [ValidateSet("", "inventory", "processor", "purge")]
    [string]$Job = "",
    # SE (plan v15 fix): the weekly Sunday task runs Job 1 with --full-rescan.
    # A switch rather than a fifth -Job value, because the FW accepts exactly
    # three job names (§2) and --full-rescan is a MODE of Job 1, guarded at
    # clm_folder_watcher.py:5301-5302 to require --job inventory.
    [switch]$FullRescan
)
$ErrorActionPreference = "Stop"
$BIN = Split-Path -Parent $MyInvocation.MyCommand.Definition
$PY = "D:\\0. TRIEN\\1. DATA\\DATA\\5. VIBE APP\\1. APP\\8. ToolA\\project-orchestrator\\venv312\\Scripts\\python.exe"
$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $BIN }
$DB = Join-Path $MemHome "librarian.db"
$LOG = "$BIN\\clm_folder_watcher.log"

# Scheduled policy is explicit; operator-provided values remain authoritative.
$operatorRunMax = $env:CLM_WATCHER_RUN_MAX_SEC
$operatorContract = $env:CLM_INPUT_CONTRACT
if ([string]::IsNullOrWhiteSpace($env:CLM_WATCHER_RUN_MAX_SEC)) { $env:CLM_WATCHER_RUN_MAX_SEC = "540" }
if ([string]::IsNullOrWhiteSpace($env:CLM_WATCHER_YIELD_MAX_SEC)) { $env:CLM_WATCHER_YIELD_MAX_SEC = "1800" }
if ([string]::IsNullOrWhiteSpace($env:CLM_INPUT_CONTRACT)) { $env:CLM_INPUT_CONTRACT = "0" }
# FW v15 §2/§3: the three job tasks pass -Job; the monolith task passes nothing
# and keeps the pinned 540s / contract-off policy above. A job's run budget IS
# its lock hold (Job 2 = the 300s run budget; Job 1 = 240s walk + one slice), so
# job runs use 300s - 540s would overrun the 5-minute offset between Jobs 1/2.
# Queue jobs have NO legacy fallback, so the input contract must be ON for them
# (Job 3 purges queue rows but does not submit, so it keeps the operator value).
if ($Job) {
    if ([string]::IsNullOrWhiteSpace($operatorRunMax)) { $env:CLM_WATCHER_RUN_MAX_SEC = "300" }
    if ($Job -ne "purge" -and [string]::IsNullOrWhiteSpace($operatorContract)) { $env:CLM_INPUT_CONTRACT = "1" }
}

# Fix-H 2026-08-20: GHI LOG KHONG DUOC PHEP GIET WATCHER.
# Su co that: tu 09:38 den 11:30 (2 tieng, 11 lan schedule) watcher KHONG chay lan
# nao. Log chi co '[09:38:02] folder_watcher start' roi im. Nguyen nhan: mot tien
# trinh khac dang DOC clm_folder_watcher.log (access=Read, share=ReadWrite - do
# duoc bang [System.IO.File]::Open). Add-Content lai mo voi share hep hon nen nem
# IOException 'being used by another process'; dong Add-Content dau tien nam NGOAI
# try/catch va $ErrorActionPreference='Stop' nen ca runner chet TRUOC KHI goi
# clm_folder_watcher.py. Ket qua: khong ingest, khong hard_purge, khong mot dong
# loi nao de lan ra. Nay: Write-Log mo FileStream voi FileShare::ReadWrite (chung
# song voi reader), retry 5 lan, va MOI that bai deu bi nuot - log la phu, watcher
# moi la chinh.
function Write-Log([string]$Text) {
    if ($null -eq $Text) { return }
    for ($i = 0; $i -lt 5; $i++) {
        try {
            $fs = New-Object System.IO.FileStream($LOG, [System.IO.FileMode]::Append,
                                                  [System.IO.FileAccess]::Write,
                                                  [System.IO.FileShare]::ReadWrite)
            try {
                $sw = New-Object System.IO.StreamWriter($fs, [System.Text.Encoding]::UTF8)
                try { $sw.WriteLine($Text) } finally { $sw.Flush(); $sw.Dispose() }
            } finally { $fs.Dispose() }
            return
        } catch {
            Start-Sleep -Milliseconds (200 * ($i + 1))
        }
    }
}

$ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
Write-Log "[$ts] folder_watcher start"
# Watcher chay trong try RIENG: loi ghi log o tren khong con lan xuong day nua.
$code = 0
try {
    # PowerShell 5.1 wraps native stderr in ErrorRecord. Collect it without
    # terminating the pipeline, then classify it AFTER observing the child exit.
    $savedPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = "Continue"
        $fwArgs = @("$BIN\clm_folder_watcher.py", "--db", "$DB")
        if ($Job) { $fwArgs += @("--job", $Job) }
        if ($FullRescan) { $fwArgs += "--full-rescan" }
        $output = & $PY @fwArgs 2>&1
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $savedPreference
    }
    Write-Log ($output | Out-String)
    $stderrRecords = @($output | Where-Object { $_ -is [System.Management.Automation.ErrorRecord] })
    if ($code -ne 0) {
        Write-Log "[$ts] folder_watcher ERROR: child exit=$code stderr_records=$($stderrRecords.Count)"
    } elseif ($stderrRecords.Count -gt 0) {
        throw "unexpected stderr: $($stderrRecords.Count) record(s); child exit=0"
    } elseif (($output | Out-String) -match '"(yielded|skipped_overlap)"\s*:\s*true') {
        Write-Log "[$ts] folder_watcher DEFERRED (see structured reason above)"
    } elseif (($output | Out-String) -match '"status"\s*:\s*"partial"|"(inventory_complete|processing_complete)"\s*:\s*false') {
        Write-Log "[$ts] folder_watcher PARTIAL (see inventory/processing details)"
    } else {
        Write-Log "[$ts] folder_watcher done OK"
    }
} catch {
    $code = 1
    Write-Log "[$ts] folder_watcher ERROR: $_"
}

# B12: surface the cycle's exit code so clm_run_hidden.vbs /wait reports it as the
# task's LastTaskResult. A nonzero exit does NOT stop future 10-minute triggers.
exit $code
