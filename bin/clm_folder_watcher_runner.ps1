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
    # FW-M2: a DELIBERATE defer (overlap exit 75 / purge qnight / writer-busy
    # exit 0) is DEFERRED, not ERROR. FW-M1: status="deferred" is recognised
    # alongside yielded|skipped_overlap.
    # W2-R2 N1: identify the summary by SHAPE + FIELD TYPES, collect EVERY JSON
    # object (compact single lines AND multi-line indent=2 blocks), and let the
    # LAST valid one win. ConvertFrom-Json success alone is not validity: a
    # diagnostic {"event":...} or a wrong-typed {"status":["deferred"]} must not
    # classify. A child that crashes after printing a deferred summary (nonzero
    # exit other than the overlap 75, or any stderr) is ERROR, never DEFERRED.
    $stdoutLines = @($output | Where-Object { $_ -isnot [System.Management.Automation.ErrorRecord] } | ForEach-Object { [string]$_ })
    # Parse every brace-balanced block that starts at a line whose first non-space
    # char is '{'. A compact summary is one line; a pretty summary spans lines.
    # Prose lines never start a block, so diagnostic text cannot masquerade.
    # W2-R3 N1: the brace scan must be STRING-AWARE. The old scan counted EVERY
    # {/} including those INSIDE a JSON string value, so a valid purge summary
    # (indent=2) whose error string carries an unbalanced brace -- a real
    # producer shape: err_type_and_tail keeps the message TAIL, which can end
    # mid dict-repr/JSON fragment -- closed the block early (or never closed
    # it), ConvertFrom-Json failed, and the summary fell through to done OK.
    # Braces are now counted only OUTSIDE strings, honouring JSON escapes (\
    # and "). A prose line that merely starts with '{' is a failed candidate:
    # the scan resumes at the NEXT line instead of swallowing the rest of the
    # output, so a valid summary after it is still found.
    $objects = @()
    $i = 0
    while ($i -lt $stdoutLines.Count) {
        if ($stdoutLines[$i].TrimStart().StartsWith("{")) {
            $depth = 0; $inString = $false; $escaped = $false
            $j = $i; $block = @(); $closed = $false
            while ($j -lt $stdoutLines.Count) {
                $ln = $stdoutLines[$j]
                $block += $ln
                foreach ($ch in $ln.ToCharArray()) {
                    if ($inString) {
                        if ($escaped) { $escaped = $false }
                        elseif ($ch -eq '\') { $escaped = $true }
                        elseif ($ch -eq '"') { $inString = $false }
                    } else {
                        if ($ch -eq '"') { $inString = $true }
                        elseif ($ch -eq '{') { $depth++ }
                        elseif ($ch -eq '}') {
                            $depth--
                            if ($depth -le 0) { $closed = $true; break }
                        }
                    }
                }
                $j++
                if ($closed) { break }
                # a newline inside a JSON string is invalid; treat the string
                # as ended at the line boundary so a prose '{' line cannot
                # swallow the following summary lines as "string" content
                $inString = $false; $escaped = $false
            }
            $text = ($block -join "`n")
            $parsed = $false
            try {
                $obj = $text | ConvertFrom-Json
                if ($obj -is [System.Management.Automation.PSCustomObject]) { $objects += $obj; $parsed = $true }
            } catch { }
            if ($parsed -and $closed) {
                $i = $j
            } else {
                # failed candidate (prose starting '{', or a truncated block):
                # do NOT skip the consumed span -- resume at the next line so a
                # valid summary behind it is still collected
                $i = $i + 1
            }
        } else { $i++ }
    }
    # A valid watcher summary carries ok + (job|runner), OR a standalone
    # yielded/skipped_overlap defer marker (the reliability bare-JSON pin), OR a
    # details[] inventory/processing report. Field TYPES are checked: status must
    # be a string, yielded/skipped_overlap real booleans, the completion flags
    # real booleans -- an array/string coercion is not a summary.
    function Test-FWSummary($o) {
        if ($null -eq $o) { return $false }
        $hasOk = $o.PSObject.Properties.Name -contains "ok"
        $hasJob = ($o.PSObject.Properties.Name -contains "job") -or ($o.PSObject.Properties.Name -contains "runner")
        if ($hasOk -and $hasJob) { return $true }
        if (($o.PSObject.Properties.Name -contains "yielded") -and $o.yielded -is [bool]) { return $true }
        if (($o.PSObject.Properties.Name -contains "skipped_overlap") -and $o.skipped_overlap -is [bool]) { return $true }
        if ($o.PSObject.Properties.Name -contains "details") { return $true }
        return $false
    }
    $summary = $null
    foreach ($o in $objects) { if (Test-FWSummary $o) { $summary = $o } }
    $isDeferred = $false
    $isPartial = $false
    if ($null -ne $summary) {
        $statusIsString = ($summary.PSObject.Properties.Name -contains "status") -and ($summary.status -is [string])
        $yieldedTrue = ($summary.PSObject.Properties.Name -contains "yielded") -and ($summary.yielded -is [bool]) -and ($summary.yielded -eq $true)
        $overlapTrue = ($summary.PSObject.Properties.Name -contains "skipped_overlap") -and ($summary.skipped_overlap -is [bool]) -and ($summary.skipped_overlap -eq $true)
        if (($statusIsString -and $summary.status -eq "deferred") -or $yieldedTrue -or $overlapTrue) { $isDeferred = $true }
        if ($statusIsString -and $summary.status -eq "partial") { $isPartial = $true }
        foreach ($d in @($summary.details)) {
            if ($null -eq $d) { continue }
            if ((($d.PSObject.Properties.Name -contains "inventory_complete") -and ($d.inventory_complete -is [bool]) -and ($d.inventory_complete -eq $false)) -or
                (($d.PSObject.Properties.Name -contains "processing_complete") -and ($d.processing_complete -is [bool]) -and ($d.processing_complete -eq $false))) {
                $isPartial = $true
            }
        }
    }
    # A deliberate defer exits 0 (qnight/writer-busy) or 75 (overlap). Any OTHER
    # nonzero exit, or any stderr record, means the child failed -- ERROR wins
    # over a deferred-looking summary (a crash after printing the summary is a
    # failure). M2 overlap exit 75 with no stderr stays DEFERRED.
    $deferExitOk = ($code -eq 0) -or ($code -eq 75 -and $stderrRecords.Count -eq 0)
    if ($isDeferred -and $deferExitOk -and $stderrRecords.Count -eq 0) {
        Write-Log "[$ts] folder_watcher DEFERRED (see structured reason above)"
    } elseif ($code -ne 0) {
        Write-Log "[$ts] folder_watcher ERROR: child exit=$code stderr_records=$($stderrRecords.Count)"
    } elseif ($stderrRecords.Count -gt 0) {
        throw "unexpected stderr: $($stderrRecords.Count) record(s); child exit=0"
    } elseif ($isPartial) {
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
