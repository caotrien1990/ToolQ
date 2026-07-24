# Phase 5C runner - Gemma guardrail weekly/trigger report.
# Default = manual_report_only; writes report files only. NO apply, NO DB writeback.
param(
    [string]$Packets = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-guardrail-review\review-packets.jsonl",
    [string]$Recommendations = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-guardrail-recommendation\recommendations.jsonl",
    [string]$E2eMeta = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-guardrail-pipeline\integrated-run_meta.json",
    [string]$OutDir = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-guardrail-report",
    [double]$StaleHours = 48,
    [int]$Top = 20,
    [switch]$AllowStale,
    [switch]$RunTests
)

$ErrorActionPreference = "Stop"
$bin = Split-Path -Parent $MyInvocation.MyCommand.Path
$py = "python"

if ($RunTests) {
    Write-Host "[Phase5C] py_compile..."
    & $py -m py_compile "$bin\clm_guardrail_report.py" "$bin\clm_guardrail_report_test.py"
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    Write-Host "[Phase5C] running test harness..."
    & $py "$bin\clm_guardrail_report_test.py"
    exit $LASTEXITCODE
}

$args = @(
    "$bin\clm_guardrail_report.py",
    "--packets", $Packets,
    "--recommendations", $Recommendations,
    "--e2e-meta", $E2eMeta,
    "--out-dir", $OutDir,
    "--stale-hours", "$StaleHours",
    "--top", "$Top"
)
if ($AllowStale) { $args += "--allow-stale" }

Write-Host "[Phase5C] manual_report_only (no apply, no approval, no writeback)"
& $py @args
exit $LASTEXITCODE
