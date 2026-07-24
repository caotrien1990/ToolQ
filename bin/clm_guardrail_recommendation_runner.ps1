# Phase 5B runner - ClauC Guardrail Recommendation Loop (recommendation-only).
# Default = dry-run; writes JSONL/summary/run_meta only. NO apply, NO DB writeback.
param(
    [string]$InFile = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-guardrail-review\review-packets.jsonl",
    [string]$OutDir = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-guardrail-recommendation",
    [int]$MaxRecommendations = 100,
    [switch]$RunTests,
    [switch]$ShowTable
)

$ErrorActionPreference = "Stop"
$bin = Split-Path -Parent $MyInvocation.MyCommand.Path
$py = "python"

if ($RunTests) {
    Write-Host "[Phase5B] py_compile..."
    & $py -m py_compile "$bin\clm_guardrail_recommendation.py" "$bin\clm_guardrail_recommendation_test.py"
    Write-Host "[Phase5B] running test harness..."
    & $py "$bin\clm_guardrail_recommendation_test.py"
    exit $LASTEXITCODE
}

$args = @("$bin\clm_guardrail_recommendation.py",
          "--in-file", $InFile,
          "--out-dir", $OutDir,
          "--max-recommendations", $MaxRecommendations)
if ($ShowTable) { $args += "--print" }

Write-Host "[Phase5B] recommendation-only dry-run (no apply, no writeback)"
& $py @args
exit $LASTEXITCODE
