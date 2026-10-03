<#
.SYNOPSIS
  Phase 6A manual E2E runner (dry-run only) for the guardrail review pipeline.
.DESCRIPTION
  Thin wrapper that invokes clm_guardrail_pipeline_e2e.py with the active
  python. NEVER passes any --write flag. Default mode is dry_run, no DB
  mutation. Paths with spaces are handled (everything is quoted).
.PARAMETER WorkDir
  Integrated staging output dir.
.PARAMETER Db
  librarian.db path for Phase5A.
.PARAMETER MaxPackets
  Phase5A max packets (default 100).
.PARAMETER MaxRecommendations
  Phase5B max recommendations (default 100).
.PARAMETER CandidateId
  Optional: restrict Phase5A to a single candidate_id.
#>
[CmdletBinding()]
param(
    [string]$WorkDir = (Join-Path $(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }) "staging\gemma-guardrail-pipeline"),
    [string]$Db = (Join-Path $(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }) "librarian.db"),
    [int]$MaxPackets = 100,
    [int]$MaxRecommendations = 100,
    [string]$CandidateId = ""
)

$ErrorActionPreference = "Stop"

# STT-1: CLAUDE_MEM_HOME-aware; D-root fallback derived from this script's location
# (bin\<this>.ps1 -> ToolQ root) instead of legacy $HOME\.claude-mem (C root).
$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$script = Join-Path $InstallRoot "bin\clm_guardrail_pipeline_e2e.py"
if (-not (Test-Path -LiteralPath $script)) {
    Write-Error "Orchestrator script not found: $script"
    exit 1
}

# Resolve python: prefer 'py -3', fall back to 'python'.
$pyExe = $null
if (Get-Command py -ErrorAction SilentlyContinue) { $pyExe = "py" }
elseif (Get-Command python -ErrorAction SilentlyContinue) { $pyExe = "python" }
else { Write-Error "No python interpreter found (py / python)."; exit 1 }

$argv = @()
if ($pyExe -eq "py") { $argv += "-3" }
$argv += $script
$argv += @("--db", $Db, "--work-dir", $WorkDir,
           "--max-packets", $MaxPackets,
           "--max-recommendations", $MaxRecommendations)
if ($CandidateId -ne "") { $argv += @("--candidate-id", $CandidateId) }

Write-Host "[Phase6A] $pyExe $($argv -join ' ')"
& $pyExe @argv
$code = $LASTEXITCODE
if ($code -ne 0) {
    Write-Error "[Phase6A] E2E FAILED (exit $code)"
    exit $code
}
Write-Host "[Phase6A] E2E PASS (dry_run, mutations=0). Output: $WorkDir"
exit 0
