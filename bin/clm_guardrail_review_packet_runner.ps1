<#
.SYNOPSIS
  Phase 5A runner - generate review-only guardrail review packets.
.DESCRIPTION
  Default = dry-run (writes files only, no DB mutation).
  Pass -Write to also upsert the guardrail_review_packets shadow table.
#>
param(
    [string]$Db = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\librarian.db",
    [string]$OutDir = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-guardrail-review",
    [int]$MaxPackets = 100,
    [switch]$Write,
    [switch]$Print
)

$ErrorActionPreference = "Stop"
$script = Join-Path $PSScriptRoot "clm_guardrail_review_packet.py"
if (-not (Test-Path $script)) { throw "Script not found: $script" }

$py = (Get-Command python).Source
$pyArgs = @($script, "--db", $Db, "--out-dir", $OutDir, "--max-packets", $MaxPackets)
if ($Write) { $pyArgs += "--write" }
if ($Print) { $pyArgs += "--print" }

Write-Host "[Phase5A] $py $($pyArgs -join ' ')"
& $py @pyArgs
exit $LASTEXITCODE
