# ToolQ Phase A runner - read-only schema inventory.
# Writes metadata/report artifacts only. NO DB write, NO snapshot, NO cleanup.
param(
    [string]$Db = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\librarian.db",
    [string]$ChromaDir = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\chroma",
    [string]$GemmaAuditDir = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-audit",
    [string]$OutDir = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\toolq-shadow",
    [switch]$RunTests
)

$ErrorActionPreference = "Stop"
$bin = Split-Path -Parent $MyInvocation.MyCommand.Path
$py = "python"

if ($RunTests) {
    Write-Host "[ToolQ-A] py_compile..."
    & $py -m py_compile "$bin\clm_toolq_schema_inventory.py" "$bin\clm_toolq_schema_inventory_test.py"
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    Write-Host "[ToolQ-A] running test harness..."
    & $py "$bin\clm_toolq_schema_inventory_test.py"
    exit $LASTEXITCODE
}

$args = @(
    "$bin\clm_toolq_schema_inventory.py",
    "--db", $Db,
    "--chroma-dir", $ChromaDir,
    "--gemma-audit-dir", $GemmaAuditDir,
    "--out-dir", $OutDir
)

Write-Host "[ToolQ-A] read_only_schema_inventory (no DB write, no snapshot, no cleanup)"
& $py @args
exit $LASTEXITCODE
