param(
    [string]$Db = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\librarian.db",
    [string]$DigestId = "",
    [int]$DigestLimit = 5,
    [int]$MaxCandidates = 10,
    [int]$TtlDays = 7,
    [switch]$Write,
    [switch]$MarkStale,
    [string]$JsonOut = "$(if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot })\staging\gemma-guardrail-candidates\guardrail-candidates-dryrun.json",
    [switch]$Print
)

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new()
$env:PYTHONIOENCODING = "utf-8"

$ScriptPath = Join-Path $PSScriptRoot "clm_guardrail_candidate_loop.py"
$argsList = @(
    $ScriptPath,
    "--db", $Db,
    "--digest-limit", "$DigestLimit",
    "--max-candidates", "$MaxCandidates",
    "--ttl-days", "$TtlDays",
    "--json-out", $JsonOut
)

if ($DigestId) {
    $argsList += @("--digest-id", $DigestId)
}
if ($Write) {
    $argsList += "--write"
}
if ($MarkStale) {
    $argsList += "--mark-stale"
}
if ($Print) {
    $argsList += "--print"
}

python @argsList
