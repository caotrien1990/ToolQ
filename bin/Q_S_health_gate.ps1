<#
FixQ-2607 P1-4 - restart health gate for [Q].

Q_S.bat used to accept the first /health response that came back ok. The OLD API
process keeps answering on :8082 for several seconds after `schtasks /run`, so a
restart could be declared healthy while the previous pid was still serving - the
reported health race. A 2-second Start-Sleep was the only thing standing in the way.

A restart now counts as healthy only when ALL of these hold:
  1. some process owns :8082,
  2. its pid differs from the pre-restart owner (unless there was none),
  3. /health answers ok,
  4. runtime_source_sha256 == source_sha256, i.e. the live process is running the code
     that is on disk right now and not a stale image.
#>
[CmdletBinding()]
param(
  [int]$OldPid = 0,
  [string]$OldPidFile = "",
  [int]$Port = 8082,
  [int]$TimeoutSeconds = 90
)

# Reading the pre-restart pid from a file instead of a cmd variable: capturing it with
# `for /f "usebackq" (\`powershell ...\`)` silently produced 0, because the FOR parser
# mangles the pipe inside the backticked command. A file has no such quoting hazard.
# The file holds "none", a pid, or "query_failed" (Q_S.bat via clm_port_identity.ps1).
# Anything else - including a missing file and the legacy "0", which the old writer
# also produced when its query failed - means the pre-restart owner is UNKNOWN.
$OldPidUnknown = $false
$OldPidWrittenUtc = $null
if ($OldPid -le 0 -and $OldPidFile) {
    $text = ""
    try {
        $OldPidWrittenUtc = (Get-Item -LiteralPath $OldPidFile -ErrorAction Stop).LastWriteTimeUtc
        $text = [string](Get-Content -LiteralPath $OldPidFile -TotalCount 1 -ErrorAction Stop)
    } catch { $text = "" }
    $text = $text.Trim()
    $parsed = 0
    if ($text -eq "none") { $OldPid = 0 }
    elseif ([int]::TryParse($text, [ref]$parsed) -and $parsed -gt 0) { $OldPid = $parsed }
    else { $OldPidUnknown = $true }
}

$Url = "http://127.0.0.1:$Port/health"

. (Join-Path $PSScriptRoot 'clm_port_identity.ps1')

function Test-OwnerStartedAfter([int]$P, [int]$ExpectedPid, $SinceUtc) {
    if ($null -eq $SinceUtc) { return $false }
    $identity = Get-PortOwnerProcessIdentity $P
    if (-not $identity.known -or [int]$identity.pid -ne $ExpectedPid -or -not $identity.process_start_utc) { return $false }
    $started = [datetime]::Parse($identity.process_start_utc, [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::RoundtripKind)
    return ($started.ToUniversalTime() -gt $SinceUtc)
}

$readinessClock = [Diagnostics.Stopwatch]::StartNew()
$lastReason = "no attempt yet"

while ($readinessClock.Elapsed.TotalSeconds -lt $TimeoutSeconds) {
  $ownerText = Get-PortOwnerPid $Port
  $ownerPid = 0
  if ($ownerText -eq "query_failed") {
    $lastReason = "PORT_QUERY_FAILED: owner of :$Port unknown"
  }
  elseif ($ownerText -eq "none" -or -not [int]::TryParse($ownerText, [ref]$ownerPid) -or $ownerPid -le 0) {
    $lastReason = "nothing is listening on :$Port yet"
  }
  elseif ($OldPid -gt 0 -and $ownerPid -eq $OldPid) {
    $lastReason = "pre-restart pid $OldPid still owns :$Port"
  }
  elseif ($OldPidUnknown -and -not (Test-OwnerStartedAfter $Port $ownerPid $OldPidWrittenUtc)) {
    $lastReason = "pre-restart owner unknown and pid $ownerPid not proven newer than the restart"
  }
  else {
    try {
      $h = Invoke-RestMethod -Uri $Url -TimeoutSec 2
      if (-not $h.ok) {
        $lastReason = "health returned ok=false"
      }
      elseif ($h.source_sha256 -and $h.runtime_source_sha256 -and ($h.source_sha256 -ne $h.runtime_source_sha256)) {
        $lastReason = "runtime image is stale (runtime sha != source sha)"
      }
      else {
        $started = ""
        try { $started = (Get-Process -Id $ownerPid -ErrorAction Stop).StartTime.ToString("HH:mm:ss") } catch {}
        $sha = "$($h.runtime_source_sha256)"
        if ($sha.Length -ge 12) { $sha = $sha.Substring(0, 12) }
        $was = if ($OldPidUnknown) { "unknown" } else { "$OldPid" }
        Write-Host "[Q:S][OK] API :$Port healthy - pid=$ownerPid (was $was) started=$started sha=$sha"
        exit 0
      }
    } catch {
      $lastReason = "health unreachable: $($_.Exception.Message)"
    }
  }
  Start-Sleep -Seconds 1
}

Write-Host "[Q:S][ERROR] API :$Port restart gate timed out after $TimeoutSeconds s - $lastReason"
exit 1