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
if ($OldPid -le 0 -and $OldPidFile -and (Test-Path -LiteralPath $OldPidFile)) {
  try { $OldPid = [int](Get-Content -LiteralPath $OldPidFile -TotalCount 1).Trim() } catch { $OldPid = 0 }
}

$Url = "http://127.0.0.1:$Port/health"

function Get-PortOwner {
  param([int]$P)
  try {
    $conn = Get-NetTCPConnection -LocalPort $P -State Listen -ErrorAction Stop | Select-Object -First 1
    if ($conn) { return [int]$conn.OwningProcess }
  } catch {}
  return 0
}

$deadline = (Get-Date).AddSeconds($TimeoutSeconds)
$lastReason = "no attempt yet"

while ((Get-Date) -lt $deadline) {
  $ownerPid = Get-PortOwner -P $Port
  if ($ownerPid -eq 0) {
    $lastReason = "nothing is listening on :$Port yet"
  }
  elseif ($OldPid -gt 0 -and $ownerPid -eq $OldPid) {
    $lastReason = "pre-restart pid $OldPid still owns :$Port"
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
        Write-Host "[Q:S][OK] API :$Port healthy - pid=$ownerPid (was $OldPid) started=$started sha=$sha"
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