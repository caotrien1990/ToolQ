# Capture one port-owner identity for both the API runner and supervisor.
# Code consumers may add their own compatibility policy; capture stays shared.
function Get-PortOwnerPid([int]$Port) {
  try {
    $c = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue |
         Select-Object -First 1
    if ($c) { return [string]$c.OwningProcess }
  } catch { }
  return "none"
}

function Get-PortOwnerProcessIdentity([int]$Port) {
  $pidText = Get-PortOwnerPid $Port
  $result = [ordered]@{
    known = $false; pid = $null; process_name = ""; process_start_utc = ""
    command_line = ""; model = ""; generation = ""; reason = "NO_LISTENER"
  }
  if ($pidText -eq "none") { return [pscustomobject]$result }
  $pidValue = 0
  if (-not [int]::TryParse($pidText, [ref]$pidValue)) {
    $result.reason = "PID_INVALID"; return [pscustomobject]$result
  }
  $result.pid = $pidValue
  try {
    $proc = Get-CimInstance Win32_Process -Filter ("ProcessId = {0}" -f $pidValue) -ErrorAction Stop
    if (-not $proc) { $result.reason = "OWNER_UNREADABLE"; return [pscustomobject]$result }
    $started = $proc.CreationDate
    if ($started -isnot [datetime]) {
      $started = [System.Management.ManagementDateTimeConverter]::ToDateTime([string]$started)
    }
    $startedUtc = ([datetime]$started).ToUniversalTime().ToString("o")
    $result.known = $true
    $result.process_name = [string]$proc.Name
    $result.process_start_utc = $startedUtc
    $result.command_line = [string]$proc.CommandLine
    $result.generation = ("{0}:{1}" -f $pidValue, $startedUtc)
    $result.reason = "OWNER_IDENTIFIED"
  } catch {
    $result.reason = "OWNER_UNREADABLE"
  }
  return [pscustomobject]$result
}
