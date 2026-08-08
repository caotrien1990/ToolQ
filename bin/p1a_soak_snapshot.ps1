# P1A soak snapshot (2026-08-07): record circuit/gateway state each run for the 36-48h P1A soak.
# 2026-08-08 (health-fix): also snapshot the q_agent upstream probe verdict so we
# can distinguish "gateway process alive" from "upstream LTNAI reachable" over the soak.
$ErrorActionPreference = 'SilentlyContinue'
$root = Split-Path -Parent $PSScriptRoot
$log = Join-Path $root 'logs\p1a_soak.jsonl'
$rec = [ordered]@{ ts = (Get-Date).ToString('o') }
try {
  $c = (Invoke-WebRequest -Uri 'http://127.0.0.1:8092/api/v2/status' -TimeoutSec 5 -UseBasicParsing).Content
  $s = $c | ConvertFrom-Json
  $rec.ready = "$($s.readiness)"
  $rec.degraded = [bool]$s.degraded
  if ($c -match '"consecutive_auth"\s*:\s*(\d+)') { $rec.consecutive_auth = [int]$Matches[1] } else { $rec.consecutive_auth = $null }
  if ($c -match '"state"\s*:\s*"([^"]*)"') { $rec.circuit_state = $Matches[1] } else { $rec.circuit_state = $null }
  # upstream probe (provider.status upstream_*; null means unknown-at-startup)
  $up = $s.provider
  if ($up -and ($up.PSObject.Properties.Name -contains 'upstream_ok')) {
    if ($null -eq $up.upstream_ok) { $rec.upstream_ok = $null } else { $rec.upstream_ok = [bool]$up.upstream_ok }
    $rec.upstream_last_check_ts = $up.upstream_last_check_ts
    $rec.upstream_last_success_ts = $up.upstream_last_success_ts
    $rec.upstream_stale = [bool]$up.upstream_stale
    $rec.upstream_error_class = $up.upstream_error_class
    $rec.upstream_last_error = if ($up.upstream_last_error) { "$($up.upstream_last_error)".Substring(0, [Math]::Min(120, "$($up.upstream_last_error)".Length)) } else { $null }
  }
} catch { $rec.status_err = '8092_unreachable' }
try {
  $gw = Invoke-RestMethod -Uri 'http://127.0.0.1:8090/health' -TimeoutSec 4
  $rec.gw_ok = [bool]$gw.ok
  if ($gw.PSObject.Properties.Name -contains 'upstream_ok') {
    if ($null -eq $gw.upstream_ok) { $rec.gw_upstream_ok = $null } else { $rec.gw_upstream_ok = [bool]$gw.upstream_ok }
    $rec.gw_upstream_stale = [bool]$gw.upstream_stale
    $rec.gw_upstream_error_class = $gw.upstream_error_class
  }
} catch { $rec.gw_ok = $false }
($rec | ConvertTo-Json -Compress) | Add-Content -Path $log -Encoding utf8
