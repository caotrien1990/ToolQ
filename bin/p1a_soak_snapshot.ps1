# P1A soak snapshot (2026-08-07): record circuit/gateway state each run for the 36-48h P1A soak.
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
} catch { $rec.status_err = '8092_unreachable' }
try { $rec.gw_ok = [bool](Invoke-RestMethod -Uri 'http://127.0.0.1:8090/health' -TimeoutSec 4).ok } catch { $rec.gw_ok = $false }
($rec | ConvertTo-Json -Compress) | Add-Content -Path $log -Encoding utf8