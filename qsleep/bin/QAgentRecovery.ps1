param([switch]$Recover)
$ErrorActionPreference = 'Stop'
$QHome = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$healthUri = 'http://127.0.0.1:8090/health'
function Get-Health {
  try {
    $r = Invoke-WebRequest -Uri $healthUri -TimeoutSec 3 -UseBasicParsing
    return [pscustomobject]@{ ok = ($r.StatusCode -ge 200 -and $r.StatusCode -lt 300); status = [int]$r.StatusCode }
  } catch {
    $response = $_.Exception.Response
    $status = if ($response) { [int]$response.StatusCode } else { 0 }
    return [pscustomobject]@{ ok = $false; status = $status }
  }
}
function Get-QAgentPids {
  $rows = @(Get-CimInstance Win32_Process -Filter "Name = 'python.exe' OR Name = 'pythonw.exe'" -ErrorAction SilentlyContinue)
  foreach ($row in $rows) {
    if ([string]$row.CommandLine -match '(?i)-m\s+q_agent\b') { [int]$row.ProcessId }
  }
}
$health = Get-Health
$port = @(Get-NetTCPConnection -LocalPort 8092 -State Listen -ErrorAction SilentlyContinue)
if ($health.ok) { Write-Output '[q-agent] healthy :8090'; exit 0 }
if (-not $Recover -and $port.Count -gt 0) { Write-Output '[q-agent] :8092 listening but :8090 unhealthy; recovery required'; exit 2 }
$qpids = @(Get-QAgentPids | Sort-Object -Unique)
foreach ($qpid in $qpids) { Stop-Process -Id $qpid -Force -ErrorAction SilentlyContinue }
if ($qpids.Count -gt 0) { Start-Sleep -Seconds 1 }
$pyw = Join-Path $env:APPDATA 'uv\python\cpython-3.11-windows-x86_64-none\pythonw.exe'
if (-not (Test-Path -LiteralPath $pyw)) { $pyw = 'pythonw.exe' }
$env:PYTHONUTF8 = '1'; $env:PYTHONIOENCODING = 'utf-8'
$logDir = Join-Path $QHome 'logs'
try { New-Item -ItemType Directory -Force $logDir | Out-Null } catch { }
$launchLog = Join-Path $logDir 'qagent_recovery.log'
$qHomeState = Join-Path $QHome 'q_agent'
$q = [char]34
try { Add-Content -LiteralPath $launchLog -Value ("[{0}] launching q_agent --port 8092" -f (Get-Date -Format "s")) -Encoding utf8 } catch { }
Start-Process -FilePath $pyw -ArgumentList @('-m','q_agent','--home',($q + $qHomeState + $q),'--port','8092') -WorkingDirectory $QHome -WindowStyle Hidden -RedirectStandardOutput $launchLog -RedirectStandardError ($launchLog + '.err') | Out-Null
for ($i = 0; $i -lt 60; $i++) {
  Start-Sleep -Seconds 1
  if ((Get-Health).ok) { Write-Output '[q-agent] recovered :8090'; exit 0 }
}
Write-Output '[q-agent] recovery timeout: :8090 health unavailable'
exit 1
