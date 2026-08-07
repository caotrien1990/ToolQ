param([string]$DecisionOnlyJson = "")
$ErrorActionPreference = "Stop"
function Get-QAgentHealthDecision($Health) {
  $state=[string]$Health.circuit.state; $reason=[string]$Health.circuit.reason
  $open=$state -eq "open"; $authOpen=$open -and $reason -eq "auth"
  [ordered]@{healthy=([bool]$Health.ok -and -not $open);degraded=$open;restart=(-not $authOpen -and (-not [bool]$Health.ok -or $open));alert=$authOpen;reason=$reason}
}
if($DecisionOnlyJson){Get-QAgentHealthDecision ($DecisionOnlyJson|ConvertFrom-Json)|ConvertTo-Json -Compress;exit 0}
$MemHome=if($env:CLAUDE_MEM_HOME){$env:CLAUDE_MEM_HOME}else{Split-Path -Parent (Split-Path -Parent $PSScriptRoot)}
$Launcher=Join-Path $MemHome "qsleep\bin\start_qagent.bat"; $LogDir=Join-Path $MemHome "logs"; New-Item -ItemType Directory -Force $LogDir|Out-Null
$Log=Join-Path $LogDir "qagent_watchdog.log"; $Alert=Join-Path $LogDir "qagent_watchdog_alert.json"
function Write-Log([string]$m){"[{0}] {1}" -f (Get-Date -Format "s"),$m|Out-File $Log -Append -Encoding utf8}
$ProbeUrl=if($env:QWATCH_PROBE_URL){$env:QWATCH_PROBE_URL}else{"http://127.0.0.1:8090/health"}
function Get-PortOwnerPid([int]$Port){
  try{$c=Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue|Select-Object -First 1; if($c){return [string]$c.OwningProcess}}catch{}
  try{
    $patLocal="^\s*TCP\s+\S+:{0}\s+\S+\s+LISTENING\s+(\d+)\s*$" -f $Port
    $line=netstat -ano|Where-Object{$_ -match $patLocal}|Select-Object -First 1
    if($line -and ($line -match $patLocal)){ return $Matches[1] }
  }catch{}
  return "none"
}
try{$h=Invoke-RestMethod $ProbeUrl -TimeoutSec 8;$d=Get-QAgentHealthDecision $h}catch{Write-Log "q_agent unreachable";$d=[ordered]@{healthy=$false;restart=$true;alert=$false}}
if($d.healthy){exit 0}
if($d.alert){
  # The auth circuit does NOT self-close after the provider recovers (e.g. LTNAI
  # maintenance ends): gen stays 503 until a manual reset. Once per 15-min cycle,
  # optimistically reset + probe. If gen now answers the provider is back and we
  # auto-recover; if it still fails the circuit simply re-opens on the failed call,
  # so a genuinely-bad credential is never masked (still alerts + fails closed).
  try{ Invoke-RestMethod -Uri "http://127.0.0.1:8092/api/v2/circuit/reset" -Method Post -ContentType "application/json" -Body "{}" -TimeoutSec 8 | Out-Null }catch{}
  $probeOk=$false
  try{
    $body = @{model="deepseek-v4-flash";reasoning_effort="none";max_tokens=16;messages=@(@{role="user";content="ping"})} | ConvertTo-Json -Compress
    $resp = Invoke-RestMethod -Uri "http://127.0.0.1:8090/v1/chat/completions" -Method Post -ContentType "application/json" -Body $body -TimeoutSec 20
    if($resp){ $probeOk=$true }
  }catch{}
  if($probeOk){ Write-Log "auth circuit was open; provider probe OK -> auto reset + recovered"; exit 0 }
  [ordered]@{timestamp=(Get-Date).ToUniversalTime().ToString("o");event="q_agent_auth_circuit_open";severity="critical";degraded=$true;generation_unavailable=$true;operator_action="repair credential, then POST /api/v2/circuit/reset"}|ConvertTo-Json|Set-Content $Alert -Encoding utf8
  Write-Log "auth circuit open; probe still failing -> stays fail-closed (restart suppressed)"
  exit 2
}
if(-not $d.restart -or -not(Test-Path $Launcher)){exit 1}
$portOwner=Get-PortOwnerPid 8090
Write-Log ("transient/unreachable q_agent requires normal recovery; restart_attempted=true pid_before={0}" -f $portOwner)
$launcherExit="n/a"; $launcherErr=""
try{ & $Launcher; $launcherExit=[string]$LASTEXITCODE }catch{ $launcherErr=$_.Exception.Message }
$probeAfter="fail"
for($i=0;$i -lt 3;$i++){
  Start-Sleep -Seconds 5
  try{
    $resp=Invoke-RestMethod $ProbeUrl -TimeoutSec 8
    $decision=Get-QAgentHealthDecision $resp
    if($decision.healthy){ $probeAfter="ok"; break }
  }catch{}
}
$portOwnerAfter=Get-PortOwnerPid 8090
if($launcherErr -ne "" -or ($launcherExit -ne "n/a" -and $launcherExit -ne "0")){ $restartResult="failed" }
elseif($probeAfter -eq "ok"){ $restartResult="succeeded" }
else{ $restartResult="indeterminate" }
if($launcherErr -ne ""){ Write-Log ("q_agent restart attempt: launcher_error={0}" -f $launcherErr) }
Write-Log ("q_agent restart attempt: restart_attempted=true pid_before={0} launcher_exit={1} pid_after={2} probe_after={3} restart_result={4}" -f $portOwner,$launcherExit,$portOwnerAfter,$probeAfter,$restartResult)
exit 1