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
try{$h=Invoke-RestMethod "http://127.0.0.1:8090/health" -TimeoutSec 8;$d=Get-QAgentHealthDecision $h}catch{Write-Log "q_agent unreachable";$d=[ordered]@{healthy=$false;restart=$true;alert=$false}}
if($d.healthy){exit 0}
if($d.alert){[ordered]@{timestamp=(Get-Date).ToUniversalTime().ToString("o");event="q_agent_auth_circuit_open";severity="critical";degraded=$true;generation_unavailable=$true;operator_action="repair credential, then POST /api/v2/circuit/reset"}|ConvertTo-Json|Set-Content $Alert -Encoding utf8;Write-Log "CRITICAL auth circuit open; restart suppressed";exit 2}
if(-not $d.restart -or -not(Test-Path $Launcher)){exit 1}
Write-Log "transient/unreachable q_agent requires normal recovery"
& $Launcher
exit 1