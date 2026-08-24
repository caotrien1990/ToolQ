from __future__ import annotations

import json
import pathlib
import subprocess

ROOT = pathlib.Path(__file__).resolve().parents[1]
SUPERVISOR = ROOT / "bin" / "clm_service_supervisor.ps1"
RESIDENT_RUNNER = ROOT / "qsleep" / "bin" / "QnightResidentRunner.ps1"

def _run_contract(tmp_path: pathlib.Path) -> dict:
    ps_path = tmp_path / "supervisor_contract.ps1"
    state_dir = tmp_path / "state"
    source_path = str(SUPERVISOR).replace("'", "''")
    state_path = str(state_dir).replace("'", "''")
    script = f"""
$ErrorActionPreference='Stop'
$tokens=$null;$errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('{source_path}',[ref]$tokens,[ref]$errors)
if($errors.Count -gt 0){{throw ($errors|ForEach-Object{{$_.Message}}|Out-String)}}
$wanted=@('Get-GwHealth','Test-QwenOwnerCompatible','New-SupervisorState','Get-SupervisorStatePath','Get-SupervisorState','Save-SupervisorState','Write-TransitionOnly','Reset-LoadingGeneration','Get-LoadingRecoveryDecision','Test-SameGeneration')
$defs=$ast.FindAll({{param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $wanted -contains $n.Name}},$true)
foreach($def in $defs){{Invoke-Expression $def.Extent.Text}}
$ExpectedQwenModel='Qwen3.6-35B-A3B-MXFP4_MOE.gguf'
$LoadingGraceSec=3600
$RestartBackoffSec=2400
$RestartStateDir='{state_path}'
$script:logs=@()
function script:Write-Sup([string]$m){{$script:logs+=$m}}

function script:Invoke-SupervisorHttp([int]$Port,[string]$Path){{[pscustomobject]@{{status=503;content='{{"error":{{"message":"Loading model"}}}}';error='WebException'}}}}
$loading=Get-GwHealth 8088
function script:Invoke-SupervisorHttp([int]$Port,[string]$Path){{[pscustomobject]@{{status=503;content='{{"error":"overloaded"}}';error='WebException'}}}}
$overloaded=Get-GwHealth 8088
function script:Invoke-SupervisorHttp([int]$Port,[string]$Path){{[pscustomobject]@{{status=200;content='{{"ok":true,"upstream_ok":false,"degraded":true}}';error=$null}}}}
$ready=Get-GwHealth 8088

$now=[datetime]::Parse('2026-08-24T05:00:00Z').ToUniversalTime()
$good=[pscustomobject]@{{known=$true;pid=123;process_name='llama-server.exe';process_start_utc='2026-08-24T04:00:00Z';command_line='llama-server.exe -m expected';model=$ExpectedQwenModel;generation='123:boot-a';reason='OWNER_IDENTIFIED'}}
$foreign=[pscustomobject]@{{known=$true;pid=999;process_name='python.exe';process_start_utc='2026-08-24T04:00:00Z';command_line='python';model='';generation='999:boot-x';reason='FOREIGN_PROCESS'}}
$state=Reset-LoadingGeneration 8088 $good $now
$wait=Get-LoadingRecoveryDecision $state $good $now.AddSeconds(10)
$state.first_seen_utc=$now.AddSeconds(-3601).ToString('o')
$recover=Get-LoadingRecoveryDecision $state $good $now
$state.recovery_attempted=$true
$exhausted=Get-LoadingRecoveryDecision $state $good $now
$state.recovery_attempted=$false;$state.cooldown_until_utc=$now.AddSeconds(60).ToString('o')
$cooldown=Get-LoadingRecoveryDecision $state $good $now
$newGen=[pscustomobject]@{{known=$true;pid=124;process_name='llama-server.exe';process_start_utc='2026-08-24T04:30:00Z';command_line='llama-server.exe -m expected';model=$ExpectedQwenModel;generation='124:boot-b';reason='OWNER_IDENTIFIED'}}
$newGeneration=Get-LoadingRecoveryDecision $state $newGen $now

$transitionState=New-SupervisorState 8088
Write-TransitionOnly 8088 $transitionState 'loading|a' 'one'
Write-TransitionOnly 8088 $transitionState 'loading|a' 'duplicate'
Write-TransitionOnly 8088 $transitionState 'ready|a' 'two'
$transitionCount=$script:logs.Count

$persist=Reset-LoadingGeneration 8088 $good $now
$persist.recovery_attempted=$true
$saveOk=Save-SupervisorState 8088 $persist
$loaded=Get-SupervisorState 8088

[pscustomobject]@{{
  parse_errors=$errors.Count
  loading_state=$loading.state;loading_flag=$loading.loading;loading_status=$loading.status;loading_reason=$loading.reason
  overload_state=$overloaded.state;overload_flag=$overloaded.loading;overload_reason=$overloaded.reason;overload_body=$overloaded.body_preview
  ready_state=$ready.state;ready_up=$ready.local_up;ready_upstream=$ready.upstream_ok
  good_owner=(Test-QwenOwnerCompatible $good);foreign_owner=(Test-QwenOwnerCompatible $foreign)
  wait=$wait;recover=$recover;exhausted=$exhausted;cooldown=$cooldown;new_generation=$newGeneration
  same_generation=(Test-SameGeneration $good $good);changed_generation=(Test-SameGeneration $good $newGen)
  transition_count=$transitionCount;save_ok=$saveOk;loaded_generation=$loaded.generation;loaded_attempted=$loaded.recovery_attempted
}}|ConvertTo-Json -Compress
"""
    ps_path.write_text(script, encoding="utf-8-sig")
    proc = subprocess.run(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(ps_path)],
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


def test_supervisor_loading_state_machine_contract(tmp_path):
    result = _run_contract(tmp_path)
    assert result["parse_errors"] == 0
    assert (result["loading_state"], result["loading_flag"], result["loading_status"], result["loading_reason"]) == ("loading", True, 503, "LOADING_MODEL")
    assert result["overload_state"] == "down"
    assert result["overload_flag"] is False
    assert result["overload_reason"] == "HTTP_503"
    assert "overloaded" in result["overload_body"]
    assert result["ready_state"] == "ready"
    assert result["ready_up"] is True
    assert result["ready_upstream"] is False
    assert result["good_owner"] is True
    assert result["foreign_owner"] is False


def test_supervisor_generation_recovery_and_transition_contract(tmp_path):
    result = _run_contract(tmp_path)
    assert result["wait"] == "wait"
    assert result["recover"] == "recover"
    assert result["exhausted"] == "exhausted"
    assert result["cooldown"] == "cooldown"
    assert result["new_generation"] == "new_generation"
    assert result["same_generation"] is True
    assert result["changed_generation"] is False
    assert result["transition_count"] == 2
    assert result["save_ok"] is True
    assert result["loaded_generation"] == "123:boot-a"
    assert result["loaded_attempted"] is True


def test_supervisor_source_has_no_port_only_loading_or_pending_stamp():
    source = SUPERVISOR.read_text(encoding="utf-8")
    assert "supervisor_loading_" not in source
    assert "supervisor_restart_{0}.pending" not in source
    assert ("Remove" + "-Item") not in source
    assert "supervisor_state_{0}.json" in source
    assert "process_start_utc" in source
    assert "generation_before" in source
    assert "recovery_attempted" in source
    assert "last_logged_key" in source
    assert "--recover-pid" in source
    assert "--recover-generation" in source
    assert "Test-SameGeneration $expectedIdentity $immediate" in source
    # API-only recovery must never invoke the legacy task that stops healthy Qwen/q_agent.
    assert "ClaudeMemLibrarianApiHighIL" not in source
    assert "clm_librarian_api_runner.ps1" in source
    assert '-WindowStyle Hidden' in source


def test_resident_runner_does_not_block_on_supervisor():
    source = RESIDENT_RUNNER.read_text(encoding="utf-8")
    # A synchronous supervisor can pin the scheduled task forever during cold recovery.
    assert '& powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $MemHome "bin\\clm_service_supervisor.ps1")' not in source
    assert 'Start-Process -FilePath "powershell.exe"' in source
    assert "$supervisorArgs" in source
    assert "-WindowStyle Hidden" in source
