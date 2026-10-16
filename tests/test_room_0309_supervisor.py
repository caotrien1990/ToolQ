"""Exercise supervisor functions/dispatch with isolated files and mocked services."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "bin/clm_service_supervisor.ps1"


def clean_env():
    return {k: v for k, v in os.environ.items()
            if k.upper() not in {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"}}


def run_ps(tmp_path, body):
    snapshot = tmp_path / "supervisor_source.ps1"
    snapshot.write_text(SOURCE.read_text(encoding="utf-8-sig"), encoding="utf-8-sig")
    source = str(snapshot).replace("'", "''")
    work = str(tmp_path).replace("'", "''")
    script = f"""
$ErrorActionPreference='Stop'
$tokens=$null;$errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('{source}',[ref]$tokens,[ref]$errors)
if($errors.Count){{throw ($errors|Out-String)}}
foreach($def in $ast.FindAll({{param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst]}},$true)){{Invoke-Expression $def.Extent.Text}}
$MemHome='{work}'
$InstallRoot='{work}'
$RestartStateDir='{work}'
$ExpectedQwenModel='Qwen3.6-35B-A3B-MXFP4_MOE.gguf'
$RestartBackoffSec=2400;$LoadingGraceSec=3600
$script:logs=@();$script:launches=@()
function Write-Sup([string]$m){{$script:logs+=$m}}
function Start-Process {{param($FilePath,$ArgumentList,$WindowStyle,[switch]$PassThru)
 $script:launches+=,@($FilePath,$ArgumentList,$WindowStyle);[pscustomobject]@{{Id=4321}}
}}
$good=[pscustomobject]@{{known=$true;pid=123;generation='123:new';process_start_utc='2026-09-06T00:00:00Z';process_name='llama-server.exe';model=$ExpectedQwenModel;reason='OWNER_IDENTIFIED'}}
function Get-PortOwnerPid([int]$Port){{return '123'}}
function Get-PortOwnerIdentity([int]$Port){{return $good}}
$PortOwners=@{{8088=@{{owner='supervisor';launcher='launch file.bat'}};8090=@{{owner='supervisor-observe';launcher=$null}}}}
$loop=$ast.FindAll({{param($n) $n -is [System.Management.Automation.Language.ForEachStatementAst] -and $n.Variable.VariablePath.UserPath -eq 'gwPort'}},$true)[0]
{body}
"""
    path = tmp_path / "contract.ps1"
    path.write_text(script, encoding="utf-8-sig")
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(path)],
        capture_output=True, text=True, encoding="utf-8", timeout=120, env=clean_env(),
    )
    assert result.returncode == 0, result.stderr + result.stdout
    return json.loads(result.stdout.strip().splitlines()[-1])


def test_state_write_failure_is_reported_even_with_continue(tmp_path):
    data = run_ps(tmp_path, r"""
$RestartStateDir=Join-Path $MemHome 'parent-is-file'
[IO.File]::WriteAllText($RestartStateDir,'sentinel')
$ErrorActionPreference='Continue'
$s=New-SupervisorState 8088
$ok=Save-SupervisorState 8088 $s
[pscustomobject]@{ok=$ok;sentinel=[IO.File]::ReadAllText($RestartStateDir)}|ConvertTo-Json -Compress
""")
    assert data == {"ok": False, "sentinel": "sentinel"}


def test_state_replace_preserves_previous_json_when_destination_locked(tmp_path):
    data = run_ps(tmp_path, r"""
$s=New-SupervisorState 8088;$s.generation='old'
[void](Save-SupervisorState 8088 $s)
$p=Get-SupervisorStatePath 8088
$f=[IO.File]::Open($p,[IO.FileMode]::Open,[IO.FileAccess]::Read,[IO.FileShare]::Read)
try {$s.generation='new';$ErrorActionPreference='Continue';$ok=Save-SupervisorState 8088 $s} finally {$f.Dispose()}
$old=Get-SupervisorState 8088
[pscustomobject]@{ok=$ok;generation=$old.generation;temps=@(Get-ChildItem $MemHome -Filter '*.tmp').Count}|ConvertTo-Json -Compress
""")
    assert data == {"ok": False, "generation": "old", "temps": 0}


def test_partial_legacy_state_receives_defaults(tmp_path):
    data = run_ps(tmp_path, r"""
[IO.File]::WriteAllText((Get-SupervisorStatePath 8088),'{"schema":1,"port":8088,"generation":"old"}')
$s=Get-SupervisorState 8088
[pscustomobject]@{has_pending=($s.PSObject.Properties.Name -contains 'pending');has_attempted=($s.PSObject.Properties.Name -contains 'recovery_attempted');has_block=($s.PSObject.Properties.Name -contains 'recovery_blocked')}|ConvertTo-Json -Compress
""")
    assert all(data.values())


@pytest.mark.parametrize("payload", ['{"upstream_ok":"false","degraded":"false"}', '{"upstream_ok":0}', '{"upstream_stale":"false"}'])
def test_health_never_coerces_nonboolean_json(tmp_path, payload):
    data = run_ps(tmp_path, """
function Invoke-SupervisorHttp { [pscustomobject]@{status=200;content='""" + payload + """';error=$null} }
$g=Get-GwHealth 8088
$g|ConvertTo-Json -Compress
""")
    assert data["local_up"] is True
    assert data["upstream_ok"] is None
    assert data["degraded"] is False
    assert data["error"] == "payload_schema_invalid"


def test_corrupt_state_prevents_recovery(tmp_path):
    data = run_ps(tmp_path, r"""
[IO.File]::WriteAllText((Get-SupervisorStatePath 8088),'{bad')
[IO.File]::WriteAllText((Join-Path $MemHome 'launch file.bat'),'@exit /b 0')
function Get-GwHealth { [pscustomobject]@{local_up=$false;loading=$false;reason='HTTP_500'} }
Invoke-Expression $loop.Extent.Text
[pscustomobject]@{launches=$script:launches.Count;logs=$script:logs}|ConvertTo-Json -Compress
""")
    assert data["launches"] == 0
    assert any("fail closed" in item for item in data["logs"])


def test_ready_new_generation_clears_old_attempt_and_keeps_cooldown(tmp_path):
    data = run_ps(tmp_path, r"""
$s=New-SupervisorState 8088;$s.generation='old';$s.recovery_attempted=$true;$s.pending=$true
$s.cooldown_until_utc=(Get-Date).ToUniversalTime().AddMinutes(30).ToString('o')
[void](Save-SupervisorState 8088 $s)
function Get-GwHealth { [pscustomobject]@{local_up=$true;loading=$false;upstream_ok=$true;degraded=$false;upstream_stale=$false;model=''} }
Invoke-Expression $loop.Extent.Text
$loaded=Get-SupervisorState 8088
[pscustomobject]@{attempted=$loaded.recovery_attempted;pending=$loaded.pending;generation=$loaded.generation;cooldown=$loaded.cooldown_until_utc;launches=$script:launches.Count}|ConvertTo-Json -Compress
""")
    assert data["attempted"] is False
    assert data["pending"] is False
    assert data["generation"] == "123:new"
    assert data["cooldown"]
    assert data["launches"] == 0


def test_down_new_generation_respects_port_cooldown(tmp_path):
    data = run_ps(tmp_path, r"""
$s=New-SupervisorState 8088;$s.generation='old';$s.cooldown_until_utc=(Get-Date).ToUniversalTime().AddMinutes(30).ToString('o')
[void](Save-SupervisorState 8088 $s)
[IO.File]::WriteAllText((Join-Path $MemHome 'launch file.bat'),'@exit /b 0')
function Get-GwHealth { [pscustomobject]@{local_up=$false;loading=$false;reason='HTTP_500'} }
Invoke-Expression $loop.Extent.Text
[pscustomobject]@{launches=$script:launches.Count}|ConvertTo-Json -Compress
""")
    assert data["launches"] == 0


@pytest.mark.parametrize("failure", ["missing", "spawn"])
def test_failed_dispatch_does_not_exhaust_same_generation(tmp_path, failure):
    body = r"""
function Get-GwHealth { [pscustomobject]@{local_up=$false;loading=$false;reason='HTTP_500'} }
"""
    if failure == "spawn":
        body += r"""
[IO.File]::WriteAllText((Join-Path $MemHome 'launch file.bat'),'@exit /b 0')
function Start-Process {throw 'injected spawn failure'}
"""
    data = run_ps(tmp_path, body + r"""
Invoke-Expression $loop.Extent.Text
$s=Get-SupervisorState 8088
[pscustomobject]@{attempted=$s.recovery_attempted;pending=$s.pending}|ConvertTo-Json -Compress
""")
    assert data == {"attempted": False, "pending": False}


def test_launcher_command_handles_spaces_and_generation_arguments(tmp_path):
    data = run_ps(tmp_path, r"""
[IO.File]::WriteAllText((Join-Path $MemHome 'launch file.bat'),'@exit /b 0')
function Get-GwHealth { [pscustomobject]@{local_up=$false;loading=$false;reason='HTTP_500'} }
Invoke-Expression $loop.Extent.Text
[pscustomobject]@{launch=$script:launches[0]}|ConvertTo-Json -Compress -Depth 6
""")
    filename, args, style = data["launch"]
    assert filename == "cmd.exe"
    assert style == "Hidden"
    assert args[:3] == ["/d", "/s", "/c"]
    assert args[3].startswith('""') and args[3].endswith('""')
    # Execute the captured quoting with a harmless TEMP batch, not a service launcher.
    bat = tmp_path / "launch file.bat"
    bat.write_text('@echo off\n@echo %~1,%~2,%~3,%~4,%~5,%~6\n', encoding="ascii")
    result = subprocess.run("cmd.exe " + " ".join(args), capture_output=True, text=True, timeout=120, env=clean_env())
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "--recover-pid,123,--recover-generation,123:new,--expected-model,Qwen3.6-35B-A3B-MXFP4_MOE.gguf"

@pytest.mark.parametrize("reason", ["upstream_ok", "degraded", "upstream_stale"])
def test_local_alive_degraded_logs_once_without_launch(tmp_path, reason):
    body = r"""
$script:health=[pscustomobject]@{local_up=$true;loading=$false;upstream_ok=$true;degraded=$false;upstream_stale=$false;model='';error='provider unavailable';upstream_error_class='timeout'}
function Get-GwHealth { return $script:health }
"""
    body += "$script:health." + reason + ("=$false\n" if reason == "upstream_ok" else "=$true\n")
    data = run_ps(tmp_path, body + r"""
Invoke-Expression $loop.Extent.Text
Invoke-Expression $loop.Extent.Text
$s=Get-SupervisorState 8088
[pscustomobject]@{launches=$script:launches.Count;logs=$script:logs;state=$s.state}|ConvertTo-Json -Compress
""")
    assert data["launches"] == 0
    assert data["state"] == "degraded"
    assert len([line for line in data["logs"] if "DEGRADED :8088" in line]) == 1



def test_port_query_failure_refuses_dispatch_without_aborting_tick(tmp_path):
    data = run_ps(tmp_path, r"""
[IO.File]::WriteAllText((Join-Path $MemHome 'launch file.bat'),'@exit /b 0')
function Get-GwHealth { [pscustomobject]@{local_up=$false;loading=$false;reason='HTTP_500'} }
function Get-PortOwnerIdentity {
 [pscustomobject]@{known=$false;pid=$null;generation='';process_start_utc='';process_name='';model='';reason='PORT_QUERY_FAILED'}
}
Invoke-Expression $loop.Extent.Text
$s=Get-SupervisorState 8088
[pscustomobject]@{launches=$script:launches.Count;logs=$script:logs;state=$s.state}|ConvertTo-Json -Compress
""")
    assert data["launches"] == 0 and data["state"] == "unknown"
    assert any("owner REFUSED" in line and "reason=PORT_QUERY_FAILED" in line for line in data["logs"])
    assert any(":8090" in line for line in data["logs"])


def test_down_recovery_uses_identity_instead_of_independent_pid_query(tmp_path):
    data = run_ps(tmp_path, r"""
[IO.File]::WriteAllText((Join-Path $MemHome 'launch file.bat'),'@exit /b 0')
function Get-GwHealth { [pscustomobject]@{local_up=$false;loading=$false;reason='HTTP_500'} }
function Get-PortOwnerPid { return 'query_failed' }
Invoke-Expression $loop.Extent.Text
$s=Get-SupervisorState 8088
[pscustomobject]@{launches=$script:launches.Count;pid_before=$s.pid_before;generation_before=$s.generation_before}|ConvertTo-Json -Compress
""")
    assert data == {"launches": 1, "pid_before": 123, "generation_before": "123:new"}


def test_recovery_evidence_and_command_share_one_owner_snapshot(tmp_path):
    data = run_ps(tmp_path, r"""
[IO.File]::WriteAllText((Join-Path $MemHome 'launch file.bat'),'@exit /b 0')
function Get-GwHealth { [pscustomobject]@{local_up=$false;loading=$false;reason='HTTP_500'} }
$good.pid=124;$good.generation='124:new'
function Get-PortOwnerPid { return '123' }
Invoke-Expression $loop.Extent.Text
$s=Get-SupervisorState 8088
[pscustomobject]@{launches=$script:launches.Count;pid_before=$s.pid_before;generation_before=$s.generation_before;command=$script:launches[0][1][3]}|ConvertTo-Json -Compress
""")
    assert data["launches"] == 1
    assert data["pid_before"] == 124 and data["generation_before"] == "124:new"
    assert "--recover-pid 124" in data["command"] and '"124:new"' in data["command"]


@pytest.mark.parametrize("health,reply,expected_state,encode_ok,probes,launches", [
    ("ready", {"sparse": [{"12": 0.5}]}, "ready", True, 1, 0),
    ("ready", {"sparse": []}, "degraded", False, 1, 0),
    ("ready", {"sparse": [{}]}, "degraded", False, 1, 0),
    ("ready", {"sparse": [{"12": "bad"}]}, "degraded", False, 1, 0),
    ("ready", "timeout", "degraded", False, 1, 0),
    ("loading", None, "loading", None, 0, 0),
    ("down", None, "down", None, 0, 1),
])
def test_sparse_functional_probe_separates_encode_from_liveness(
        tmp_path, health, reply, expected_state, encode_ok, probes, launches):
    """A healthy HTTP loop must not hide a failed encoder or launch a duplicate.
    Loading/down services must never receive an inference probe."""
    status = 200 if health == "ready" else 503
    health_body = '{"status":"ok"}' if health == "ready" else (
        "Loading model" if health == "loading" else "backend unavailable")
    payload = json.dumps(reply).replace("'", "''")
    throws = "$true" if reply == "timeout" else "$false"
    data = run_ps(tmp_path, f"""
function Invoke-SupervisorHttp {{
 [pscustomobject]@{{status={status};content='{health_body}';error=$null}}
}}
$script:encodeCalls=0
function Invoke-WebRequest {{
 param($Uri,$Method,$Body,$ContentType,$TimeoutSec,[switch]$UseBasicParsing)
 $script:encodeCalls++
 $request=$Body | ConvertFrom-Json
 if($Uri -ne 'http://127.0.0.1:8094/encode_sparse' -or $Method -ne 'Post' -or
    $request.texts.Count -ne 1 -or -not $request.texts[0] -or $TimeoutSec -ne 4) {{
   throw 'invalid functional probe contract'
 }}
 if({throws}){{throw 'encoder request timed out'}}
 [pscustomobject]@{{StatusCode=200;Content='{payload}'}}
}}
$s=Ensure-SparseService
[pscustomobject]@{{state=$s.state;encode_ok=$s.encode_ok;probes=$script:encodeCalls;
 launches=$script:launches.Count;logs=$script:logs}}|ConvertTo-Json -Depth 6 -Compress
""")
    assert data["state"] == expected_state
    assert data["encode_ok"] is encode_ok
    assert data["probes"] == probes and data["launches"] == launches
    if expected_state == "degraded":
        assert any("DEGRADED :8094" in line and "SPARSE_ENCODE_FAILED" in line
                   for line in data["logs"])
