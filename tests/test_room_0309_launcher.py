"""Run the launcher's real script with every process/HTTP effect stubbed in TEMP."""
import json
import os
import re
import socket
from pathlib import Path
import subprocess

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "bin/clm_librarian_api_runner.ps1"
QUERY_FAILURE_MODES = {"query-initial", "query-recheck", "query-after-kill", "query-never-clears"}


def run_launcher(tmp_path, mode, *, wall_rate=1):
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin/clm_librarian_api.py").write_text("# inert fixture", encoding="utf-8")
    runner = tmp_path / "bin/clm_librarian_api_runner.ps1"
    # Virtualize only the clock constructor; keep every production branch intact.
    source_text = SOURCE.read_text(encoding="utf-8-sig").replace(
        "[Diagnostics.Stopwatch]::StartNew()", "(New-FixtureStopwatch)")
    runner.write_text(source_text, encoding="utf-8-sig")
    identity = SOURCE.with_name("clm_port_identity.ps1")
    if identity.exists():
        (tmp_path / "bin/clm_port_identity.ps1").write_text(identity.read_text(encoding="utf-8-sig"), encoding="utf-8-sig")
    source = str(runner).replace("'", "''")
    root = str(tmp_path).replace("'", "''")
    script = r"""
$ErrorActionPreference='Stop'
$env:CLAUDE_MEM_HOME='ROOT'
$script:started=$false;$script:killed=$false
$script:probes=0;$script:identityReads=0;$script:seconds=0.0
function New-FixtureStopwatch {
 $clock = [pscustomobject]@{ Origin = $script:seconds }
 $clock | Add-Member -MemberType ScriptProperty -Name Elapsed -Value { [TimeSpan]::FromSeconds($script:seconds - $this.Origin) }
 return $clock
}
function Get-Command { [pscustomobject]@{Source='fake-python.exe'} }
# WHY: runner probes process liveness before forced termination; never query a real PID.
function Get-Process {
 param($Id,$ErrorAction)
 if ($Id -eq 123 -and -not $script:killed) {[pscustomobject]@{Id=123;HasExited=$false}}
}
$script:releaseReads=0;$script:eventIndex=0;$script:portReads=0
$script:lastPortPid=$null;$script:lastPortRead=0
function Get-FixturePortPid {
 if ('MODE' -in @('ready','unready','exited')) {return $null}
 if ($script:killed) {
  if ('MODE' -in @('slow-exit','unreadable-exit')) {
   if ($script:releaseReads -le 3) {return 123}; return $null
  }
  if ('MODE' -in @('never-exits','kill-denied','reused-after-kill','query-never-clears')) {return 123}
  if ('MODE' -eq 'query-after-kill' -and $script:releaseReads -le 2) {return 123}
  if ('MODE' -eq 'replaced-after-kill') {return 124}
  if ('MODE' -eq 'invalid-after-kill') {return 'invalid-pid'}
  return $null
 }
 if ('MODE' -eq 'vanished-in-window' -and $script:identityReads -gt 0) {return $null}
 if ('MODE' -eq 'pid-changed' -and $script:identityReads -gt 0) {return 124}
 if ('MODE' -eq 'invalid-recheck' -and $script:identityReads -gt 0) {return 'invalid-pid'}
 return 123
}
function Get-NetTCPConnection {
 $script:portReads++
 if ($script:portReads -gt 200) {
  [IO.File]::WriteAllText((Join-Path $env:CLAUDE_MEM_HOME 'port_read_budget_exhausted.txt'),'port_read_budget_exhausted')
  [Environment]::Exit(97)
 }
 if ($script:killed) {$script:releaseReads++}
 $owner=Get-FixturePortPid
 $queryFailed=('MODE' -eq 'query-initial' -and $script:portReads -eq 1) -or
              ('MODE' -eq 'query-recheck' -and $script:portReads -eq 2) -or
              ('MODE' -eq 'query-after-kill' -and $script:killed -and $script:releaseReads -le 2) -or
              ('MODE' -eq 'query-never-clears' -and $script:killed)
 $script:eventIndex++;$script:lastPortRead=$script:eventIndex;$script:lastPortPid=$owner
 $entry=[ordered]@{pid=$owner;at=$script:seconds;after_kill=$script:killed;sequence=$script:eventIndex;query_failed=$queryFailed}
 [IO.File]::AppendAllText((Join-Path $env:CLAUDE_MEM_HOME 'port_reads.jsonl'),(($entry|ConvertTo-Json -Compress)+[char]10))
 if ($queryFailed) {throw 'fixture port query failure'}
 if ($null -ne $owner) {[pscustomobject]@{LocalPort=8082;OwningProcess=$owner}}
 [pscustomobject]@{LocalPort=135;OwningProcess=999}
}
function Get-CimInstance {
 param($ClassName,$Filter,$ErrorAction)
 $script:identityReads++
 if ('MODE' -eq 'unreadable' -or ('MODE' -eq 'unreadable-exit' -and $script:killed)) {throw 'access denied'}
 $name='python.exe';$started=[datetime]::Parse('2026-09-06T00:00:00Z')
 $api=Join-Path $env:CLAUDE_MEM_HOME 'bin\clm_librarian_api.py'
 $command='python.exe "'+$api+'"'
 if ('MODE' -eq 'foreign') {$command='python.exe "'+(Join-Path $env:CLAUDE_MEM_HOME 'other.py')+'"'}
 if ('MODE' -eq 'foreign-name') {$name='node.exe'}
 if ('MODE' -eq 'foreign-suffix') {$command='python.exe "'+$api+'.bak"'}
 if ('MODE' -eq 'empty-command' -or ('MODE' -eq 'command-lost' -and $script:identityReads -gt 1)) {$command=''}
 if ('MODE' -eq 'generation-changed' -and $script:identityReads -gt 1) {$started=$started.AddSeconds(1)}
 if ('MODE' -eq 'reused-after-kill' -and $script:killed) {$started=$started.AddSeconds(1)}
 if ('MODE' -eq 'uppercase') {$name='PYTHON3.11.EXE';$command=$command.ToUpperInvariant()}
 [pscustomobject]@{Name=$name;CreationDate=$started;CommandLine=$command}
}
function Invoke-RestMethod {
 param($Uri,$TimeoutSec,$ErrorAction,$Method)
 $script:probes++
 $entry=[ordered]@{number=$script:probes;at=$script:seconds;timeout=$TimeoutSec;started=$script:started;method=$Method}
 [IO.File]::AppendAllText((Join-Path $env:CLAUDE_MEM_HOME 'probes.jsonl'),(($entry|ConvertTo-Json -Compress)+[char]10))
 $script:seconds += [double]$TimeoutSec
 if ('MODE' -eq 'existing' -or ($script:started -and 'MODE' -ne 'unready') -or
     ('MODE' -in @('slow','uppercase') -and $script:probes -ge 4) -or
     ('MODE' -eq 'wrong-generation' -and $script:probes -gt 1)) {
  $generation=123
  if ($script:started) {$generation=456}
  elseif ('MODE' -eq 'wrong-generation') {$generation=999}
  return [pscustomobject]@{ok=$true;service='clm-librarian-api';generation=$generation;source_path=(Join-Path $env:CLAUDE_MEM_HOME 'bin/clm_lib/routes_read.py')}
 }
 if ('MODE' -eq 'foreign') {return [pscustomobject]@{ok=$true;service='foreign';generation=123;source_path='foreign'}}
 throw 'fixture health timeout'
}
function Stop-Process {
 param($Id,[switch]$Force,$ErrorAction)
 $crash=Join-Path $env:CLAUDE_MEM_HOME 'logs/librarian-api-crash.log'
 $before=if (Test-Path -LiteralPath $crash) {[IO.File]::ReadAllText($crash)} else {''}
 $entry=[ordered]@{pid=$Id;at=$script:seconds;crash_before_kill=$before;error_action=[string]$ErrorAction}
 [IO.File]::AppendAllText((Join-Path $env:CLAUDE_MEM_HOME 'kills.jsonl'),(($entry|ConvertTo-Json -Compress)+[char]10))
 $script:killed=$true
 if ($ErrorAction -eq 'Stop') {
  if ('MODE' -eq 'kill-denied') {throw 'fixture kill denied'}
  if ('MODE' -eq 'kill-raced-exit') {throw 'fixture process already exited'}
 }
}
function Start-Process {
 param($FilePath,$ArgumentList,$WorkingDirectory,$WindowStyle,$RedirectStandardOutput,$RedirectStandardError,[switch]$PassThru)
 $script:eventIndex++
 $entry=[ordered]@{at=$script:seconds;sequence=$script:eventIndex;port_pid=(Get-FixturePortPid);observed_pid=$script:lastPortPid;observed_sequence=$script:lastPortRead}
 [IO.File]::AppendAllText((Join-Path $env:CLAUDE_MEM_HOME 'spawn_state.jsonl'),(($entry|ConvertTo-Json -Compress)+[char]10))
 $script:started=$true
 [IO.File]::AppendAllText((Join-Path $env:CLAUDE_MEM_HOME 'spawns.txt'),("$FilePath $ArgumentList"+[char]10))
 return [pscustomobject]@{Id=456;HasExited=('MODE' -eq 'exited');ExitCode=17}
}
function Start-Sleep {
 param($Seconds=0,$Milliseconds=0)
 $script:seconds += $Seconds + $Milliseconds/1000.0
 # Bound deadline mutants with virtual time, never wall-clock waiting.
 if ($script:seconds -gt 360) {throw 'fixture virtual-time budget exhausted'}
}
function Get-Date {
 param($Format)
 $d=[datetime]::Parse('2026-09-06T00:00:00Z').AddSeconds($script:seconds * WALL_RATE)
 if($Format){return $d.ToString($Format)}; return $d
}
. 'SOURCE'
exit $LASTEXITCODE
""".replace("ROOT", root).replace("SOURCE", source).replace("MODE", mode).replace("WALL_RATE", str(wall_rate))
    path = tmp_path / "test.ps1"
    path.write_text(script, encoding="utf-8-sig")
    env = {k: v for k, v in os.environ.items()
           if k.upper() not in {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"}}
    env["CLM_RERANK_DISABLED"] = "0"
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(path)],
        capture_output=True, text=True, encoding="utf-8", timeout=120, env=env,
    )
    spawns = tmp_path / "spawns.txt"
    log = tmp_path / "logs/librarian-api-service.log"
    log_text = log.read_text(encoding="utf-8-sig") if log.exists() else ""
    crash = tmp_path / "logs/librarian-api-crash.log"
    crash_text = crash.read_text(encoding="utf-8-sig") if crash.exists() else ""
    assert not (tmp_path / "port_read_budget_exhausted.txt").exists(), "port_read_budget_exhausted"
    if mode not in QUERY_FAILURE_MODES:
        assert "query failed" not in log_text + crash_text
        assert "PORT_QUERY_FAILED" not in log_text + crash_text
    reads = [r for r in effects(tmp_path, "port_reads.jsonl") if r["after_kill"]]
    assert all(0 <= second["at"] - first["at"] <= 2 for first, second in zip(reads, reads[1:]))
    return result, spawns.read_text() if spawns.exists() else "", log_text

def effects(tmp_path, name):
    path = tmp_path / name
    return [json.loads(line) for line in path.read_text(encoding="utf-8-sig").splitlines()] if path.exists() else []


def test_existing_verified_api_is_idempotent(tmp_path):
    result, spawns, log = run_launcher(tmp_path, "existing")
    assert result.returncode == 0, result.stderr
    assert not spawns
    assert "already" in log.lower()


def test_foreign_listener_blocks_launch(tmp_path):
    result, spawns, _ = run_launcher(tmp_path, "foreign")
    assert result.returncode != 0
    assert not spawns


def test_alive_child_without_health_is_not_reported_ready(tmp_path):
    result, spawns, _ = run_launcher(tmp_path, "unready")
    assert spawns
    assert result.returncode != 0


def test_matching_child_health_confirms_startup(tmp_path):
    result, spawns, log = run_launcher(tmp_path, "ready")
    assert result.returncode == 0, result.stderr
    assert len(spawns.splitlines()) == 1
    assert "health-verified" in log


def test_child_exit_is_propagated(tmp_path):
    result, _, _ = run_launcher(tmp_path, "exited")
    assert result.returncode == 17


def test_launcher_never_truncates_fixed_redirect_logs(tmp_path):
    logs = tmp_path / "logs"
    logs.mkdir()
    old = [logs / ("librarian-api-service." + kind + ".tmp.log") for kind in ("stdout", "stderr")]
    for path in old:
        path.write_text("previous diagnostic", encoding="utf-8")
    run_launcher(tmp_path, "ready")
    assert all(path.read_text(encoding="utf-8") == "previous diagnostic" for path in old)
def test_launcher_uses_fixed_90_second_readiness_fence():
    source = SOURCE.read_text(encoding="utf-8-sig")
    assert "$StartupTimeoutSeconds = 90" in source
    assert "$startupClock.Elapsed.TotalSeconds -lt $StartupTimeoutSeconds" in source
    assert "AddSeconds(25)" not in source
    assert "readiness timeout=${StartupTimeoutSeconds}s" in source


def test_unready_child_is_killed_only_after_readiness_fence(tmp_path):
    result, spawns, log = run_launcher(tmp_path, "unready")
    assert spawns and result.returncode == 5
    assert "readiness timeout=90s" in (tmp_path / "logs/librarian-api-crash.log").read_text(encoding="utf-8-sig")


@pytest.mark.parametrize("mode", ["foreign", "foreign-name", "foreign-suffix", "unreadable", "empty-command"])
def test_untrusted_listener_is_refused_without_kill_or_spawn(tmp_path, mode):
    result, spawns, _ = run_launcher(tmp_path, mode)
    assert result.returncode == 4, result.stderr + result.stdout
    assert effects(tmp_path, "kills.jsonl") == []
    assert not spawns
    crash = (tmp_path / "logs/librarian-api-crash.log").read_text(encoding="utf-8-sig")
    assert "pid=123" in crash and "reason=" in crash
    assert "owner refused" in crash
    assert len(effects(tmp_path, "probes.jsonl")) == 1


@pytest.mark.parametrize("mode", ["slow", "uppercase"])
def test_slow_owned_api_recovers_without_replacement(tmp_path, mode):
    result, spawns, log = run_launcher(tmp_path, mode)
    assert result.returncode == 0, result.stderr + result.stdout
    assert effects(tmp_path, "kills.jsonl") == [] and not spawns
    probes = effects(tmp_path, "probes.jsonl")
    assert len(probes) == 4
    assert all(p["timeout"] >= 10 for p in probes[1:])
    assert "healthy after 3 probes" in log


def test_persistent_owned_api_records_evidence_before_single_replacement(tmp_path):
    result, spawns, _ = run_launcher(tmp_path, "stuck")
    assert result.returncode == 0, result.stderr + result.stdout
    kills = effects(tmp_path, "kills.jsonl")
    assert [k["pid"] for k in kills] == [123]
    assert len(spawns.splitlines()) == 1
    probes = [p for p in effects(tmp_path, "probes.jsonl")
              if not p["started"] and p["method"] != "Post"][1:]
    assert len(probes) > 1 and all(p["timeout"] >= 10 for p in probes)
    assert kills[0]["at"] - probes[0]["at"] >= 90
    evidence = kills[0]["crash_before_kill"]
    assert "api persistent health failure" in evidence
    assert "pid=123" in evidence and "name=python.exe" in evidence
    assert str(tmp_path / "bin/clm_librarian_api.py") in evidence
    assert "start_utc=2026-09-06T" in evidence
    assert f"probes={len(probes)}" in evidence and "fixture health timeout" in evidence


@pytest.mark.parametrize("mode", ["generation-changed", "pid-changed", "command-lost"])
def test_owner_revalidated_after_failed_window_is_never_replaced_if_changed(tmp_path, mode):
    result, spawns, _ = run_launcher(tmp_path, mode)
    assert result.returncode == 4, result.stderr + result.stdout
    assert effects(tmp_path, "kills.jsonl") == [] and not spawns
    assert "owner changed" in (tmp_path / "logs/librarian-api-crash.log").read_text(encoding="utf-8-sig")


def test_window_health_must_match_the_listener_pid(tmp_path):
    result, spawns, _ = run_launcher(tmp_path, "wrong-generation")
    assert result.returncode == 0, result.stderr + result.stdout
    assert [k["pid"] for k in effects(tmp_path, "kills.jsonl")] == [123]
    assert len(spawns.splitlines()) == 1


def test_unready_child_kill_is_stubbed_and_targets_only_the_child(tmp_path):
    result, spawns, _ = run_launcher(tmp_path, "unready")
    assert result.returncode == 5 and len(spawns.splitlines()) == 1
    assert [k["pid"] for k in effects(tmp_path, "kills.jsonl")] == [456]


def test_launcher_uses_fixed_90_second_listener_recovery_window():
    source = SOURCE.read_text(encoding="utf-8-sig")
    assert "$RecoveryTimeoutSeconds = 90" in source
    assert "$recoveryClock.Elapsed.TotalSeconds -lt $RecoveryTimeoutSeconds" in source


def test_shared_identity_keeps_supervisor_model_and_generation_contract(tmp_path):
    root = SOURCE.parents[1]
    shared = str(root / "bin/clm_port_identity.ps1").replace("'", "''")
    supervisor = str(root / "bin/clm_service_supervisor.ps1").replace("'", "''")
    script = r"""
$ErrorActionPreference='Stop'
. 'SHARED'
$tokens=$null;$errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SUPERVISOR',[ref]$tokens,[ref]$errors)
if($errors.Count){throw ($errors|Out-String)}
$wrapper=$ast.FindAll({param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -eq 'Get-PortOwnerIdentity'},$true)[0]
Invoke-Expression $wrapper.Extent.Text
$ExpectedQwenModel='Qwen3.6-35B-A3B-MXFP4_MOE.gguf'
function Get-NetTCPConnection { [pscustomobject]@{LocalPort=8088;OwningProcess=123} }
function Get-CimInstance { [pscustomobject]@{Name='llama-server.exe';CreationDate=[datetime]::Parse('2026-09-06T00:00:00Z');CommandLine=('llama-server.exe -m "'+$ExpectedQwenModel.ToUpperInvariant()+'"')} }
$identity=Get-PortOwnerIdentity 8088
$identity|ConvertTo-Json -Compress
""".replace("SHARED", shared).replace("SUPERVISOR", supervisor)
    path = tmp_path / "identity.ps1"
    path.write_text(script, encoding="utf-8-sig")
    env = {k: v for k, v in os.environ.items()
           if k.upper() not in {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"}}
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(path)],
        capture_output=True, text=True, encoding="utf-8", timeout=120, env=env,
    )
    assert result.returncode == 0, result.stderr + result.stdout
    identity = json.loads(result.stdout)
    assert set(identity) == {"known", "pid", "process_name", "process_start_utc", "command_line", "model", "generation", "reason"}
    assert identity["known"] is True and identity["pid"] == 123
    assert identity["generation"] == "123:" + identity["process_start_utc"]
    assert identity["model"] == "Qwen3.6-35B-A3B-MXFP4_MOE.gguf"
    assert identity["reason"] == "OWNER_IDENTIFIED"


def assert_spawn_follows_empty_port_observation(tmp_path):
    spawns = effects(tmp_path, "spawn_state.jsonl")
    empty_reads = [r for r in effects(tmp_path, "port_reads.jsonl") if r["pid"] is None and not r["query_failed"]]
    assert len(spawns) == 1 and empty_reads
    assert spawns[0]["port_pid"] is None and spawns[0]["observed_pid"] is None
    assert spawns[0]["observed_sequence"] == empty_reads[-1]["sequence"]
    assert spawns[0]["sequence"] > empty_reads[-1]["sequence"]


@pytest.mark.parametrize("mode", ["slow-exit", "unreadable-exit"])
def test_slow_exit_waits_for_observed_port_release_before_spawn(tmp_path, mode):
    result, spawns, log = run_launcher(tmp_path, mode)
    assert result.returncode == 0, result.stderr + result.stdout
    assert [k["pid"] for k in effects(tmp_path, "kills.jsonl")] == [123]
    reads = [r for r in effects(tmp_path, "port_reads.jsonl") if r["after_kill"]]
    assert [r["pid"] for r in reads[:3]] == [123, 123, 123]
    assert len(reads) >= 4 and reads[-1]["pid"] is None
    assert len(spawns.splitlines()) == 1 and "released after" in log
    assert_spawn_follows_empty_port_observation(tmp_path)


@pytest.mark.parametrize("mode", ["never-exits", "kill-denied"])
def test_release_deadline_refuses_spawn_and_reports_kill_error(tmp_path, mode):
    result, spawns, _ = run_launcher(tmp_path, mode)
    assert result.returncode == 4, result.stderr + result.stdout
    kills = effects(tmp_path, "kills.jsonl")
    assert [k["pid"] for k in kills] == [123]
    assert kills[0]["error_action"] == "Stop"
    assert not spawns and effects(tmp_path, "spawn_state.jsonl") == []
    crash = (tmp_path / "logs/librarian-api-crash.log").read_text(encoding="utf-8-sig")
    assert "release timeout" in crash and "pid=123" in crash and "polls=" in crash
    elapsed = re.search(r"elapsed=(\d+)s", crash)
    assert elapsed and 60 <= int(elapsed.group(1)) <= 62
    reads = [r for r in effects(tmp_path, "port_reads.jsonl") if r["after_kill"]]
    assert 60 <= reads[-1]["at"] - kills[0]["at"] <= 62
    if mode == "kill-denied":
        assert "fixture kill denied" in crash


@pytest.mark.parametrize("mode,pid,reason", [
    ("replaced-after-kill", 124, "OWNER_IDENTIFIED"),
    ("reused-after-kill", 123, "OWNER_IDENTIFIED"),
    ("invalid-after-kill", None, "PID_INVALID"),
])
def test_post_kill_owner_change_refuses_spawn_immediately(tmp_path, mode, pid, reason):
    result, spawns, _ = run_launcher(tmp_path, mode)
    assert result.returncode == 4, result.stderr + result.stdout
    assert [k["pid"] for k in effects(tmp_path, "kills.jsonl")] == [123]
    assert not spawns and effects(tmp_path, "spawn_state.jsonl") == []
    reads = [r for r in effects(tmp_path, "port_reads.jsonl") if r["after_kill"]]
    assert len(reads) == 1
    crash = (tmp_path / "logs/librarian-api-crash.log").read_text(encoding="utf-8-sig")
    assert "owner changed after kill" in crash and "no spawn" in crash and reason in crash
    if pid is not None:
        assert f"pid={pid}" in crash
    if mode == "reused-after-kill":
        assert "generation_before=" in crash and "generation_after=" in crash


def test_vanished_owner_after_health_window_spawns_without_kill(tmp_path):
    result, spawns, log = run_launcher(tmp_path, "vanished-in-window")
    assert result.returncode == 0, result.stderr + result.stdout
    assert effects(tmp_path, "kills.jsonl") == []
    assert len(spawns.splitlines()) == 1
    assert "left port 8082 during recovery window; spawning" in log
    assert_spawn_follows_empty_port_observation(tmp_path)


def test_kill_error_does_not_block_spawn_when_process_already_left(tmp_path):
    result, spawns, log = run_launcher(tmp_path, "kill-raced-exit")
    assert result.returncode == 0, result.stderr + result.stdout
    kills = effects(tmp_path, "kills.jsonl")
    assert [k["pid"] for k in kills] == [123] and kills[0]["error_action"] == "Stop"
    assert len(spawns.splitlines()) == 1 and "released after" in log
    assert_spawn_follows_empty_port_observation(tmp_path)


def test_launcher_uses_fixed_60_second_kill_release_fence():
    source = SOURCE.read_text(encoding="utf-8-sig")
    assert "$KillReleaseTimeoutSeconds = 60" in source

@pytest.mark.parametrize("mode", ["query-initial", "query-recheck"])
def test_query_failure_before_kill_refuses_launch(tmp_path, mode):
    result, spawns, _ = run_launcher(tmp_path, mode)
    assert result.returncode == 4, result.stderr + result.stdout
    assert effects(tmp_path, "kills.jsonl") == [] and not spawns
    crash = (tmp_path / "logs/librarian-api-crash.log").read_text(encoding="utf-8-sig")
    assert "port 8082 query failed; no kill, no spawn" in crash


def test_query_failure_after_kill_waits_for_successful_empty_observation(tmp_path):
    result, spawns, log = run_launcher(tmp_path, "query-after-kill")
    assert result.returncode == 0, result.stderr + result.stdout
    assert [k["pid"] for k in effects(tmp_path, "kills.jsonl")] == [123]
    reads = [r for r in effects(tmp_path, "port_reads.jsonl") if r["after_kill"]]
    assert [r["query_failed"] for r in reads] == [True, True, False]
    assert [r["pid"] for r in reads] == [123, 123, None]
    assert len(spawns.splitlines()) == 1 and "released after" in log
    assert_spawn_follows_empty_port_observation(tmp_path)


def test_query_failure_after_kill_expires_without_spawn(tmp_path):
    result, spawns, _ = run_launcher(tmp_path, "query-never-clears")
    assert result.returncode == 4, result.stderr + result.stdout
    kills = effects(tmp_path, "kills.jsonl")
    assert [k["pid"] for k in kills] == [123] and not spawns
    reads = [r for r in effects(tmp_path, "port_reads.jsonl") if r["after_kill"]]
    assert reads and all(r["query_failed"] for r in reads)
    assert 60 <= reads[-1]["at"] - kills[0]["at"] <= 62
    crash = (tmp_path / "logs/librarian-api-crash.log").read_text(encoding="utf-8-sig")
    assert "release timeout" in crash and "reason=PORT_QUERY_FAILED" in crash
    elapsed = re.search(r"elapsed=(\d+)s", crash)
    assert elapsed and 60 <= int(elapsed.group(1)) <= 62


def test_invalid_pid_at_recheck_is_not_an_empty_port(tmp_path):
    result, spawns, _ = run_launcher(tmp_path, "invalid-recheck")
    assert result.returncode == 4, result.stderr + result.stdout
    assert effects(tmp_path, "kills.jsonl") == [] and not spawns
    crash = (tmp_path / "logs/librarian-api-crash.log").read_text(encoding="utf-8-sig")
    assert "reason=PID_INVALID" in crash and "no kill" in crash


def run_identity_probe(tmp_path, body):
    helper = tmp_path / "identity_probe_helper.ps1"
    helper.write_text(SOURCE.with_name("clm_port_identity.ps1").read_text(encoding="utf-8-sig"), encoding="utf-8-sig")
    script = tmp_path / "identity_probe.ps1"
    script.write_text("$ErrorActionPreference='Stop'\n. '" + str(helper).replace("'", "''") + "'\n" + body, encoding="utf-8-sig")
    env = {k: v for k, v in os.environ.items()
           if k.upper() not in {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"}}
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script)],
        capture_output=True, text=True, encoding="utf-8", timeout=120, env=env,
    )
    assert result.returncode == 0, result.stderr + result.stdout
    return json.loads(result.stdout.strip().splitlines()[-1])


@pytest.mark.parametrize("mode,raw,reason", [
    ("exception", "query_failed", "PORT_QUERY_FAILED"),
    ("nonterminating-error", "query_failed", "PORT_QUERY_FAILED"),
    ("empty", "none", "NO_LISTENER"),
    ("other-port", "none", "NO_LISTENER"),
])
def test_port_query_contract_preserves_unknown_and_filters_other_ports(tmp_path, mode, raw, reason):
    data = run_identity_probe(tmp_path, r"""
function Get-NetTCPConnection {
 [CmdletBinding()] param($State,$LocalPort)
 if ('MODE' -eq 'exception') {throw 'fixture query exception'}
 if ('MODE' -eq 'nonterminating-error') {Write-Error 'fixture query error';return}
 if ('MODE' -eq 'other-port') {[pscustomobject]@{LocalPort=135;OwningProcess=999}}
}
[pscustomobject]@{raw=(Get-PortOwnerPid 8082);identity=(Get-PortOwnerProcessIdentity 8082)}|ConvertTo-Json -Compress -Depth 4
""".replace("MODE", mode))
    assert data["raw"] == raw
    identity = data["identity"]
    assert set(identity) == {"known", "pid", "process_name", "process_start_utc", "command_line", "model", "generation", "reason"}
    assert identity["reason"] == reason
    assert identity["known"] is False and identity["pid"] is None


def test_real_helper_distinguishes_bound_socket_from_listener(tmp_path):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        body = ("[pscustomobject]@{raw=(Get-PortOwnerPid PORT);identity=(Get-PortOwnerProcessIdentity PORT)}"
                "|ConvertTo-Json -Compress -Depth 4").replace("PORT", str(port))
        bound = run_identity_probe(tmp_path, body)
        assert bound["raw"] == "none" and bound["identity"]["reason"] == "NO_LISTENER"
        listener.listen()
        listening = run_identity_probe(tmp_path, body)
        assert listening["raw"] == str(os.getpid())
        assert listening["identity"]["pid"] == os.getpid()
        assert listening["identity"]["reason"] == "OWNER_IDENTIFIED"
    finally:
        listener.close()
