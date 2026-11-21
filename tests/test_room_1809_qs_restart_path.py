"""Q:S restart contract; copied scripts run only against local test doubles."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
POWERSHELL = "powershell.exe"


def _ps(value):
    return "'" + str(value).replace("'", "''") + "'"


def _env(home):
    env = os.environ.copy()
    for name in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
        env.pop(name, None)
    env["CLAUDE_MEM_HOME"] = str(home)
    return env


def _run_ps(script, tmp_path, home=None):
    wrapper = tmp_path / ("harness_" + uuid.uuid4().hex + ".ps1")
    wrapper.write_text(script, encoding="utf-8-sig")
    return subprocess.run(
        [POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(wrapper)],
        env=_env(home or tmp_path), capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=120,
    )


def _copy_helper(home):
    (home / "bin").mkdir(parents=True, exist_ok=True)
    shutil.copy2(ROOT / "bin" / "clm_port_identity.ps1", home / "bin")


def _task_action(tmp_path, *, query_errors=(), fail_after=None, sticky=False):
    home = tmp_path
    _copy_helper(home)
    (home / "bin" / "clm_librarian_api_runner.ps1").write_text("", encoding="utf-8")
    source = (ROOT / "bin" / "Q_S_task_action.ps1").read_text(encoding="utf-8-sig")
    mutex = "'Global\\ToolQ.QS.TaskAction.8082'"
    assert source.count(mutex) == 1
    source = source.replace(mutex, "'Local\\ToolQ.QS.TaskAction.test." + uuid.uuid4().hex + "'")
    target = home / "bin" / "Q_S_task_action.ps1"
    target.write_text(source, encoding="utf-8-sig")
    effects = tmp_path / "effects.jsonl"
    script = r"""
$ErrorActionPreference = 'Stop'
$script:effects = __EFFECTS__
$script:queries = 0
$script:errorCalls = @(__ERROR_CALLS__)
$script:failAfter = __FAIL_AFTER__
$script:sticky = __STICKY__
$script:listeners = @(
    [pscustomobject]@{LocalPort=8082; OwningProcess=1111}
    [pscustomobject]@{LocalPort=8088; OwningProcess=2222}
    [pscustomobject]@{LocalPort=8090; OwningProcess=3333}
    [pscustomobject]@{LocalPort=8092; OwningProcess=4444}
)
function Record($row) {
    [IO.File]::AppendAllText($script:effects, (($row | ConvertTo-Json -Compress) + [Environment]::NewLine))
}
function Get-NetTCPConnection {
    param($LocalPort, $State, $ErrorAction)
    $script:queries++
    Record @{kind='query'; number=$script:queries}
    if (($script:errorCalls -contains $script:queries) -or
        ($script:failAfter -ge 0 -and $script:queries -gt $script:failAfter)) { throw 'test query failed' }
    foreach ($entry in $script:listeners) {
        if ($null -eq $LocalPort -or @($LocalPort) -contains $entry.LocalPort) { $entry }
    }
}
function netstat {
    foreach ($entry in $script:listeners) {
        "  TCP  127.0.0.1:$($entry.LocalPort)  0.0.0.0:0  LISTENING  $($entry.OwningProcess)"
    }
}
function Stop-Process {
    param($Id, [switch]$Force, $ErrorAction)
    Record @{kind='kill'; id=[int]$Id}
    if (-not $script:sticky) {
        $script:listeners = @($script:listeners | Where-Object { $_.OwningProcess -ne $Id })
    }
}
function Start-Process {
    param($FilePath, $ArgumentList, $WindowStyle, [switch]$PassThru)
    Record @{kind='start'; file=$FilePath; args=$ArgumentList}
    [pscustomobject]@{Id=4242}
}
function Start-Sleep {
    param($Milliseconds, $Seconds)
    Record @{kind='sleep'; ms=$Milliseconds; seconds=$Seconds}
}
function Invoke-RestMethod {
    param($Uri, $TimeoutSec)
    Record @{kind='health'}
    @{ok=$true}
}
. __TARGET__
exit $LASTEXITCODE
"""
    script = (script.replace("__EFFECTS__", _ps(effects))
              .replace("__ERROR_CALLS__", ",".join(map(str, query_errors)))
              .replace("__FAIL_AFTER__", str(fail_after if fail_after is not None else -1))
              .replace("__STICKY__", "$true" if sticky else "$false")
              .replace("__TARGET__", _ps(target)))
    result = _run_ps(script, tmp_path, home)
    events = [json.loads(line) for line in effects.read_text().splitlines()] if effects.exists() else []
    log_path = home / "logs" / "q_s_restart.log"
    log = log_path.read_text(encoding="utf-8") if log_path.exists() else ""
    assert "duplicate restart suppressed" not in log, log
    return SimpleNamespace(result=result, events=events, log=log)


def test_task_action_kills_only_the_api_owner(tmp_path):
    run = _task_action(tmp_path)
    assert run.result.returncode == 0, run.result.stderr + run.log
    assert [e["id"] for e in run.events if e["kind"] == "kill"] == [1111]
    starts = [e for e in run.events if e["kind"] == "start"]
    assert len(starts) == 1
    assert starts[0]["file"] == "powershell.exe"
    assert "clm_librarian_api_runner.ps1" in starts[0]["args"]


def test_pre_kill_query_failure_kills_and_launches_nothing(tmp_path):
    run = _task_action(tmp_path, query_errors=(1,))
    assert run.result.returncode == 6, run.result.stderr + run.log
    assert not [e for e in run.events if e["kind"] in ("kill", "start")]
    assert "PORT_QUERY_FAILED" in run.log


def test_post_kill_query_failure_never_counts_as_released(tmp_path):
    run = _task_action(tmp_path, fail_after=1)
    assert run.result.returncode == 7, run.result.stderr + run.log
    assert [e["id"] for e in run.events if e["kind"] == "kill"] == [1111]
    assert not [e for e in run.events if e["kind"] == "start"]
    assert len([e for e in run.events if e["kind"] == "sleep"]) == 15
    assert "PORT_QUERY_FAILED" in run.log


def test_post_kill_waits_for_a_real_empty_query(tmp_path):
    run = _task_action(tmp_path, query_errors=(2, 3))
    assert run.result.returncode == 0, run.result.stderr + run.log
    starts = [i for i, e in enumerate(run.events) if e["kind"] == "start"]
    assert len(starts) == 1
    assert sum(e["kind"] == "sleep" for e in run.events[:starts[0]]) >= 3
    assert [e["number"] for e in run.events[:starts[0]] if e["kind"] == "query"] == [1, 2, 3, 4]


def test_port_still_owned_after_kill_exits_4(tmp_path):
    run = _task_action(tmp_path, sticky=True)
    assert run.result.returncode == 4, run.result.stderr + run.log
    assert not [e for e in run.events if e["kind"] == "start"]


def _health_gate(tmp_path, old_text, *, owner=5555, newer=False, query_failed=False):
    from datetime import datetime, timezone

    _copy_helper(tmp_path)
    target = tmp_path / "bin" / "Q_S_health_gate.ps1"
    source = (ROOT / "bin" / "Q_S_health_gate.ps1").read_text(encoding="utf-8-sig")
    target.write_text(source.replace("[Diagnostics.Stopwatch]::StartNew()", "(New-FixtureStopwatch)"),
                      encoding="utf-8-sig")
    old_file = tmp_path / "q_s_oldpid.txt"
    if old_text is not None:
        old_file.write_text(old_text, encoding="ascii")
        stamp = datetime(2026, 9, 28, 12, tzinfo=timezone.utc).timestamp()
        os.utime(old_file, (stamp, stamp))
    effects = tmp_path / "health.jsonl"
    created = "2026-09-28T13:00:00Z" if newer else "2026-09-28T11:00:00Z"
    script = r"""
$ErrorActionPreference = 'Stop'
$script:seconds = 0
$script:effects = __EFFECTS__
$script:created = [datetime]::Parse('__CREATED__', [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::RoundtripKind)
if ($script:created.Kind -ne [DateTimeKind]::Utc) { throw 'fixture CreationDate must be UTC' }
function New-FixtureStopwatch {
 $clock = [pscustomobject]@{ Origin = $script:seconds }
 $clock | Add-Member -MemberType ScriptProperty -Name Elapsed -Value { [TimeSpan]::FromSeconds($script:seconds - $this.Origin) }
 return $clock
}
function Get-Date {
    param($Format)
    $d = [datetime]::Parse('2026-09-28T12:00:00Z', [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::RoundtripKind).AddSeconds($script:seconds)
    if ($Format) { return $d.ToString($Format) }
    return $d
}
function Start-Sleep {
    param($Seconds=0, $Milliseconds=0)
    $script:seconds += $Seconds + $Milliseconds / 1000.0
    if ($script:seconds -gt 10) { throw 'fixture virtual clock exhausted' }
}
function Get-NetTCPConnection {
    param($LocalPort, $State, $ErrorAction)
    if (__QUERY_FAILED__) { throw 'fixture query failed' }
    [pscustomobject]@{LocalPort=8082; OwningProcess=__OWNER__}
}
function Get-CimInstance {
    param($ClassName, $Filter, $ErrorAction)
    [pscustomobject]@{Name='python.exe'; CommandLine='python.exe inert_api.py'; CreationDate=$script:created}
}
function Get-Process {
    param($Id, $ErrorAction)
    [pscustomobject]@{StartTime=$script:created}
}
function Invoke-RestMethod {
    param($Uri, $TimeoutSec)
    [IO.File]::AppendAllText($script:effects, '{"kind":"health"}' + [Environment]::NewLine)
    @{ok=$true}
}
. __TARGET__ -OldPidFile __OLD_FILE__ -Port 8082 -TimeoutSeconds 5
exit $LASTEXITCODE
"""
    script = (script.replace("__EFFECTS__", _ps(effects))
              .replace("__CREATED__", created)
              .replace("__QUERY_FAILED__", "$true" if query_failed else "$false")
              .replace("__OWNER__", str(owner))
              .replace("__TARGET__", _ps(target))
              .replace("__OLD_FILE__", _ps(old_file)))
    result = _run_ps(script, tmp_path)
    events = [json.loads(line) for line in effects.read_text().splitlines()] if effects.exists() else []
    return result, events


def test_health_gate_query_failed_never_passes(tmp_path):
    result, events = _health_gate(tmp_path, "none", query_failed=True)
    assert result.returncode == 1, result.stderr
    assert "PORT_QUERY_FAILED" in result.stdout
    assert events == []


@pytest.mark.parametrize("old_text,newer,expected", [
    ("query_failed", False, 1), ("0", False, 1), (None, False, 1),
    ("query_failed", True, 0),
])
def test_health_gate_unknown_old_pid_needs_a_newer_process(tmp_path, old_text, newer, expected):
    result, events = _health_gate(tmp_path, old_text, newer=newer)
    assert result.returncode == expected, result.stdout + result.stderr
    if expected:
        assert "not proven newer" in result.stdout
        assert events == []
    else:
        assert "(was unknown)" in result.stdout
        assert len(events) == 1


def test_health_gate_none_accepts_any_healthy_owner(tmp_path):
    result, events = _health_gate(tmp_path, "none")
    assert result.returncode == 0, result.stdout + result.stderr
    assert len(events) == 1


@pytest.mark.parametrize("owner,expected", [(1234, 1), (5555, 0)])
def test_health_gate_old_pid_still_owning_is_refused(tmp_path, owner, expected):
    result, events = _health_gate(tmp_path, "1234", owner=owner)
    assert result.returncode == expected, result.stdout + result.stderr
    assert len(events) == (0 if expected else 1)
    if expected:
        assert "pre-restart pid 1234 still owns" in result.stdout


@pytest.mark.parametrize("mode,expected", [
    ("query_failed", "query_failed"), ("none", "none"),
    ("listener", "777"), ("missing_helper", "query_failed"),
])
def test_batch_old_pid_preserves_query_state(tmp_path, mode, expected):
    lines = (ROOT / "Q_S.bat").read_text(encoding="utf-8-sig").splitlines()
    matches = [line for line in lines if "q_s_oldpid.txt" in line and "Set-Content" in line]
    assert len(matches) == 1
    line = matches[0]
    assert line.endswith('"')
    command = line.split('-Command "', 1)[1][:-1].replace("%Q_HOME%", str(tmp_path)).replace("%Q_CODE%", str(tmp_path))
    (tmp_path / "logs").mkdir()
    if mode != "missing_helper":
        _copy_helper(tmp_path)
    script = r"""
$ErrorActionPreference = 'Stop'
function Get-NetTCPConnection {
    param($LocalPort, $State, $ErrorAction)
    if ('__MODE__' -eq 'query_failed') { throw 'fixture query failure' }
    if ('__MODE__' -eq 'listener') {
        [pscustomobject]@{LocalPort=8082; OwningProcess=777}
    }
}
__COMMAND__
"""
    result = _run_ps(script.replace("__MODE__", mode).replace("__COMMAND__", command), tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    assert (tmp_path / "logs" / "q_s_oldpid.txt").read_text(encoding="ascii").strip() == expected


def _function_loader(source, function_name):
    """Load only the named function; never execute production launcher top-level code."""
    return r"""
$ErrorActionPreference = 'Stop'
$tokens = $null; $parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile(__SOURCE__, [ref]$tokens, [ref]$parseErrors)
if ($parseErrors.Count) { throw ($parseErrors | Out-String) }
$defs = @($ast.FindAll({
    param($node)
    $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq '__NAME__'
}, $true))
if ($defs.Count -ne 1) { throw 'fixture needs exactly one named function' }
Invoke-Expression $defs[0].Extent.Text
""".replace("__SOURCE__", _ps(source)).replace("__NAME__", function_name)


def _log_contract(tmp_path, locked):
    # Braces ensure paths are format arguments, never part of a -f format string.
    log_dir = tmp_path / "logs{fixture}"
    log_dir.mkdir()
    primary = log_dir / "q_s_restart.log"
    pid_file = tmp_path / "logger.pid"
    script = _function_loader(ROOT / "bin" / "Q_S_task_action.ps1", "Log")
    script += r"""
$LogDir = __LOG_DIR__
$Log = __PRIMARY__
$holder = $null
try {
    if (__LOCKED__) {
        $holder = [IO.File]::Open($Log, 'OpenOrCreate', 'ReadWrite', 'None')
    }
    Log '__MESSAGE__'
    [IO.File]::WriteAllText(__PID_FILE__, [string]$PID)
} finally {
    if ($null -ne $holder) { $holder.Dispose() }
}
"""
    message = "hello-locked" if locked else "hello-free"
    script = (script.replace("__LOG_DIR__", _ps(log_dir))
              .replace("__PRIMARY__", _ps(primary))
              .replace("__LOCKED__", "$true" if locked else "$false")
              .replace("__MESSAGE__", message)
              .replace("__PID_FILE__", _ps(pid_file)))
    result = _run_ps(script, tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    return result, primary, int(pid_file.read_text()), list(log_dir.glob("q_s_restart.fallback.*.log"))


def test_log_falls_back_when_primary_is_locked(tmp_path):
    result, primary, logger_pid, fallbacks = _log_contract(tmp_path, True)
    assert "hello-locked" not in primary.read_text(encoding="utf-8")
    assert len(fallbacks) == 1
    assert fallbacks[0].name == f"q_s_restart.fallback.{logger_pid}.log"
    lines = fallbacks[0].read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert "0x80070020" in lines[0]
    assert str(primary) in lines[0]
    assert "hello-locked" in lines[1]
    assert "primary log unwritable" in result.stderr
    assert "log lost" not in result.stderr


def test_log_writes_primary_when_free(tmp_path):
    result, primary, _, fallbacks = _log_contract(tmp_path, False)
    assert "hello-free" in primary.read_text(encoding="utf-8")
    assert fallbacks == []
    assert result.stderr == ""


def _spawn_inheritance_contract(tmp_path, with_fix):
    import psutil

    script = _function_loader(ROOT / "qsleep" / "bin" / "start_llama_hidden.ps1",
                              "Disable-StdHandleInheritance")
    if with_fix:
        script += "\n$failures = @(Disable-StdHandleInheritance)\n"
        script += "if ($failures.Count) { throw ($failures -join ',') }\n"
    script += r"""
$p = Start-Process -FilePath powershell.exe -ArgumentList '-NoProfile -Command Start-Sleep -Seconds 60' -RedirectStandardOutput __CHILD_OUT__ -RedirectStandardError __CHILD_ERR__ -WindowStyle Hidden -PassThru
[IO.File]::WriteAllText(__CHILD_PID__, [string]$p.Id)
"""
    child_pid_file = tmp_path / "child.pid"
    script = (script.replace("__CHILD_OUT__", _ps(tmp_path / "c.out"))
              .replace("__CHILD_ERR__", _ps(tmp_path / "c.err"))
              .replace("__CHILD_PID__", _ps(child_pid_file)))
    harness = tmp_path / "spawn_harness.ps1"
    harness.write_text(script, encoding="utf-8-sig")
    parent_log = tmp_path / "parent.log"
    parent_moved = tmp_path / "parent.moved"
    parent = None
    try:
        with parent_log.open("ab") as output:
            parent = subprocess.Popen(
                [POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(harness)],
                stdout=output, stderr=output, env=_env(tmp_path),
            )
            code = parent.wait(timeout=30)
        assert code == 0, parent_log.read_text(encoding="utf-8", errors="replace")
        child_pid = int(child_pid_file.read_text())
        assert psutil.pid_exists(child_pid), "control must exercise a live child holding inherited handles"
        if with_fix:
            os.replace(parent_log, parent_moved)
            assert parent_moved.exists()
        else:
            with pytest.raises(PermissionError):
                os.replace(parent_log, parent_moved)
    finally:
        if parent is not None and parent.poll() is None:
            parent.kill()
            parent.wait(timeout=10)
        if child_pid_file.exists():
            child_pid = int(child_pid_file.read_text())
            try:
                child = psutil.Process(child_pid)
                child.kill()
                child.wait(timeout=10)
            except psutil.NoSuchProcess:
                pass


def test_launcher_spawn_does_not_leak_std_handles(tmp_path):
    _spawn_inheritance_contract(tmp_path, True)


def test_control_without_fix_child_holds_parent_log(tmp_path):
    _spawn_inheritance_contract(tmp_path, False)
