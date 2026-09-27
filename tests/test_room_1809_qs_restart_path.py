"""Q:S restart contract; copied scripts run only against local test doubles."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import uuid
from pathlib import Path
from types import SimpleNamespace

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
