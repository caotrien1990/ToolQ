# pyright: reportAttributeAccessIssue=false
# WHY: tests assign lambdas onto types.ModuleType fakes and onto modules loaded
# by explicit-path spec; pyright cannot see attributes added to a ModuleType.
"""Room 1809 / #47 follow-up: a PID the probe could not inspect is NOT a dead owner.

The tasklist copies answered "dead" whenever tasklist itself failed (nonzero
exit, empty stdout): the resident and idle_watcher singletons stole a LIVE
owner's lock, the resident unlinked a live QSleep's qsleep.lock, mode_manager
job_running() unlinked a live job's qsleep.lock / bm25.running, and
kill_llama_checked() called a Qwen it never saw exit "stopped". They now share
runlock.pid_state -- True alive, False proven gone, None unknown -- and only
False reclaims.
"""
import importlib.util
import json
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
OWNER_PID = 4242  # never probed for real: every lock test pins pid_state

# (pid_state answer, lock must survive): unknown keeps it exactly like alive.
STATES = [(None, True), (True, True), (False, False)]

# The probe the fix replaced (HEAD resident / idle_watcher, minus creationflags),
# kept as the positive control for the tests below.
_OLD_TASKLIST_PID_ALIVE = '''
def _pid_alive(pid):
    try:
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                             capture_output=True, text=True, timeout=10)
        return f'"{pid}"' in (out.stdout or "")
    except Exception:
        return True
'''

# tasklist failing without raising: both shapes say nothing about the owner.
FAILED_PROBES = {
    "rc1_empty": subprocess.CompletedProcess(["tasklist"], 1, "", "ERROR: access denied"),
    "rc0_empty": subprocess.CompletedProcess(["tasklist"], 0, "", ""),
}


def _exec_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    # WHY: spec_from_file_location returns None for an unknown extension and
    # loader is Optional; pyright needs the narrowing before module_from_spec.
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_resident(monkeypatch, tmp_path):
    fake_mode = types.ModuleType("mode_manager")
    fake_mode.job_running_snapshot = lambda: False
    fake_runner = types.ModuleType("clm_qnight_runner")
    fake_runner._run_capture_tree = lambda *a, **k: (0, "", "", "")
    fake_shim = types.ModuleType("_qbackend_shim")
    fake_shim.require_local = lambda *a: None
    monkeypatch.setitem(sys.modules, "mode_manager", fake_mode)
    monkeypatch.setitem(sys.modules, "clm_qnight_runner", fake_runner)
    monkeypatch.setitem(sys.modules, "_qbackend_shim", fake_shim)
    monkeypatch.setattr(sys, "path", list(sys.path))
    # A home without bin/: clm_lib must still resolve from the install itself.
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    module = _exec_module("room1809_pid_resident", ROOT / "qsleep" / "bin" / "clm_qnight_resident.py")
    module.LED.mkdir(parents=True, exist_ok=True)
    return module


def _load_idle_watcher(monkeypatch, tmp_path):
    fake_mode = types.ModuleType("mode_manager")
    fake_core = types.ModuleType("qsleep_core")
    fake_core.get_idle_seconds = lambda: 0
    fake_shim = types.ModuleType("_qbackend_shim")
    fake_shim.require_local = lambda *a: None
    monkeypatch.setitem(sys.modules, "mode_manager", fake_mode)
    monkeypatch.setitem(sys.modules, "qsleep_core", fake_core)
    monkeypatch.setitem(sys.modules, "_qbackend_shim", fake_shim)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    return _exec_module("room1809_pid_idle_watcher", ROOT / "qsleep" / "bin" / "idle_watcher.py")


def _runlock(state):
    """A private runlock whose pid_state answers `state`; owner_state composes it
    for real, so a record without a birth stamp answers exactly pid_state."""
    module = _exec_module("room1809_pid_runlock", ROOT / "bin" / "clm_lib" / "runlock.py")
    module.pid_state = lambda pid: state
    return module


def _load_mode_manager(monkeypatch, tmp_path, state):
    module = _exec_module("room1809_pid_mode_manager", ROOT / "bin" / "mode_manager.py")
    monkeypatch.setattr(module, "LEDGER", tmp_path)
    monkeypatch.setattr(module, "_RUNLOCK", _runlock(state))
    return module


@pytest.mark.parametrize("probe", sorted(FAILED_PROBES))
def test_head_tasklist_probe_reads_a_failed_inspection_as_dead(probe):
    namespace: dict = {"subprocess": types.SimpleNamespace(run=lambda *a, **k: FAILED_PROBES[probe])}
    exec(_OLD_TASKLIST_PID_ALIVE, namespace)
    assert namespace["_pid_alive"](OWNER_PID) is False


@pytest.mark.parametrize("probe", sorted(FAILED_PROBES))
def test_proc_name_cannot_tell_a_failed_probe_from_a_dead_pid(monkeypatch, probe):
    """Why _job_running() may no longer gate reclaim on _proc_name(): '' is its
    answer for a dead pid AND for a probe that never saw the process table."""
    module = _exec_module("room1809_pid_mode_manager", ROOT / "bin" / "mode_manager.py")
    monkeypatch.setattr(module.subprocess, "run", lambda *a, **k: FAILED_PROBES[probe])
    assert module._proc_name(OWNER_PID) == ""


@pytest.mark.parametrize("state, kept", STATES)
def test_resident_singleton_reclaims_only_a_proven_dead_owner(monkeypatch, tmp_path, state, kept):
    resident = _load_resident(monkeypatch, tmp_path)
    monkeypatch.setattr(resident, "owner_state", _runlock(state).owner_state)
    resident.LOCK.write_text(str(OWNER_PID))
    assert resident.singleton() is (not kept)
    assert resident.LOCK.read_text().split("|", 1)[0] == str(OWNER_PID if kept else os.getpid())


@pytest.mark.parametrize("state, kept", STATES)
def test_resident_keeps_a_qsleep_lock_it_cannot_inspect(monkeypatch, tmp_path, state, kept):
    resident = _load_resident(monkeypatch, tmp_path)
    monkeypatch.setattr(resident, "owner_state", _runlock(state).owner_state)
    resident.QSLOCK.write_text(json.dumps({"pid": OWNER_PID}), encoding="utf-8")
    assert resident.qsleep_active() is kept
    assert resident.QSLOCK.exists() is kept


@pytest.mark.parametrize("state, kept", STATES)
def test_resident_embed_slot_stays_busy_for_an_owner_it_cannot_inspect(monkeypatch, tmp_path, state, kept):
    resident = _load_resident(monkeypatch, tmp_path)
    monkeypatch.setattr(resident, "owner_state", _runlock(state).owner_state)
    (resident.LED / "embed.running").write_text(json.dumps({"pid": OWNER_PID}), encoding="utf-8")
    assert resident.embed_slot_busy() is kept


@pytest.mark.parametrize("state, kept", STATES)
def test_idle_watcher_singleton_reclaims_only_a_proven_dead_owner(monkeypatch, tmp_path, state, kept):
    watcher = _load_idle_watcher(monkeypatch, tmp_path)
    monkeypatch.setattr(watcher, "pid_state", lambda pid: state)
    watcher.LOCK.parent.mkdir(parents=True, exist_ok=True)
    watcher.LOCK.write_text(str(OWNER_PID))
    assert watcher.singleton() is (not kept)
    assert watcher.LOCK.read_text().split("|", 1)[0] == str(OWNER_PID if kept else os.getpid())


@pytest.mark.parametrize("name", ["qsleep.lock", "bm25.running"])
@pytest.mark.parametrize("state, kept", STATES)
def test_job_running_reclaims_only_a_proven_dead_marker(monkeypatch, tmp_path, name, state, kept):
    module = _load_mode_manager(monkeypatch, tmp_path, state)
    marker = tmp_path / name
    marker.write_text(json.dumps({"pid": OWNER_PID}), encoding="utf-8")
    assert module.job_running_snapshot() is kept
    assert marker.exists()
    assert module.job_running() is kept
    assert marker.exists() is kept


@pytest.mark.parametrize("state, stopped", [(None, False), (True, False), (False, True)])
def test_kill_reports_stopped_only_for_a_proven_exit(monkeypatch, tmp_path, state, stopped):
    module = _load_mode_manager(monkeypatch, tmp_path, state)
    service = {"state": "ready", "pid": 123, "generation": "123:a",
               "process_name": "llama-server.exe"}
    monkeypatch.setattr(module, "llama_status", lambda: dict(service))
    monkeypatch.setattr(module.subprocess, "run", lambda argv, **k: subprocess.CompletedProcess(argv, 0))
    result = module.kill_llama_checked(timeout=0, expected_pid=123, expected_generation="123:a")
    assert result["stopped"] is stopped
    assert result["ok"] is stopped
    assert result["error_name"] == ("" if stopped else "KILL_TIMEOUT")


def test_mode_manager_binds_the_real_probe_without_bin_on_sys_path(monkeypatch):
    """Tests and tools load mode_manager by file path with no bin/ on sys.path;
    the probe must still bind -- to the clm_lib next to it -- without touching
    sys.path, and answer for real: a live pid True, an exited child False."""
    monkeypatch.setitem(sys.modules, "clm_lib", None)  # `import clm_lib` -> ImportError
    before = list(sys.path)
    module = _exec_module("room1809_pid_mode_manager", ROOT / "bin" / "mode_manager.py")
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait(timeout=60)
    assert module._owner_alive(os.getpid()) is True
    assert module._owner_alive(child.pid) is False
    assert module._RUNLOCK.__name__ == "_mode_manager_runlock"
    assert sys.path == before
