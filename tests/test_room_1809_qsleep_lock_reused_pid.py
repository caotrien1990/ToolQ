# pyright: reportAttributeAccessIssue=false
# WHY: lambdas are assigned onto types.ModuleType fakes and spec-loaded modules;
# pyright cannot see attributes added to a ModuleType at test time.
"""Room 1809 / #41 follow-up: a qsleep.lock whose PID was REUSED is not a live QSleep.

#41 made qsleep_core.check_lock compare the recorded create_time (or, for a
legacy record, written_at) with the live PID's birth -- but only a manual QSleep
kick runs check_lock. The two readers that run all day, the QNight resident's
qsleep_active() and mode_manager's job_running(), still asked the bare pid
probe: a killed QSleep whose number a long-lived process picked up parked QNight
and refused every set_mode with JOB_RUNNING until someone kicked QSleep by hand.
Both now go through runlock.owner_state, and a parity test pins it to
check_lock so the two matchers cannot drift apart again.

The "reuser" is this test process: alive, with a birth time the OS reports. A
record naming an owner born 100s earlier names a process that is gone.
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

# (case, the record proves the pid was reused)
REUSE = [("same_owner", False), ("reused", True), ("legacy_live", False), ("legacy_reused", True)]


def _exec_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    # WHY: spec_from_file_location returns None for an unknown extension and
    # loader is Optional; pyright needs the narrowing before module_from_spec.
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _runlock():
    return _exec_module("room1809_reuse_runlock", ROOT / "bin" / "clm_lib" / "runlock.py")


def _birth():
    identity = _exec_module("room1809_reuse_identity", ROOT / "qsleep" / "ledger" / "process_identity.py")
    born = identity.process_create_time(os.getpid())
    if born is None:
        pytest.skip("process birth time is not inspectable on this platform")
    return born


def _record(case, born):
    """The identity fields qsleep_core.write_lock publishes, for each case."""
    return {
        "same_owner": {"create_time": born, "written_at": born + 5.0},
        "reused": {"create_time": born - 100.0, "written_at": born - 95.0},
        # write_lock stores create_time None when the birth was unreadable then.
        "legacy_live": {"create_time": None, "written_at": born + 5.0},
        "legacy_reused": {"create_time": None, "written_at": born - 100.0},
    }[case]


def _lock_text(case, born):
    return json.dumps({"pid": os.getpid(), "owner_token": "room1809", **_record(case, born)})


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
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    module = _exec_module("room1809_reuse_resident", ROOT / "qsleep" / "bin" / "clm_qnight_resident.py")
    module.LED.mkdir(parents=True, exist_ok=True)
    return module


def test_bare_pid_probe_reads_a_reused_pid_as_the_owner():
    """Positive control: what both readers asked before -- the pid alone -- cannot
    see the reuse the record proves; the record is what tells the two apart."""
    rl = _runlock()
    rec = _record("reused", _birth())
    assert rl.pid_state(os.getpid()) is True
    assert rl.owner_state(os.getpid()) is True
    assert rl.owner_state(os.getpid(), rec["create_time"], rec["written_at"]) is False


@pytest.mark.parametrize("case, reused", REUSE)
def test_owner_state_proves_reuse_from_the_record(case, reused):
    rec = _record(case, _birth())
    assert _runlock().owner_state(os.getpid(), rec["create_time"], rec["written_at"]) is (not reused)


@pytest.mark.parametrize("stamp", [None, "x", float("nan"), float("inf"), 0, -1.0])
def test_a_record_without_a_usable_stamp_answers_pid_state(stamp):
    rl = _runlock()
    assert rl.owner_state(os.getpid(), stamp, None) is True
    assert rl.owner_state(os.getpid(), None, stamp) is True
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait(timeout=60)
    assert rl.owner_state(child.pid, stamp, None) is False


def test_an_unreadable_birth_never_proves_reuse():
    rl = _runlock()
    rec = _record("reused", _birth())
    rl._BIRTH = lambda pid: None
    assert rl.owner_state(os.getpid(), rec["create_time"], rec["written_at"]) is True


@pytest.mark.parametrize("state", [None, False])
def test_a_pid_that_is_not_proven_alive_keeps_its_answer(state):
    """Unknown stays unknown (the lock is kept) and dead stays dead, whatever the
    record says: the birth check only ever demotes a live pid."""
    rl = _runlock()
    born = _birth()
    rl.pid_state = lambda pid: state
    for case, _reused in REUSE:
        rec = _record(case, born)
        assert rl.owner_state(os.getpid(), rec["create_time"], rec["written_at"]) is state


def test_birth_probe_binds_from_the_install_without_the_toolq_root_package(monkeypatch):
    """runlock is imported with only bin/ on sys.path (mode_manager by file path):
    the probe must still bind -- to the process_identity in this install -- and
    leave sys.path alone."""
    born = _birth()
    # The import system looks the FULL dotted name up first, so an earlier test's
    # cached qsleep.ledger.process_identity would bind without the package: block
    # all three names or this test measures sys.modules instead of the fallback.
    for name in ("qsleep", "qsleep.ledger", "qsleep.ledger.process_identity"):
        monkeypatch.setitem(sys.modules, name, None)  # import -> ImportError
    before = list(sys.path)
    probe = _runlock()._birth_probe()
    assert probe.__module__ == "_runlock_process_identity"
    assert probe(os.getpid()) == born
    assert sys.path == before


@pytest.mark.parametrize("case, reused", REUSE)
def test_resident_reclaims_a_reused_qsleep_lock_and_keeps_a_live_one(monkeypatch, tmp_path, case, reused):
    resident = _load_resident(monkeypatch, tmp_path)
    resident.QSLOCK.write_text(_lock_text(case, _birth()), encoding="utf-8")
    assert resident.qsleep_active() is (not reused)
    assert resident.QSLOCK.exists() is (not reused)


@pytest.mark.parametrize("case, reused", REUSE)
def test_job_running_reclaims_a_reused_qsleep_lock_and_keeps_a_live_one(monkeypatch, tmp_path, case, reused):
    module = _exec_module("room1809_reuse_mode_manager", ROOT / "bin" / "mode_manager.py")
    monkeypatch.setattr(module, "LEDGER", tmp_path)
    lock = tmp_path / "qsleep.lock"
    lock.write_text(_lock_text(case, _birth()), encoding="utf-8")
    assert module.job_running_snapshot() is (not reused)
    assert lock.exists()  # the snapshot observes, it never reclaims
    assert module.job_running() is (not reused)
    assert lock.exists() is (not reused)


@pytest.mark.parametrize("case, reused", REUSE)
def test_owner_state_agrees_with_check_lock(monkeypatch, tmp_path, case, reused):
    """One reuse rule, two call sites: check_lock (the kick) and owner_state (the
    resident / mode_manager) must reach the same verdict on the same record."""
    for rel in ("qsleep/ledger", "qsleep/controller", "bin"):
        monkeypatch.syspath_prepend(str(ROOT / rel))
    core = _exec_module("room1809_reuse_core", ROOT / "qsleep" / "controller" / "qsleep_core.py")
    born = _birth()
    (tmp_path / "qsleep.lock").write_text(_lock_text(case, born), encoding="utf-8")
    reclaimed = core.check_lock(str(tmp_path))[0]
    rec = _record(case, born)
    assert reclaimed is reused
    assert (_runlock().owner_state(os.getpid(), rec["create_time"], rec["written_at"]) is False) is reclaimed
    assert (tmp_path / "qsleep.lock").exists() is (not reclaimed)
