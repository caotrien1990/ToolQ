# pyright: reportAttributeAccessIssue=false, reportOptionalMemberAccess=false, reportArgumentType=false, reportGeneralTypeIssues=false
"""Point 54: an explicit QSleep session must not consume the user's pause."""
import importlib.util
import json
import os
import sys
import types
from pathlib import Path

import pytest

from qsleep.ledger import session_pause

ROOT = Path(__file__).resolve().parents[1]


def _load(monkeypatch, tmp_path, name):
    fake_mode = types.ModuleType("mode_manager")
    fake_mode.job_running_snapshot = lambda: False
    fake_mode.set_mode = lambda *a, **k: {"ok": True, "mode": "low"}
    fake_runner = types.ModuleType("clm_qnight_runner")
    fake_runner.run_qsleep_loop = lambda n: {"ok": True, "paused": False}
    fake_runner._run_capture_tree = lambda *a, **k: (0, "", "", "")
    fake_shim = types.ModuleType("_qbackend_shim")
    fake_shim.require_local = lambda *a: None
    monkeypatch.setitem(sys.modules, "mode_manager", fake_mode)
    monkeypatch.setitem(sys.modules, "clm_qnight_runner", fake_runner)
    monkeypatch.setitem(sys.modules, "_qbackend_shim", fake_shim)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    path = ROOT / "qsleep" / "bin" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"point54_{name}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.LED.mkdir(parents=True, exist_ok=True)
    return module


def test_session_parks_resident_without_self_pausing(monkeypatch, tmp_path):
    session = _load(monkeypatch, tmp_path, "clm_qsleep_session")
    monkeypatch.setattr(sys, "argv", ["clm_qsleep_session.py"])
    seen = []
    def busy():
        seen.append((session.PAUSE.exists(), session.SESSION_PAUSE.exists()))
        return False
    session._qnight_busy = busy
    def run(limit):
        assert limit == 8
        assert not session.PAUSE.exists()
        assert session.SESSION_PAUSE.exists()
        seen.append("ran")
        return {"ok": True, "paused": False}
    session.runner.run_qsleep_loop = run
    assert session.main() == 0
    assert seen == [(True, True), "ran"]
    assert not session.PAUSE.exists()
    assert not session.SESSION_PAUSE.exists()


def test_existing_user_pause_blocks_without_mutation(monkeypatch, tmp_path):
    session = _load(monkeypatch, tmp_path, "clm_qsleep_session")
    monkeypatch.setattr(sys, "argv", ["clm_qsleep_session.py"])
    original = '{"source":"ui_pause"}'
    session.PAUSE.write_text(original, encoding="utf-8")
    with pytest.raises(RuntimeError, match="user QNight pause"):
        session.main()
    assert session.PAUSE.read_text(encoding="utf-8") == original
    assert not session.SESSION_PAUSE.exists()


def test_replaced_pause_is_preserved_and_session_aborts(monkeypatch, tmp_path):
    session = _load(monkeypatch, tmp_path, "clm_qsleep_session")
    monkeypatch.setattr(sys, "argv", ["clm_qsleep_session.py"])
    calls = []
    def busy():
        assert json.loads(session.PAUSE.read_text(encoding="utf-8"))["source"] == "qsleep_session"
        session.PAUSE.write_text('{"source":"ui_pause"}', encoding="utf-8")
        return False
    session._qnight_busy = busy
    session.mm.set_mode = lambda *a, **k: calls.append("mode")
    with pytest.raises(RuntimeError, match="ownership changed"):
        session.main()
    assert calls == []
    assert json.loads(session.PAUSE.read_text(encoding="utf-8"))["source"] == "ui_pause"
    assert not session.SESSION_PAUSE.exists()


def test_mode_failure_releases_only_owned_gates(monkeypatch, tmp_path):
    session = _load(monkeypatch, tmp_path, "clm_qsleep_session")
    monkeypatch.setattr(sys, "argv", ["clm_qsleep_session.py"])
    session.mm.set_mode = lambda *a, **k: {"ok": False, "error_name": "JOB_RUNNING"}
    with pytest.raises(RuntimeError, match="JOB_RUNNING"):
        session.main()
    assert not session.PAUSE.exists()
    assert not session.SESSION_PAUSE.exists()


def test_manual_pause_arriving_during_work_survives(monkeypatch, tmp_path):
    session = _load(monkeypatch, tmp_path, "clm_qsleep_session")
    monkeypatch.setattr(sys, "argv", ["clm_qsleep_session.py"])
    def run(_):
        session.PAUSE.write_text('{"source":"ui_pause"}', encoding="utf-8")
        return {"ok": True, "paused": True}
    session.runner.run_qsleep_loop = run
    assert session.main() == 75
    assert json.loads(session.PAUSE.read_text(encoding="utf-8"))["source"] == "ui_pause"
    assert not session.SESSION_PAUSE.exists()


def test_mid_mode_is_rejected_before_claim(monkeypatch, tmp_path):
    session = _load(monkeypatch, tmp_path, "clm_qsleep_session")
    monkeypatch.setattr(sys, "argv", ["clm_qsleep_session.py", "--mode", "mid"])
    with pytest.raises(SystemExit):
        session.main()
    assert not session.PAUSE.exists()
    assert not session.SESSION_PAUSE.exists()


def test_claim_exclusive_and_exact_release(tmp_path):
    path = tmp_path / "gate.json"
    owner = session_pause.claim(path)
    assert session_pause.active(path)
    with pytest.raises(FileExistsError):
        session_pause.claim(path)
    replacement = {**owner, "token": "other-owner"}
    path.write_text(json.dumps(replacement), encoding="utf-8")
    assert not session_pause.release(path, owner)
    assert path.exists()
    assert session_pause.release(path, replacement)


def test_stale_or_reused_pid_gate_reclaimed(monkeypatch, tmp_path):
    path = tmp_path / "gate.json"
    old = {"source": "qsleep_session", "pid": 12345,
           "create_time": 100.0, "token": "old"}
    path.write_text(json.dumps(old), encoding="utf-8")
    monkeypatch.setattr(session_pause, "process_create_time", lambda pid: 200.0)
    assert not session_pause.active(path)
    assert not path.exists()


def test_unreadable_gate_fails_closed(tmp_path):
    path = tmp_path / "gate.json"
    path.write_text("{", encoding="utf-8")
    assert session_pause.active(path)
    with pytest.raises(FileExistsError):
        session_pause.claim(path)
    assert path.read_text(encoding="utf-8") == "{"


def test_resident_honors_session_gate_and_user_pause(monkeypatch, tmp_path):
    resident = _load(monkeypatch, tmp_path, "clm_qnight_resident")
    assert not resident.qsleep_active()
    owner = session_pause.claim(resident.SESSION_PAUSE)
    assert resident.qsleep_active()
    assert session_pause.release(resident.SESSION_PAUSE, owner)
    resident.PAUSE.write_text('{"source":"ui_pause"}', encoding="utf-8")
    assert resident.qsleep_active()


def test_qnight_busy_uses_live_process_not_stale_state(monkeypatch, tmp_path):
    session = _load(monkeypatch, tmp_path, "clm_qsleep_session")
    state = session.LED / "qnight_state.json"
    state.write_text(json.dumps({"running": True, "pid": os.getpid()}), encoding="utf-8")
    assert session._qnight_busy()
    state.write_text(json.dumps({"running": True, "pid": 99999999}), encoding="utf-8")
    assert not session._qnight_busy()


def test_resident_refuses_launch_while_session_owns_gate(monkeypatch, tmp_path):
    resident = _load(monkeypatch, tmp_path, "clm_qnight_resident")
    owner = session_pause.claim(resident.SESSION_PAUSE)
    try:
        assert resident.run_qnight_low() is None
    finally:
        assert session_pause.release(resident.SESSION_PAUSE, owner)


def test_unknown_process_identity_keeps_gate(monkeypatch, tmp_path):
    path = tmp_path / "gate.json"
    owner = session_pause.claim(path)
    monkeypatch.setattr(session_pause, "process_create_time", lambda pid: None)
    monkeypatch.setattr(session_pause, "pid_exists", lambda pid: True)
    assert session_pause.active(path)
    assert path.exists()
    assert session_pause.release(path, owner)


def test_p5_launch_race_defers_without_false_failure(monkeypatch, tmp_path):
    resident = _load(monkeypatch, tmp_path, "clm_qnight_resident")
    common = types.ModuleType("clm_qnight_common")
    common.interactive_gate_active = lambda: False
    common.wait_interactive_hold = lambda: None
    monkeypatch.setitem(sys.modules, "clm_qnight_common", common)
    resident.qsleep_active = lambda: False
    resident.mm.job_running = lambda: False
    resident.distill_pending = lambda: 0
    resident.resume_pending = lambda: False
    resident.has_work = lambda: False
    resident.p5_coverage_pending = lambda: True
    resident.embed_slot_busy = lambda: False
    resident.run_qnight_low = lambda **kwargs: None
    assert resident.cycle() == "deferred(writer)"
