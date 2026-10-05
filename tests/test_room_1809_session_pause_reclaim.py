# pyright: reportAttributeAccessIssue=false, reportOptionalMemberAccess=false, reportArgumentType=false, reportGeneralTypeIssues=false
"""Room 1809 / point 54: a hard-killed QSleep session must not park QNight forever.

The session borrows qnight_pause.json (claim) while the running pass drains. A
kill in that window skips its finally, and the resident plus the next session
both asked PAUSE.exists(): QNight stayed parked and every later session refused
until someone resumed by hand. pause_active() reclaims only a claim that
session_pause itself published; every other pause keeps blocking.
"""
import importlib.util
import json
import subprocess
import sys
import types
from pathlib import Path

import pytest

from qsleep.ledger import session_pause

ROOT = Path(__file__).resolve().parents[1]
_DEAD_PID = 424242


def _load(monkeypatch, tmp_path, name, path=None):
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
    path = path or ROOT / "qsleep" / "bin" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"room1809_{name}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.LED.mkdir(parents=True, exist_ok=True)
    return module


def _kill_owner(monkeypatch):
    """_DEAD_PID is gone; every other pid keeps its real identity."""
    born, exists = session_pause.process_create_time, session_pause.pid_exists
    monkeypatch.setattr(session_pause, "process_create_time",
                        lambda pid: None if pid == _DEAD_PID else born(pid))
    monkeypatch.setattr(session_pause, "pid_exists",
                        lambda pid: False if pid == _DEAD_PID else exists(pid))


def _leave_killed_claim(path):
    claim = {"source": session_pause.SESSION_SOURCE, "pid": _DEAD_PID,
             "create_time": 100.0, "token": "killed-mid-drain"}
    path.write_text(json.dumps(claim, sort_keys=True), encoding="utf-8")


_RESIDENT_PATH = "qsleep/bin/clm_qnight_resident.py"
# The pre-fix resident gated on the bare existence of the pause file. That literal
# IS the identity of the pre-fix bytes, so this control locates its own revision by
# it -- never by a moving ref. Pinning HEAD made the test pass only while the fix
# was unstaged: it failed the moment its own layer landed.
_PREFIX_MARKER = "if PAUSE.exists():"


def _prefix_resident_source():
    """Newest revision of the resident whose bytes still carry the pre-fix gate.

    Returns (sha, source), or None when no such revision is reachable (shallow or
    grafted clone) so the control skips with a reason instead of passing blind.
    """
    log = subprocess.run(["git", "log", "--format=%H", "--", _RESIDENT_PATH],
                         cwd=ROOT, capture_output=True, text=True,
                         encoding="utf-8", errors="replace")
    if log.returncode != 0:
        return None
    for sha in (line.strip() for line in log.stdout.splitlines() if line.strip()):
        blob = subprocess.run(["git", "show", "%s:%s" % (sha, _RESIDENT_PATH)],
                              cwd=ROOT, capture_output=True, text=True,
                              encoding="utf-8", errors="replace")
        if blob.returncode == 0 and _PREFIX_MARKER in blob.stdout:
            return sha, blob.stdout
    return None


def test_head_resident_stays_parked_on_a_killed_session_claim(monkeypatch, tmp_path):
    """Positive control: the pre-fix qsleep_active() asks PAUSE.exists(), so the same
    dead claim the fixed resident reclaims parks it on every poll."""
    if not (ROOT / ".git").exists():
        pytest.skip("needs a git checkout of ToolQ")
    found = _prefix_resident_source()
    if found is None:
        pytest.skip("no reachable revision of %s still carries %r (shallow clone?)"
                    % (_RESIDENT_PATH, _PREFIX_MARKER))
    _sha, src = found
    assert _PREFIX_MARKER in src
    head_copy = tmp_path / "head" / "clm_qnight_resident.py"
    head_copy.parent.mkdir()
    head_copy.write_text(src, encoding="utf-8")
    resident = _load(monkeypatch, tmp_path, "clm_qnight_resident", head_copy)
    _kill_owner(monkeypatch)
    _leave_killed_claim(resident.PAUSE)
    for _ in range(3):
        assert resident.qsleep_active() is True
    assert resident.PAUSE.exists()


def test_killed_session_claim_is_reclaimed_and_the_resident_resumes(monkeypatch, tmp_path):
    resident = _load(monkeypatch, tmp_path, "clm_qnight_resident")
    _kill_owner(monkeypatch)
    _leave_killed_claim(resident.PAUSE)
    _leave_killed_claim(resident.SESSION_PAUSE)
    assert resident.qsleep_active() is False
    assert not resident.PAUSE.exists()
    assert not resident.SESSION_PAUSE.exists()


def test_next_session_runs_after_a_killed_one(monkeypatch, tmp_path):
    session = _load(monkeypatch, tmp_path, "clm_qsleep_session")
    monkeypatch.setattr(sys, "argv", ["clm_qsleep_session.py"])
    _kill_owner(monkeypatch)
    _leave_killed_claim(session.PAUSE)
    _leave_killed_claim(session.SESSION_PAUSE)
    session._qnight_busy = lambda: False
    assert session.main() == 0
    assert not session.PAUSE.exists()
    assert not session.SESSION_PAUSE.exists()


@pytest.mark.parametrize("text", [
    '{"source":"ui_pause"}',
    '{"paused_at": "2026-09-23T00:00:00+00:00", "source": "a_council_auto"}',
    # Owner fields alone do not make a pause reclaimable; only the session source does.
    json.dumps({"source": "ops_qpause", "pid": _DEAD_PID, "create_time": 100.0, "token": "x"}),
    '{"source":"qsleep_session"}',
    "[]",
    "{",
])
def test_every_other_pause_still_parks_without_mutation(monkeypatch, tmp_path, text):
    resident = _load(monkeypatch, tmp_path, "clm_qnight_resident")
    _kill_owner(monkeypatch)
    resident.PAUSE.write_text(text, encoding="utf-8")
    assert resident.qsleep_active() is True
    assert resident.PAUSE.read_text(encoding="utf-8") == text


def test_live_session_claim_still_parks(monkeypatch, tmp_path):
    resident = _load(monkeypatch, tmp_path, "clm_qnight_resident")
    owner = session_pause.claim(resident.PAUSE)
    try:
        assert resident.qsleep_active() is True
        assert json.loads(resident.PAUSE.read_text(encoding="utf-8")) == owner
    finally:
        assert session_pause.release(resident.PAUSE, owner)


def test_the_source_claim_writes_is_the_one_pause_active_reclaims(monkeypatch, tmp_path):
    """Producer and matcher bind through SESSION_SOURCE: a claim published by
    claim() whose pid was reused is reclaimed, not kept as a user pause."""
    path = tmp_path / "qnight_pause.json"
    owner = session_pause.claim(path)
    assert owner["source"] == session_pause.SESSION_SOURCE
    monkeypatch.setattr(session_pause, "process_create_time",
                        lambda pid: owner["create_time"] + 5.0)
    assert session_pause.pause_active(path) is False
    assert not path.exists()


def test_user_pause_landing_during_the_reclaim_survives(monkeypatch, tmp_path):
    """pause_active reads the file, then active() reads it again before it
    releases. A user pause published between the two reads must win."""
    path = tmp_path / "qnight_pause.json"
    _kill_owner(monkeypatch)
    _leave_killed_claim(path)
    real_active = session_pause.active
    user = '{"source":"ui_pause"}'

    def racing(p):
        p.write_text(user, encoding="utf-8")
        return real_active(p)
    monkeypatch.setattr(session_pause, "active", racing)
    assert session_pause.pause_active(path) is True
    assert path.read_text(encoding="utf-8") == user


def test_missing_pause_is_not_a_pause(tmp_path):
    assert session_pause.pause_active(tmp_path / "qnight_pause.json") is False
