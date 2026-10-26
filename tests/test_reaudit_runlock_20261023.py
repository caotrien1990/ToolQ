"""WHY: lock age is not proof of a hung owner; I/O errors cannot grant ownership."""
import os
import time

import pytest

from clm_lib import runlock as rl


@pytest.mark.parametrize("reclaim_tree", [False, True])
def test_old_live_owner_is_not_killed_by_age(tmp_path, monkeypatch, reclaim_tree):
    monkeypatch.setattr(rl, "_LOCK_DIR", str(tmp_path))
    lock = tmp_path / "q_runlock_worker.lock"
    stamp = int(time.time()) - 10000
    content = f"76543|{stamp}"
    lock.write_text(content)
    os.utime(lock, (stamp, stamp))
    monkeypatch.setattr(rl, "_lock_holder_alive", lambda *a: True)
    monkeypatch.setattr(rl, "_birth_matches", lambda *a, **kw: True)
    attempts = []
    monkeypatch.setattr(rl.subprocess, "run", lambda *a, **kw: attempts.append(a))
    assert rl.acquire_singleton_lock("worker", stale_after_s=1, reclaim_tree=reclaim_tree) is None
    assert attempts == [], "only owner/watchdog with progress evidence may cancel work"
    assert lock.read_text() == content


@pytest.mark.parametrize("reclaim_tree", [False, True])
def test_io_failure_never_claims_singleton(tmp_path, monkeypatch, reclaim_tree):
    monkeypatch.setattr(rl, "_LOCK_DIR", str(tmp_path))
    def denied(*a, **kw):
        raise PermissionError("fixture denied")
    monkeypatch.setattr(rl.os, "open", denied)
    with pytest.raises(PermissionError, match="fixture denied"):
        rl.acquire_singleton_lock("worker", reclaim_tree=reclaim_tree)


@pytest.mark.parametrize("alive,born,expected", [
    (False, 900., False), (True, 1100., False),
    (True, 900., True), (None, None, True),
])
def test_apply_pause_checks_original_owner_not_reused_pid(tmp_path, monkeypatch,
                                                        alive, born, expected):
    """WHY: dead/reused owners cannot suppress distill until TTL; unknown stays bounded."""
    import json
    from clm_lib import qnight_apply_pause as pause
    (tmp_path / pause.FLAG_NAME).write_text(json.dumps(
        dict(pid=43210, started_at=1000., ttl_sec=1800)))
    monkeypatch.setattr(rl, "pid_state", lambda pid: alive)
    monkeypatch.setattr(rl, "_birth_probe", lambda: lambda pid: born)
    assert pause.apply_active(tmp_path, now=1200.) is expected


@pytest.mark.parametrize("program", [
    "clm_librarian_distill.py", "clm_rag_chunks_reconcile.py",
])
def test_acquired_audit_identifies_program_even_when_lock_family_is_distill(
        tmp_path, monkeypatch, program):
    """WHY: a family name/Python exe alone cannot attribute a blocked PID to its job."""
    import json
    from pathlib import Path
    monkeypatch.setattr(rl, "_LOCK_DIR", str(tmp_path))
    monkeypatch.setattr(rl.sys, "argv", [str(tmp_path / program), "--secret=do-not-log"])
    monkeypatch.setattr(rl, "_birth_probe", lambda: lambda pid: 1234.5)
    callbacks = []
    monkeypatch.setattr(rl.atexit, "register", callbacks.append)
    lock = rl.acquire_singleton_lock("distill")
    assert lock is not None
    content = Path(lock).read_text()
    assert len(content.split("|")) == 2, "diagnostics must not change the exclusion wire format"
    line = (tmp_path / "runlock_audit.log").read_text(encoding="utf-8")
    assert "name=distill ACQUIRED" in line
    assert "--secret" not in line
    provenance = json.loads(line.split(" provenance=", 1)[1])
    assert provenance == {
        "pid": os.getpid(), "create_time": 1234.5,
        "program": str(tmp_path / program), "executable": rl.sys.executable,
    }
    callbacks[0]()


def test_audit_program_survives_unknown_birth_and_escapes_newlines(tmp_path, monkeypatch):
    """WHY: an unavailable birth probe must not erase program evidence or inject log rows."""
    import json
    monkeypatch.setattr(rl, "_LOCK_DIR", str(tmp_path))
    monkeypatch.setattr(rl.sys, "argv", [str(tmp_path / 'code"\njob.py'), "private-argument"])
    def denied(pid):
        raise PermissionError("birth denied")
    monkeypatch.setattr(rl, "_birth_probe", lambda: denied)
    rl._audit("distill", "ACQUIRED")
    lines = (tmp_path / "runlock_audit.log").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    provenance = json.loads(lines[0].split(" provenance=", 1)[1])
    assert provenance["create_time"] is None
    assert provenance["program"] == str(tmp_path / 'code"\njob.py')
    assert "private-argument" not in lines[0]


@pytest.mark.parametrize("argv", [[], [""], ["-c"], ["-m"]])
def test_audit_unknown_entrypoint_does_not_guess_cwd_as_program(tmp_path, monkeypatch, argv):
    """WHY: shell/module sentinels are not a proven program path."""
    import json
    monkeypatch.setattr(rl, "_LOCK_DIR", str(tmp_path))
    monkeypatch.setattr(rl.sys, "argv", argv)
    monkeypatch.setattr(rl, "_birth_probe", lambda: None)
    rl._audit("distill", "ACQUIRED")
    line = (tmp_path / "runlock_audit.log").read_text(encoding="utf-8")
    provenance = json.loads(line.split(" provenance=", 1)[1])
    assert provenance["program"] is None
    assert provenance["create_time"] is None
