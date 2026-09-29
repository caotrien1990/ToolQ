"""runlock readers vs a holder PID that another process reused (FIX_TOOLQ_1809 R1).

A runlock file is "<pid>|<int(time.time())>", written by its holder after the
holder was born, so a live PID born after epoch + 1 is a DIFFERENT process that
picked up a dead holder's number. acquire_singleton_lock, foreign_writer_running
and qnight_phase_running asked the bare _pid_alive (on NT: "is a python*.exe
image on this PID"): a dead holder's PID reused by an unrelated python -- common
right after a reboot -- read as a live writer, every writer deferred, and past
TTL + grace the lock taker ran taskkill /F on that unrelated process. A *.running
flag names its owner's create_time, so the same reuse read as a busy qnight phase.

The birth decides only when it proves something: an unreadable birth, a legacy
"<pid>" lock or an implausible epoch keeps the holder alive (fail closed), as
before.
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

import clm_lib.runlock as rl  # noqa: E402

HOLDER = 999999


@pytest.fixture
def lockdir(tmp_path, monkeypatch):
    """Locks under tmp_path/locks; qnight flags then resolve to tmp_path/qsleep/ledger."""
    d = tmp_path / "locks"
    d.mkdir()
    monkeypatch.setattr(rl, "_LOCK_DIR", str(d))
    return d


@pytest.fixture
def kills(monkeypatch):
    """Every taskkill attempt is recorded and refused: no test here may kill."""
    calls = []

    def refuse(*args, **kwargs):
        calls.append(args)
        raise AssertionError("taskkill must not run")

    monkeypatch.setattr(rl.subprocess, "run", refuse)
    return calls


@pytest.fixture
def alive(monkeypatch):
    """The pid half of the question: every holder PID is a live python."""
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: True)


def _born(monkeypatch, value):
    monkeypatch.setattr(rl, "_BIRTH", lambda pid: value)


def _lock(d, text, name="fw", age=None):
    p = d / ("q_runlock_%s.lock" % name)
    p.write_text(text, encoding="utf-8")
    if age is not None:
        old = time.time() - age
        os.utime(p, (old, old))
    return p


def _flag(tmp_path, record, job="metadata"):
    led = tmp_path / "qsleep" / "ledger"
    led.mkdir(parents=True, exist_ok=True)
    text = record if isinstance(record, str) else json.dumps(record)
    (led / (job + ".running")).write_text(text, encoding="utf-8")


def _audit(monkeypatch):
    actions = []
    real = rl._audit

    def capture(name, action):
        actions.append(action)
        real(name, action)

    monkeypatch.setattr(rl, "_audit", capture)
    return actions


def test_a_reused_pid_on_a_fresh_lock_is_reclaimed_as_dead(lockdir, kills, alive, monkeypatch):
    epoch = int(time.time()) - 100
    lk = _lock(lockdir, "%d|%d" % (HOLDER, epoch))
    _born(monkeypatch, epoch + 50.0)
    actions = _audit(monkeypatch)
    got = rl.acquire_singleton_lock("fw")
    assert got is not None and Path(got) == lk
    assert lk.read_text(encoding="utf-8").split("|", 1)[0] == str(os.getpid())
    assert any(a.startswith("RECLAIM dead-lock pid=%d " % HOLDER) and "reclaim_reason=dead_pid" in a
               for a in actions), actions
    assert not kills


def test_a_reused_pid_past_ttl_and_grace_is_reclaimed_never_killed(lockdir, kills, alive, monkeypatch):
    monkeypatch.setenv("CLM_RECLAIM_GRACE_S", "0")
    epoch = int(time.time()) - 10000
    lk = _lock(lockdir, "%d|%d" % (HOLDER, epoch), age=10000)
    _born(monkeypatch, time.time() - 60.0)
    actions = _audit(monkeypatch)
    got = rl.acquire_singleton_lock("fw", stale_after_s=60)
    assert got is not None and Path(got) == lk
    assert not kills
    assert not any("hung-lock" in a for a in actions), actions
    assert any(a.startswith("RECLAIM dead-lock-stale pid=%d " % HOLDER) for a in actions), actions


@pytest.mark.parametrize("born_after_claim, reused", [
    (-5.0, False),   # born before it wrote the lock: the holder itself
    (0.5, False),    # born inside the claim second: int() truncated the write time
    (0.999, False),
    (1.5, True),     # born after the claim second closed: another process
    (50.0, True),
])
def test_the_claim_second_bounds_the_holder_birth(lockdir, kills, alive, monkeypatch,
                                                  born_after_claim, reused):
    epoch = int(time.time()) - 100
    lk = _lock(lockdir, "%d|%d" % (HOLDER, epoch))
    _born(monkeypatch, epoch + born_after_claim)
    actions = _audit(monkeypatch)
    got = rl.acquire_singleton_lock("fw")
    assert (got is not None) is reused, actions
    if not reused:
        assert lk.read_text(encoding="utf-8") == "%d|%d" % (HOLDER, epoch)
        assert any(a.startswith("SKIP live-lock pid=%d " % HOLDER) for a in actions), actions
    assert not kills


UNPROVABLE = pytest.mark.parametrize("text, born", [
    ("%d|{epoch}" % HOLDER, None),    # birth unreadable
    ("%d" % HOLDER, "now"),           # legacy lock: no claim time
    ("%d|x" % HOLDER, "now"),         # garbled claim time
    ("%d|0" % HOLDER, "now"),         # no plausible claim time
], ids=["birth-unreadable", "legacy-lock", "garbled-epoch", "zero-epoch"])


def _unprovable_lock(d, monkeypatch, text, born, name="fw"):
    lk = _lock(d, text.replace("{epoch}", str(int(time.time()) - 100)), name=name)
    _born(monkeypatch, time.time() if born == "now" else None)
    return lk


@UNPROVABLE
def test_an_unprovable_birth_keeps_the_holder(lockdir, kills, alive, monkeypatch, text, born):
    lk = _unprovable_lock(lockdir, monkeypatch, text, born)
    assert rl.acquire_singleton_lock("fw") is None
    assert lk.exists()
    assert not kills


@UNPROVABLE
def test_an_unprovable_birth_keeps_a_foreign_writer(lockdir, alive, monkeypatch, text, born):
    # acquire_singleton_lock parses the epoch before it asks; foreign_writer_running
    # hands the raw text on, so only this reader reaches the garbled-epoch branch.
    _unprovable_lock(lockdir, monkeypatch, text, born, name="vector")
    assert rl.foreign_writer_running("distill") == "vector (pid=%d)" % HOLDER


def test_foreign_writer_skips_a_reused_pid_and_reports_its_holder(lockdir, alive, monkeypatch):
    epoch = int(time.time()) - 100
    _lock(lockdir, "%d|%d" % (HOLDER, epoch), name="vector")
    _born(monkeypatch, epoch + 50.0)
    assert rl.foreign_writer_running("distill") is None
    _born(monkeypatch, epoch - 5.0)
    assert rl.foreign_writer_running("distill") == "vector (pid=%d)" % HOLDER
    _born(monkeypatch, None)
    assert rl.foreign_writer_running("distill") == "vector (pid=%d)" % HOLDER


@pytest.mark.parametrize("create_time, started, busy", [
    (1000.0, 1010.0, True),    # the owner itself
    (900.0, 910.0, False),     # the owner was born earlier: its PID was reused
    (1100.0, 1110.0, False),   # born later than the live PID: still another process
    (None, 1010.0, True),      # birth unread at write: started bounds it
    (None, 990.0, False),      # the live PID was born after the flag was written
    (None, None, True),        # nothing to compare: fail closed
    (0.0, None, True),         # an implausible stamp proves nothing: fail closed
    ("x", None, True),         # a garbled stamp proves nothing: fail closed
], ids=["owner", "reused-older", "reused-newer", "started-bounds", "started-reused", "no-stamps",
        "zero-stamp", "garbled-stamp"])
def test_a_qnight_flag_owner_is_matched_by_birth(lockdir, alive, monkeypatch, tmp_path,
                                                 create_time, started, busy):
    _born(monkeypatch, 1000.0)
    _flag(tmp_path, {"pid": HOLDER, "job": "metadata", "create_time": create_time,
                     "owner_token": "t", "started": started})
    want = "metadata (pid=%d)" % HOLDER
    assert rl.qnight_phase_running() == (want if busy else None)
    assert rl.foreign_writer_running("distill") == ("qnight phase " + want if busy else None)


@pytest.mark.parametrize("record", [{"job": "metadata", "started": 1.0}, "1759000000.0"],
                         ids=["json-without-pid", "legacy-timestamp"])
def test_a_flag_without_an_owner_pid_still_falls_back_to_its_mtime(lockdir, alive, monkeypatch,
                                                                   tmp_path, record):
    _born(monkeypatch, 1000.0)
    _flag(tmp_path, record)
    assert rl.qnight_phase_running() == "metadata (no pid, fresh)"


def test_owner_state_keeps_its_birth_rule(monkeypatch):
    monkeypatch.setattr(rl, "pid_state", lambda pid: True)
    _born(monkeypatch, 1000.0)
    assert rl.owner_state(HOLDER, create_time=1000.0) is True
    assert rl.owner_state(HOLDER, create_time=900.0) is False
    assert rl.owner_state(HOLDER, written_at=1010.0) is True
    assert rl.owner_state(HOLDER, written_at=990.0) is False
    _born(monkeypatch, None)
    assert rl.owner_state(HOLDER, create_time=900.0) is True
    monkeypatch.setattr(rl, "pid_state", lambda pid: None)
    assert rl.owner_state(HOLDER, create_time=900.0) is None


# --- no mock on the probe or on _pid_alive: the OS dates a real live python ---

real_nt = pytest.mark.skipif(os.name != "nt", reason="the python-image liveness probe is NT-only")


@pytest.fixture
def child():
    """A live python that no lock or flag names: the process that reused the PID."""
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
    try:
        yield proc
    finally:
        proc.kill()
        proc.wait(timeout=30)


def _real_birth(monkeypatch, pid):
    monkeypatch.setattr(rl, "_BIRTH", None)  # bind the install's process_identity afresh
    probe = rl._birth_probe()
    born = probe(pid) if probe is not None else None
    if born is None:
        pytest.skip("process birth time is not inspectable here")
    assert born is not None  # pytest.skip raises; pyright does not read it as NoReturn
    return born


@real_nt
@pytest.mark.parametrize("claim_after_birth, reused", [(-100, True), (0, False), (5, False)])
def test_a_real_live_reuser_of_a_lock_pid_is_told_apart_by_its_birth(lockdir, kills, monkeypatch, child,
                                                                     claim_after_birth, reused):
    born = _real_birth(monkeypatch, child.pid)
    lk = _lock(lockdir, "%d|%d" % (child.pid, int(born) + claim_after_birth))
    got = rl.acquire_singleton_lock("fw")
    assert (got is not None) is reused, (born, lk.read_text(encoding="utf-8"))
    assert not kills
    assert child.poll() is None


@real_nt
@pytest.mark.parametrize("create_offset, busy", [(0.0, True), (-100.0, False)])
def test_a_real_live_reuser_of_a_flag_pid_is_not_a_busy_phase(lockdir, monkeypatch, tmp_path, child,
                                                              create_offset, busy):
    born = _real_birth(monkeypatch, child.pid)
    _flag(tmp_path, {"pid": child.pid, "job": "metadata", "create_time": born + create_offset,
                     "owner_token": "t", "started": born + 1.0})
    assert rl.qnight_phase_running() == ("metadata (pid=%d)" % child.pid if busy else None)
