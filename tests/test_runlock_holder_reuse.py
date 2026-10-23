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


# R2: qsleep keeps its liveness reader, but shares runlock's birth evidence.
@pytest.fixture
def qsleep_common(tmp_path, monkeypatch):
    import importlib.util

    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    # Imports may add install paths; restore the caller's path after each test.
    monkeypatch.setattr(sys, "path", list(sys.path))
    name = "_r2_holder_reuse_common"
    spec = importlib.util.spec_from_file_location(
        name, ROOT / "qsleep" / "bin" / "clm_qnight_common.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "_proc_alive", lambda pid: True)
    _born(monkeypatch, None)  # No test may fall through to a live birth probe.
    assert module.HOME == tmp_path
    return module


@pytest.mark.parametrize("suffix, epoch, born, busy", [
    ("|1000", 1000, 1002.0, False),
    ("|1000", 1000, 990.0, True),
    ("|1000", 1000, 1000.9, True),
    ("|1000", 1000, 1001.0005, True),
    ("|1000", 1000, None, True),
    ("", None, 2000.0, True),
    ("|x", None, 2000.0, True),
    ("|0", 0, 2000.0, True),
    ("|-1", -1, 2000.0, True),
], ids=["reused", "owner", "claim-second", "tolerance", "birth-unreadable",
        "legacy", "garbled-epoch", "zero-epoch", "negative-epoch"])
def test_qsleep_and_runlock_agree_on_a_lock_holder(
    qsleep_common, tmp_path, monkeypatch, suffix, epoch, born, busy
):
    """A live reused PID must not block either bridge; unknown birth stays busy."""
    common = qsleep_common
    text = str(HOLDER) + suffix
    path = _lock(tmp_path, text, name="folder_watcher")
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: True)
    _born(monkeypatch, born)
    want = "folder_watcher(pid=%d)" % HOLDER if busy else None
    assert common.runlock_writer_running("metadata", tmp_path) == want
    assert common.other_job_running("metadata", ledger=tmp_path, lock_dir=tmp_path) == want
    assert (common.runlock_writer_running("metadata", tmp_path) is not None) == (
        rl._lock_holder_alive(HOLDER, epoch)
    )
    assert path.read_text(encoding="utf-8") == text


@pytest.mark.parametrize("record, busy", [
    ({"create_time": 1000.0}, True),
    ({"create_time": 1000.0005}, True),
    ({"create_time": 999.9995}, True),
    ({"create_time": 900.0}, False),
    ({"create_time": 1100.0}, False),
    ({"started": 999.0}, False),
    ({"started": 999.9995}, True),
    ({"started": 1010.0}, True),
    ({}, True),
    ({"create_time": 0}, True),
    ({"create_time": "x"}, True),
], ids=["owner", "tolerance-newer", "tolerance-older", "reused-older",
        "reused-newer", "started-reused", "started-tolerance", "started-owner",
        "no-stamps", "zero-stamp", "garbled-stamp"])
def test_qsleep_flag_birth_uses_create_time_or_started(
    qsleep_common, tmp_path, monkeypatch, record, busy
):
    _born(monkeypatch, 1000.0)
    path = tmp_path / "metadata.running"
    text = json.dumps({"pid": HOLDER, **record})
    path.write_text(text, encoding="utf-8")
    assert qsleep_common.other_job_running(
        "rerank", ledger=tmp_path, lock_dir=tmp_path
    ) == ("metadata" if busy else None)
    assert path.read_text(encoding="utf-8") == text


@pytest.mark.parametrize("record, busy", [
    ({"pid": HOLDER, "create_time": 900.0, "written_at": 1010.0}, False),
    ({"pid": HOLDER, "create_time": 1000.0, "written_at": 1010.0}, True),
    ({"pid": HOLDER, "written_at": 990.0}, False),
    ({"pid": HOLDER, "written_at": 1010.0}, True),
    ({"pid": HOLDER}, True),
    ({}, True),
], ids=["reused", "owner", "written-reused", "written-owner", "no-stamps", "no-pid"])
def test_qsleep_lock_birth_uses_written_at_and_keeps_unknown_owners(
    qsleep_common, tmp_path, monkeypatch, record, busy
):
    _born(monkeypatch, 1000.0)
    path = tmp_path / "qsleep.lock"
    text = json.dumps(record)
    path.write_text(text, encoding="utf-8")
    assert qsleep_common.other_job_running(
        "metadata", ledger=tmp_path, lock_dir=tmp_path
    ) == ("qsleep" if busy else None)
    assert path.read_text(encoding="utf-8") == text


@pytest.mark.parametrize("born, busy", [(1002.0, False), (990.0, True), (None, True)],
                         ids=["reused", "owner", "birth-unreadable"])
def test_qsleep_embed_liveness_does_not_override_birth_evidence(
    qsleep_common, tmp_path, monkeypatch, born, busy
):
    _born(monkeypatch, born)
    monkeypatch.setattr(qsleep_common, "_embed_owner_alive", lambda pid: True)
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": HOLDER, "started": 1000.0}), encoding="utf-8"
    )
    assert qsleep_common.other_job_running(
        "metadata", ledger=tmp_path, lock_dir=tmp_path
    ) == ("embed" if busy else None)


@pytest.mark.parametrize("failure", ["import", "call"])
def test_qsleep_birth_errors_keep_the_writer_busy(
    qsleep_common, tmp_path, monkeypatch, failure
):
    """Failure to consult the shared rule is not evidence of a dead holder."""
    import builtins

    _lock(tmp_path, "%d|1000" % HOLDER, name="folder_watcher")
    if failure == "import":
        real_import = builtins.__import__

        def fail_import(name, *args, **kwargs):
            if name == "clm_lib.runlock":
                raise ImportError("birth rule unavailable")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fail_import)
    else:
        def fail_birth(*args, **kwargs):
            raise RuntimeError("birth probe unavailable")

        monkeypatch.setattr(rl, "_birth_matches", fail_birth)
    assert qsleep_common.runlock_writer_running(
        "metadata", tmp_path
    ) == "folder_watcher(pid=%d)" % HOLDER


@pytest.mark.parametrize("answer, gone", [(False, True), (True, False), (None, False), (0, False)])
def test_qsleep_delegates_birth_evidence_without_reinterpreting_unknown(
    qsleep_common, monkeypatch, answer, gone
):
    calls = []

    def birth(pid, create_time, written_at):
        calls.append((pid, create_time, written_at))
        return answer

    monkeypatch.setattr(rl, "_birth_matches", birth)
    assert qsleep_common._birth_gone(HOLDER, 1000.0, 1010.0) is gone
    assert calls == [(HOLDER, 1000.0, 1010.0)]


@pytest.mark.parametrize("text, pid", [
    ('{"pid": 123, "started": 1000}', 123),
    ('{"pid": "123"}', 123),
    ('{"pid": null}', None),
    ('{"started": 1000}', None),
    ('{"pid": "bad"}', None),
    ('{broken', None),
    ('1000.0', None),
    ('', None),
])
def test_qsleep_flag_pid_compatibility_and_single_snapshot(
    qsleep_common, tmp_path, monkeypatch, text, pid
):
    path = tmp_path / "metadata.running"
    path.write_text(text, encoding="utf-8")
    real_read = Path.read_text
    reads = []

    def counted_read(self, *args, **kwargs):
        if self == path:
            reads.append(self)
        return real_read(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", counted_read)
    assert qsleep_common._flag_owner(path)[0] == pid
    assert reads == [path]
    reads.clear()
    assert qsleep_common._flag_pid(path) == pid
    assert reads == [path]


# R3: the sweep and both flag claimers consult the same birth evidence.
def _r3_load(monkeypatch, name, relative):
    import importlib.util

    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("record, alive, born, gone", [
    ({"pid": HOLDER}, False, None, True),
    ({"pid": HOLDER, "create_time": 900.0}, True, 1000.0, True),
    ({"pid": HOLDER, "started_at": 900.0}, True, 1000.0, True),
    ({"pid": HOLDER, "create_time": 1000.0}, True, 1000.0, False),
    ({"pid": HOLDER}, True, 1000.0, False),
    ({"pid": HOLDER, "started": 900.0}, True, None, False),
    ({"pid": True, "started": 1}, False, 1000.0, False),
    ({"pid": 0}, False, 1000.0, False),
    ({"pid": -1}, False, 1000.0, False),
    ({"pid": "x"}, False, 1000.0, False),
    ({}, False, 1000.0, False),
    ({"pid": str(HOLDER), "started": 900.0}, True, 1000.0, True),
    ({"pid": HOLDER, "started": 1100.0, "started_at": 900.0}, True, 1000.0, False),
], ids=["dead", "reused-birth", "legacy-started-at", "owner", "no-stamp",
        "unknown-birth", "bool-pid", "zero-pid", "negative-pid", "bad-pid",
        "no-pid", "string-pid", "started-wins"])
def test_flag_holder_gone_requires_evidence(qsleep_common, monkeypatch, record, alive, born, gone):
    monkeypatch.setattr(qsleep_common, "_proc_alive", lambda pid: alive)
    _born(monkeypatch, born)
    assert qsleep_common._flag_holder_gone(record) is gone


@pytest.mark.parametrize("record, born, old, removed", [
    ({"pid": HOLDER, "create_time": 900.0}, 1000.0, False, True),
    ({"pid": HOLDER, "create_time": 1000.0}, 1000.0, True, False),
    ({"pid": HOLDER, "started": 900.0}, None, True, False),
    ({"pid": HOLDER, "started_at": 900.0}, 1000.0, False, True),
    ({}, 1000.0, True, True),
    ({}, 1000.0, False, False),
], ids=["reused", "old-live-owner", "unknown-birth", "legacy-bm25", "old-no-pid", "fresh-no-pid"])
def test_runner_sweep_reclaims_only_gone_flag_holders(
    qsleep_common, monkeypatch, tmp_path, record, born, old, removed
):
    monkeypatch.setitem(sys.modules, "clm_qnight_common", qsleep_common)
    runner = _r3_load(monkeypatch, "_r3_runner", "qsleep/bin/clm_qnight_runner.py")
    _born(monkeypatch, born)
    path = tmp_path / "bm25.running"
    text = json.dumps(record)
    path.write_text(text, encoding="utf-8")
    if old:
        os.utime(path, (time.time() - 3600, time.time() - 3600))
    runner._sweep_orphan_flags(tmp_path)
    assert path.exists() is not removed
    if not removed:
        assert path.read_text(encoding="utf-8") == text


@pytest.mark.parametrize("stamp_key", ["started", "started_at"])
@pytest.mark.parametrize("cleanup_owner", ["self", "reused", "live"])
def test_bm25_reclaims_reused_flags_and_cleanup_respects_the_holder(
    qsleep_common, monkeypatch, tmp_path, capsys, stamp_key, cleanup_owner
):
    import sqlite3
    from types import SimpleNamespace

    monkeypatch.setitem(sys.modules, "clm_qnight_common", qsleep_common)
    monkeypatch.setitem(sys.modules, "_qbackend_shim", SimpleNamespace(require_local=lambda *a, **k: None))

    def forbidden_kill():
        pytest.fail("the claim test must not release a model")

    monkeypatch.setitem(sys.modules, "mode_manager", SimpleNamespace(kill_llama=forbidden_kill))
    rerank = _r3_load(monkeypatch, "_r3_rerank", "qsleep/bin/clm_assist_rerank.py")
    flag = tmp_path / "bm25.running"
    flag.write_text(json.dumps({"pid": HOLDER, stamp_key: 1000.0}), encoding="utf-8")
    _born(monkeypatch, 2000.0)
    monkeypatch.setattr(rerank, "LEDGER", tmp_path)
    monkeypatch.setattr(rerank, "FLAG", flag)
    monkeypatch.setattr(rerank, "_log", lambda *a: None)
    monkeypatch.setattr(rerank, "_progress", lambda *a: None)
    monkeypatch.setattr(rerank, "_model_ready", lambda *a: (True, ""))
    monkeypatch.setattr(rerank, "qpause_requested", lambda: False)
    monkeypatch.setattr(rerank, "other_job_running",
                        lambda job: qsleep_common.other_job_running(job, ledger=tmp_path, lock_dir=tmp_path))
    claimed = []

    def score(*args):
        claimed.append(json.loads(flag.read_text(encoding="utf-8")))
        if cleanup_owner != "self":
            flag.write_text(json.dumps({
                "pid": HOLDER, "started": 1000.0 if cleanup_owner == "reused" else 3000.0,
            }), encoding="utf-8")
        return 0.75

    monkeypatch.setattr(rerank, "score_one", score)
    db = tmp_path / "librarian.db"
    with sqlite3.connect(db) as con:
        con.execute("CREATE TABLE distilled_points (id INTEGER PRIMARY KEY, subject TEXT, point TEXT, "
                    "evidence_snippet TEXT, assist_score REAL, deleted_at TEXT)")
        con.execute("INSERT INTO distilled_points VALUES (1, 's', 'p', 'e', NULL, '')")
    monkeypatch.setattr(sys, "argv", ["clm_assist_rerank.py", "--limit", "1", "--db", str(db)])
    rerank.main()
    result = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert result["ok"] is True and result["scored"] == 1
    assert "race_lost_at_claim" not in result and "skipped" not in result
    assert len(claimed) == 1 and claimed[0]["pid"] == os.getpid()
    assert claimed[0]["started"] == claimed[0]["started_at"]
    assert isinstance(claimed[0]["started"], (int, float))
    assert flag.exists() is (cleanup_owner == "live")
    if flag.exists():
        assert json.loads(flag.read_text(encoding="utf-8"))["pid"] == HOLDER


@pytest.mark.parametrize("record, born, acquired", [
    ({"create_time": 900.0, "started": 1010.0}, 1000.0, True),
    ({"create_time": 1000.0, "started": 1010.0}, 1000.0, False),
    ({"started": 900.0}, 1000.0, True),
    ({"started": 900.0}, None, False),
    ({}, 1000.0, False),
], ids=["reused-birth", "owner", "reused-started", "unknown-birth", "no-stamps"])
def test_semantic_slot_uses_common_birth_evidence(
    qsleep_common, monkeypatch, tmp_path, record, born, acquired
):
    from types import SimpleNamespace

    semantic = _r3_load(monkeypatch, "_r3_semantic", "bin/clm_semantic_embed.py")
    flag = tmp_path / "embed.running"
    text = json.dumps({"pid": HOLDER, **record})
    flag.write_text(text, encoding="utf-8")
    _born(monkeypatch, born)
    qc = SimpleNamespace(
        LEDGER=tmp_path, other_job_running=lambda job: None,
        _flag_owner=qsleep_common._flag_owner, _flag_pid=qsleep_common._flag_pid,
        _birth_gone=qsleep_common._birth_gone,
        _proc_alive=lambda pid: True, _embed_owner_alive=lambda pid: True,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")
    got, reason = semantic._acquire_embed_slot()
    if acquired:
        assert got == flag and reason == ""
        assert json.loads(flag.read_text(encoding="utf-8"))["pid"] == os.getpid()
    else:
        assert got is None and reason.startswith("fail_closed")
        assert flag.read_text(encoding="utf-8") == text


def test_semantic_rechecks_birth_before_unlinking_same_pid(qsleep_common, monkeypatch, tmp_path):
    from types import SimpleNamespace

    semantic = _r3_load(monkeypatch, "_r3_semantic_recheck", "bin/clm_semantic_embed.py")
    flag = tmp_path / "embed.running"
    flag.write_text(json.dumps({"pid": HOLDER, "create_time": 900.0}), encoding="utf-8")
    successor = json.dumps({"pid": HOLDER, "create_time": 1000.0})
    _born(monkeypatch, 1000.0)
    reads = []

    def read_owner(path):
        result = qsleep_common._flag_owner(path)
        reads.append(result)
        if len(reads) == 1:
            flag.write_text(successor, encoding="utf-8")
        return result

    qc = SimpleNamespace(
        LEDGER=tmp_path, other_job_running=lambda job: None,
        _flag_owner=read_owner, _flag_pid=qsleep_common._flag_pid,
        _birth_gone=qsleep_common._birth_gone,
        _proc_alive=lambda pid: True, _embed_owner_alive=lambda pid: True,
    )
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: qc)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")
    got, reason = semantic._acquire_embed_slot()
    assert got is None and reason.startswith("fail_closed")
    assert len(reads) == 2 and flag.read_text(encoding="utf-8") == successor


# R4: singleton records use the same claim-second boundary as runlock.
@pytest.fixture(params=["clm_qnight_resident", "idle_watcher"])
def singleton_module(request, monkeypatch, tmp_path):
    from types import SimpleNamespace

    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setitem(sys.modules, "mode_manager", SimpleNamespace(job_running_snapshot=lambda: False))
    monkeypatch.setitem(sys.modules, "clm_qnight_runner",
                        SimpleNamespace(_run_capture_tree=lambda *a, **k: (0, "", "", "")))
    monkeypatch.setitem(sys.modules, "qsleep_core", SimpleNamespace(get_idle_seconds=lambda: 0))
    monkeypatch.setitem(sys.modules, "_qbackend_shim", SimpleNamespace(require_local=lambda *a, **k: None))
    module = _r3_load(monkeypatch, "_r4_" + request.param, "qsleep/bin/" + request.param + ".py")
    assert module.HOME == tmp_path
    module.LOCK.parent.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(module, "_pid_alive", lambda pid: True)
    _born(monkeypatch, None)
    return module


@pytest.mark.parametrize("text, born, acquired", [
    ("%d|1000" % HOLDER, 1002.0, True),
    ("%d|1000" % HOLDER, 990.0, False),
    ("%d|1000" % HOLDER, 1000.9, False),
    ("%d|1000" % HOLDER, 1001.0005, False),
    ("%d|1000" % HOLDER, None, False),
    (str(HOLDER), 2000.0, False),
    ("%d|x" % HOLDER, 2000.0, False),
    ("%d|0" % HOLDER, 2000.0, False),
    ("%d|-1" % HOLDER, 2000.0, False),
    ("garbage", 2000.0, True),
    ("", 2000.0, True),
], ids=["reused", "owner", "claim-second", "tolerance", "unknown-birth",
        "legacy", "bad-epoch", "zero-epoch", "negative-epoch", "garbage", "empty"])
def test_singleton_reclaims_only_proven_reuse(singleton_module, monkeypatch, text, born, acquired):
    module = singleton_module
    module.LOCK.write_text(text, encoding="utf-8")
    _born(monkeypatch, born)
    assert module.singleton() is acquired
    actual = module.LOCK.read_text(encoding="utf-8")
    if acquired:
        pid, epoch = actual.split("|")
        assert int(pid) == os.getpid() and int(epoch) > 0
    else:
        assert actual == text


def test_singleton_new_lock_has_claim_epoch(singleton_module, monkeypatch):
    from types import SimpleNamespace

    module = singleton_module
    monkeypatch.setattr(module, "time", SimpleNamespace(time=lambda: 1234.9))
    assert module._lock_text() == "%d|1234" % os.getpid()
    assert module.singleton() is True
    assert module.LOCK.read_text(encoding="utf-8") == "%d|1234" % os.getpid()


def test_singleton_writes_its_lock_text_seam(singleton_module, monkeypatch):
    module = singleton_module
    expected = "%d|3456" % os.getpid()
    monkeypatch.setattr(module, "_lock_text", lambda: expected)
    assert module.singleton() is True
    assert module.LOCK.read_text(encoding="utf-8") == expected


@pytest.mark.parametrize("failure", ["import", "probe"])
def test_singleton_birth_failure_keeps_lock(singleton_module, monkeypatch, failure):
    import builtins

    module = singleton_module
    text = "%d|1000" % HOLDER
    module.LOCK.write_text(text, encoding="utf-8")
    if failure == "import":
        real_import = builtins.__import__

        def fail_import(name, *a, **k):
            if name == "clm_lib.runlock":
                raise ImportError("birth rule unavailable")
            return real_import(name, *a, **k)

        monkeypatch.setattr(builtins, "__import__", fail_import)
    else:
        def fail_birth(*a, **k):
            raise RuntimeError("birth unavailable")

        monkeypatch.setattr(rl, "_birth_matches", fail_birth)
    assert module.singleton() is False
    assert module.LOCK.read_text(encoding="utf-8") == text


@pytest.mark.parametrize("record, removed", [
    ("{me}|1000", True),
    ("{me}", True),
    ("999999|1000", False),
    ("999999", False),
    ("garbage", False),
])
def test_resident_release_recognizes_its_pid_in_both_formats(
    monkeypatch, tmp_path, record, removed
):
    from types import SimpleNamespace

    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setitem(sys.modules, "mode_manager", SimpleNamespace(job_running_snapshot=lambda: False))
    monkeypatch.setitem(sys.modules, "clm_qnight_runner",
                        SimpleNamespace(_run_capture_tree=lambda *a, **k: (0, "", "", "")))
    monkeypatch.setitem(sys.modules, "_qbackend_shim", SimpleNamespace(require_local=lambda *a, **k: None))
    resident = _r3_load(monkeypatch, "_r4_release_resident", "qsleep/bin/clm_qnight_resident.py")
    resident.LOCK.parent.mkdir(parents=True, exist_ok=True)
    text = record.format(me=os.getpid())
    resident.LOCK.write_text(text, encoding="utf-8")
    resident._release_lock()
    assert resident.LOCK.exists() is not removed
    if not removed:
        assert resident.LOCK.read_text(encoding="utf-8") == text


# R5: resident admission and progress recovery need the writer's birth identity.
@pytest.fixture
def r5_resident(monkeypatch, tmp_path):
    from types import SimpleNamespace

    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setitem(sys.modules, "mode_manager", SimpleNamespace(job_running_snapshot=lambda: False))
    monkeypatch.setitem(sys.modules, "clm_qnight_runner",
                        SimpleNamespace(_run_capture_tree=lambda *a, **k: (0, "", "", "")))
    monkeypatch.setitem(sys.modules, "_qbackend_shim", SimpleNamespace(require_local=lambda *a, **k: None))
    module = _r3_load(monkeypatch, "_r5_resident", "qsleep/bin/clm_qnight_resident.py")
    module.LED.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(module, "_pid_alive", lambda pid: True)
    _born(monkeypatch, None)
    return module


@pytest.mark.parametrize("record, born, busy", [
    ({"started": 1000.0}, 1002.0, False),
    ({"started": 1000.0}, 990.0, True),
    ({"started": 1000.0}, None, True),
    ({"started_at": 1000.0}, 1002.0, False),
    ({}, 1002.0, True),
    ({"create_time": 1000.0}, 1002.0, False),
    ({"create_time": 1000.0}, 1000.0, True),
], ids=["reused", "owner", "unknown", "legacy-started-at", "no-stamp", "birth-reused", "birth-owner"])
def test_resident_embed_slot_matches_holder_birth(r5_resident, monkeypatch, record, born, busy):
    flag = r5_resident.LED / "embed.running"
    text = json.dumps({"pid": HOLDER, **record})
    flag.write_text(text, encoding="utf-8")
    _born(monkeypatch, born)
    assert r5_resident.embed_slot_busy() is busy
    assert flag.read_text(encoding="utf-8") == text


def test_resident_flag_birth_failure_is_unknown(r5_resident, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("birth probe unavailable")

    monkeypatch.setattr(rl, "_birth_matches", fail)
    assert r5_resident._flag_reused(HOLDER, {"started": 1}) is False
    assert r5_resident._flag_reused(HOLDER, []) is False


@pytest.fixture
def r5_loop(monkeypatch, tmp_path):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setattr(sys, "path", list(sys.path))
    # kick_qsleep supplies this path in production. A focused run must not
    # depend on another test having imported the artifact schema first.
    monkeypatch.syspath_prepend(str(ROOT / "qsleep" / "schema"))
    return _r3_load(monkeypatch, "_r5_loop", "qsleep/controller/loop_orchestrator.py")


@pytest.mark.parametrize("failure", [False, True], ids=["birth-recorded", "loader-failure"])
def test_progress_records_birth_even_when_unavailable(r5_loop, monkeypatch, tmp_path, failure):
    import importlib.util

    run_dir = tmp_path / "runs" / "r1"
    run_dir.mkdir(parents=True)
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    calls = []
    if failure:
        def fail_load(*args, **kwargs):
            raise ImportError("identity module unavailable")

        monkeypatch.setattr(importlib.util, "spec_from_file_location", fail_load)
    else:
        monkeypatch.setattr(r5_loop, "_CREATE_TIME", lambda pid: calls.append(pid) or 1234.5)
    r5_loop._update_meta(run_dir, status="qdre1_running")
    progress = json.loads((ledger / "qsleep_progress.json").read_text(encoding="utf-8"))
    assert progress["create_time"] == (None if failure else 1234.5)
    assert progress["running"] is True and progress["pid"] == os.getpid()
    assert calls == ([] if failure else [os.getpid()])
    if failure:
        assert r5_loop._CREATE_TIME is None


def test_progress_birth_loader_uses_install_and_caches_function(r5_loop, monkeypatch):
    import importlib.util
    from types import SimpleNamespace

    loads, pids = [], []

    def probe(pid):
        pids.append(pid)
        return 1234.5

    def load(name, path):
        loads.append((name, path))
        return SimpleNamespace(loader=SimpleNamespace(
            exec_module=lambda module: setattr(module, "process_create_time", probe)))

    monkeypatch.setattr(importlib.util, "spec_from_file_location", load)
    monkeypatch.setattr(importlib.util, "module_from_spec", lambda spec: SimpleNamespace())
    assert r5_loop._own_create_time() == 1234.5
    assert r5_loop._own_create_time() == 1234.5
    assert len(loads) == 1
    assert loads[0][1] == ROOT / "qsleep" / "ledger" / "process_identity.py"
    assert r5_loop._CREATE_TIME is probe and pids == [os.getpid(), os.getpid()]


def test_progress_birth_failed_load_is_retryable(r5_loop, monkeypatch):
    import importlib.util

    attempts = []

    def fail_load(*args):
        attempts.append(args)
        raise ImportError("temporary loader failure")

    monkeypatch.setattr(importlib.util, "spec_from_file_location", fail_load)
    assert r5_loop._own_create_time() is None
    assert r5_loop._own_create_time() is None
    assert len(attempts) == 2 and r5_loop._CREATE_TIME is None


@pytest.mark.parametrize("record, alive, born, locked, reset", [
    ({"pid": HOLDER, "create_time": 1000.0}, True, 1100.0, False, True),
    ({"pid": HOLDER, "create_time": 1000.0}, True, 1000.0, False, False),
    ({"pid": HOLDER}, True, 1100.0, False, False),
    ({"pid": HOLDER, "create_time": 1000.0}, True, None, False, False),
    ({"pid": HOLDER}, False, None, False, True),
    ({}, True, None, False, True),
    ({}, True, None, True, False),
], ids=["reused", "owner", "no-stamp", "unknown-birth", "dead", "legacy-stale", "legacy-locked"])
def test_runner_resets_progress_only_for_a_gone_holder(
    qsleep_common, monkeypatch, tmp_path, record, alive, born, locked, reset
):
    monkeypatch.setitem(sys.modules, "clm_qnight_common", qsleep_common)
    runner = _r3_load(monkeypatch, "_r5_progress_runner", "qsleep/bin/clm_qnight_runner.py")
    monkeypatch.setattr(qsleep_common, "_proc_alive", lambda pid: alive)
    _born(monkeypatch, born)
    progress = tmp_path / "qsleep_progress.json"
    text = json.dumps({"running": True, "updated_at": "2000-01-01T00:00:00Z", **record})
    progress.write_text(text, encoding="utf-8")
    if locked:
        (tmp_path / "qsleep.lock").write_text("legacy-lock", encoding="utf-8")
    runner._reset_stale_qsleep_progress(tmp_path)
    if reset:
        data = json.loads(progress.read_text(encoding="utf-8"))
        assert data["running"] is False and data["stale_reset_by"] == "a3c_sweep"
    else:
        assert progress.read_text(encoding="utf-8") == text


# R6: evaluate declarations only; never reload the modules or touch live locks.
def _r6_lock_dir(env):
    import ast
    from types import SimpleNamespace

    path = ROOT / "bin" / "clm_lib" / "runlock.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
    statements: list[ast.stmt] = [
        node for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "_LOCK_DIR" for target in node.targets)
    ]
    assert len(statements) == 1
    namespace = {"os": SimpleNamespace(environ=env, path=os.path), "__file__": str(path)}
    exec(compile(ast.Module(body=statements, type_ignores=[]), str(path), "exec"), namespace)
    return Path(namespace["_LOCK_DIR"])


def _r6_common_roots(env):
    import ast
    from types import SimpleNamespace

    path = ROOT / "qsleep" / "bin" / "clm_qnight_common.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
    names = {"HOME", "LEDGER", "_RUNLOCK_DIR"}
    statements: list[ast.stmt] = [
        node for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id in names for target in node.targets)
    ]
    for name in names:
        assert sum(
            isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == name for target in node.targets)
            for node in statements
        ) == 1, name
    namespace = {
        "os": SimpleNamespace(environ=env, path=os.path), "Path": Path, "__file__": str(path),
    }
    exec(compile(ast.Module(body=statements, type_ignores=[]), str(path), "exec"), namespace)
    return namespace


@pytest.mark.parametrize("env", [{"CLAUDE_MEM_HOME": r"X:\data"}, {}, {"CLAUDE_MEM_HOME": ""}],
                         ids=["explicit", "unset", "empty"])
def test_r6_writer_lock_dir_follows_home(env):
    home = Path(env["CLAUDE_MEM_HOME"]) if env.get("CLAUDE_MEM_HOME") else ROOT
    assert _r6_lock_dir(env) == home / "locks"


@pytest.mark.parametrize("env", [{"CLAUDE_MEM_HOME": r"X:\data"}, {}, {"CLAUDE_MEM_HOME": ""}],
                         ids=["explicit", "unset", "empty"])
def test_r6_writer_and_qnight_reader_share_one_root(env):
    roots = _r6_common_roots(env)
    lock_dir = _r6_lock_dir(env)
    assert lock_dir == Path(roots["_RUNLOCK_DIR"])
    assert lock_dir.parent / "qsleep" / "ledger" == Path(roots["LEDGER"])


def test_r6_ledger_dir_derives_from_lock_dir(lockdir):
    assert rl._ledger_dir() == os.path.join(os.path.dirname(str(lockdir)), "qsleep", "ledger")
