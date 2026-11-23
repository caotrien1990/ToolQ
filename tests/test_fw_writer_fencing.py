"""FW v15 SS3.7 commit-time lease fencing: a writer refuses to commit for a lock it
no longer holds.

WHY: this is the mechanism the whole upgrade leans on. Jobs 1/2/3 each hold a
SingletonLease and pass (lock_name, lease_identity) into connect_writer; the fence is
re-checked inside WriterConnection.commit() (writer_admission.py:463-483), i.e. OUTSIDE
the retry loop in _run, so a stolen lock cannot be papered over by a replay. At 7d46791
nothing covered it: git grep lease_identity 7d46791 -- tests returns no hit (verified
2026-11-22, exit=1), which left every `except (FencingError, ...)` clause in
clm_folder_watcher.py unexercised. Five cases are the floor:

  1. lock_name without lease_identity fails fast at the factory - never a silently
     unfenced writer (:552-553),
  2. a fenced connection commits while the lock still names its identity,
  3. a stolen lock -> FencingError AND the rows do not land (rollback precedes the
     raise, :469-479),
  4. a vanished lock -> FencingError too: fail CLOSED, never fail open.
  3 also asserts the classification SS3.7 depends on: FencingError is a RuntimeError,
     NOT a sqlite3.DatabaseError, so _run cannot replay a fenced commit.
  5. pins the MEASURED LIMIT of the fence - DDL is not undone by it - because two job
     call sites run CREATE TABLE on a fenced connection.
Every lock here is a plain file the test writes itself under a redirected _LOCK_DIR, so
no live production lock is read, written or unlinked.
"""
from __future__ import annotations

import os
import sqlite3

import pytest

from clm_lib import runlock
from clm_lib.writer_admission import FencingError, connect_writer

LOCK = "folder_watcher_purge"
IDENT = (1234, 1700000000)


@pytest.fixture
def fenced_home(tmp_path, monkeypatch):
    """Redirect the lock family into the sandbox. _lock_path resolves the module
    global _LOCK_DIR at CALL time (runlock.py:42-51), so patching the name covers
    both _lock_path and _read_lock_identity callers."""
    locks = tmp_path / "locks"
    locks.mkdir()
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(locks))
    return locks


@pytest.fixture
def writer_db(tmp_path):
    path = tmp_path / "fenced.db"
    sqlite3.connect(path).close()
    return path


def _take_lock(name=LOCK, ident=IDENT):
    path = runlock._lock_path(name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("%d|%d" % ident)
    return path


def _open(db, name=LOCK, ident=IDENT):
    return connect_writer(db.resolve().as_uri() + "?mode=rw", uri=True, timeout=5,
                          writer="fw.fencing.test", lock_name=name, lease_identity=ident)


def test_lock_name_without_identity_fails_fast(fenced_home, writer_db):
    # The factory, not the commit, is where a half-wired caller is stopped
    # (writer_admission.py:552-553).
    with pytest.raises(ValueError, match="lock_name requires lease_identity"):
        connect_writer(str(writer_db), timeout=5, writer="fw.fencing.test",
                       lock_name=LOCK)


def test_fenced_commit_succeeds_while_lock_is_ours(fenced_home, writer_db):
    path = _take_lock()
    conn = _open(db=writer_db)
    try:
        conn.execute("CREATE TABLE probe(value)")
        conn.execute("INSERT INTO probe VALUES (1)")
        conn.commit()
        assert conn.execute("SELECT COUNT(*) FROM probe").fetchone()[0] == 1
    finally:
        conn.close()
    # Fixture sanity: the identity compared is the one in the sandbox file, and the
    # lock really is under the redirected dir (a live lock would make this vacuous).
    assert runlock._read_lock_identity(path) == IDENT
    assert os.path.dirname(path) == str(fenced_home)


def test_stolen_lock_rejects_the_commit(fenced_home, writer_db):
    path = _take_lock()
    conn = _open(db=writer_db)
    try:
        conn.execute("CREATE TABLE probe(value)")
        conn.execute("INSERT INTO probe VALUES (1)")
        # A successor takes over: same wire format, different identity.
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("9999|1700000900")
        with pytest.raises(FencingError) as exc:
            conn.commit()
        msg = str(exc.value)
        assert "WRITER_LEASE_FENCED" in msg
        assert LOCK in msg, msg
        # The rejected holder wrote nothing PERSISTENT: rollback precedes the raise
        # (writer_admission.py:469-479). Measured, not assumed - see the probe note
        # below - the DML is what the fence can undo.
        landed = conn.execute("SELECT value FROM probe").fetchall()
        assert landed == [], landed
        # And the type is chosen so _run cannot replay it.
        assert isinstance(exc.value, RuntimeError)
        assert not isinstance(exc.value, sqlite3.DatabaseError)
    finally:
        conn.close()


def test_vanished_lock_fails_closed(fenced_home, writer_db):
    # Absent lock -> _read_lock_identity returns None (runlock.py:501-510) -> mismatch.
    # Reading "cannot prove I still hold it" as "I hold it" reopens the SS3.7 hole.
    path = _take_lock()
    conn = _open(db=writer_db)
    try:
        conn.execute("CREATE TABLE probe(value)")
        os.unlink(path)
        assert runlock._read_lock_identity(path) is None
        with pytest.raises(FencingError):
            conn.commit()
    finally:
        conn.close()


def test_ddl_is_not_undone_by_the_fence__measured_limit(fenced_home, writer_db):
    # A LIMIT OF SS3.7, pinned so it cannot be mistaken for a guarantee. isolation_level
    # is "" (the sqlite3 default, never overridden by connect_writer at :587-588), so DDL
    # autocommits at statement time and never sits inside the transaction the fence rolls
    # back. Measured 2026-11-22 (temp probe fw_fence_probe.log): after DDL in_transaction
    # = False, after DML = True, and a fenced commit leaves the TABLE visible with 0 rows.
    # It matters because clm_folder_watcher.py:4990 and :5488 both run CREATE TABLE IF NOT
    # EXISTS watcher_folder_attempt on a FENCED connection: a takeover between that
    # statement and the next commit leaves the empty table behind. Idempotent and
    # data-free at that point, so the residue is inert - but it is not a zero-write fence,
    # and the report says so instead of implying otherwise.
    path = _take_lock()
    conn = _open(db=writer_db)
    try:
        conn.execute("CREATE TABLE probe(value)")
        conn.execute("INSERT INTO probe VALUES (1)")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("9999|1700000900")
        with pytest.raises(FencingError):
            conn.commit()
        observer = sqlite3.connect(str(writer_db))
        try:
            names = [row[0] for row in observer.execute(
                "SELECT name FROM sqlite_master").fetchall()]
            assert names == ["probe"], names          # DDL survived the fence
            assert observer.execute("SELECT COUNT(*) FROM probe").fetchone()[0] == 0
        finally:
            observer.close()
    finally:
        conn.close()
