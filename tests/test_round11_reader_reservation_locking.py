"""Real-thread regressions: a slow writer slot must never block reader release."""
import os
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from clm_lib import interactive_hold as ih
from clm_lib import writer_admission as wa


@pytest.fixture
def isolated(monkeypatch):
    monkeypatch.setattr(ih, "_RESERVATIONS", {})
    monkeypatch.setattr(ih, "_RESERVATIONS_LOCK", threading.Lock())
    monkeypatch.setattr(ih, "_LOCAL", threading.local())
    yield
    assert not ih._RESERVATIONS, "test leaked a database reservation"


def make_db(path):
    sqlite3.connect(path).close()
    return path


def test_slow_slot_does_not_block_another_reader_release(tmp_path, monkeypatch, isolated):
    """WHY: no database's slot wait may hold the registry mutex needed by release."""
    held = make_db(tmp_path / "held.db")
    slow = make_db(tmp_path / "slow.db")
    acquired = threading.Event()
    release_now = threading.Event()
    released = threading.Event()
    waiting = threading.Event()
    finish_wait = threading.Event()
    real_slot = wa._Slot

    class SlowSlot(real_slot):
        def acquire(self, deadline):
            if self.path == wa.lock_path(slow):
                waiting.set()
                assert finish_wait.wait(5), "test did not release its simulated slow slot"
            return super().acquire(deadline)

    monkeypatch.setattr(wa, "_Slot", SlowSlot)

    def owner():
        key, _ = ih._acquire_reader_reservation(held, time.monotonic() + 5)
        acquired.set()
        try:
            assert release_now.wait(5)
        finally:
            ih._release_reader_reservation(key)
            released.set()

    def contender():
        key, _ = ih._acquire_reader_reservation(slow, time.monotonic() + 5)
        ih._release_reader_reservation(key)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(owner)
        assert acquired.wait(3)
        second = pool.submit(contender)
        try:
            assert waiting.wait(3)
            release_now.set()
            assert released.wait(.5), "reader release blocked behind unrelated slot acquisition"
        finally:
            release_now.set()
            finish_wait.set()
        first.result(timeout=5)
        second.result(timeout=5)


def test_cross_thread_release_cleans_last_fence(tmp_path, isolated):
    """WHY: transfer of cleanup must release the global count even without caller TLS."""
    db = make_db(tmp_path / "cross.db")
    key, _ = ih._acquire_reader_reservation(db, time.monotonic() + 3)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(ih._release_reader_reservation, key).result(timeout=2)
        assert key not in ih._RESERVATIONS, "last reservation leaked after another thread released it"
        with sqlite3.connect(db, timeout=0) as c:
            c.execute("BEGIN IMMEDIATE")
            c.rollback()
        slot = wa._Slot(db)
        slot.acquire(time.monotonic() + .1)
        slot.release()
    finally:
        ih._release_reader_reservation(key)


def test_second_registry_lock_timeout_cleans_candidate(tmp_path, monkeypatch, isolated):
    """WHY: cancellation between SQLite acquire and publication cannot strand a writer slot."""
    db = make_db(tmp_path / "timeout.db")
    real_lock = threading.Lock()

    class FailSecond:
        def __init__(self):
            self.calls = 0
        def acquire(self, *args, **kwargs):
            self.calls += 1
            if self.calls == 2:
                return False
            return real_lock.acquire(*args, **kwargs)
        def release(self):
            real_lock.release()
        def __enter__(self):
            self.acquire()
            return self
        def __exit__(self, *args):
            self.release()

    lock = FailSecond()
    monkeypatch.setattr(ih, "_RESERVATIONS_LOCK", lock)
    key = None
    try:
        with pytest.raises(TimeoutError, match="reader_reservation_busy"):
            key, _ = ih._acquire_reader_reservation(db, time.monotonic() + .2)
        assert not ih._RESERVATIONS
        with sqlite3.connect(db, timeout=0) as c:
            c.execute("BEGIN IMMEDIATE")
            c.rollback()
        slot = wa._Slot(db)
        slot.acquire(time.monotonic() + .1)
        slot.release()
    finally:
        monkeypatch.setattr(ih, "_RESERVATIONS_LOCK", real_lock)
        if key is not None:
            ih._release_reader_reservation(key)


def test_three_cold_readers_join_one_fence_without_waiting_for_release(tmp_path, monkeypatch, isolated):
    """WHY: simply unlocking before slot.acquire can still strand two losing cold readers."""
    db = make_db(tmp_path / "race.db")
    start_slot = threading.Barrier(3)
    all_joined = threading.Barrier(4)
    leave = threading.Event()
    real_slot = wa._Slot

    class RacingSlot(real_slot):
        first = True
        def acquire(self, deadline):
            if self.first:
                self.first = False
                start_slot.wait(timeout=3)
            return super().acquire(deadline)

    monkeypatch.setattr(wa, "_Slot", RacingSlot)
    identities = []
    def reader():
        key, conn = ih._acquire_reader_reservation(db, time.monotonic() + 3)
        try:
            identities.append(id(conn))
            all_joined.wait(timeout=2)
            assert leave.wait(3)
        finally:
            ih._release_reader_reservation(key)

    with ThreadPoolExecutor(max_workers=3) as pool:
        pending = [pool.submit(reader) for _ in range(3)]
        try:
            all_joined.wait(timeout=2)
            assert len(set(identities)) == 1
            assert next(iter(ih._RESERVATIONS.values()))[1] == 3
            with sqlite3.connect(db, timeout=0) as conn:
                with pytest.raises(sqlite3.OperationalError, match="locked"):
                    conn.execute("BEGIN IMMEDIATE")
        finally:
            leave.set()
        for task in pending:
            task.result(timeout=4)
    assert not ih._RESERVATIONS


def test_losing_double_check_closes_candidate_not_shared_connection(tmp_path, monkeypatch, isolated):
    """WHY: a peer published during acquisition owns its resources, not our candidate."""
    from types import SimpleNamespace
    db = tmp_path / "simulated.db"
    key = os.path.normcase(str(db.resolve()))
    calls = []

    class Slot:
        def __init__(self, database):
            pass
        def acquire(self, deadline):
            assert ih._RESERVATIONS_LOCK.acquire(blocking=False)
            ih._RESERVATIONS_LOCK.release()
        def release(self):
            calls.append("candidate_slot")

    shared = SimpleNamespace(rollback=lambda: calls.append("shared_rollback"),
                             close=lambda: calls.append("shared_close"))
    shared_slot = SimpleNamespace(release=lambda: calls.append("shared_slot"))
    class Candidate:
        def execute(self, sql):
            assert ih._RESERVATIONS_LOCK.acquire(blocking=False)
            try:
                ih._RESERVATIONS[key] = [shared, 1, shared_slot]
            finally:
                ih._RESERVATIONS_LOCK.release()
        def rollback(self):
            calls.append("candidate_rollback")
        def close(self):
            calls.append("candidate_close")

    monkeypatch.setattr(wa, "_Slot", Slot)
    monkeypatch.setattr(ih.sqlite3, "connect", lambda *a, **kw: Candidate())
    try:
        returned, conn = ih._acquire_reader_reservation(db, time.monotonic() + 2)
        assert returned == key and conn is shared
        assert ih._RESERVATIONS[key][1] == 2
        assert calls == ["candidate_rollback", "candidate_close", "candidate_slot"]
        ih._release_reader_reservation(key)
        assert ih._RESERVATIONS[key][1] == 1
    finally:
        ih._release_reader_reservation(key)
    assert calls[-3:] == ["shared_rollback", "shared_close", "shared_slot"]


def test_sqlite_failure_releases_unpublished_slot(tmp_path, monkeypatch, isolated):
    """WHY: database-open failure must not leave admission held for future requests."""
    db = make_db(tmp_path / "open_failure.db")
    def failed(*args, **kwargs):
        raise sqlite3.OperationalError("fixture open failure")
    monkeypatch.setattr(ih.sqlite3, "connect", failed)
    with pytest.raises(sqlite3.OperationalError, match="fixture open failure"):
        ih._acquire_reader_reservation(db, time.monotonic() + .2)
    assert not ih._RESERVATIONS
    slot = wa._Slot(db)
    slot.acquire(time.monotonic() + .1)
    slot.release()
