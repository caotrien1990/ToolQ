"""Startup readiness must survive contention without bypassing writer admission."""
import importlib.util
import sqlite3
import sys
import time
from pathlib import Path

import pytest

BIN = Path(__file__).resolve().parents[1] / "bin"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None
SPEC = importlib.util.spec_from_file_location("startup_writer_readiness_api", BIN / "clm_librarian_api.py")
assert SPEC and SPEC.loader
API = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = API
SPEC.loader.exec_module(API)
from clm_lib import store  # noqa: E402 - standalone bin import
from clm_lib.writer_admission import WriterBusy, _Slot  # noqa: E402


@pytest.fixture
def ready_database(monkeypatch, tmp_path):
    db = tmp_path / "ready.db"
    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE sentinel(value)")
    monkeypatch.setattr(API, "DB_PATH", db)
    monkeypatch.setattr(store, "DB_PATH", db)
    monkeypatch.setattr(API, "connect_readonly", store.connect_readonly)
    monkeypatch.setattr(API, "_api_schema_ready", lambda conn: True)
    monkeypatch.setattr(API, "subzone_taxonomy", lambda conn: {})
    events = []
    monkeypatch.setattr(API, "log_event", events.append)
    return db, events


def test_ready_schema_defers_admission_failure_before_connection(ready_database, monkeypatch):
    """Even the journal-mode pragma may wait for a writer before refresh starts."""
    calls = []
    def blocked(**kwargs):
        calls.append(kwargs)
        raise WriterBusy("WRITER_ADMISSION_BUSY")
    monkeypatch.setattr(API, "connect", blocked)
    assert API._prepare_startup_database() == "rule_bridge_deferred"
    assert calls == [{"timeout": 0.0}]
    assert ready_database[1][0]["error_name"] == "WriterBusy"


def test_warm_startup_does_not_wait_for_real_writer_slot(ready_database, monkeypatch):
    """Readiness is a reader; ongoing QNight work must not make restart fail."""
    db, events = ready_database
    slot = _Slot(db)
    slot.acquire(time.monotonic() + 1)
    monkeypatch.setattr(API, "connect", store.connect)
    try:
        started = time.monotonic()
        assert API._prepare_startup_database() == "rule_bridge_deferred"
        assert time.monotonic() - started < 2
        assert events[0]["error_name"] == "WriterBusy"
    finally:
        slot.release()


def test_warm_startup_does_not_wait_for_unmanaged_sqlite_writer(ready_database, monkeypatch):
    """The SQLite fence still excludes legacy writers which do not use a slot."""
    db, events = ready_database
    owner = sqlite3.connect(db)
    owner.execute("BEGIN IMMEDIATE")
    monkeypatch.setattr(API, "connect", store.connect)
    try:
        started = time.monotonic()
        assert API._prepare_startup_database() == "rule_bridge_deferred"
        assert time.monotonic() - started < 2
        assert events
    finally:
        owner.rollback()
        owner.close()


def test_startup_keeps_noncontention_failure_loud(ready_database, monkeypatch):
    def broken(**kwargs):
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(API, "connect", broken)
    with pytest.raises(sqlite3.OperationalError, match="disk I/O"):
        API._prepare_startup_database()


def test_nonblocking_connection_keeps_sqlite_and_slot_budget_aligned(ready_database):
    with store.connect(timeout=0.0) as conn:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 0
        conn.execute("INSERT INTO sentinel VALUES(1)")
        conn.commit()
    conn.close()
    with store.connect() as normal:
        assert normal.execute("PRAGMA busy_timeout").fetchone()[0] == 60000
    normal.close()
