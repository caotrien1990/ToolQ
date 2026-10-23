"""WHY: slot contention, SQLite locking and broken databases need different remedies."""
import sqlite3
import time

import pytest

from clm_lib import interactive_hold as hold
from clm_lib.writer_admission import _Slot


@pytest.mark.parametrize("failure,reason,error_name,code", [
    ("slot", "writer_slot_busy", "WriterBusy", sqlite3.SQLITE_BUSY),
    ("sqlite", "sqlite_writer_busy", "OperationalError", sqlite3.SQLITE_BUSY),
    ("missing", "sqlite_reservation_failed", "OperationalError", sqlite3.SQLITE_CANTOPEN),
])
def test_reservation_failure_retains_its_actual_cause(tmp_path, caplog, failure, reason, error_name, code):
    db = tmp_path / "diagnostic.db"
    gate = tmp_path / "gate.json"
    writer = slot = None
    if failure != "missing":
        writer = sqlite3.connect(db, timeout=0)
        writer.execute("CREATE TABLE sample (id INTEGER)")
    if failure == "sqlite":
        assert writer is not None
        writer.execute("BEGIN IMMEDIATE")
    elif failure == "slot":
        slot = _Slot(db)
        slot.acquire(time.monotonic() + 1)
    try:
        with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
            result = reader.wait_for_writer_yield(max_wait=.02)
            assert result["safe"] is False
            assert result["reason"] == reason
            assert result["error_name"] == error_name
            assert result["sqlite_errorcode"] == code
            assert result["sqlite_errorname"].startswith("SQLITE_")
            assert reader._reservation_key is None
        assert reason in caplog.text and error_name in caplog.text
        assert str(db) not in caplog.text  # Diagnostics need type/code, not private paths/SQL.
    finally:
        if slot is not None:
            slot.release()
        if writer is not None:
            writer.close()


@pytest.mark.parametrize("code", [sqlite3.SQLITE_BUSY | (2 << 8), sqlite3.SQLITE_LOCKED])
def test_extended_sqlite_busy_is_not_misclassified_as_a_broken_database(tmp_path, monkeypatch, code):
    failure = sqlite3.OperationalError("opaque/private SQL must not be exposed")
    failure.sqlite_errorcode = code
    failure.sqlite_errorname = "SQLITE_BUSY_SNAPSHOT" if code & 0xff == sqlite3.SQLITE_BUSY else "SQLITE_LOCKED"

    def fail(*args):
        raise failure

    monkeypatch.setattr(hold, "_acquire_reader_reservation", fail)
    with hold.InteractiveHold("probe", path=tmp_path / "gate.json", db_path=tmp_path / "test.db") as reader:
        result = reader.wait_for_writer_yield(max_wait=0)
    assert result["reason"] == "sqlite_writer_busy"
    assert result["sqlite_errorcode"] == code
    assert "opaque" not in str(result)
