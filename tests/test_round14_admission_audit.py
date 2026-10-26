"""WHY: every mutating entrypoint must honor admission; parking must prove release."""
import json
import sqlite3
import time

import pytest

from clm_lib import interactive_hold as hold
from clm_lib.writer_admission import _Slot, connect_writer, gate_path
from test_cd_p4_backfill import _build_db, _load, _write_dto
from test_embed_em1_em3 import _load as load_embed


@pytest.mark.parametrize("blocker", ["reader", "slot"])
def test_backfill_cannot_bypass_reader_or_writer_admission(tmp_path, monkeypatch, capsys, blocker):
    db = _build_db(tmp_path / "backfill.db")
    dto = _write_dto(tmp_path)
    module = _load("r14_backfill_" + blocker, "clm_p4_anchor_backfill.py")
    monkeypatch.setattr(module.sys, "argv",
                        ["backfill", "--db", str(db), "--dto", str(dto), "--apply"])
    slot = _Slot(db)
    hid = None
    if blocker == "reader":
        hid = hold.hold("query", gate_path(db))
    else:
        slot.acquire(time.monotonic() + 1)
    try:
        rc = module.main()
        result = json.loads(capsys.readouterr().out)
        assert rc != 0 and not result["complete"]
        assert result["applied"] == 0
        expected = "INTERACTIVE_READER_ACTIVE" if blocker == "reader" else "WRITER_ADMISSION_BUSY"
        assert expected in str(result["errors"])
        with sqlite3.connect(db) as check:
            assert check.execute(
                "SELECT count(*) FROM distilled_points WHERE anchor_symbol IS NOT NULL"
            ).fetchone()[0] == 0
    finally:
        if hid:
            hold.release(hid, gate_path(db))
        else:
            slot.release()


def test_backfill_dry_run_remains_readonly_under_reader_hold(tmp_path, monkeypatch, capsys):
    db = _build_db(tmp_path / "dry.db")
    dto = _write_dto(tmp_path)
    module = _load("r14_backfill_dry", "clm_p4_anchor_backfill.py")
    monkeypatch.setattr(module.sys, "argv", ["backfill", "--db", str(db), "--dto", str(dto)])
    with hold.InteractiveHold("query", path=gate_path(db), db_path=db) as reader:
        assert reader.wait_for_writer_yield(max_wait=.1)["safe"]
        assert module.main() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["complete"] and result["applied"] == 0 and result["eligible"] == 3


@pytest.fixture
def park_case(tmp_path, monkeypatch):
    module = load_embed()
    conn = connect_writer(tmp_path / "park.db", writer="park_test")
    conn.execute("CREATE TABLE sample (id INTEGER)")
    conn.execute("INSERT INTO sample VALUES (1)")
    assert conn.in_transaction and conn.admission_owned
    events = []
    monkeypatch.setattr(hold, "active", lambda: True)

    def wait(*, max_wait):
        assert 0 < max_wait <= 1.0
        assert not conn.in_transaction and not conn.admission_owned
        events.append("wait")
        return 0.0

    monkeypatch.setattr(hold, "wait_clear", wait)
    monkeypatch.setattr(module, "_yield_if_interactive_hold", lambda: events.append("unsafe-park"))
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    try:
        yield module, conn, events
    finally:
        conn.close()


@pytest.mark.parametrize("busy", [False, True], ids=["permanent", "busy-exhausted"])
def test_park_never_advertises_idle_when_rollback_fails(park_case, busy):
    module, conn, events = park_case

    class Broken:
        def __getattr__(self, name):
            return getattr(conn, name)

        def commit(self):
            raise sqlite3.OperationalError("commit unavailable")

        def rollback(self):
            raise sqlite3.OperationalError("database is locked" if busy else "rollback unavailable")

    with pytest.raises(sqlite3.OperationalError):
        module._park_if_interactive_hold(Broken(), {}, True)
    assert conn.in_transaction and conn.admission_owned
    assert events == []


@pytest.mark.parametrize("operation", ["commit", "rollback"])
def test_park_retries_without_waiting_while_owning_transaction(park_case, operation):
    module, conn, events = park_case
    calls = []

    class BusyOnce:
        def __getattr__(self, name):
            return getattr(conn, name)

        def commit(self):
            if operation == "rollback":
                raise sqlite3.OperationalError("commit unavailable")
            calls.append("commit")
            if len(calls) == 1:
                raise sqlite3.OperationalError("database is locked")
            return conn.commit()

        def rollback(self):
            calls.append("rollback")
            if len(calls) == 1:
                raise sqlite3.OperationalError("database is locked")
            return conn.rollback()

    stats = {}
    assert module._park_if_interactive_hold(BusyOnce(), stats, True)
    assert len(calls) == 2
    assert events == ["wait"]
    assert not conn.in_transaction and not conn.admission_owned
    assert stats.get("commit_failures", 0) == int(operation == "rollback")


def test_park_gate_error_is_loud_after_transaction_released(park_case, monkeypatch):
    module, conn, events = park_case

    def fail(**kwargs):
        raise OSError("gate unavailable")

    monkeypatch.setattr(hold, "wait_clear", fail)
    with pytest.raises(OSError, match="gate unavailable"):
        module._park_if_interactive_hold(conn, {}, True)
    assert not conn.in_transaction and not conn.admission_owned
    assert events == []


def test_reader_reports_authoritative_reservation_and_shared_budget(tmp_path, monkeypatch):
    db = tmp_path / "reader.db"
    sqlite3.connect(db).close()
    clock = [100.]
    monkeypatch.setattr(hold.time, "monotonic", lambda: clock[0])
    acquire = hold._acquire_reader_reservation
    remaining = []

    real_read = hold._read

    def lease_read(*args):
        clock[0] += .01
        return real_read(*args)

    def reserve(database, deadline):
        remaining.append(deadline - clock[0])
        return acquire(database, deadline)

    monkeypatch.setattr(hold, "_read", lease_read)
    monkeypatch.setattr(hold, "_acquire_reader_reservation", reserve)
    with hold.InteractiveHold("query", path=gate_path(db), db_path=db) as reader:
        result = reader.wait_for_writer_yield(max_wait=.2)
        assert result["safe"] is True
        assert result["reason"] == "writer_reservation_acquired"
        assert result["gate_wait_seconds"] == pytest.approx(0)
        assert result["reservation_budget_seconds"] == pytest.approx(.2)
        assert result["reservation_wait_seconds"] == pytest.approx(.01)
        assert result["waited_seconds"] == pytest.approx(.02)
        assert remaining == pytest.approx([.19])  # Lease work consumes the same deadline, never a new phase.


def test_reader_slot_timeout_keeps_phase_attribution(tmp_path):
    db = tmp_path / "busy.db"
    sqlite3.connect(db).close()
    slot = _Slot(db)
    slot.acquire(time.monotonic() + 1)
    try:
        with hold.InteractiveHold("query", path=gate_path(db), db_path=db) as reader:
            result = reader.wait_for_writer_yield(max_wait=.02)
        assert not result["safe"] and result["reason"] == "writer_slot_busy"
        assert result["reservation_wait_seconds"] > 0
        assert result["gate_wait_seconds"] >= 0
        assert result["waited_seconds"] >= result["reservation_wait_seconds"]
        # Monotonic subtraction can overshoot by floating-point roundoff.
        assert 0 <= result["reservation_budget_seconds"] <= .02 + 1e-6
    finally:
        slot.release()
