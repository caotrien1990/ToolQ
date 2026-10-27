"""WHY: the lease plus OS/SQLite fence is admission; old telemetry is not."""
import json
import sqlite3
import threading
import time

import pytest
from clm_lib import interactive_hold as hold
from clm_lib.writer_admission import _Slot, gate_path


@pytest.mark.parametrize("obsolete", [
    {"writing": True},
    {"writers": {"legacy_unknown": {"state": "busy"}}, "writing": True},
    {"writers": {"live": {"state": "busy", "pid": 1}}, "yielded_at": 123},
    {"writers": "invalid", "writing": True},
])
def test_registry_is_retired_on_lease_write_without_veto(tmp_path, obsolete):
    db = tmp_path / "db.sqlite"
    sqlite3.connect(db).close()
    gate = gate_path(db)
    gate.parent.mkdir(parents=True)
    gate.write_text(json.dumps(obsolete), encoding="utf-8")
    with hold.InteractiveHold("query", path=gate, db_path=db) as reader:
        state = json.loads(gate.read_text())
        assert not ({"writers", "writing", "yielded_at"} & state.keys())
        assert reader.holder_id in state["holders"] and hold.active(gate)
        outcome = reader.wait_for_writer_yield(max_wait=.1)
        assert outcome["safe"]
        assert outcome["proof_scope"] == "writer_slot_and_sqlite_reservation"
        assert "gate_wait_seconds" not in outcome


def test_admission_has_no_between_phase_gate_mutex_and_keeps_entire_budget(tmp_path, monkeypatch):
    db = tmp_path / "budget.sqlite"
    sqlite3.connect(db).close()
    with hold.InteractiveHold("query", path=gate_path(db), db_path=db) as reader:
        clock = [100.]
        original = hold._acquire_reader_reservation
        deadlines = []

        def reserve(database, deadline):
            deadlines.append(deadline)
            return original(database, deadline)

        def forbidden(*args, **kwargs):
            raise AssertionError("admission must not wait on a second gate mutex")

        with monkeypatch.context() as patch:
            patch.setattr(hold.time, "monotonic", lambda: clock[0])
            patch.setattr(hold, "_locked", forbidden)
            patch.setattr(hold, "_acquire_reader_reservation", reserve)
            result = reader.wait_for_writer_yield()
        assert result["safe"], result
        assert deadlines == [102.]
        assert "gate_wait_seconds" not in result
        assert result["reservation_budget_seconds"] == 2
        assert result["reservation_wait_seconds"] == 0


@pytest.mark.parametrize("kind", ["slot", "sqlite"])
def test_single_admission_waits_until_actual_writer_releases(tmp_path, kind):
    db = tmp_path / "wait.sqlite"
    sqlite3.connect(db).close()
    acquired, release, done = threading.Event(), threading.Event(), threading.Event()

    def writer():
        conn = sqlite3.connect(db, timeout=0)
        slot = _Slot(db)
        try:
            if kind == "slot":
                slot.acquire(time.monotonic() + 1)
            else:
                conn.execute("BEGIN IMMEDIATE")
            acquired.set()
            release.wait(3)
        finally:
            conn.rollback()
            conn.close()
            if kind == "slot":
                slot.release()
            done.set()

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    assert acquired.wait(2)
    timer = None
    try:
        with hold.InteractiveHold("query", path=gate_path(db), db_path=db) as reader:
            timer = threading.Timer(.08, release.set)
            timer.start()
            result = reader.wait_for_writer_yield(max_wait=.8)
            assert result["safe"], result
            assert done.wait(1)
            assert result["reservation_budget_seconds"] == .8
            assert result["reservation_wait_seconds"] >= .02
            assert "gate_wait_seconds" not in result
    finally:
        release.set()
        thread.join(3)
        if timer:
            timer.join(1)
    assert not thread.is_alive()


def test_expired_lease_after_reservation_releases_fence(tmp_path, monkeypatch):
    db = tmp_path / "lost.sqlite"
    sqlite3.connect(db).close()
    gate = gate_path(db)
    original = hold._acquire_reader_reservation
    with hold.InteractiveHold("query", path=gate, db_path=db) as reader:
        def reserve(database, deadline):
            result = original(database, deadline)
            hold.release(reader.holder_id, gate)
            return result

        monkeypatch.setattr(hold, "_acquire_reader_reservation", reserve)
        result = reader.wait_for_writer_yield(max_wait=.1)
        assert not result["safe"] and result["reason"] == "interactive_hold_lost"
        assert reader._reservation_key is None
        slot = _Slot(db)
        slot.acquire(time.monotonic() + .1)
        slot.release()
