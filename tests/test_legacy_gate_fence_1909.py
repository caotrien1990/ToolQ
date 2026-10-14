# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""WHY: retired telemetry cannot veto admission or substitute for the real fence."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import sqlite3

import psutil
import pytest

SOURCE = Path(__file__).resolve().parents[1] / "bin/clm_lib/interactive_hold.py"
SPEC = importlib.util.spec_from_file_location("_hold_legacy_1909", SOURCE)
hold = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(hold)


@pytest.fixture
def files(tmp_path):
    gate, db = tmp_path / "gate.json", tmp_path / "test.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE sample (id INTEGER)")
    return gate, db


@pytest.mark.parametrize("legacy", [
    {"writing": True},
    {"writing": True, "writers": {"legacy_unknown": {"state": "busy"}}},
])
def test_ownerless_legacy_claim_requires_and_retains_sqlite_fence(files, legacy):
    gate, db = files
    gate.write_text(json.dumps(legacy), encoding="utf-8")
    competitor = sqlite3.connect(db, timeout=0)
    try:
        with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
            result = reader.wait_for_writer_yield(max_wait=0)
            assert result["safe"] is True, result
            assert result["reason"] == "writer_reservation_acquired"
            assert result["proof_scope"] == "writer_slot_and_sqlite_reservation"
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                competitor.execute("BEGIN IMMEDIATE")
            # Lease writes retire telemetry; the retained fence still blocks real writers.
            state = json.loads(gate.read_text())
            assert not ({"writers", "writing", "yielded_at"} & state.keys())
        competitor.execute("BEGIN IMMEDIATE")
        competitor.rollback()
    finally:
        competitor.close()


def test_legacy_claim_does_not_bypass_real_writer(files):
    gate, db = files
    gate.write_text('{"writing":true}', encoding="utf-8")
    writer = sqlite3.connect(db, timeout=0)
    writer.execute("BEGIN IMMEDIATE")
    try:
        with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
            result = reader.wait_for_writer_yield(max_wait=0)
            assert result["safe"] is False
            assert result["reason"] == "sqlite_writer_busy"
    finally:
        writer.rollback()
        writer.close()


def test_legacy_claim_without_database_proof_is_unsafe(files):
    gate, _ = files
    gate.write_text('{"writing":true}', encoding="utf-8")
    with hold.InteractiveHold("probe", path=gate) as reader:
        result = reader.wait_for_writer_yield(max_wait=0)
        assert result["safe"] is False
        assert result["reason"] == "writer_db_proof_unavailable"


@pytest.mark.parametrize("writers", [
    {"registered": {"state": "busy", "pid": os.getpid(), "created": psutil.Process().create_time()}},
    {"unknown_other": {"state": "busy"}},
    {"legacy_unknown": {"state": "busy", "extra": "untrusted"}},
])
def test_obsolete_busy_claims_do_not_replace_real_admission(files, writers):
    gate, db = files
    gate.write_text(json.dumps({"writing": True, "writers": writers}), encoding="utf-8")
    with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
        result = reader.wait_for_writer_yield(max_wait=0)
        assert result["safe"] is True
        assert result["reason"] == "writer_reservation_acquired"


def test_legacy_shortcut_still_refuses_lost_hold(files, monkeypatch):
    gate, db = files
    gate.write_text('{"writing":true}', encoding="utf-8")
    with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
        hold.release(reader.holder_id, path=gate)
        result = reader.wait_for_writer_yield(max_wait=0)
        assert result["safe"] is False
        assert result["reason"] == "interactive_hold_lost"


@pytest.mark.parametrize("budget", [True, -1, float("nan"), "bad"])
def test_legacy_recovery_rejects_invalid_budget(files, budget):
    gate, db = files
    gate.write_text('{"writing":true}', encoding="utf-8")
    with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
        result = reader.wait_for_writer_yield(max_wait=budget)
        assert result["safe"] is False
        assert result["error_name"] == "ValueError"


def test_legacy_recovery_never_waits_for_ownerless_ack(files, monkeypatch):
    gate, db = files
    gate.write_text('{"writing":true}', encoding="utf-8")
    deadlines = []
    real_acquire = hold._acquire_reader_reservation

    def observe(database, deadline):
        deadlines.append(deadline - hold.time.monotonic())
        return real_acquire(database, deadline)

    monkeypatch.setattr(hold, "_acquire_reader_reservation", observe)
    with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
        assert reader.wait_for_writer_yield()["safe"] is True
    assert len(deadlines) == 1 and 0 < deadlines[0] <= 2.0


def test_idle_registered_writer_does_not_perpetuate_legacy_latch(files):
    gate, db = files
    gate.write_text(json.dumps({"writing": True, "writers": {
        "legacy_unknown": {"state": "busy"},
        "parked": {"state": "idle", "pid": os.getpid(), "created": psutil.Process().create_time()},
    }}), encoding="utf-8")
    with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
        assert reader.wait_for_writer_yield(max_wait=0)["safe"] is True


def test_obsolete_mixed_registry_cannot_perpetuate_latch(files):
    gate, db = files
    gate.write_text(json.dumps({"writing": True, "writers": {
        "legacy_unknown": {"state": "busy"},
        "working": {"state": "busy", "pid": os.getpid(), "created": psutil.Process().create_time()},
    }}), encoding="utf-8")
    with hold.InteractiveHold("probe", path=gate, db_path=db) as reader:
        assert reader.wait_for_writer_yield(max_wait=0)["safe"] is True
