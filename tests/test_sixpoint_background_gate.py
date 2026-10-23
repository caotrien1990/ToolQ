"""Poison-cluster parking, restart-safe retry pacing, and fenced legacy retirement."""
import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
sys.path.insert(0, str(ROOT / "qsleep/bin"))
from test_room_1809_dedup_livelock_budget import d, _Job, _run, db, ledger  # noqa: F401,E402
from test_qnight_admission_resident import resident  # noqa: F401,E402
from clm_lib import interactive_hold as ih  # noqa: E402


def poison(monkeypatch):
    calls = []
    def fail(*args, **kwargs):
        calls.append(True)
        raise ValueError("DEDUP_RESPONSE_INVALID: expected unambiguous YES or NO")
    monkeypatch.setattr(d, "llm_same", fail)
    return calls


def park(db, ledger, monkeypatch):
    calls = poison(monkeypatch)
    stats = {}
    for index in range(3):
        candidates, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
        assert candidates == []
        if index < 2:
            assert stats.get("cluster_failed")
    assert stats.get("parked") is True and "cluster_failed" not in stats
    assert len(calls) == 3
    return calls


def test_poison_is_parked_durably_without_faking_completed_work(db, ledger, monkeypatch):
    calls = park(db, ledger, monkeypatch)
    candidates, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert stats.get("parked") and not stats.get("cluster_failed") and candidates == []
    assert len(calls) == 3
    assert not (ledger / d._PROGRESS_FILE).exists()
    assert db.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0
    receipt = json.loads((ledger / "dedup_cluster_failures.json").read_text())["clusters"]["c"]
    assert receipt["attempts"] == 3 and receipt["retry_at"] > 0
    assert receipt["member_ids"] == [1, 2]


@pytest.mark.parametrize("changed", [True, False])
def test_park_is_retried_after_content_change_or_cooldown(db, ledger, monkeypatch, changed):
    calls = park(db, ledger, monkeypatch)
    if changed:
        db.execute("UPDATE distilled_points SET point='alpha beta gamma hotel' WHERE id=2")
        db.commit()
    else:
        now = d.time.time()
        monkeypatch.setattr(d.time, "time", lambda: now + 7 * 3600)
    _, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert len(calls) == 4
    assert stats.get("cluster_failed") and not stats.get("parked")


def test_network_failure_is_not_poison_quarantine(db, ledger, monkeypatch):
    def down(*args, **kwargs): raise ConnectionError("transport down")
    monkeypatch.setattr(d, "llm_same", down)
    for _ in range(4):
        _, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
        # A shared dependency outage is pending work, not a poisoned cluster.
        assert stats.get("deferred") and stats.get("incomplete")
        assert stats.get("error_name") == "MODEL_UNAVAILABLE"
        assert not stats.get("parked") and not stats.get("cluster_failed")
        assert not (ledger / d._PROGRESS_FILE).exists()
        assert db.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0


def test_quarantine_save_failure_must_not_advance_window(db, ledger, monkeypatch):
    poison(monkeypatch)
    def broken(*args, **kwargs): raise OSError("ledger unavailable")
    monkeypatch.setattr(d.os, "replace", broken)
    with pytest.raises(OSError, match="ledger unavailable"):
        _run(_Job(ledger), {"c": [1, 2]}, db)


def test_resident_backoff_survives_reentry_and_preserves_pause(resident, monkeypatch, tmp_path):
    monkeypatch.setattr(resident, "LED", tmp_path)
    now = [1000.0]
    monkeypatch.setattr(resident.time, "time", lambda: now[0])
    calls = []
    monkeypatch.setattr(resident, "cycle", lambda: calls.append(True) or "failed")
    assert resident._cycle_with_backoff() == "failed"
    state = json.loads((tmp_path / "resident_retry.json").read_text())
    first = state["next_retry_at"]
    assert first > now[0] + resident.POLL
    assert resident._cycle_with_backoff() == "deferred(backoff)" and len(calls) == 1
    now[0] = first
    assert resident._cycle_with_backoff() == "failed"
    second = json.loads((tmp_path / "resident_retry.json").read_text())
    assert second["next_retry_at"] - now[0] > first - 1000
    now[0] = second["next_retry_at"]
    monkeypatch.setattr(resident, "cycle", lambda: "paused(interactive)")
    assert resident._cycle_with_backoff() == "paused(interactive)"
    assert json.loads((tmp_path / "resident_retry.json").read_text())["failures"] == 2
    monkeypatch.setattr(resident, "cycle", lambda: "ran")
    assert resident._cycle_with_backoff() == "ran"
    assert json.loads((tmp_path / "resident_retry.json").read_text())["failures"] == 0


def test_resident_exception_is_paced_and_delay_is_bounded(resident, monkeypatch, tmp_path):
    monkeypatch.setattr(resident, "LED", tmp_path)
    now = [1000.0]
    monkeypatch.setattr(resident.time, "time", lambda: now[0])
    def fail(): raise RuntimeError("repeated failure")
    monkeypatch.setattr(resident, "cycle", fail)
    for _ in range(10):
        with pytest.raises(RuntimeError, match="repeated failure"):
            resident._cycle_with_backoff()
        state = json.loads((tmp_path / "resident_retry.json").read_text())
        assert resident.POLL < state["next_retry_at"] - now[0] <= 3600
        now[0] = state["next_retry_at"]


@pytest.mark.parametrize("legacy", [{"writing": True}, {"writing": True, "writers": {"legacy_unknown": {"state": "busy"}}}])
def test_retired_registry_cannot_substitute_for_retained_sqlite_fence(tmp_path, legacy):
    gate, db_path = tmp_path / "gate.json", tmp_path / "proof.db"
    gate.write_text(json.dumps(legacy), encoding="utf-8")
    sqlite3.connect(db_path).close()
    with ih.InteractiveHold("test", path=gate, db_path=db_path) as hold:
        assert hold.wait_for_writer_yield(0)["safe"]
        saved = json.loads(gate.read_text())
        assert not ({"writers", "writing"} & saved.keys())
        contender = sqlite3.connect(db_path, timeout=0)
        try:
            with pytest.raises(sqlite3.OperationalError):
                contender.execute("BEGIN IMMEDIATE")
        finally:
            contender.close()
    with ih.InteractiveHold("again", path=gate, db_path=db_path) as hold:
        out = hold.wait_for_writer_yield(0)
        assert out["safe"] and out["reason"] != "legacy_writer_claim_fenced"


def test_registry_retirement_does_not_admit_busy_database(tmp_path):
    gate, db_path = tmp_path / "gate.json", tmp_path / "proof.db"
    gate.write_text(json.dumps({"writing": True}), encoding="utf-8")
    writer = sqlite3.connect(db_path)
    writer.execute("BEGIN IMMEDIATE")
    try:
        with ih.InteractiveHold("test", path=gate, db_path=db_path) as hold:
            assert hold.wait_for_writer_yield(0)["safe"] is False
        assert not ({"writers", "writing"} & json.loads(gate.read_text()).keys())
    finally:
        writer.rollback()
        writer.close()
