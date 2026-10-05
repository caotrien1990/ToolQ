# pyright: reportAttributeAccessIssue=false
"""Auto-apply must distinguish unavailable judgement from a negative verdict."""
from __future__ import annotations

import json
import sqlite3
import sys
import types
from datetime import datetime, timezone

import pytest

from test_dra05_apply_all_pause_generation import load_module, _seed_pending, _wire
from test_auto_adjudicate_regressions import _load, _db


@pytest.fixture
def route(tmp_path, monkeypatch):
    db = tmp_path / "review.db"
    _seed_pending(db)
    conn = sqlite3.connect(db)
    conn.execute("UPDATE review_queue SET candidate_type='redistill_candidate',payload_json=?,source_refs_json=?",
                 (json.dumps({"point": "fact", "confidence": .9}), '["raw:1"]'))
    conn.commit()
    conn.close()
    mod = load_module("room_apply_all", "clm_lib/routes_write.py")
    applied = _wire(mod, db, tmp_path)
    mod.json = json
    mod.datetime, mod.timezone = datetime, timezone
    mod._begin_immediate_with_retry = lambda c: c.execute("BEGIN IMMEDIATE")
    mod.live_server_generation = lambda: "live-gen-1"
    scorer = types.ModuleType("clm_lib.auto_adjudicate")
    monkeypatch.setitem(sys.modules, "clm_lib.auto_adjudicate", scorer)
    return mod, db, applied, scorer


def call(mod):
    return mod.handle_qjobs_apply_all({"candidate_type": "redistill_candidate", "generation": "live-gen-1"})


def status(db):
    with sqlite3.connect(db) as conn:
        return conn.execute("SELECT status FROM review_queue WHERE queue_id='qid-1'").fetchone()[0]


def test_missing_scorer_keeps_pending(route):
    mod, db, applied, _ = route
    result = call(mod)
    assert result["ok"] is False
    assert result["error_name"] == "SCORER_UNAVAILABLE"
    assert status(db) == "pending"
    assert applied == []


@pytest.mark.parametrize("verdict", [None, [], {"approve": "false"}, {"approve": False, "reason": "no_reranker"},
                                     {"approve": False, "reason": "reranker_unavailable"},
                                     {"approve": False, "reason": "gate_error:TimeoutError"}])
def test_missing_or_malformed_verdict_is_retryable(route, verdict):
    mod, db, applied, scorer = route
    scorer.score_redistill_candidate = lambda *a: verdict
    result = call(mod)
    assert result["ok"] is False
    assert result["failed"] == 1
    assert result["gated_out"] == 0
    assert status(db) == "pending"
    assert not applied


def test_scorer_exception_keeps_pending(route):
    mod, db, applied, scorer = route
    scorer.score_redistill_candidate = lambda *a: (_ for _ in ()).throw(TimeoutError("model unavailable"))
    result = call(mod)
    assert result["failed"] == 1
    assert status(db) == "pending"
    assert not applied


def test_rejection_does_not_apply_to_changed_queue_payload(route):
    mod, db, applied, scorer = route
    def score(*a):
        conn = sqlite3.connect(db)
        conn.execute("UPDATE review_queue SET payload_json=?", ('{"point":"replacement"}',))
        conn.commit()
        conn.close()
        return {"approve": False, "reason": "unfaithful"}
    scorer.score_redistill_candidate = score
    result = call(mod)
    assert status(db) == "pending"
    assert result["gated_out"] == 0
    assert result["failed"] == 1


def test_approval_carries_exact_snapshot_into_write_transaction(route):
    mod, db, applied, scorer = route
    scorer.score_redistill_candidate = lambda *a: {"approve": True}
    assert call(mod)["ok"] is True
    assert applied[0]["expected_candidate_type"] == "redistill_candidate"
    assert json.loads(applied[0]["expected_payload_json"])["point"] == "fact"
    assert applied[0]["expected_source_refs_json"] == '["raw:1"]'


def test_apply_exception_is_counted_without_aborting_batch(route):
    mod, db, applied, scorer = route
    scorer.score_redistill_candidate = lambda *a: {"approve": True}
    mod.handle_review_apply = lambda *a: (_ for _ in ()).throw(sqlite3.OperationalError("locked"))
    result = call(mod)
    assert result["ok"] is False
    assert result["failed"] == 1
    assert status(db) == "pending"


def test_review_apply_rejects_stale_snapshot_before_claim(route):
    mod, db, _, _ = route
    # Load a second copy so the production handler is not replaced by _wire.
    real = load_module("room_review_snapshot", "clm_lib/routes_write.py")
    real._bind_api_globals = lambda: None
    real.connect = lambda: sqlite3.connect(db)
    real._ensure_review_table = lambda c: None
    real._begin_immediate_with_retry = mod._begin_immediate_with_retry
    real.datetime, real.timezone, real.json = datetime, timezone, json
    result = real.handle_review_apply({"queue_id": "qid-1", "expected_candidate_type": "redistill_candidate",
                                      "expected_payload_json": '{"point":"old"}', "expected_source_refs_json": '["raw:1"]'})
    assert result["ok"] is False
    assert result["error_name"] == "CANDIDATE_CHANGED"
    assert status(db) == "pending"


@pytest.mark.parametrize("ref", ["raw:1", {"kind": "raw", "id": 1}, "raw:1:raw_turn_id=1"])
def test_scorer_accepts_typed_raw_refs(ref):
    sem, conn = _load(), _db()
    try:
        result = sem.score_redistill_candidate(conn, "PID 30560", [ref], .95, lambda *a, **k: [(0, .9)])
        assert result["approve"] is True
    finally:
        conn.close()


@pytest.mark.parametrize("confidence", [True, float("nan"), float("inf"), 2, -1])
def test_invalid_confidence_never_auto_approves(confidence):
    sem, conn = _load(), _db()
    try:
        result = sem.score_redistill_candidate(conn, "PID 30560", [1], confidence, lambda *a, **k: [(0, .9)])
        assert result["approve"] is False
        assert result.get("retryable") is True
    finally:
        conn.close()

@pytest.mark.parametrize("ranked", [[(0, float("inf"))], [(0, float("nan"))], [(9, .9)], [(True, .9)], [("bad", .9)], [(.5, .9)]])
def test_invalid_reranker_output_is_retryable(ranked):
    sem, conn = _load(), _db()
    try:
        result = sem.score_redistill_candidate(conn, "PID 30560", [1], .95, lambda *a, **k: ranked)
        assert result["approve"] is False
        assert result.get("retryable") is True
    finally:
        conn.close()
