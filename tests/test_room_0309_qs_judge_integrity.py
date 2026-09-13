"""Judge verdict is authoritative; malformed output must never become verification."""
import argparse
import json
import math
import os
from pathlib import Path
import sqlite3

import pytest
import clm_qwen_verify_runner as V
import clm_qsleep_repair_loop as R


@pytest.fixture(autouse=True)
def module_identity():
    expected = Path(os.environ.get("QS_EXPECT_BIN", str(Path(__file__).resolve().parents[1] / "bin"))).resolve()
    assert V.__file__ is not None and R.__file__ is not None
    assert Path(V.__file__).resolve().parent == expected
    assert Path(R.__file__).resolve().parent == expected


def row():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    result = db.execute("""SELECT 1 id, 7 raw_turn_id, 'fact' subject, 'sub' subtopic,
        'The source records a fact.' point, 'evidence' evidence_snippet,
        0.99 confidence, 'pending' verify_status, NULL qwen_verify_status,
        0 vector_eligible, 'legacy_heuristic' verify_source""").fetchone()
    db.close()
    return result


@pytest.mark.parametrize("verdict", ["rejected", "needs_review", "quarantine"])
@pytest.mark.parametrize("pipeline", ["verify", "repair"])
def test_high_score_cannot_override_negative_judge(monkeypatch, verdict, pipeline):
    monkeypatch.setattr(V, "score_row", lambda *a: (0.99, "local:test", verdict))
    if pipeline == "verify":
        decisions, metrics = V.build_decisions_with_metrics([row()], "local_qwen_server")
        assert metrics["error_count"] == 0
    else:
        result = R.repair_rows(None, [row()], "local_qwen_server", argparse.Namespace())
        decisions = result["decisions"]
        assert result["errors"] == []
    assert decisions[0]["verdict"] == verdict
    assert decisions[0]["vector_eligible"] == 0


@pytest.mark.parametrize("score", [True, False, None, "0.9", [], {}, math.nan, math.inf, -math.inf, -0.01, 1.01])
def test_parser_rejects_non_numeric_or_nonfinite(score):
    with pytest.raises(ValueError):
        V.parse_verify_json(json.dumps({"score": score, "verdict": "semantic_verified"}))


@pytest.mark.parametrize("verdict", [None, "", "yes", True, {}, "Semantic_Verified"])
def test_missing_or_invalid_verdict_never_inferred(verdict):
    with pytest.raises(ValueError, match="verdict"):
        V.parse_verify_json(json.dumps({"score": 0.99, "verdict": verdict}))


@pytest.mark.parametrize("score", [True, "0.9", math.nan, math.inf, -1.0, 1.1])
@pytest.mark.parametrize("pipeline", ["verify", "repair"])
def test_scorer_poison_is_retryable_and_later_row_runs(monkeypatch, score, pipeline):
    values = iter([(score, "local:test", "semantic_verified"), (0.9, "local:test", "semantic_verified")])
    monkeypatch.setattr(V, "score_row", lambda *a: next(values))
    if pipeline == "verify":
        decisions, metrics = V.build_decisions_with_metrics([row(), row()], "local_qwen_server")
        errors = metrics["errors"]
    else:
        result = R.repair_rows(None, [row(), row()], "local_qwen_server", argparse.Namespace())
        decisions, errors = result["decisions"], result["errors"]
    assert len(decisions) == 1
    assert len(errors) == 1
    assert errors[0]["retryable"] is True


@pytest.mark.parametrize("pipeline", ["verify", "repair"])
def test_real_judge_requires_verdict(monkeypatch, pipeline):
    monkeypatch.setattr(V, "score_row", lambda *a: (0.99, "local:test", None))
    if pipeline == "verify":
        decisions, metrics = V.build_decisions_with_metrics([row()], "local_qwen_server")
        errors = metrics["errors"]
    else:
        result = R.repair_rows(None, [row()], "local_qwen_server", argparse.Namespace())
        decisions, errors = result["decisions"], result["errors"]
    assert decisions == []
    assert len(errors) == 1


def test_zero_is_valid_and_negative_is_final():
    score, verdict, _ = V.parse_verify_json('{"score":0,"verdict":"rejected"}')
    assert score == 0.0
    assert verdict == "rejected"


@pytest.mark.parametrize("module", [V, R])
def test_connection_writer_and_readonly_policy(tmp_path, module):
    path = tmp_path / "clone.db"
    with module.connect(path) as db:
        assert db.execute("PRAGMA busy_timeout").fetchone()[0] == 60000
        db.execute("CREATE TABLE fixture(x)")
    with module.connect(path, readonly=True) as db:
        assert db.execute("PRAGMA busy_timeout").fetchone()[0] == 30000
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1


def test_repair_mock_apply_is_explicitly_gated_before_db_open(monkeypatch):
    monkeypatch.setattr(R, "connect", lambda *a, **k: pytest.fail("must gate before DB open"))
    args = argparse.Namespace(apply=True, scorer="confidence_mock", ledger=None, db="not-a-live-db")
    with pytest.raises(RuntimeError, match="mock_apply"):
        R.run(args)


def test_repair_local_apply_requires_named_permission(monkeypatch):
    monkeypatch.setattr(R, "connect", lambda *a, **k: pytest.fail("must gate before DB open"))
    args = argparse.Namespace(apply=True, scorer="local_qwen_server", ledger=None, db="not-a-live-db")
    with pytest.raises(RuntimeError, match="local_llm"):
        R.run(args)


@pytest.mark.parametrize("grounded", ["false", "true", 1, {}, []])
def test_consensus_requires_json_boolean(grounded):
    votes = [{"score": 0.99, "verdict": "semantic_verified",
              "claims": [{"claim_id": "c1", "grounded": grounded}]} for _ in range(3)]
    assert V.consensus_verify_decision(votes)["vector_eligible"] == 0


def test_one_vote_cannot_duplicate_claims_to_manufacture_consensus():
    vote = {"score": 0.99, "verdict": "semantic_verified",
            "claims": [{"claim_id": "c1", "grounded": True}] * 3}
    others = [{"score": 0.99, "verdict": "semantic_verified", "claims": []}] * 2
    assert V.consensus_verify_decision([vote] + others)["vector_eligible"] == 0


@pytest.mark.parametrize("pipeline", ["verify", "repair"])
@pytest.mark.parametrize("item", [
    {"score": float("nan"), "verdict": "semantic_verified", "vector_eligible": 1},
    {"score": 0.99, "verdict": "rejected", "vector_eligible": 1},
    {"score": 0.99, "verdict": "yes", "vector_eligible": 0},
    {"score": 0.01, "verdict": "semantic_verified", "vector_eligible": 1},
])
def test_direct_writer_cannot_bypass_validation(pipeline, item):
    con = sqlite3.connect(":memory:")
    with pytest.raises(ValueError):
        if pipeline == "verify":
            V.write_decisions(con, [item], "test")
        else:
            R.write_repair_decisions(con, [item], "test")
    assert not con.in_transaction
    con.close()


@pytest.mark.parametrize("pipeline", ["verify", "repair"])
@pytest.mark.parametrize("change", ["point", "tombstone", "terminal", "owner"])
def test_write_fences_edits_during_judge(tmp_path, monkeypatch, pipeline, change):
    from test_write_decisions_same_run_replay import _make_db
    path = tmp_path / "fenced.db"
    _make_db(path)
    con = V.connect(path)
    original = con.execute("SELECT * FROM distilled_points WHERE id=1").fetchone()
    monkeypatch.setattr(V, "score_row", lambda *a: (0.99, "local:test", "semantic_verified"))
    if pipeline == "verify":
        decisions = V.build_decisions([original], "local_qwen_server")
    else:
        decisions = R.repair_rows(con, [original], "local_qwen_server", argparse.Namespace())["decisions"]
    if change == "point":
        con.execute("UPDATE distilled_points SET point='new source meaning' WHERE id=1")
    elif change == "tombstone":
        con.execute("UPDATE distilled_points SET deleted_at='2026-09-13T00:00:00Z' WHERE id=1")
    elif change == "terminal":
        con.execute("UPDATE distilled_points SET verify_status='rejected' WHERE id=1")
    else:
        con.execute("UPDATE distilled_points SET verify_source='new-owner' WHERE id=1")
    con.commit()
    if pipeline == "verify":
        V.write_decisions(con, decisions, "stale-run")
    else:
        R.write_repair_decisions(con, decisions, "stale-run")
    assert con.execute("SELECT qwen_verify_status FROM distilled_points WHERE id=1").fetchone()[0] is None
    assert con.execute("SELECT 1 FROM qwen_semantic_scores").fetchone() is None
    con.close()
