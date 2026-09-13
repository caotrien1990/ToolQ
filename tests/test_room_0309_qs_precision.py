"""R7 weights, frozen cohorts and queue crash/replay using disposable SQLite only."""
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from clm_lib import qs_precision as Q

NOW = datetime(2026, 9, 13, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def identity():
    expected = Path(os.environ.get("QS_EXPECT_BIN", str(Path(__file__).resolve().parents[1] / "bin")))
    assert Q.__file__ is not None
    assert Path(Q.__file__).resolve() == (expected / "clm_lib/qs_precision.py").resolve()


def sample(point_id=1):
    return {"id": point_id, "raw_turn_id": 1, "point": "Source fact", "confidence": 0.0,
            "subject": "s", "subtopic": "t", "evidence_snippet": "e",
            "deleted_at": None, "verify_status": "ok", "qwen_verify_status": None,
            "vector_eligible": 0, "verify_source": "legacy", "created_at": "2025-01-01T00:00:00Z",
            "source_id": 1, "raw_deleted_at": None, "raw_source_hash": "a" * 64}


def test_weights_no_renormalize_and_zero_not_default():
    row = dict(sample(), contradiction=0, retrieval_hits=0, feedback_samples=10, bad_feedback=0)
    result = Q.priority(row, now=NOW)
    assert result["score"] == pytest.approx(.45)
    assert result["components"]["uncertainty"] == 1
    assert not result["missing_vector_enabled"]


@pytest.mark.parametrize("coverage,hits,cycles,has_vector,expected", [
    (.94, 20, 3, False, 0), (None, 20, 3, False, 0),
    (.95, 2, 3, False, 0), (.95, 3, 1, False, 0),
    (.95, 3, 2, None, 0), (.95, 3, 2, True, 0),
    (.95, 3, 2, False, 1), (.95, 3, 2, 0, 1)])
def test_missing_vector_coverage_gate(coverage, hits, cycles, has_vector, expected):
    row = dict(sample(), retrieval_hits=hits, backfill_cycles=cycles, has_vector=has_vector)
    assert Q.priority(row, now=NOW, coverage=coverage)["components"]["missing_vector"] == expected


def test_unknown_and_sparse_feedback_neutral():
    result = Q.priority(dict(sample(), confidence=None, retrieval_hits=200,
                             feedback_samples=9, bad_feedback=1), now=NOW)
    assert result["components"]["uncertainty"] == .5
    assert result["components"]["retrieval_bad_feedback"] == .5
    assert "confidence" in result["unknown"]


def test_timestamp_fallback_uses_real_last_retrieved_at():
    result = Q.priority(dict(sample(), qwen_scored_at="bad",
                             last_retrieved_at=NOW.isoformat()), now=NOW)
    assert result["components"]["staleness"] == 0


def fixture_db(tmp_path):
    db = tmp_path / "corpus.sqlite"
    source = sqlite3.connect(db)
    source.executescript("""
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, content_hash TEXT, deleted_at TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, point TEXT, confidence REAL,
            deleted_at TEXT, verify_status TEXT, qwen_verify_status TEXT, vector_eligible INTEGER,
            verify_source TEXT, created_at TEXT, subject TEXT, subtopic TEXT, evidence_snippet TEXT);
        INSERT INTO raw_turns VALUES(1,'source-a',NULL);
        INSERT INTO distilled_points VALUES(1,1,'Source fact',0,NULL,'ok',NULL,0,'legacy',
            '2025-01-01T00:00:00Z','s','t','e');
    """)
    source.commit()
    source.close()
    queue_path = tmp_path / "queue.sqlite"
    with sqlite3.connect(queue_path) as queue:
        Q.provision_queue(queue)
    return db, queue_path


def test_real_clone_scan_queue_is_durable_and_does_not_touch_source(tmp_path):
    db, queue_path = fixture_db(tmp_path)
    before = db.read_bytes()
    first = Q.run_candidate_page(db, queue_path, limit=1)
    assert first["scanned"] == 1 and len(first["candidate_ids"]) == 1
    assert first["candidate_only"] is True
    second = Q.run_candidate_page(db, queue_path, limit=1)
    assert second["after_id"] == 0
    third = Q.run_candidate_page(db, queue_path, limit=1)
    assert third["candidate_ids"] == first["candidate_ids"]
    assert db.read_bytes() == before
    with sqlite3.connect(queue_path) as q:
        assert len(q.execute("SELECT candidate_key FROM qs_precision_candidates").fetchall()) == 1
        assert len(q.execute("SELECT receipt_json FROM qs_precision_journal").fetchall()) == 3


def test_replay_and_stale_cursor_fence(tmp_path):
    _, path = fixture_db(tmp_path)
    with sqlite3.connect(path) as q:
        first = Q.enqueue_page(q, [sample()], corpus_key="clone", after_id=0, now=NOW)
        assert Q.enqueue_page(q, [sample()], corpus_key="clone", after_id=0, now=NOW) == first
        with pytest.raises(RuntimeError, match="CURSOR_CHANGED"):
            Q.enqueue_page(q, [sample(2)], corpus_key="clone", after_id=0, now=NOW)
        assert q.execute("SELECT after_id FROM qs_precision_cursor").fetchone()[0] == 1


def test_failure_before_receipt_rolls_back_queue_and_cursor(tmp_path):
    _, path = fixture_db(tmp_path)
    with sqlite3.connect(path) as q:
        q.execute("""CREATE TRIGGER fail_receipt BEFORE INSERT ON qs_precision_journal
                     BEGIN SELECT RAISE(ABORT,'simulated interruption'); END""")
        q.commit()
        with pytest.raises(sqlite3.IntegrityError, match="simulated"):
            Q.enqueue_page(q, [sample()], corpus_key="clone", after_id=0, now=NOW)
        assert q.execute("SELECT 1 FROM qs_precision_candidates").fetchone() is None
        assert q.execute("SELECT 1 FROM qs_precision_cursor").fetchone() is None


@pytest.mark.parametrize("mutation", ["source_hash", "evidence", "raw_dead", "point_dead"])
def test_stale_candidates_superseded_only_for_exact_point_and_corpus(tmp_path, mutation):
    _, path = fixture_db(tmp_path)
    with sqlite3.connect(path) as q:
        first = Q.enqueue_page(q, [sample()], corpus_key="clone", after_id=0, now=NOW)
        Q.enqueue_page(q, [sample()], corpus_key="other", after_id=0, now=NOW)
        Q.enqueue_page(q, [], corpus_key="clone", after_id=1, now=NOW)
        updated = sample()
        field = {"source_hash":"raw_source_hash", "evidence":"evidence_snippet",
                 "raw_dead":"raw_deleted_at", "point_dead":"deleted_at"}[mutation]
        updated[field] = "changed"
        Q.enqueue_page(q, [updated], corpus_key="clone", after_id=0, now=NOW + timedelta(seconds=1))
        assert q.execute("SELECT state FROM qs_precision_candidates WHERE candidate_key=?",
                         (first["candidate_ids"][0],)).fetchone()[0] == "superseded"
        assert q.execute("SELECT state FROM qs_precision_candidates WHERE corpus_key='other'").fetchone()[0] == "candidate"


def canary():
    return {"manifest_hash":"a"*64, "corpus_epoch":1, "vector_epoch":2, "label_hash":"b"*64,
            "query_ids":["q1","q2"], "sample_size":2, "recall_at_5":.8, "mrr":.7}


def test_canary_relative_regression_even_when_under_two_percentage_points():
    assert Q.paired_canary(canary(), dict(canary(), recall_at_5=.783))["allow_apply"] is False
    assert Q.paired_canary(canary(), dict(canary(), recall_at_5=.784))["allow_apply"] is True


@pytest.mark.parametrize("change", [
    {"query_ids":["q1"]}, {"sample_size":1}, {"recall_at_5":None},
    {"mrr":float("nan")}, {"corpus_epoch":2}, {"label_hash":None},
])
def test_canary_unknown_or_drift_never_passes(change):
    assert not Q.paired_canary(canary(), dict(canary(), **change))["allow_apply"]


def test_zero_baseline_and_circuit_never_auto_pass():
    assert not Q.paired_canary(dict(canary(), mrr=0), canary())["allow_apply"]
    assert Q.paired_canary(canary(), canary(), consecutive_rollbacks=2)["reason"] == "circuit_open"


def test_no_implicit_schema_creation(tmp_path):
    db, _ = fixture_db(tmp_path)
    qpath = tmp_path / "empty.sqlite"
    sqlite3.connect(qpath).close()
    with pytest.raises(RuntimeError, match="QUEUE_SCHEMA_MISSING"):
        Q.run_candidate_page(db, qpath)
    with sqlite3.connect(qpath) as q:
        assert q.execute("SELECT name FROM sqlite_master").fetchall() == []


def test_nightly_flag_off_and_flag_on_execute_real_candidate_worker(tmp_path):
    import ast
    import subprocess
    import sys
    target = Path(__file__).resolve().parents[1]
    source = (target / "qsleep/bin/clm_qnight_runner.py").read_text(encoding="utf-8-sig")
    tree = ast.parse(source)
    definition = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_precision_job")
    namespace = {}
    exec(compile(ast.Module(body=[definition], type_ignores=[]), "nightly_job", "exec"), namespace)
    build_job = namespace["_precision_job"]
    assert build_job({}, tmp_path, sys.executable) == []
    jobs = build_job({"CLM_QS_PRECISION":"1"}, tmp_path, sys.executable)
    assert jobs[0][0] == "p4_precision"
    # Execute the real command's worker on the cloned source/queue, no resident/GPU.
    db, queue_path = fixture_db(tmp_path)
    cmd = jobs[0][1]
    cmd[1] = str(target / "bin/clm_qsleep_precision.py")
    cmd[cmd.index("--db") + 1] = str(db)
    cmd[cmd.index("--queue") + 1] = str(queue_path)
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stderr + result.stdout
    assert json.loads(result.stdout)["candidate_only"] is True


def test_low_priority_exploration_rotates_across_twenty_days(tmp_path):
    _, path = fixture_db(tmp_path)
    selected = set()
    with sqlite3.connect(path) as q:
        for day in range(Q.EXPLORATION_EVERY):
            rows = [dict(sample(i), confidence=1.0, created_at=(NOW + timedelta(days=day)).isoformat())
                    for i in range(1, 21)]
            result = Q.enqueue_page(q, rows, corpus_key="rotation", after_id=0, now=NOW + timedelta(days=day))
            assert len(result["candidate_ids"]) == 1
            selected.update(r[0] for r in q.execute("SELECT point_id FROM qs_precision_candidates"))
            Q.enqueue_page(q, [], corpus_key="rotation", after_id=20, now=NOW + timedelta(days=day))
    assert selected == set(range(1,21))


def test_same_source_reactivation_receipt_matches_published_state(tmp_path):
    _, path = fixture_db(tmp_path)
    with sqlite3.connect(path) as q:
        first = Q.enqueue_page(q, [sample()], corpus_key="clone", after_id=0, now=NOW)
        Q.enqueue_page(q, [], corpus_key="clone", after_id=1, now=NOW)
        Q.enqueue_page(q, [dict(sample(), deleted_at="dead")], corpus_key="clone", after_id=0, now=NOW)
        Q.enqueue_page(q, [], corpus_key="clone", after_id=1, now=NOW + timedelta(seconds=1))
        restored = Q.enqueue_page(q, [sample()], corpus_key="clone", after_id=0, now=NOW + timedelta(seconds=2))
        assert restored["candidate_ids"] == first["candidate_ids"]
        assert q.execute("SELECT state FROM qs_precision_candidates").fetchone()[0] == "candidate"


@pytest.mark.parametrize("key,value", [("manifest_hash",""),("label_hash","bogus"),
                                      ("vector_epoch",True),("corpus_epoch",-1)])
def test_matching_but_invalid_canary_basis_does_not_pass(key, value):
    basis = dict(canary(), **{key:value})
    assert not Q.paired_canary(basis, basis)["allow_apply"]
