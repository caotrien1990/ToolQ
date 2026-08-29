"""P2A residual: write_decisions skips same run_id; a new run_id still inserts (A33)."""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

import clm_qwen_verify_runner as V


def _make_db(path: Path) -> None:
    con = sqlite3.connect(path)
    con.executescript(
        """
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            subtopic TEXT,
            point TEXT,
            evidence_snippet TEXT,
            confidence REAL,
            verify_status TEXT,
            deleted_at TEXT,
            qwen_verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            verify_source TEXT,
            qwen_score REAL,
            qwen_scored_at TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE qwen_semantic_scores(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            distilled_point_id INTEGER NOT NULL,
            score REAL,
            verdict TEXT,
            evidence_summary TEXT,
            scored_at TEXT,
            model_version TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE status_transition_log(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_table TEXT,
            entity_id INTEGER,
            status_column TEXT,
            from_status TEXT,
            to_status TEXT,
            source TEXT,
            reason TEXT,
            created_at TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE harness_evidence(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT,
            phase TEXT,
            check_name TEXT,
            status TEXT,
            severity TEXT,
            evidence_json TEXT,
            created_at TEXT,
            source TEXT,
            migration_batch_id TEXT
        );
        INSERT INTO distilled_points(
            id, raw_turn_id, subject, subtopic, point, evidence_snippet, confidence,
            verify_status, qwen_verify_status, vector_eligible, verify_source,
            qwen_score, migration_batch_id
        ) VALUES
          (1, 10, 's', 'a', 'keep-ve0', 'e', 0.52, 'ok', NULL, 0, 'legacy_heuristic', NULL, 'predevine_v0');
        """
    )
    con.close()


def _counts(con: sqlite3.Connection) -> tuple[int, int, int]:
    scores = con.execute("SELECT COUNT(*) FROM qwen_semantic_scores").fetchone()[0]
    logs = con.execute("SELECT COUNT(*) FROM status_transition_log").fetchone()[0]
    evidence = con.execute("SELECT COUNT(*) FROM harness_evidence").fetchone()[0]
    return int(scores), int(logs), int(evidence)


def test_same_run_id_does_not_duplicate(tmp_path) -> None:
    db = tmp_path / "verify.db"
    _make_db(db)
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    item = {
        "distilled_point_id": 1,
        "score": 0.52,
        "verdict": "needs_review",
        "vector_eligible": 0,
        "model_version": "test-model",
    }
    V.write_decisions(con, [item], "run-a")
    V.write_decisions(con, [item], "run-a")
    assert _counts(con) == (1, 1, 1)
    ve = con.execute("SELECT vector_eligible FROM distilled_points WHERE id=1").fetchone()[0]
    assert int(ve or 0) == 0
    con.close()


def test_new_run_id_still_inserts_a33(tmp_path) -> None:
    db = tmp_path / "verify2.db"
    _make_db(db)
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    item = {
        "distilled_point_id": 1,
        "score": 0.52,
        "verdict": "needs_review",
        "vector_eligible": 0,
        "model_version": "test-model",
    }
    V.write_decisions(con, [item], "run-a")
    V.write_decisions(con, [item], "run-b")
    scores, logs, evidence = _counts(con)
    assert scores == 2
    assert logs == 2
    assert evidence == 2
    run_ids = {
        r[0]
        for r in con.execute(
            "SELECT DISTINCT migration_batch_id FROM qwen_semantic_scores"
        )
    }
    assert run_ids == {"run-a", "run-b"}
    ev_runs = {r[0] for r in con.execute("SELECT DISTINCT run_id FROM harness_evidence")}
    assert ev_runs == {"run-a", "run-b"}
    con.close()
