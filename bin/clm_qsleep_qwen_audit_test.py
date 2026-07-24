#!/usr/bin/env python3
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_qsleep_qwen_audit as A


def main() -> int:
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.executescript(
        """
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            verify_status TEXT,
            qwen_verify_status TEXT,
            verify_source TEXT,
            qwen_score REAL,
            qwen_scored_at TEXT
        );
        CREATE TABLE query_feedback(
            id INTEGER PRIMARY KEY,
            distilled_point_id INTEGER,
            feedback_type TEXT,
            agent_session_id TEXT,
            created_at TEXT
        );
        INSERT INTO distilled_points(id, raw_turn_id, verify_status, qwen_verify_status, verify_source, qwen_score, qwen_scored_at)
        VALUES(1, 1, 'ok', NULL, 'legacy_heuristic', NULL, NULL),
              (2, 2, 'metadata_reviewed', 'needs_review', 'qwen_auto', 0.72, '2026-06-30T00:00:00+00:00'),
              (3, 3, 'ok', 'quarantine', 'agent_quarantine', 0.90, '2026-06-01T00:00:00+00:00');
        INSERT INTO query_feedback(distilled_point_id, feedback_type, agent_session_id, created_at)
        VALUES(3, 'wrong', 'a', '2026-06-01'), (3, 'missing', 'b', '2026-06-02'), (3, 'contradicted', 'c', '2026-06-03');
        """
    )
    report = A.audit(con, limit=10)
    assert report["ok"] is True
    assert report["counts"]["unpromoted_evidence"] == 1
    assert report["counts"]["boundary_scores"] == 1
    assert report["counts"]["feedback_loops"] == 1
    assert report["counts"]["quarantine_decay"] == 1
    print("OK qsleep qwen audit")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
