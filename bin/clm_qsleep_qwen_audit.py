#!/usr/bin/env python3
"""Read-only QSleep audit for Qwen zero-touch guardrails."""
from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from clm_text_integrity import audit_envelope

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = ROOT / "librarian.db"
DEFAULT_OUT = ROOT / "staging" / "qsleep-qwen-audit"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect_ro(path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    return con


def table_exists(con: sqlite3.Connection, table: str) -> bool:
    return bool(con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone())


def column_exists(con: sqlite3.Connection, table: str, column: str) -> bool:
    if not table_exists(con, table):
        return False
    return any(str(r["name"]) == column for r in con.execute(f"PRAGMA table_info({table})"))


def audit(con: sqlite3.Connection, limit: int = 50) -> dict[str, Any]:
    if not table_exists(con, "distilled_points") or not column_exists(con, "distilled_points", "qwen_verify_status"):
        return {"ok": False, "error": "qwen_schema_missing"}
    report: dict[str, Any] = {
        "ok": True,
        "generated_at": utc_now(),
        "anomalies": {
            "unpromoted_evidence": [],
            "boundary_scores": [],
            "feedback_loops": [],
            "quarantine_decay": [],
        },
    }
    report["anomalies"]["unpromoted_evidence"] = [
        dict(r) for r in con.execute(
            """
            SELECT id, raw_turn_id, verify_status, qwen_verify_status, verify_source
            FROM distilled_points
            WHERE qwen_verify_status IS NULL
              AND COALESCE(verify_status, '') IN ('ok','metadata_reviewed')
            ORDER BY id ASC
            LIMIT ?
            """,
            (limit,),
        )
    ]
    if column_exists(con, "distilled_points", "qwen_score"):
        report["anomalies"]["boundary_scores"] = [
            dict(r) for r in con.execute(
                """
                SELECT id, raw_turn_id, qwen_score, qwen_verify_status, verify_source
                FROM distilled_points
                WHERE qwen_score >= 0.70 AND qwen_score <= 0.75
                ORDER BY qwen_score ASC, id ASC
                LIMIT ?
                """,
                (limit,),
            )
        ]
    if table_exists(con, "query_feedback"):
        report["anomalies"]["feedback_loops"] = [
            dict(r) for r in con.execute(
                """
                SELECT distilled_point_id, COUNT(*) AS feedback_events,
                       COUNT(DISTINCT agent_session_id) AS sessions
                FROM query_feedback
                GROUP BY distilled_point_id
                HAVING feedback_events >= 3
                ORDER BY feedback_events DESC
                LIMIT ?
                """,
                (limit,),
            )
        ]
    report["anomalies"]["quarantine_decay"] = [
        dict(r) for r in con.execute(
            """
            SELECT id, raw_turn_id, qwen_verify_status, verify_source, qwen_scored_at
            FROM distilled_points
            WHERE qwen_verify_status='quarantine'
              AND (qwen_scored_at IS NULL OR datetime(qwen_scored_at) <= datetime('now', '-14 days'))
            ORDER BY id ASC
            LIMIT ?
            """,
            (limit,),
        )
    ]
    report["counts"] = {key: len(value) for key, value in report["anomalies"].items()}
    findings = [
        {
            "finding_type": anomaly_type,
            "severity": "medium",
            "disposition": "review",
            "reason_code": anomaly_type,
            "object_id": item.get("id", item.get("distilled_point_id")),
        }
        for anomaly_type, items in report["anomalies"].items()
        for item in items
    ]
    return audit_envelope(
        "qsleep_qwen_audit",
        report,
        generated_at=report["generated_at"],
        findings=findings,
    )


def apply_qsleep_repair_candidate(
    con: sqlite3.Connection,
    *,
    point_id: int,
    repaired_point: str,
    repaired_chunk_text: str,
    run_id: str = "qsleep_repair_test",
) -> dict[str, Any]:
    """Apply an already-approved repair candidate and requeue it for VERIFY.

    This helper is intentionally opt-in and is not called by the read-only audit
    CLI. It is used by the DEVINE B24 harness to prove the cross-phase contract:
    QSleep repair -> VERIFY re-verify -> VECTORIZING re-index.
    """
    row = con.execute("SELECT id, raw_turn_id FROM distilled_points WHERE id=?", (point_id,)).fetchone()
    if not row:
        raise ValueError(f"missing_point:{point_id}")
    chunk = con.execute("SELECT id FROM rag_chunks WHERE point_id=? ORDER BY id ASC LIMIT 1", (point_id,)).fetchone()
    if not chunk:
        raise ValueError(f"missing_chunk_for_point:{point_id}")
    now = utc_now()
    con.execute("BEGIN")
    try:
        con.execute(
            """
            UPDATE distilled_points
            SET point=?,
                qwen_verify_status=NULL,
                vector_eligible=0,
                verify_source='qsleep_repair',
                qwen_score=NULL,
                qwen_scored_at=NULL,
                migration_batch_id=?
            WHERE id=?
            """,
            (repaired_point, run_id, point_id),
        )
        con.execute("UPDATE rag_chunks SET chunk_text=? WHERE id=?", (repaired_chunk_text, int(chunk["id"])))
        if table_exists(con, "status_transition_log"):
            con.execute(
                """
                INSERT INTO status_transition_log(
                    entity_table, entity_id, status_column, from_status, to_status, source, reason, created_at, migration_batch_id
                ) VALUES('distilled_points', ?, 'qwen_verify_status', 'quarantine', NULL, 'qsleep_repair', 'repair_requeue_verify', ?, ?)
                """,
                (point_id, now, run_id),
            )
        con.commit()
    except Exception:
        con.rollback()
        raise
    return {"ok": True, "point_id": point_id, "chunk_id": int(chunk["id"]), "verify_source": "qsleep_repair"}


def main() -> int:
    parser = argparse.ArgumentParser(description="Run read-only QSleep Qwen audit")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT))
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    with connect_ro(Path(args.db)) as con:
        report = audit(con, limit=args.limit)
    if args.write:
        out_dir = Path(args.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"qsleep_audit_{datetime.now().strftime('%Y%m%d')}.json"
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        report["out_path"] = str(out_path)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
