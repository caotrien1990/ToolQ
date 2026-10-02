#!/usr/bin/env python3
"""Import legacy heuristic audit report scores into memory_quality_scores table.

Deterministic Python importer — reads staged JSONL, maps issue_types to
quality dimensions, writes to librarian.db.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple, cast

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
DEFAULT_DB = HOME / "librarian.db"

ISSUE_TO_DIMENSION: Dict[str, str] = {
    "duplicate": "semantic_duplicate",
    "raw_rag_mismatch": "raw_rag_mismatch_risk",
    "missing_or_weak_distill": "distill_gap_risk",
    "wrong_distill": "distill_gap_risk",
    "encoding_or_command_corruption": "encoding_corruption_risk",
    "low_signal_noise": "noise_risk",
    "user_frustration_high": "frustration_guardrail",
    "stale_rule_or_policy": "stale_risk",
    "orphan_vector_or_chunk": "vector_gap_risk",
    "action_item": "action_item_signal",
}

SCORER_NAME = "legacy-heuristic-audit-v1"

SCORE_WEIGHT_DEFAULTS: Dict[str, float] = {
    "frustration_guardrail": 1.0,
    "raw_rag_mismatch_risk": 0.9,
    "semantic_duplicate": 0.85,
    "encoding_corruption_risk": 0.8,
    "distill_gap_risk": 0.8,
    "noise_risk": 0.5,
}


def get_score_weight(dimension: str) -> float:
    return SCORE_WEIGHT_DEFAULTS.get(dimension, 0.5)


CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS memory_quality_scores (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_table TEXT NOT NULL DEFAULT 'raw_turns',
    source_row_id INTEGER NOT NULL,
    raw_turn_id INTEGER,
    issue_type TEXT NOT NULL,
    dimension TEXT NOT NULL,
    score REAL NOT NULL,
    confidence REAL NOT NULL,
    severity TEXT,
    suggested_action TEXT,
    evidence_excerpt TEXT,
    reason TEXT,
    apply_status TEXT NOT NULL DEFAULT 'shadow_only',
    scorer TEXT NOT NULL DEFAULT 'legacy-heuristic-audit-v1',
    imported_at TEXT NOT NULL,
    report_path TEXT NOT NULL,
    source_run_id TEXT,
    computed_at TEXT,
    score_weight REAL NOT NULL DEFAULT 0.5,
    quality_score REAL,
    candidate_id TEXT,
    UNIQUE(run_id, source_id, issue_type, dimension, candidate_id)
)
"""

CREATE_INDEXES_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_mqs_run_id ON memory_quality_scores(run_id)",
    "CREATE INDEX IF NOT EXISTS idx_mqs_source_row_id ON memory_quality_scores(source_row_id)",
    "CREATE INDEX IF NOT EXISTS idx_mqs_dimension ON memory_quality_scores(dimension)",
    "CREATE INDEX IF NOT EXISTS idx_mqs_issue_type ON memory_quality_scores(issue_type)",
]

MIGRATE_COLUMNS_SQL: List[str] = [
    "ALTER TABLE memory_quality_scores ADD COLUMN source_run_id TEXT",
    "ALTER TABLE memory_quality_scores ADD COLUMN computed_at TEXT",
    "ALTER TABLE memory_quality_scores ADD COLUMN score_weight REAL NOT NULL DEFAULT 0.5",
    "ALTER TABLE memory_quality_scores ADD COLUMN quality_score REAL",
]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_report(path: str) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rows.append(json.loads(line))
    return rows


def map_row_to_insert(
    row: Dict[str, Any], report_path: str
) -> Tuple[Dict[str, Any], str]:
    issue_type = row["issue_type"]
    dimension = cast(str, ISSUE_TO_DIMENSION.get(issue_type, issue_type))
    confidence = float(row.get("confidence", 0.5))
    score = confidence
    score_weight = get_score_weight(dimension)
    quality_score = score * score_weight
    upsert_cols = [
        "source_run_id", "computed_at", "score", "confidence",
        "score_weight", "quality_score", "severity", "suggested_action",
        "evidence_excerpt", "reason", "apply_status", "scorer", "report_path",
    ]
    set_clause = ", ".join(f"{c}=excluded.{c}" for c in upsert_cols)
    sql = (
        "INSERT INTO memory_quality_scores "
        "(run_id, source_id, source_table, source_row_id, raw_turn_id, "
        "issue_type, dimension, score, confidence, severity, "
        "suggested_action, evidence_excerpt, reason, apply_status, "
        "scorer, imported_at, report_path, candidate_id, "
        "source_run_id, computed_at, score_weight, quality_score) "
        "VALUES ("
        ":run_id, :source_id, :source_table, :source_row_id, :raw_turn_id, "
        ":issue_type, :dimension, :score, :confidence, :severity, "
        ":suggested_action, :evidence_excerpt, :reason, :apply_status, "
        ":scorer, :imported_at, :report_path, :candidate_id, "
        ":source_run_id, :computed_at, :score_weight, :quality_score"
        ") "
        f"ON CONFLICT(run_id, source_id, issue_type, dimension, candidate_id) "
        f"DO UPDATE SET {set_clause}"
    )
    now = utc_now()
    params: Dict[str, Any] = {
        "run_id": row["run_id"],
        "source_id": row["source_id"],
        "source_table": "raw_turns",
        "source_row_id": int(Path(row["source_id"]).stem) if "/" in row["source_id"] or "\\" in row["source_id"] else int(row["source_id"].split(":")[1]) if ":" in row["source_id"] else 0,
        "raw_turn_id": row.get("raw_turn_id"),
        "issue_type": issue_type,
        "dimension": dimension,
        "score": score,
        "confidence": confidence,
        "severity": row.get("severity"),
        "suggested_action": row.get("suggested_action"),
        "evidence_excerpt": row.get("evidence_excerpt"),
        "reason": row.get("reason"),
        "apply_status": row.get("apply_status", "shadow_only"),
        "scorer": SCORER_NAME,
        "imported_at": now,
        "report_path": report_path,
        "candidate_id": row.get("candidate_id"),
        "source_run_id": row["run_id"],
        "computed_at": now,
        "score_weight": score_weight,
        "quality_score": quality_score,
    }
    return params, sql


def init_db(conn: sqlite3.Connection):
    conn.execute(CREATE_TABLE_SQL)
    for idx_sql in CREATE_INDEXES_SQL:
        try:
            conn.execute(idx_sql)
        except sqlite3.OperationalError:
            pass
    for mig_sql in MIGRATE_COLUMNS_SQL:
        try:
            conn.execute(mig_sql)
        except sqlite3.OperationalError:
            pass
    conn.commit()


def expected_count(report_rows: List[Dict[str, Any]]) -> int:
    return len(report_rows)


def do_dry_run(report_rows: List[Dict[str, Any]], report_path: str):
    counts_by_issue: Dict[str, int] = {}
    counts_by_dim: Dict[str, int] = {}
    for row in report_rows:
        it = row["issue_type"]
        dim = cast(str, ISSUE_TO_DIMENSION.get(it, it))
        counts_by_issue[it] = counts_by_issue.get(it, 0) + 1
        counts_by_dim[dim] = counts_by_dim.get(dim, 0) + 1

    print(f"=== DRY RUN ===")
    print(f"Report: {report_path}")
    print(f"Total rows parsed: {len(report_rows)}")
    print(f"Expected inserts: {expected_count(report_rows)}")
    print(f"")
    print("By issue_type:")
    for k, v in sorted(counts_by_issue.items()):
        print(f"  {k}: {v}")
    print("")
    print("By mapped dimension:")
    for k, v in sorted(counts_by_dim.items()):
        print(f"  {k}: {v}")
    print()
    for i, row in enumerate(report_rows):
        params, _ = map_row_to_insert(row, report_path)
        print(f"  [{i+1}] {params['source_id']:20s} | {params['issue_type']:35s} -> {params['dimension']:30s} | score={params['score']:.2f} | weight={params['score_weight']:.2f} | quality={params['quality_score']:.2f}")


def do_import(conn: sqlite3.Connection, report_rows: List[Dict[str, Any]], report_path: str, db_path: str) -> tuple[int, int]:
    inserted = 0
    skipped = 0
    for row in report_rows:
        params, sql = map_row_to_insert(row, report_path)
        try:
            cursor = conn.execute(sql, params)
            if cursor.rowcount > 0:
                inserted += 1
            else:
                skipped += 1
        except sqlite3.IntegrityError:
            skipped += 1
    conn.commit()
    return inserted, skipped


def do_rollback(conn: sqlite3.Connection, run_id: str):
    cursor = conn.execute("DELETE FROM memory_quality_scores WHERE run_id = ?", (run_id,))
    deleted = cursor.rowcount
    conn.commit()
    return deleted


def do_summary(conn: sqlite3.Connection, run_id: str) -> Dict[str, Any]:
    cursor = conn.execute(
        "SELECT COUNT(*), COUNT(DISTINCT dimension), COUNT(DISTINCT issue_type) "
        "FROM memory_quality_scores WHERE run_id = ?",
        (run_id,),
    )
    total, dim_count, issue_count = cursor.fetchone()

    cursor = conn.execute(
        "SELECT dimension, COUNT(*), AVG(score), AVG(confidence), AVG(quality_score) "
        "FROM memory_quality_scores WHERE run_id = ? "
        "GROUP BY dimension ORDER BY dimension",
        (run_id,),
    )
    dims: List[Dict[str, Any]] = []
    for row in cursor.fetchall():
        dims.append({
            "dimension": row[0],
            "count": row[1],
            "avg_score": round(row[2], 4) if row[2] else 0,
            "avg_confidence": round(row[3], 4) if row[3] else 0,
            "avg_quality_score": round(row[4], 4) if row[4] else 0,
        })

    return {
        "run_id": run_id,
        "total_rows": total,
        "dimension_count": dim_count,
        "issue_type_count": issue_count,
        "dimensions": dims,
    }


def main():
    parser = argparse.ArgumentParser(description="Import legacy heuristic audit scores into memory_quality_scores")
    parser.add_argument("--report", help="Path to report JSONL file")
    parser.add_argument("--db", default=str(DEFAULT_DB), help=f"Path to librarian.db (default: {DEFAULT_DB})")
    parser.add_argument("--run-id", help="Override run_id from report (default: use report's run_id)")
    parser.add_argument("--dry-run", action="store_true", help="Parse and print summary without DB write")
    parser.add_argument("--rollback-run-id", help="Delete all scores for given run_id from memory_quality_scores")
    parser.add_argument("--summary-json", help="Write summary JSON to file")
    args = parser.parse_args()

    if args.rollback_run_id:
        conn = sqlite3.connect(args.db)
        init_db(conn)
        deleted = do_rollback(conn, args.rollback_run_id)
        print(f"Rollback: deleted {deleted} row(s) for run_id={args.rollback_run_id}")
        conn.close()
        return

    if not args.report:
        parser.error("--report is required for import/dry-run")
    report_path = os.path.abspath(args.report)
    if not os.path.isfile(report_path):
        print(f"ERROR: report file not found: {report_path}", file=sys.stderr)
        sys.exit(1)

    report_rows = load_report(report_path)
    if not report_rows:
        print("ERROR: empty report", file=sys.stderr)
        sys.exit(1)

    run_id = args.run_id or report_rows[0].get("run_id", "unknown")

    if args.dry_run:
        do_dry_run(report_rows, report_path)
        return

    conn = sqlite3.connect(args.db)
    init_db(conn)

    inserted, skipped = do_import(conn, report_rows, report_path, args.db)

    total_in_db = conn.execute(
        "SELECT COUNT(*) FROM memory_quality_scores WHERE run_id = ?",
        (run_id,),
    ).fetchone()[0]

    summary = do_summary(conn, run_id)

    print(f"=== IMPORT SUMMARY ===")
    print(f"DB: {args.db}")
    print(f"Report: {report_path}")
    print(f"Run ID: {run_id}")
    print(f"Rows in report: {len(report_rows)}")
    print(f"Inserted: {inserted}")
    print(f"Skipped (duplicate): {skipped}")
    print(f"Total in memory_quality_scores for run_id: {total_in_db}")
    print()
    print("Dimensions:")
    for d in summary["dimensions"]:
        print(f"  {d['dimension']:30s} | count={d['count']:3d} | avg_score={d['avg_score']:.4f} | avg_confidence={d['avg_confidence']:.4f} | avg_quality_score={d['avg_quality_score']:.4f}")
    print()
    print(f"Unique dimensions: {summary['dimension_count']}")
    print(f"Unique issue_types: {summary['issue_type_count']}")

    if args.summary_json:
        with open(args.summary_json, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2, ensure_ascii=False)
        print(f"Summary written to: {args.summary_json}")

    conn.close()


if __name__ == "__main__":
    main()
