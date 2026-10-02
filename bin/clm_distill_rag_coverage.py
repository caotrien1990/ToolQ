#!/usr/bin/env python3
"""Read-only coverage gate for distilled_points -> rag_chunks promotion."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from clm_lib.schema import indexable_point_sql
# In place: a 2nd TextIOWrapper over sys.stdout.buffer closes the SHARED buffer when it is dropped,
# and under pytest that buffer is the capture file ("I/O operation on closed file", no tests ran).
_reconfigure = getattr(sys.stdout, "reconfigure", None)
if _reconfigure is not None:
    try:
        _reconfigure(encoding="utf-8", errors="replace")
    except (OSError, ValueError):
        pass


DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1]) / "librarian.db"
VERSION = "distill-rag-coverage.1"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class _AutoCloseReadonly(sqlite3.Connection):
    def __exit__(self, exc_type, exc, tb):  # type: ignore[override]
        try:
            return super().__exit__(exc_type, exc, tb)
        finally:
            self.close()


def connect_readonly(db: Path) -> sqlite3.Connection:
    uri = db.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, factory=_AutoCloseReadonly)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        return conn
    except BaseException:
        conn.close()
        raise


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    if not table_exists(conn, table):
        return set()
    return {str(row["name"]) for row in conn.execute(f"PRAGMA table_info({quote_ident(table)})")}


def optional_filter(columns: set[str], alias: str) -> str:
    if "deleted_at" in columns:
        return f" AND {alias}.deleted_at IS NULL"
    return ""


def eligible_filter(dp_columns: set[str]) -> str:
    # P6: eligible == indexable (clm_lib.schema.indexable_point_sql), the rule
    # index_chunk and the reconcile backfill apply. Counting `ok` only reported
    # 1.0 while 117681 servable points had no chunk.
    clauses = ["1=1" + indexable_point_sql(dp_columns)]
    if "point" in dp_columns:
        clauses.append("LENGTH(TRIM(COALESCE(dp.point, ''))) > 0")
    if "deleted_at" in dp_columns:
        clauses.append("dp.deleted_at IS NULL")
    return " AND ".join(clauses)


def scalar(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> int:
    return int(conn.execute(sql, params).fetchone()[0])


def validate_schema(conn: sqlite3.Connection) -> list[str]:
    issues: list[str] = []
    if not table_exists(conn, "distilled_points"):
        issues.append("missing_table:distilled_points")
    if not table_exists(conn, "rag_chunks"):
        issues.append("missing_table:rag_chunks")
    dp_columns = table_columns(conn, "distilled_points")
    rc_columns = table_columns(conn, "rag_chunks")
    for col in ("id", "raw_turn_id"):
        if "missing_table:distilled_points" not in issues and col not in dp_columns:
            issues.append(f"missing_column:distilled_points.{col}")
    if "point_id" not in rc_columns:
        issues.append("missing_column:rag_chunks.point_id")
    return sorted(set(issues))


def coverage_report(conn: sqlite3.Connection, *, limit: int = 50) -> dict[str, Any]:
    schema_issues = validate_schema(conn)
    query_only = int(conn.execute("PRAGMA query_only").fetchone()[0])
    report: dict[str, Any] = {
        "version": VERSION,
        "generated_at": utc_now(),
        "mode": "read_only_distilled_to_rag_coverage",
        "candidate_only": True,
        "query_only": query_only,
        "schema_issues": schema_issues,
        "coverage": {},
        "warnings": [],
        "missing_examples": [],
        "rag_index_mismatch_examples": [],
    }
    if schema_issues:
        report["warnings"].append("coverage_unknown_due_to_schema_issues")
        return report

    dp_columns = table_columns(conn, "distilled_points")
    rc_columns = table_columns(conn, "rag_chunks")
    eligible = eligible_filter(dp_columns)
    rc_live = optional_filter(rc_columns, "rc")

    eligible_count = scalar(conn, f"SELECT COUNT(*) FROM distilled_points dp WHERE {eligible}")
    chunked_count = scalar(
        conn,
        f"""
        SELECT COUNT(DISTINCT dp.id)
        FROM distilled_points dp
        JOIN rag_chunks rc ON rc.point_id = dp.id{rc_live}
        WHERE {eligible}
        """,
    )
    missing_count = scalar(
        conn,
        f"""
        SELECT COUNT(*)
        FROM distilled_points dp
        WHERE {eligible}
          AND NOT EXISTS (
              SELECT 1 FROM rag_chunks rc WHERE rc.point_id = dp.id{rc_live}
          )
        """,
    )
    report["coverage"] = {
        "eligible_distilled_points": eligible_count,
        "with_rag_chunk": chunked_count,
        "missing_rag_chunk": missing_count,
        # STT-42: coverage_ratio of 1.0 with zero eligible points is misleading
        # (looks like full coverage). Report None and flag the empty case instead.
        "coverage_ratio": None if eligible_count == 0 else round(chunked_count / eligible_count, 6),
    }
    if eligible_count == 0:
        report["warnings"].append("no_eligible_distilled_points")

    if "rag_indexed" in dp_columns:
        mismatch_count = scalar(
            conn,
            f"""
            SELECT COUNT(*)
            FROM distilled_points dp
            WHERE {eligible}
              AND COALESCE(dp.rag_indexed, 0) = 1
              AND NOT EXISTS (
                  SELECT 1 FROM rag_chunks rc WHERE rc.point_id = dp.id{rc_live}
              )
            """,
        )
        report["coverage"]["rag_indexed_but_missing_chunk"] = mismatch_count
        if mismatch_count:
            report["warnings"].append("rag_indexed_flag_mismatch")

    if missing_count:
        report["warnings"].append("eligible_distilled_points_missing_rag_chunks")
        rows = conn.execute(
            f"""
            SELECT dp.id AS distilled_point_id,
                   dp.raw_turn_id,
                   COALESCE(dp.subject, '') AS subject,
                   COALESCE(dp.subtopic, '') AS subtopic,
                   SUBSTR(COALESCE(dp.point, ''), 1, 220) AS point_excerpt,
                   COALESCE(dp.verify_status, '') AS verify_status,
                   COALESCE(dp.rag_indexed, 0) AS rag_indexed
            FROM distilled_points dp
            WHERE {eligible}
              AND NOT EXISTS (
                  SELECT 1 FROM rag_chunks rc WHERE rc.point_id = dp.id{rc_live}
              )
            ORDER BY dp.id
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        report["missing_examples"] = [dict(row) for row in rows]

    if report["coverage"].get("rag_indexed_but_missing_chunk", 0):
        rows = conn.execute(
            f"""
            SELECT dp.id AS distilled_point_id,
                   dp.raw_turn_id,
                   COALESCE(dp.subject, '') AS subject,
                   SUBSTR(COALESCE(dp.point, ''), 1, 220) AS point_excerpt
            FROM distilled_points dp
            WHERE {eligible}
              AND COALESCE(dp.rag_indexed, 0) = 1
              AND NOT EXISTS (
                  SELECT 1 FROM rag_chunks rc WHERE rc.point_id = dp.id{rc_live}
              )
            ORDER BY dp.id
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        report["rag_index_mismatch_examples"] = [dict(row) for row in rows]

    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Read-only distilled_points -> rag_chunks coverage gate")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--fail-on-missing", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    with connect_readonly(args.db) as conn:
        report = coverage_report(conn, limit=args.limit)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if report["schema_issues"]:
        return 3
    if args.fail_on_missing and report.get("coverage", {}).get("missing_rag_chunk", 0):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
