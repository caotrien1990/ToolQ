#!/usr/bin/env python3
"""Phase2 Qwen semantic schema migration tooling.

Default mode is dry-run/read-only. Use --apply for a real migration and
--rollback for rollback on a test/backup DB.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path
from typing import Any

HOME = Path(__file__).resolve().parents[1]
DEFAULT_DB = HOME / "librarian.db"
MIGRATION_BATCH_ID = "predevine_v0"
STATUS_VALUES = ("semantic_verified", "needs_review", "rejected", "quarantine")
VERIFY_SOURCE_VALUES = (
    "qwen_auto",
    "agent_feedback_promote",
    "agent_quarantine",
    "human_override",
    "legacy_heuristic",
    "qsleep_repair",
)
DISTILLED_COLUMNS = {
    "qwen_verify_status": "TEXT CHECK(qwen_verify_status IS NULL OR qwen_verify_status IN ('semantic_verified','needs_review','rejected','quarantine'))",
    "vector_eligible": "INTEGER NOT NULL DEFAULT 0 CHECK(vector_eligible IN (0,1))",
    "verify_source": "TEXT CHECK(verify_source IS NULL OR verify_source IN ('qwen_auto','agent_feedback_promote','agent_quarantine','human_override','legacy_heuristic','qsleep_repair'))",
    "qwen_score": "REAL",
    "qwen_scored_at": "TEXT",
    "migration_batch_id": "TEXT DEFAULT 'predevine_v0'",
}


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def connect(path: Path, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    else:
        con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    return con


def table_exists(con: sqlite3.Connection, table: str) -> bool:
    return bool(con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone())


def index_exists(con: sqlite3.Connection, index: str) -> bool:
    return bool(con.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name=?", (index,)).fetchone())


def columns(con: sqlite3.Connection, table: str) -> set[str]:
    if not table_exists(con, table):
        return set()
    return {str(r["name"]) for r in con.execute(f"PRAGMA table_info({quote_ident(table)})")}


def collect_state(con: sqlite3.Connection) -> dict[str, Any]:
    distilled_cols = columns(con, "distilled_points")
    state: dict[str, Any] = {
        "distilled_points_exists": table_exists(con, "distilled_points"),
        "distilled_points_count": None,
        "existing_qwen_columns": sorted(c for c in DISTILLED_COLUMNS if c in distilled_cols),
        "missing_qwen_columns": sorted(c for c in DISTILLED_COLUMNS if c not in distilled_cols),
        "qwen_semantic_scores_exists": table_exists(con, "qwen_semantic_scores"),
        "idx_promotion_lock_exists": index_exists(con, "idx_promotion_lock"),
    }
    if state["distilled_points_exists"]:
        state["distilled_points_count"] = int(con.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0])
    if "vector_eligible" in distilled_cols:
        state["vector_eligible_counts"] = [
            dict(r) for r in con.execute(
                "SELECT vector_eligible, COUNT(*) AS n FROM distilled_points GROUP BY vector_eligible ORDER BY vector_eligible"
            )
        ]
    if "verify_source" in distilled_cols:
        state["verify_source_counts"] = [
            dict(r) for r in con.execute(
                "SELECT COALESCE(verify_source, '') AS verify_source, COUNT(*) AS n FROM distilled_points GROUP BY verify_source ORDER BY n DESC"
            )
        ]
    return state


def create_semantic_scores(con: sqlite3.Connection) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS qwen_semantic_scores (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            distilled_point_id INTEGER NOT NULL,
            score REAL,
            verdict TEXT CHECK(verdict IS NULL OR verdict IN ('semantic_verified','needs_review','rejected','quarantine')),
            evidence_summary TEXT,
            scored_at TEXT,
            model_version TEXT,
            migration_batch_id TEXT DEFAULT 'predevine_v0',
            FOREIGN KEY(distilled_point_id) REFERENCES distilled_points(id)
        )
        """
    )
    con.execute("CREATE INDEX IF NOT EXISTS idx_qwen_semantic_scores_point ON qwen_semantic_scores(distilled_point_id)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_qwen_semantic_scores_verdict ON qwen_semantic_scores(verdict)")


def apply_migration(con: sqlite3.Connection, expected_count: int | None = None) -> dict[str, Any]:
    if not table_exists(con, "distilled_points"):
        raise RuntimeError("missing_table:distilled_points")
    before = collect_state(con)
    if expected_count is not None and before["distilled_points_count"] != expected_count:
        raise RuntimeError(f"distilled_count_mismatch:expected={expected_count}:actual={before['distilled_points_count']}")
    existing = columns(con, "distilled_points")
    con.execute("BEGIN")
    try:
        for col, ddl in DISTILLED_COLUMNS.items():
            if col not in existing:
                con.execute(f"ALTER TABLE distilled_points ADD COLUMN {quote_ident(col)} {ddl}")
        create_semantic_scores(con)
        con.execute(
            """
            UPDATE distilled_points
            SET qwen_verify_status = NULL,
                vector_eligible = 0,
                verify_source = 'legacy_heuristic',
                qwen_score = NULL,
                qwen_scored_at = NULL,
                migration_batch_id = ?
            WHERE verify_source IS NULL
               OR migration_batch_id IS NULL
               OR migration_batch_id = ?
            """,
            (MIGRATION_BATCH_ID, MIGRATION_BATCH_ID),
        )
        con.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_promotion_lock ON distilled_points(id) "
            "WHERE verify_source='agent_feedback_promote'"
        )
        con.commit()
    except Exception:
        con.rollback()
        raise
    after = collect_state(con)
    validate_post_apply(con)
    return {"before": before, "after": after}


def validate_post_apply(con: sqlite3.Connection) -> None:
    cols = columns(con, "distilled_points")
    missing = [c for c in DISTILLED_COLUMNS if c not in cols]
    if missing:
        raise RuntimeError(f"missing_columns_after_apply:{missing}")
    bad = con.execute(
        """
        SELECT COUNT(*) FROM distilled_points
        WHERE qwen_verify_status IS NOT NULL
           OR vector_eligible != 0
           OR verify_source != 'legacy_heuristic'
           OR qwen_score IS NOT NULL
           OR migration_batch_id != ?
        """,
        (MIGRATION_BATCH_ID,),
    ).fetchone()[0]
    if int(bad) != 0:
        raise RuntimeError(f"bad_backfill_rows:{bad}")
    if not table_exists(con, "qwen_semantic_scores"):
        raise RuntimeError("missing_qwen_semantic_scores")
    if not index_exists(con, "idx_promotion_lock"):
        raise RuntimeError("missing_idx_promotion_lock")


def rollback(con: sqlite3.Connection) -> dict[str, Any]:
    before = collect_state(con)
    con.execute("BEGIN")
    try:
        con.execute("DROP INDEX IF EXISTS idx_promotion_lock")
        con.execute("DROP INDEX IF EXISTS idx_qwen_semantic_scores_point")
        con.execute("DROP INDEX IF EXISTS idx_qwen_semantic_scores_verdict")
        con.execute("DROP TABLE IF EXISTS qwen_semantic_scores")
        existing = columns(con, "distilled_points")
        for col in reversed(list(DISTILLED_COLUMNS)):
            if col in existing:
                con.execute(f"ALTER TABLE distilled_points DROP COLUMN {quote_ident(col)}")
        con.commit()
    except Exception:
        con.rollback()
        raise
    return {"before": before, "after": collect_state(con)}


def run(args: argparse.Namespace) -> dict[str, Any]:
    db = Path(args.db)
    if not db.exists():
        raise FileNotFoundError(str(db))
    if args.apply and args.rollback:
        raise ValueError("choose_apply_or_rollback")
    if not args.apply and not args.rollback:
        with connect(db, readonly=True) as con:
            return {"ok": True, "mode": "dry_run", "db": str(db), "state": collect_state(con), "mutations": 0}
    with connect(db, readonly=False) as con:
        if args.rollback:
            result = rollback(con)
            return {"ok": True, "mode": "rollback", "db": str(db), **result}
        result = apply_migration(con, expected_count=args.expected_distilled_count)
        return {"ok": True, "mode": "apply", "db": str(db), **result}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ToolQ Qwen semantic schema migration")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--rollback", action="store_true")
    parser.add_argument("--expected-distilled-count", type=int)
    args = parser.parse_args(argv)
    try:
        result = run(args)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc), "error_type": type(exc).__name__}, indent=2), flush=True)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
