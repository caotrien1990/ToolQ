#!/usr/bin/env python3
"""Repair post-migration legacy rows that missed verify_source tagging.

Default mode is dry-run/read-only. --apply only touches rows that are still
unverified, non-vector-eligible, unscored, and missing verify_source.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path
from typing import Any

HOME = Path(__file__).resolve().parents[1]
DEFAULT_DB = HOME / "librarian.db"


def connect(path: Path, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
        con.execute("PRAGMA query_only=ON")
    else:
        con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    return con


def column_names(con: sqlite3.Connection, table: str) -> set[str]:
    return {str(r["name"]) for r in con.execute(f"PRAGMA table_info({table})")}


def validate_schema(con: sqlite3.Connection) -> None:
    needed = {"qwen_verify_status", "vector_eligible", "verify_source", "qwen_score", "migration_batch_id"}
    missing = needed - column_names(con, "distilled_points")
    if missing:
        raise RuntimeError(f"missing_qwen_columns:{sorted(missing)}")


def candidate_where() -> str:
    return """
        qwen_verify_status IS NULL
        AND vector_eligible = 0
        AND verify_source IS NULL
        AND qwen_score IS NULL
    """


def inspect(con: sqlite3.Connection, limit: int = 10) -> dict[str, Any]:
    validate_schema(con)
    count = int(con.execute(f"SELECT COUNT(*) FROM distilled_points WHERE {candidate_where()}").fetchone()[0])
    rows = [
        dict(r)
        for r in con.execute(
            f"""
            SELECT id, raw_turn_id, verify_status, qwen_verify_status, vector_eligible,
                   verify_source, qwen_score, migration_batch_id
            FROM distilled_points
            WHERE {candidate_where()}
            ORDER BY id
            LIMIT ?
            """,
            (limit,),
        )
    ]
    return {"candidate_count": count, "sample": rows}


def apply_repair(con: sqlite3.Connection) -> dict[str, Any]:
    before = inspect(con)
    con.execute("BEGIN")
    try:
        cur = con.execute(
            f"""
            UPDATE distilled_points
            SET verify_source = 'legacy_heuristic',
                migration_batch_id = COALESCE(migration_batch_id, 'predevine_v0')
            WHERE {candidate_where()}
            """
        )
        con.commit()
    except Exception:
        con.rollback()
        raise
    after = inspect(con)
    return {"before": before, "updated": int(cur.rowcount), "after": after}


def run(args: argparse.Namespace) -> dict[str, Any]:
    db = Path(args.db)
    if not db.exists():
        raise FileNotFoundError(str(db))
    with connect(db, readonly=not args.apply) as con:
        if args.apply:
            return {"ok": True, "mode": "apply", "db": str(db), **apply_repair(con)}
        return {"ok": True, "mode": "dry_run", "db": str(db), **inspect(con)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Repair null verify_source on safe legacy rows")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--apply", action="store_true")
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
