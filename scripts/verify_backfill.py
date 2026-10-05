"""Verify vector_eligible backfill result without opening a database on import."""
from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path


def _readonly_uri(path: Path) -> str:
    return f"{path.resolve().as_uri()}?mode=ro"


def _open_readonly(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(_readonly_uri(path), uri=True, timeout=5)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Verify vector_eligible backfill result")
    parser.add_argument("--db", required=True, type=Path, help="SQLite database to inspect read-only")
    args = parser.parse_args(argv)

    conn = _open_readonly(args.db)
    try:
        cur = conn.execute(
            "SELECT COUNT(*), "
            "SUM(CASE WHEN vector_eligible=1 THEN 1 ELSE 0 END), "
            "ROUND(100.0*SUM(CASE WHEN vector_eligible=1 THEN 1 ELSE 0 END)/COUNT(*),1) "
            "FROM distilled_points WHERE COALESCE(deleted_at,'')=''"
        )
        total, eligible, pct = cur.fetchone()
        total = int(total or 0)
        eligible = int(eligible or 0)
        pct = 0.0 if total == 0 else float(pct or 0.0)
        print(f"vector_eligible: {total} total, {eligible} eligible, {pct}%")

        vec_count = int(conn.execute("SELECT COUNT(*) FROM vector_chunks_semantic WHERE deleted_at IS NULL").fetchone()[0] or 0)
        chunk_count = int(conn.execute("SELECT COUNT(*) FROM rag_chunks WHERE deleted_at IS NULL").fetchone()[0] or 0)
        coverage = 0.0 if chunk_count == 0 else 100.0 * vec_count / chunk_count
        print(f"vector_chunks_semantic: {vec_count} / {chunk_count} chunks = {coverage:.1f}%")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
