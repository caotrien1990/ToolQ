#!/usr/bin/env python3
from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPT = HERE / "clm_qwen_schema_migration.py"
PASS, FAIL = 0, 0


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def make_db(path: Path) -> None:
    con = sqlite3.connect(path)
    try:
        con.executescript(
            """
            CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT);
            CREATE TABLE distilled_points(
              id INTEGER PRIMARY KEY,
              raw_turn_id INTEGER NOT NULL,
              subject TEXT NOT NULL,
              point TEXT NOT NULL,
              verify_status TEXT NOT NULL DEFAULT 'pending'
            );
            INSERT INTO raw_turns(zone) VALUES('Z1'), ('Z3');
            INSERT INTO distilled_points(raw_turn_id, subject, point, verify_status)
            VALUES(1, 's', 'p1', 'metadata_reviewed'),
                  (2, 's', 'p2', 'ok');
            """
        )
        con.commit()
    finally:
        con.close()


def run_cmd(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, text=True, capture_output=True, timeout=60)


def cols(db: Path) -> set[str]:
    with sqlite3.connect(db) as con:
        return {r[1] for r in con.execute("PRAGMA table_info(distilled_points)")}


def test_dry_run_read_only() -> None:
    print("[T1] dry-run read-only")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_schema_dry_"))
    db = tmp / "librarian.db"
    make_db(db)
    before = db.stat().st_size
    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db)])
    check("exit 0", cp.returncode == 0, cp.stderr)
    data = json.loads(cp.stdout)
    check("dry-run mode", data["mode"] == "dry_run")
    check("mutations 0", data["mutations"] == 0)
    check("db unchanged", db.stat().st_size == before)
    check("columns missing", "qwen_verify_status" in data["state"]["missing_qwen_columns"])


def test_apply_and_rollback() -> None:
    print("[T2] apply and rollback")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_schema_apply_"))
    db = tmp / "librarian.db"
    make_db(db)
    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--expected-distilled-count", "2"])
    check("apply exit 0", cp.returncode == 0, cp.stderr + cp.stdout)
    data = json.loads(cp.stdout)
    expected_cols = {
        "qwen_verify_status",
        "vector_eligible",
        "verify_source",
        "qwen_score",
        "qwen_scored_at",
        "migration_batch_id",
    }
    check("columns added", expected_cols.issubset(cols(db)))
    with sqlite3.connect(db) as con:
        count = con.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
        bad = con.execute(
            """
            SELECT COUNT(*) FROM distilled_points
            WHERE qwen_verify_status IS NOT NULL
               OR vector_eligible != 0
               OR verify_source != 'legacy_heuristic'
               OR qwen_score IS NOT NULL
               OR migration_batch_id != 'predevine_v0'
            """
        ).fetchone()[0]
        table_exists = con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='qwen_semantic_scores'").fetchone()[0]
        index_exists = con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_promotion_lock'").fetchone()[0]
        source_check = con.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='distilled_points'"
        ).fetchone()[0]
    check("row count preserved", count == 2)
    check("backfill correct", bad == 0)
    check("semantic scores table exists", table_exists == 1)
    check("promotion lock exists", index_exists == 1)
    check("status check constraint present", "semantic_verified" in source_check and "quarantine" in source_check)
    check("apply reports no missing cols", data["after"]["missing_qwen_columns"] == [])
    rb = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--rollback"])
    check("rollback exit 0", rb.returncode == 0, rb.stderr + rb.stdout)
    check("columns removed", not expected_cols.intersection(cols(db)))
    with sqlite3.connect(db) as con:
        table_exists_after = con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='qwen_semantic_scores'").fetchone()[0]
        count_after = con.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
    check("semantic scores dropped", table_exists_after == 0)
    check("rollback preserves row count", count_after == 2)


def test_expected_count_blocks() -> None:
    print("[T3] expected count mismatch blocks")
    tmp = Path(tempfile.mkdtemp(prefix="qwen_schema_count_"))
    db = tmp / "librarian.db"
    make_db(db)
    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--expected-distilled-count", "999"])
    check("exit nonzero", cp.returncode != 0)
    check("mismatch visible", "distilled_count_mismatch" in cp.stdout)
    check("columns not added", "qwen_verify_status" not in cols(db))


def main() -> int:
    test_dry_run_read_only()
    test_apply_and_rollback()
    test_expected_count_blocks()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
