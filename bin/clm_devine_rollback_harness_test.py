#!/usr/bin/env python3
"""DEVINE C10 rollback harness test --- runs on CP01 backup COPY only.

Each tier is verified on a temp copy of backups/devine_cp01_20260701/librarian_cp01.db.
Tests also verify row-count parity against manifest_cp01.json and atomicity.
"""
from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
from pathlib import Path

import clm_devine_rollback_harness as harness
import clm_qwen_schema_migration as schema_migration

BACKUP_DIR = Path(__file__).resolve().parents[1] / "backups" / "devine_cp01_20260701"
BACKUP_DB = BACKUP_DIR / "librarian_cp01.db"
MANIFEST_PATH = BACKUP_DIR / "manifest_cp01.json"

PASS, FAIL = 0, 0


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def load_manifest() -> dict:
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def test_tier1_rollback_schema() -> None:
    print("  [Tier1] rollback_schema")
    with harness.temp_copy(BACKUP_DB) as tmp:
        with harness.connect_scope(tmp) as con:
            harness.ensure_qwen_schema(con)
            has_scores = schema_migration.table_exists(con, "qwen_semantic_scores")
            check("tier1 schema exists before rollback", has_scores)
            result = harness.rollback_schema(con)
        check("tier1 ok", result["ok"], str(result))
        check("tier1 no remnant columns", len(result["remnant_columns"]) == 0, str(result))
        check("tier1 no scores table", not result["qwen_semantic_scores_exists"], str(result))


def test_tier2_rollback_verify_batch() -> None:
    print("  [Tier2] rollback_verify_batch")
    run_id = "plan_verify_v1"  # exists in backup with both scores + distilled data
    with harness.temp_copy(BACKUP_DB) as tmp:
        with harness.connect_scope(tmp) as con:
            harness.ensure_qwen_schema(con)
            result = harness.rollback_verify_batch(con, run_id)
        check("tier2 ok", result["ok"], str(result))
        check("tier2 scores deleted", result["scores_deleted"] > 0, str(result))
        check("tier2 points reverted", result["points_reverted"] > 0, str(result))
        check("tier2 all fields null", result["all_fields_null"], str(result))


def test_tier3_rollback_vector_reindex() -> None:
    print("  [Tier3] rollback_vector_reindex")
    model = "local-hash-ngram-v2-qwen-gated"
    with harness.temp_copy(BACKUP_DB) as tmp:
        with harness.connect_scope(tmp) as con:
            harness.ensure_qwen_schema(con)
            result = harness.rollback_vector_reindex(con, model)
        check("tier3 ok", result["ok"], str(result))
        check("tier3 rows deleted", result["deleted"] > 0, str(result))
        check("tier3 after_v2 zero", result["after_v2"] == 0, str(result))
        check("tier3 legacy untouched", result["legacy_untouched"], str(result))


def test_tier4_rollback_purge() -> None:
    print("  [Tier4] rollback_purge")
    with harness.temp_copy(BACKUP_DB) as tmp:
        with sqlite3.connect(BACKUP_DB) as backup_con:
            backup_con.row_factory = sqlite3.Row
            with harness.connect_scope(tmp) as con:
                harness.ensure_qwen_schema(con)
                target = con.execute("SELECT MIN(id) AS mid FROM distilled_points").fetchone()["mid"]
                con.execute("DELETE FROM distilled_points WHERE id=?", (target,))
                con.execute("DELETE FROM rag_chunks WHERE point_id=?", (target,))
                result = harness.rollback_purge(con, backup_con)
        check("tier4 ok", result["ok"], str(result))
        check("tier4 restored >0", result["total_restored"] > 0, str(result))


def test_row_count_parity() -> None:
    print("  [Parity] row_count_parity")
    manifest = load_manifest()
    with harness.temp_copy(BACKUP_DB) as tmp:
        with harness.connect_scope(tmp) as con:
            parity = harness.row_count_parity(con, manifest)
        check("parity ok", parity["ok"], str(parity))
        check("parity zero mismatches", parity["mismatch_count"] == 0, str(parity))


def test_run_all_e2e() -> None:
    print("  [run_all] end-to-end")
    manifest = load_manifest()
    results = harness.run_all(BACKUP_DB, manifest, verify_batch_run_id="plan_verify_v1")
    summary = results.get("summary", {})
    check("run_all 5 tiers ok", summary.get("tiers_ok") == 5, str(summary))
    for k in ("rollback_schema", "rollback_verify_batch", "rollback_vector_reindex", "rollback_purge"):
        check(f"run_all {k} passes", results.get(k, {}).get("ok"), str(results.get(k)))
    check("run_all parity ok", results.get("row_count_parity", {}).get("ok"), str(results.get("row_count_parity")))


def test_atomic_failure() -> None:
    print("  [Atomic] fake error does not corrupt")
    with harness.temp_copy(BACKUP_DB) as tmp:
        with harness.connect_scope(tmp) as con:
            harness.ensure_qwen_schema(con)
            con.execute("BEGIN")
            try:
                con.execute("DROP TABLE IF EXISTS qwen_semantic_scores")
                raise RuntimeError("fake_mid_tier_error")
            except Exception:
                con.rollback()
        with harness.connect_scope(tmp) as con2:
            has_scores = schema_migration.table_exists(con2, "qwen_semantic_scores")
            count = harness.table_count(con2, "distilled_points")
        check("atomic preserves scores", has_scores)
        check("atomic preserves rows", count > 0)


def test_py_compile() -> None:
    print("  [Compile] py_compile")
    import py_compile
    src = Path(__file__).resolve().parent / "clm_devine_rollback_harness.py"
    try:
        py_compile.compile(str(src), doraise=True)
        check("harness py_compile", True)
    except py_compile.PyCompileError as e:
        check("harness py_compile", False, str(e))


def main() -> int:
    print("[clm_devine_rollback_harness_test]")
    if not BACKUP_DB.exists():
        print(f"  SKIP - backup not found: {BACKUP_DB}")
        print("\nRESULT: pass=0 fail=0 (SKIPPED)")
        return 0
    test_py_compile()
    test_tier1_rollback_schema()
    test_tier2_rollback_verify_batch()
    test_tier3_rollback_vector_reindex()
    test_tier4_rollback_purge()
    test_row_count_parity()
    test_run_all_e2e()
    test_atomic_failure()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
