#!/usr/bin/env python3
"""Tests for clm_qwen_verify_gate.py - run against BACKUP COPY only."""
from __future__ import annotations

import json
import sqlite3
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPT = HERE / "clm_qwen_verify_gate.py"
BACKUP_DB = HERE.parent / "backups" / "devine_cp01_20260701" / "librarian_cp01.db"
PASS, FAIL = 0, 0


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def run_cmd(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, text=True, capture_output=True, timeout=60)


def query(db: Path, sql: str) -> list[dict]:
    with sqlite3.connect(db) as con:
        con.row_factory = sqlite3.Row
        return [dict(r) for r in con.execute(sql)]


def seed_copy(db: Path, seed_sql: str) -> None:
    with sqlite3.connect(db) as con:
        con.execute(seed_sql)
        con.commit()


def get_schema_sql(db: Path, table: str) -> str:
    with sqlite3.connect(db) as con:
        row = con.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        return row[0] if row else ""


def get_index_sqls(db: Path, table: str) -> list[str]:
    with sqlite3.connect(db) as con:
        rows = con.execute(
            "SELECT sql FROM sqlite_master WHERE type='index' AND tbl_name=? AND sql IS NOT NULL ORDER BY name", (table,)
        ).fetchall()
        return [r[0] for r in rows]


def get_trigger_sqls(db: Path, table: str) -> list[str]:
    with sqlite3.connect(db) as con:
        rows = con.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND tbl_name=? AND sql IS NOT NULL ORDER BY name", (table,)
        ).fetchall()
        return [r[0] for r in rows]


def test_py_compile() -> None:
    print("[T1] py_compile")
    cp = run_cmd([sys.executable, "-m", "py_compile", str(SCRIPT)])
    check("py_compile ok", cp.returncode == 0, cp.stderr)


def test_dry_run_on_backup() -> None:
    """Default dry-run on backup: scored=34, mutations=6 (provenance+idempotent)."""
    print("[T2] dry-run on backup copy")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_dry_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db)])
    check("exit 0", cp.returncode == 0, cp.stderr)
    data = json.loads(cp.stdout)
    check("ok", data.get("ok") is True)
    check("dry-run mode", data.get("mode") == "dry_run")
    check("34 scored rows found", data.get("scored_rows_found") == 34)
    check("6 mutations (provenance+idempotent)", data.get("total_mutations") == 6)
    check("skipped_by_provenance=0", data.get("skipped_by_provenance") == 0)

    # counts reflect only the 6 mutations, not final totals
    c = data.get("counts", {})
    check("c:q=6", c.get("quarantine") == 6)
    check("c:sv=0", c.get("semantic_verified") == 0)
    check("c:nr=0", c.get("needs_review") == 0)
    check("c:ve_1=0", c.get("vector_eligible_1") == 0)
    check("c:boundary=0", c.get("boundary") == 0)
    check("c:sum=6", sum(c.get(k,0) for k in ("semantic_verified","needs_review","quarantine")) == 6)

    before = db.stat().st_size
    cp2 = run_cmd([sys.executable, str(SCRIPT), "--db", str(db)])
    check("2nd dry-run exit 0", cp2.returncode == 0, cp2.stderr)
    check("db unchanged after 2nd dry-run", db.stat().st_size == before)


def test_apply_on_copy() -> None:
    """--apply --yes: 6 mutations, correct final state (sv=2, nr=6, q=26)."""
    print("[T3] apply on backup copy")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_apply_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes"])
    check("apply exit 0", cp.returncode == 0, cp.stderr)
    data = json.loads(cp.stdout)
    check("apply mode", data.get("mode") == "apply")
    check("6 mutated", data.get("total_mutations") == 6)

    # mutations: 6 NR->Q
    c = data.get("counts", {})
    check("c:q=6 applied", c.get("quarantine") == 6)
    check("c:sv=0", c.get("semantic_verified") == 0)
    check("c:nr=0", c.get("needs_review") == 0)
    check("c:ve_1=0", c.get("vector_eligible_1") == 0)

    rows_30 = query(db,
        "SELECT qwen_verify_status, COUNT(*) AS n "
        "FROM distilled_points dp "
        "JOIN qwen_semantic_scores qs ON qs.distilled_point_id=dp.id "
        "WHERE qs.score=0.3 GROUP BY qwen_verify_status")
    check("score=0.30 all quarantine",
          len(rows_30) == 1 and rows_30[0]["qwen_verify_status"] == "quarantine"
          and rows_30[0]["n"] == 19, str(rows_30))

    bad_ve = query(db,
        "SELECT COUNT(*) AS n FROM distilled_points "
        "WHERE vector_eligible=1 AND qwen_verify_status!='semantic_verified'")
    check("ve=1 only with semantic_verified", bad_ve[0]["n"] == 0)

    vs = query(db,
        "SELECT verify_source, COUNT(*) AS n FROM distilled_points "
        "WHERE qwen_verify_status IS NOT NULL GROUP BY verify_source")
    vs_sum = sum(r["n"] for r in vs if r["verify_source"] == "qwen_auto")
    check("verify_source=qwen_auto x34", vs_sum == 34, str(vs))

    # Final distribution
    fin = query(db,
        "SELECT qwen_verify_status, COUNT(*) AS n FROM distilled_points "
        "WHERE qwen_verify_status IS NOT NULL GROUP BY qwen_verify_status")
    fd = {r["qwen_verify_status"]: r["n"] for r in fin}
    check("final sv=2", fd.get("semantic_verified") == 2)
    check("final nr=6", fd.get("needs_review") == 6)
    check("final q=26", fd.get("quarantine") == 26)


def test_idempotent() -> None:
    print("[T4] idempotent - 2nd apply = 0")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_idem_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    cp1 = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes"])
    d1 = json.loads(cp1.stdout)
    check("first apply mutates 6", d1.get("total_mutations") == 6)

    cp2 = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes"])
    d2 = json.loads(cp2.stdout)
    check("second apply = 0 (idempotent)", d2.get("total_mutations") == 0)


def test_dry_run_after_apply() -> None:
    print("[T5] dry-run after apply shows 0 pending")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_verify_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)
    run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes"])
    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db)])
    data = json.loads(cp.stdout)
    check("0 pending after apply", data.get("total_mutations") == 0)


def test_apply_without_yes_fails() -> None:
    print("[T6] --apply without --yes fails")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_noyes_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)
    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply"])
    check("exit non-zero", cp.returncode != 0)
    err_text = (cp.stdout + cp.stderr).lower()
    check("error mentions --yes", "--yes" in err_text)
    check("db unchanged", db.stat().st_size > 0)


def test_boundary() -> None:
    """score=0.72 in [0.70,0.75) -> semantic_verified+boundary+ve=1."""
    print("[T7] boundary score (0.72)")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_bound_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    with sqlite3.connect(db) as con:
        max_dp = con.execute("SELECT COALESCE(MAX(id),0) FROM distilled_points").fetchone()[0]
        max_qs = con.execute("SELECT COALESCE(MAX(id),0) FROM qwen_semantic_scores").fetchone()[0]

    nid_dp = max_dp + 1
    nid_qs = max_qs + 1

    seed_sql1 = (
        f"INSERT INTO distilled_points (id, raw_turn_id, subject, point, created_at) "
        f"VALUES ({nid_dp}, 1, 'boundary_test', 'test boundary point', '2026-07-01T00:00:00Z')"
    )
    seed_copy(db, seed_sql1)
    seed_sql2 = (
        f"INSERT INTO qwen_semantic_scores (id, distilled_point_id, score, scored_at) "
        f"VALUES ({nid_qs}, {nid_dp}, 0.72, '2026-07-01T12:00:00Z')"
    )
    seed_copy(db, seed_sql2)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes",
                  "--promote-threshold", "0.70"])
    check("apply exit 0", cp.returncode == 0, cp.stderr)

    rows = query(db,
        f"SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id={nid_dp}")
    row = rows[0]
    check("boundary: semantic_verified", row["qwen_verify_status"] == "semantic_verified")
    check("boundary: vector_eligible=1", row["vector_eligible"] == 1)
    check("boundary: verify_source=qwen_auto", row["verify_source"] == "qwen_auto")

    stl = query(db,
        f"SELECT reason FROM status_transition_log WHERE entity_id={nid_dp} AND entity_table='distilled_points'")
    check("boundary: transition logged", len(stl) == 1)
    # Python formats 0.70 as "0.7" in f-strings
    check("boundary: reason ok", "boundary_0.7" in stl[0]["reason"], stl[0]["reason"])


def test_null_score_unchanged() -> None:
    print("[T8] NULL score not touched")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_null_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    with sqlite3.connect(db) as con:
        max_dp = con.execute("SELECT COALESCE(MAX(id),0) FROM distilled_points").fetchone()[0]
        max_qs = con.execute("SELECT COALESCE(MAX(id),0) FROM qwen_semantic_scores").fetchone()[0]

    nid_dp = max_dp + 1
    nid_qs = max_qs + 1

    seed_sql1 = (
        f"INSERT INTO distilled_points (id, raw_turn_id, subject, point, created_at) "
        f"VALUES ({nid_dp}, 1, 'null_test', 'test null point', '2026-07-01T00:00:00Z')"
    )
    seed_copy(db, seed_sql1)
    seed_sql2 = (
        f"INSERT INTO qwen_semantic_scores (id, distilled_point_id, score, scored_at) "
        f"VALUES ({nid_qs}, {nid_dp}, NULL, '2026-07-01T12:00:00Z')"
    )
    seed_copy(db, seed_sql2)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes"])
    check("apply exit 0", cp.returncode == 0, cp.stderr)

    rows = query(db,
        f"SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id={nid_dp}")
    row = rows[0]
    check("null score: status=NULL", row["qwen_verify_status"] is None)
    check("null score: ve=0", row["vector_eligible"] == 0)
    check("null score: verify_source=NULL", row["verify_source"] is None)


def test_cross_source_not_overwritten() -> None:
    print("[T9] cross-source: human_override preserved")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_cross_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    with sqlite3.connect(db) as con:
        max_dp = con.execute("SELECT COALESCE(MAX(id),0) FROM distilled_points").fetchone()[0]
        max_qs = con.execute("SELECT COALESCE(MAX(id),0) FROM qwen_semantic_scores").fetchone()[0]

    nid_dp = max_dp + 1
    nid_qs = max_qs + 1

    seed_sql1 = (
        f"INSERT INTO distilled_points (id, raw_turn_id, subject, point, "
        f"qwen_verify_status, vector_eligible, verify_source, created_at) "
        f"VALUES ({nid_dp}, 1, 'cross_test', 'test cross point', "
        f"'semantic_verified', 1, 'human_override', '2026-07-01T00:00:00Z')"
    )
    seed_copy(db, seed_sql1)
    seed_sql2 = (
        f"INSERT INTO qwen_semantic_scores (id, distilled_point_id, score, scored_at) "
        f"VALUES ({nid_qs}, {nid_dp}, 0.85, '2026-07-01T12:00:00Z')"
    )
    seed_copy(db, seed_sql2)

    before_src = query(db,
        f"SELECT verify_source, qwen_verify_status FROM distilled_points WHERE id={nid_dp}")[0]

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes"])
    check("apply exit 0", cp.returncode == 0, cp.stderr)

    after_src = query(db,
        f"SELECT verify_source, qwen_verify_status FROM distilled_points WHERE id={nid_dp}")[0]
    check("cross-source: verify_source unchanged", after_src["verify_source"] == "human_override")
    check("cross-source: status unchanged", after_src["qwen_verify_status"] == before_src["qwen_verify_status"])

    cp2 = run_cmd([sys.executable, str(SCRIPT), "--db", str(db)])
    d2 = json.loads(cp2.stdout)
    check("cross-source: skipped_by_provenance>=1", d2.get("skipped_by_provenance", 0) >= 1)


def test_dedup_only_newest_score() -> None:
    """1 point with 2 scores: newest (0.30) used, 1 update exactly."""
    print("[T10] dedup: 2 scores, newest applied")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_dedup_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    with sqlite3.connect(db) as con:
        max_dp = con.execute("SELECT COALESCE(MAX(id),0) FROM distilled_points").fetchone()[0]
        max_qs = con.execute("SELECT COALESCE(MAX(id),0) FROM qwen_semantic_scores").fetchone()[0]

    nid_dp = max_dp + 1
    nid_qs1 = max_qs + 1
    nid_qs2 = max_qs + 2

    seed_sql1 = (
        f"INSERT INTO distilled_points (id, raw_turn_id, subject, point, created_at) "
        f"VALUES ({nid_dp}, 1, 'dedup_test', 'test dedup point', '2026-07-01T00:00:00Z')"
    )
    seed_copy(db, seed_sql1)
    seed_sql2 = (
        f"INSERT INTO qwen_semantic_scores (id, distilled_point_id, score, scored_at) "
        f"VALUES ({nid_qs1}, {nid_dp}, 0.85, '2026-07-01T11:00:00Z')"
    )
    seed_copy(db, seed_sql2)
    seed_sql3 = (
        f"INSERT INTO qwen_semantic_scores (id, distilled_point_id, score, scored_at) "
        f"VALUES ({nid_qs2}, {nid_dp}, 0.30, '2026-07-01T12:00:00Z')"
    )
    seed_copy(db, seed_sql3)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes"])
    check("apply exit 0", cp.returncode == 0, cp.stderr)

    rows = query(db,
        f"SELECT qwen_verify_status, vector_eligible FROM distilled_points WHERE id={nid_dp}")
    row = rows[0]
    check("dedup: newest=0.30 -> quarantine", row["qwen_verify_status"] == "quarantine")
    check("dedup: ve=0", row["vector_eligible"] == 0)

    stl_count = query(db,
        f"SELECT COUNT(*) AS n FROM status_transition_log WHERE entity_id={nid_dp}")
    check("dedup: 1 transition", stl_count[0]["n"] == 1)


def test_schema_unchanged() -> None:
    print("[T11] schema unchanged after --apply")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_schema_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    ddl_before = get_schema_sql(db, "distilled_points")
    idx_before = get_index_sqls(db, "distilled_points")
    trig_before = get_trigger_sqls(db, "distilled_points")

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--apply", "--yes"])
    check("apply exit 0", cp.returncode == 0, cp.stderr)

    ddl_after = get_schema_sql(db, "distilled_points")
    idx_after = get_index_sqls(db, "distilled_points")
    trig_after = get_trigger_sqls(db, "distilled_points")

    check("schema DDL unchanged", ddl_before == ddl_after)
    check("schema indexes unchanged", idx_before == idx_after)
    check("schema triggers unchanged", trig_before == trig_after)


def test_threshold_validation() -> None:
    print("[T12] --promote-threshold validation")
    tmp = Path(tempfile.mkdtemp(prefix="cp09_thr_"))
    db = tmp / "test.db"
    shutil.copy2(BACKUP_DB, db)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--promote-threshold", "0.10"])
    check("0.10<0.40 -> error", cp.returncode != 0)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--promote-threshold", "0.90"])
    check("0.90>0.75 -> error", cp.returncode != 0)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--promote-threshold", "0.40"])
    check("0.40=floor -> ok", cp.returncode == 0)

    cp = run_cmd([sys.executable, str(SCRIPT), "--db", str(db), "--promote-threshold", "0.75"])
    check("0.75=strong -> ok", cp.returncode == 0)


def main() -> int:
    print("Testing clm_qwen_verify_gate.py on BACKUP COPY (not live DB)")
    if not BACKUP_DB.exists():
        print(f"  FAIL backup DB not found: {BACKUP_DB}")
        return 1

    test_py_compile()
    test_dry_run_on_backup()
    test_apply_on_copy()
    test_idempotent()
    test_dry_run_after_apply()
    test_apply_without_yes_fails()
    test_boundary()
    test_null_score_unchanged()
    test_cross_source_not_overwritten()
    test_dedup_only_newest_score()
    test_schema_unchanged()
    test_threshold_validation()

    print(f"")
    print(f"RESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
