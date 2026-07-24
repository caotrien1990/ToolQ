#!/usr/bin/env python3
from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

import clm_qwen_harness_foundation as H

PASS = 0
FAIL = 0


def check(name: str, condition: bool, extra: str = "") -> None:
    global PASS, FAIL
    if condition:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def make_db(path: Path) -> None:
    con = sqlite3.connect(path)
    con.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, user_prompt TEXT, assistant_response TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, point TEXT);
        """
    )
    con.close()


def test_apply_and_verify() -> None:
    print("[T1] apply foundation schema and config")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "librarian.db"
        config = Path(td) / "harness_config.json"
        make_db(db)
        with closing(H.connect(db)) as con:
            result = H.apply_foundation(con, config)
            state = H.collect_state(con, config)
            H.validate_foundation(con, config)
        data = json.loads(config.read_text(encoding="utf-8"))
        with closing(sqlite3.connect(db)) as con:
            evidence_count = con.execute("SELECT COUNT(*) FROM harness_evidence").fetchone()[0]
        check("mode apply before/after", "before" in result and "after" in result)
        check("harness table", state["harness_evidence_exists"])
        check("transition table", state["status_transition_log_exists"])
        check("config v3", data["schema_version"] == 3)
        check("evidence row", evidence_count == 1)


def test_apply_is_idempotent() -> None:
    print("[T1b] apply does not duplicate evidence")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "librarian.db"
        config = Path(td) / "harness_config.json"
        make_db(db)
        with closing(H.connect(db)) as con:
            H.apply_foundation(con, config)
            H.apply_foundation(con, config)
        with closing(sqlite3.connect(db)) as con:
            evidence_count = con.execute(
                "SELECT COUNT(*) FROM harness_evidence WHERE run_id=? AND phase='P0_FOUNDATION' AND check_name='foundation_schema_apply'",
                (H.MIGRATION_BATCH_ID,),
            ).fetchone()[0]
        check("single foundation evidence", evidence_count == 1)


def test_dry_run_readonly_does_not_create() -> None:
    print("[T2] dry-run stays read-only")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "librarian.db"
        config = Path(td) / "harness_config.json"
        make_db(db)
        args = type("Args", (), {"db": str(db), "config": str(config), "apply": False, "verify": False})()
        result = H.run(args)
        with closing(sqlite3.connect(db)) as con:
            exists = H.table_exists(con, "harness_evidence")
        check("dry run ok", result["ok"] and result["mode"] == "dry_run")
        check("no table created", not exists)
        check("no config created", not config.exists())


def test_guards_thresholds() -> None:
    print("[T3] mojibake and null guards")
    texts = ["clean"] * 95 + ["chÃƒÂ­nh"] * 5
    mojibake = H.evaluate_mojibake_texts(texts)
    rows = [{"point": "ok", "subject": "s"} for _ in range(94)] + [{"point": "", "subject": "s"} for _ in range(6)]
    nulls = H.evaluate_null_rows(rows, ["point", "subject"])
    warn = H.evaluate_mojibake_texts(["clean"] * 98 + ["chÃƒÂ­nh"] * 2)
    check("mojibake block", mojibake["status"] == "BLOCK")
    check("null block", nulls["status"] == "BLOCK")
    check("mojibake warn", warn["status"] == "WARN")


def test_backend_ingest_null() -> None:
    print("[A22] backend ingest null guard")
    rows = [{"point": "ok", "subject": "s"} for _ in range(94)] + [{"point": "", "subject": "s"} for _ in range(6)]
    result = H.evaluate_null_rows(rows, ["point", "subject"])
    check("A22 null >5 percent blocks", result["status"] == "BLOCK")
    check("A22 check name", result["check_name"] == "distill_null_guard")
    check("A22 bad count", result["bad"] == 6)


def test_mojibake_p0_guard() -> None:
    print("[A23] mojibake P0 guard")
    result = H.evaluate_mojibake_texts(["clean"] * 95 + ["chÃƒÆ’Ã‚Â­nh"] * 5)
    warn = H.evaluate_mojibake_texts(["clean"] * 98 + ["chÃƒÆ’Ã‚Â­nh"] * 2)
    check("A23 mojibake >5 percent blocks", result["status"] == "BLOCK")
    check("A23 check name", result["check_name"] == "mojibake_p0_guard")
    check("A23 mojibake 2 percent warns", warn["status"] == "WARN")


def test_verify_fails_before_apply() -> None:
    print("[T4] verify fails before apply")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "librarian.db"
        config = Path(td) / "harness_config.json"
        make_db(db)
        failed = False
        try:
            with closing(H.connect(db, readonly=True)) as con:
                H.validate_foundation(con, config)
        except RuntimeError as exc:
            failed = "missing_table:harness_evidence" in str(exc)
        check("verify missing fails", failed)


def main() -> int:
    test_apply_and_verify()
    test_apply_is_idempotent()
    test_dry_run_readonly_does_not_create()
    test_guards_thresholds()
    test_backend_ingest_null()
    test_mojibake_p0_guard()
    test_verify_fails_before_apply()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
