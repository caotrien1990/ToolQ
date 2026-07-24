#!/usr/bin/env python3
from __future__ import annotations

import json
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

import clm_qwen_dry_run_harness as H
import clm_qwen_harness_foundation as F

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


def make_ready_db(path: Path, config: Path) -> None:
    con = sqlite3.connect(path)
    con.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, point TEXT);
        INSERT INTO distilled_points(point) VALUES('a'), ('b');
        """
    )
    con.close()
    with closing(F.connect(path)) as ready:
        F.apply_foundation(ready, config)


def args(db: Path, config: Path, *, write: bool = False, cost: float = 100.0, require_qwen: bool = False):
    return type(
        "Args",
        (),
        {
            "db": str(db),
            "config": str(config),
            "run_id": "test_p1",
            "qwen_health_url": None,
            "require_qwen_health": require_qwen,
            "cost_budget_remaining_percent": cost,
            "write_evidence": write,
        },
    )()


def test_readonly_default_no_write() -> None:
    print("[T1] default dry-run is read-only")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "librarian.db"
        config = Path(td) / "harness_config.json"
        make_ready_db(db, config)
        with closing(sqlite3.connect(db)) as con:
            before = con.execute("SELECT COUNT(*) FROM harness_evidence").fetchone()[0]
        result = H.run(args(db, config, write=False))
        with closing(sqlite3.connect(db)) as con:
            after = con.execute("SELECT COUNT(*) FROM harness_evidence").fetchone()[0]
        check("run ok", result["ok"])
        check("no write", before == after == 1)
        check("no block", result["block_count"] == 0)


def test_write_evidence_appends_checks() -> None:
    print("[T2] write-evidence appends dry-run checks")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "librarian.db"
        config = Path(td) / "harness_config.json"
        make_ready_db(db, config)
        result = H.run(args(db, config, write=True))
        with closing(sqlite3.connect(db)) as con:
            count = con.execute("SELECT COUNT(*) FROM harness_evidence WHERE run_id='test_p1'").fetchone()[0]
        check("checks written", count == result["checks"] == 7)
        check("zero effective blocks", result["block_count"] == 0)


def test_dry_run_converts_raw_block_to_warn() -> None:
    print("[T3] DRY_RUN logs raw blocks as effective WARN")
    record = H.evidence_record("r", "P1_DRY_RUN", "cost_budget_gt_5pct", "BLOCK", {"remaining_percent": 1}, mode="DRY_RUN")
    evidence = json.loads(record["evidence_json"])
    check("effective warn", record["status"] == "WARN")
    check("raw block preserved", evidence["raw_status"] == "BLOCK")


def test_low_cost_never_blocks_dry_run() -> None:
    print("[T4] low cost raw block does not block dry-run")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "librarian.db"
        config = Path(td) / "harness_config.json"
        make_ready_db(db, config)
        result = H.run(args(db, config, write=False, cost=1.0))
        check("ok despite raw block", result["ok"])
        check("raw block counted", result["raw_block_count"] == 1)
        check("effective block zero", result["block_count"] == 0)


def test_dry_run_never_blocks() -> None:
    print("[A19] dry-run never blocks")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "librarian.db"
        config = Path(td) / "harness_config.json"
        make_ready_db(db, config)
        result = H.run(args(db, config, write=True, cost=0.0))
        with closing(sqlite3.connect(db)) as con:
            rows = con.execute(
                "SELECT status, evidence_json FROM harness_evidence WHERE run_id='test_p1' AND check_name='cost_budget_gt_5pct'"
            ).fetchall()
        check("A19 run ok despite raw block", result["ok"])
        check("A19 zero effective block", result["block_count"] == 0)
        check("A19 raw block preserved", result["raw_block_count"] == 1)
        check("A19 evidence downgraded to warn", rows and rows[0][0] == "WARN")
        check("A19 dry-run evidence marks raw block", rows and json.loads(rows[0][1])["raw_status"] == "BLOCK")


def test_phase_guard_records_exception_as_warn_in_dry_run() -> None:
    print("[T5] phase guard logs exception")
    records = []
    raised = False
    try:
        with H.harness_phase_guard("VERIFY", run_id="r") as rec:
            records = rec
            raise RuntimeError("boom")
    except RuntimeError:
        raised = True
    statuses = [r["status"] for r in records]
    names = [r["check_name"] for r in records]
    check("exception re-raised", raised)
    check("exception logged", "phase_exception" in names)
    check("dry-run no block", "BLOCK" not in statuses)


def test_phase_verify_decorator_records_success() -> None:
    print("[T6] phase verify decorator records success")

    @H.harness_phase_verify("VERIFY", run_id="decorator-test")
    def sample(value: int) -> int:
        return value + 1

    result, records = sample(41)
    names = [r["check_name"] for r in records]
    check("result returned", result == 42)
    check("start logged", "phase_start" in names)
    check("result logged", "phase_result" in names)
    check("elapsed logged", "phase_elapsed_ms" in names)


def main() -> int:
    test_readonly_default_no_write()
    test_write_evidence_appends_checks()
    test_dry_run_converts_raw_block_to_warn()
    test_low_cost_never_blocks_dry_run()
    test_dry_run_never_blocks()
    test_phase_guard_records_exception_as_warn_in_dry_run()
    test_phase_verify_decorator_records_success()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
