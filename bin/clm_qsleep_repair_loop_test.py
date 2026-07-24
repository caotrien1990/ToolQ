#!/usr/bin/env python3
"""Tests for clm_qsleep_repair_loop — uses mock scorer, no real model calls."""
from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_qsleep_repair_loop as R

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
    con.executescript("""
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            subtopic TEXT,
            point TEXT,
            evidence_snippet TEXT,
            confidence REAL,
            verify_status TEXT,
            deleted_at TEXT,
            qwen_verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            verify_source TEXT,
            qwen_score REAL,
            qwen_scored_at TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE qwen_semantic_scores(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            distilled_point_id INTEGER NOT NULL,
            score REAL,
            verdict TEXT,
            evidence_summary TEXT,
            scored_at TEXT,
            model_version TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE status_transition_log(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_table TEXT,
            entity_id INTEGER,
            status_column TEXT,
            from_status TEXT,
            to_status TEXT,
            source TEXT,
            reason TEXT,
            created_at TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE harness_evidence(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT,
            phase TEXT,
            check_name TEXT,
            status TEXT,
            severity TEXT,
            evidence_json TEXT,
            created_at TEXT,
            source TEXT,
            migration_batch_id TEXT
        );
        -- Seed rows: raw_turn_ids match the fake group [30,31,32]
        -- id 100: normal legacy heuristic, NULL qwen_verify_status -> repair target
        -- id 101: normal legacy heuristic, NULL qwen_verify_status -> repair target
        -- id 200: already qwen_verified -> skip
        -- id 300: deleted -> skip
        INSERT INTO distilled_points(id, raw_turn_id, subject, subtopic, point, evidence_snippet, confidence, verify_status, qwen_verify_status, vector_eligible, verify_source)
        VALUES
            (100, 30, 'test_subj', 'test_subtopic', 'strong valid point', 'evidence txt', 0.85, 'ok', NULL, 0, 'legacy_heuristic'),
            (101, 31, 'test_subj2', 'test_subtopic2', 'another valid point', 'evidence txt2', 0.78, 'ok', NULL, 0, 'legacy_heuristic'),
            (200, 30, 'already_verified', 'sub', 'should skip', 'ev', 0.90, 'ok', 'semantic_verified', 1, 'qwen_auto'),
            (300, 31, 'deleted_row', 'sub', 'should skip', 'ev', 0.50, 'ok', NULL, 0, 'legacy_heuristic');
    """)
    con.execute("UPDATE distilled_points SET deleted_at='2026-07-01T00:00:00' WHERE id=300")
    con.commit()
    con.close()


def make_ledger(dir_path: Path, raw_ids: list[int] | None = None) -> Path:
    p = dir_path / "qsleep_failed_groups.jsonl"
    entry = {
        "raw_ids": raw_ids or [30, 31, 32],
        "reason": "kick_timeout",
        "failed_at": 1782897294.402317,
        "next_retry_at": 1782983694.402317,
    }
    p.write_text(json.dumps(entry) + "\n", encoding="utf-8")
    return p


def make_args(db: Path, ledger: Path) -> object:
    return type(
        "Args",
        (),
        {
            "db": str(db),
            "ledger": str(ledger),
            "scorer": "confidence_mock",
            "limit": 200,
            "qwen_server_url": "http://127.0.0.1:8088",
            "qwen_server_model": "qwen-local",
            "qwen_server_timeout_sec": 30,
            "max_tokens": 160,
            "allow_local_llm": False,
            "apply": False,
        },
    )()


def test_read_failed_groups() -> None:
    print("[T1] read_failed_groups")
    with tempfile.TemporaryDirectory() as td:
        dp = Path(td)
        # missing file
        check("missing file returns []", R.read_failed_groups(dp / "nonexist.jsonl") == [])
        # valid file
        ledger = make_ledger(dp)
        groups = R.read_failed_groups(ledger)
        check("found 1 group", len(groups) == 1)
        check("raw_ids match", groups[0]["raw_ids"] == [30, 31, 32])
        check("reason filtered", groups[0]["reason"] == "kick_timeout")
        # excluded reason
        ledger2 = dp / "excluded.jsonl"
        ledger2.write_text(json.dumps({"raw_ids": [1], "reason": "quota_exceeded"}) + "\n", encoding="utf-8")
        check("non-infra reason filtered", R.read_failed_groups(ledger2) == [])
        # malformed line
        ledger3 = dp / "malformed.jsonl"
        ledger3.write_text("not json\n", encoding="utf-8")
        check("malformed line skipped", R.read_failed_groups(ledger3) == [])


def test_collect_repair_rows() -> None:
    print("[T2] collect_repair_rows")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        with closing(sqlite3.connect(db)) as con:
            con.row_factory = sqlite3.Row
            rows = R.collect_repair_rows(con, [30, 31])
            ids = {r["id"] for r in rows}
            check("finds 2 repair candidates", len(rows) == 2, str(ids))
            check("includes id 100", 100 in ids)
            check("includes id 101", 101 in ids)
            check("excludes id 200 (already verified)", 200 not in ids)
            check("excludes id 300 (deleted)", 300 not in ids)
            # empty raw_ids
            check("empty ids returns []", R.collect_repair_rows(con, []) == [])


def test_repair_success_rate_and_evidence() -> None:
    print("[T3] repair success rate + harness evidence")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        ledger = make_ledger(Path(td))
        make_db(db)

        args = make_args(db, ledger)
        original_scorer = args.scorer

        # Override repair_rows to inject a mock that returns high scores
        orig_repair = R.repair_rows
        try:
            def mock_repair_rows(con, rows, scorer, args_obj):
                decisions = []
                for row in rows:
                    decisions.append({
                        "distilled_point_id": int(row["id"]),
                        "raw_turn_id": int(row["raw_turn_id"]),
                        "score": 0.85,
                        "verdict": "semantic_verified",
                        "vector_eligible": 1,
                        "model_version": "confidence_mock",
                        "scorer": scorer,
                        "verify_source": "qsleep_repair",
                    })
                return {"attempted": len(rows), "repaired_ok": len(decisions), "rate": 1.0, "errors": [], "decisions": decisions}

            R.repair_rows = mock_repair_rows
            result = R.run(args)
        finally:
            R.repair_rows = orig_repair

        check("dry-run mode", result["mode"] == "dry_run")
        check("groups_found", result["groups_found"] == 1)
        check("total_attempted", result["total_attempted"] == 2)
        check("total_repaired", result["total_repaired"] == 2)
        check("rate 1.0", result["repair_success_rate"] == 1.0)


def test_apply_writes_db_and_ledger() -> None:
    print("[T4] apply writes DB + ledger mark")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        ledger = make_ledger(Path(td))
        make_db(db)

        args = make_args(db, ledger)
        args.apply = True

        orig_repair = R.repair_rows
        try:
            def mock_repair_rows(con, rows, scorer, args_obj):
                decisions = []
                for row in rows:
                    decisions.append({
                        "distilled_point_id": int(row["id"]),
                        "raw_turn_id": int(row["raw_turn_id"]),
                        "score": 0.85,
                        "verdict": "semantic_verified",
                        "vector_eligible": 1,
                        "model_version": "confidence_mock",
                        "scorer": scorer,
                        "verify_source": "qsleep_repair",
                    })
                return {"attempted": len(rows), "repaired_ok": len(decisions), "rate": 1.0, "errors": [], "decisions": decisions}

            R.repair_rows = mock_repair_rows
            result = R.run(args)
        finally:
            R.repair_rows = orig_repair

        check("apply mode", result["mode"] == "apply")
        check("total_repaired", result["total_repaired"] == 2)

        # Verify DB writes
        with closing(sqlite3.connect(db)) as con:
            scores = con.execute("SELECT COUNT(*) FROM qwen_semantic_scores").fetchone()[0]
            check("qwen_semantic_scores written", scores == 2)
            ev = con.execute("SELECT COUNT(*) FROM harness_evidence WHERE check_name='qsleep_repair_success_rate'").fetchone()[0]
            check("harness_evidence written", ev == 1)
            repaired_rows = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=100").fetchone()
            check("row 100 verify_status", repaired_rows[0] == "semantic_verified", str(repaired_rows))
            check("row 100 vector_eligible", repaired_rows[1] == 1, str(repaired_rows))
            check("row 100 verify_source qsleep_repair", repaired_rows[2] == "qsleep_repair", str(repaired_rows))

        # Verify ledger has repaired marker appended
        ledger_content = ledger.read_text(encoding="utf-8").strip().split("\n")
        check("ledger has 2 lines (original + repaired)", len(ledger_content) == 2, str(len(ledger_content)))
        last_entry = json.loads(ledger_content[-1])
        check("last entry is repaired", last_entry.get("event") == "repaired", str(last_entry))
        check("last entry has raw_ids", last_entry.get("raw_ids") == [30, 31, 32], str(last_entry))
        check("last entry has repaired_at", "repaired_at" in last_entry)


def test_error_isolation() -> None:
    print("[T5] error isolation — 1 row raises, rest continue")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        ledger = make_ledger(Path(td))
        make_db(db)

        args = make_args(db, ledger)
        orig_repair = R.repair_rows
        hit = [0]
        try:
            def failing_repair_rows(con, rows, scorer, args_obj):
                nonlocal hit
                decisions = []
                errors = []
                for row in rows:
                    hit[0] += 1
                    if hit[0] == 1:
                        errors.append({"id": int(row["id"]), "raw_turn_id": int(row["raw_turn_id"]), "error": "simulated_error"})
                        continue
                    decisions.append({
                        "distilled_point_id": int(row["id"]),
                        "raw_turn_id": int(row["raw_turn_id"]),
                        "score": 0.85,
                        "verdict": "semantic_verified",
                        "vector_eligible": 1,
                        "model_version": "confidence_mock",
                        "scorer": scorer,
                        "verify_source": "qsleep_repair",
                    })
                return {"attempted": len(rows), "repaired_ok": len(decisions), "rate": len(decisions)/len(rows) if rows else 1.0, "errors": errors, "decisions": decisions}

            R.repair_rows = failing_repair_rows
            result = R.run(args)
        finally:
            R.repair_rows = orig_repair

        check("total_attempted 2", result["total_attempted"] == 2, str(result["total_attempted"]))
        check("total_repaired 1", result["total_repaired"] == 1, str(result["total_repaired"]))
        check("total_errors 1", result["total_errors"] == 1, str(result["total_errors"]))
        check("rate 0.5", result["repair_success_rate"] == 0.5, str(result["repair_success_rate"]))


def test_empty_ledger() -> None:
    print("[T6] empty ledger returns early")
    with tempfile.TemporaryDirectory() as td:
        dp = Path(td)
        empty_ledger = dp / "empty.jsonl"
        empty_ledger.write_text("", encoding="utf-8")
        args = make_args(dp / "nope.sqlite", empty_ledger)
        result = R.run(args)
        check("groups_found 0", result["groups_found"] == 0)


def test_verdict_threshold() -> None:
    print("[T7] verdict_for_score thresholds")
    check("0.70 -> semantic_verified", R.verdict_for_score(0.70) == "semantic_verified")
    check("0.85 -> semantic_verified", R.verdict_for_score(0.85) == "semantic_verified")
    check("0.69 -> needs_review", R.verdict_for_score(0.69) == "needs_review")
    check("0.30 -> needs_review", R.verdict_for_score(0.30) == "needs_review")
    check("0.00 -> needs_review", R.verdict_for_score(0.00) == "needs_review")


def test_other_reason_skipped() -> None:
    print("[T8] non-infra reason skipped")
    with tempfile.TemporaryDirectory() as td:
        dp = Path(td)
        ledger = dp / "mixed.jsonl"
        ledger.write_text(
            json.dumps({"raw_ids": [1], "reason": "kick_timeout"}) + "\n"
            + json.dumps({"raw_ids": [2], "reason": "quota_exceeded"}) + "\n"
            + json.dumps({"raw_ids": [3], "reason": "hermes_timeout"}) + "\n",
            encoding="utf-8",
        )
        groups = R.read_failed_groups(ledger)
        check("only 2 infra groups", len(groups) == 2, str([g["reason"] for g in groups]))


def main() -> int:
    test_read_failed_groups()
    test_collect_repair_rows()
    test_repair_success_rate_and_evidence()
    test_apply_writes_db_and_ledger()
    test_error_isolation()
    test_empty_ledger()
    test_verdict_threshold()
    test_other_reason_skipped()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
