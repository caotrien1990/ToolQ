#!/usr/bin/env python3
"""Test C6 G5_COST_ENVELOPE tracker â€” mock run_cycle, KHONG chay qnight that.

Tests:
  - py_compile source
  - all 3 cycles within budget (VRAM <= 8000, rc=0)
  - 1 cycle VRAM over budget -> WARN
  - latency HIGH nhung VRAM ok + rc=0 -> van within_budget=True
  --reeval-from: doc cycles tu JSON, re-tinh voi budget moi
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import clm_cost_envelope_tracker as tracker

PASS, FAIL = 0, 0


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def _make_cycle(within: bool, cycle_num: int = 1) -> dict:
    """Make a fake run_cycle result. 'within' = VRAM <= 8000 + rc=0."""
    base = {
        "ok": True, "returncode": 0, "latency_sec": 100.0,
        "vram_peak_mb": 4000, "block_count": 2, "errors": 0,
        "wedge": False, "run_error": None,
        "stdout_tail": "", "stderr_tail": "",
    }
    if not within:
        base["vram_peak_mb"] = 9000  # exceeds 8000 budget
    return base


def _make_cycle_with_rc(rc: int, vram: int, lat: float) -> dict:
    """Make a mock cycle with explicit returncode/vram/latency."""
    return {
        "ok": rc == 0, "returncode": rc, "latency_sec": lat,
        "vram_peak_mb": vram, "block_count": 2, "errors": 0,
        "wedge": False, "run_error": None,
        "stdout_tail": "", "stderr_tail": "",
    }


def _setup_db() -> tuple[int, str, int, str]:
    db_fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(db_fd)
    metrics_fd, metrics_path = tempfile.mkstemp(suffix=".json")
    os.close(metrics_fd)
    Path(metrics_path).write_text("{}", encoding="utf-8")
    con = sqlite3.connect(db_path)
    con.execute("""CREATE TABLE IF NOT EXISTS harness_evidence(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT, phase TEXT, check_name TEXT, status TEXT,
        severity TEXT, evidence_json TEXT, created_at TEXT,
        source TEXT, migration_batch_id TEXT
    )""")
    con.close()
    return db_fd, db_path, metrics_fd, metrics_path


def _cleanup(orig_db: str, orig_metrics: Path, db_path: str, metrics_path: str) -> None:
    tracker.DEFAULT_DB = orig_db
    tracker.METRICS_PATH = orig_metrics
    try:
        os.unlink(db_path)
    except Exception:
        pass
    try:
        os.unlink(metrics_path)
    except Exception:
        pass


def test_py_compile() -> None:
    print("  [Compile] py_compile")
    import py_compile
    src = Path(__file__).resolve().parent / "clm_cost_envelope_tracker.py"
    try:
        py_compile.compile(str(src), doraise=True)
        check("tracker py_compile", True)
    except py_compile.PyCompileError as e:
        check("tracker py_compile", False, str(e))


def test_all_within_budget() -> None:
    print("  [all_within_budget]")
    _, db_path, _, metrics_path = _setup_db()
    orig_db, orig_metrics = tracker.DEFAULT_DB, tracker.METRICS_PATH
    tracker.DEFAULT_DB, tracker.METRICS_PATH = db_path, Path(metrics_path)
    try:
        with patch("clm_cost_envelope_tracker.run_cycle") as mock:
            mock.side_effect = [_make_cycle(True, i) for i in range(1, 4)]
            result = tracker.track(cycles=3, qsleep_max=3, mode="low",
                                   vram_budget_mb=8000, cycle_budget_sec=1800,
                                   db=db_path)
        check("cost_within_envelope=True", result["cost_within_envelope"])
        check("cost_envelope_cycles=3", result["cost_envelope_cycles"] == 3)
        check("status=PASS", result["status"] == "PASS")
        check("3 cycles_detail", len(result["cycles_detail"]) == 3)
        for i, c in enumerate(result["cycles_detail"]):
            check(f"cycle {i+1} within_budget", c["within_budget"])
            check(f"cycle {i+1} vram_ok", c["vram_ok"])
            check(f"cycle {i+1} latency_ok", c["latency_ok"])
        # verify harness_evidence
        con2 = sqlite3.connect(db_path)
        row = con2.execute(
            "SELECT status, evidence_json FROM harness_evidence WHERE check_name=?",
            ("cost_envelope_check",),
        ).fetchone()
        con2.close()
        check("evidence written", row is not None)
        if row:
            check("evidence status PASS", row[0] == "PASS")
            ev = json.loads(row[1])
            check("evidence has cycles", "cycles" in ev)
            check("evidence has budget", "budget" in ev)
            check("evidence cost_within_envelope", ev["cost_within_envelope"])
            check("evidence cost_envelope_cycles=3", ev["cost_envelope_cycles"] == 3)
            check("evidence has envelope_criteria", "envelope_criteria" in ev)
            check("evidence has latency_handling", "latency_handling" in ev)
        # verify metrics file
        written = json.loads(Path(metrics_path).read_text(encoding="utf-8"))
        check("metrics cost_within_envelope=True", written["cost_within_envelope"])
        check("metrics cost_envelope_cycles=3", written["cost_envelope_cycles"] == 3)
        check("metrics has detail", len(written.get("cost_envelope_detail", [])) == 3)
    finally:
        _cleanup(orig_db, orig_metrics, db_path, metrics_path)


def test_one_over_budget() -> None:
    print("  [one_over_budget]")
    _, db_path, _, metrics_path = _setup_db()
    orig_db, orig_metrics = tracker.DEFAULT_DB, tracker.METRICS_PATH
    tracker.DEFAULT_DB, tracker.METRICS_PATH = db_path, Path(metrics_path)
    try:
        with patch("clm_cost_envelope_tracker.run_cycle") as mock:
            # cycle 2 has VRAM 9000 > 8000 budget
            mock.side_effect = [
                _make_cycle(True, 1),
                _make_cycle(False, 2),
                _make_cycle(True, 3),
            ]
            result = tracker.track(cycles=3, qsleep_max=3, mode="low",
                                   vram_budget_mb=8000, cycle_budget_sec=1800,
                                   db=db_path)
        check("cost_within_envelope=False", not result["cost_within_envelope"])
        check("cost_envelope_cycles=2", result["cost_envelope_cycles"] == 2)
        check("status=WARN", result["status"] == "WARN")
        check("cycle2 not within_budget", not result["cycles_detail"][1]["within_budget"])
        check("cycle2 vram not ok", not result["cycles_detail"][1]["vram_ok"])
        # verify evidence
        con2 = sqlite3.connect(db_path)
        row = con2.execute(
            "SELECT status FROM harness_evidence WHERE check_name=?",
            ("cost_envelope_check",),
        ).fetchone()
        con2.close()
        check("evidence status WARN", row is not None and row[0] == "WARN")
        # verify metrics
        written = json.loads(Path(metrics_path).read_text(encoding="utf-8"))
        check("metrics cost_within_envelope=False", not written["cost_within_envelope"])
        check("metrics cost_envelope_cycles=2", written["cost_envelope_cycles"] == 2)
    finally:
        _cleanup(orig_db, orig_metrics, db_path, metrics_path)


def test_latency_informational() -> None:
    """Latency cham nhung VRAM ok + returncode==0 -> within_budget=True."""
    print("  [latency_informational]")
    _, db_path, _, metrics_path = _setup_db()
    orig_db, orig_metrics = tracker.DEFAULT_DB, tracker.METRICS_PATH
    tracker.DEFAULT_DB, tracker.METRICS_PATH = db_path, Path(metrics_path)
    try:
        with patch("clm_cost_envelope_tracker.run_cycle") as mock:
            mock.side_effect = [
                _make_cycle_with_rc(0, 5000, 9999.0),   # latency >> 1800, nhung envelope PASS
                _make_cycle_with_rc(0, 6000, 2000.0),   # latency > 1800, nhung envelope PASS
                _make_cycle_with_rc(0, 7000, 150.0),    # latency ok
            ]
            result = tracker.track(cycles=3, qsleep_max=3, mode="low",
                                   vram_budget_mb=8000, cycle_budget_sec=1800,
                                   db=db_path)
        check("cost_within_envelope=True (latency informational)",
              result["cost_within_envelope"])
        check("cost_envelope_cycles=3", result["cost_envelope_cycles"] == 3)
        # verify latency_ok ghi FALSE nhung within_budget van True
        check("cycle1 latency_ok=False", not result["cycles_detail"][0]["latency_ok"])
        check("cycle1 within_budget=True despite latency",
              result["cycles_detail"][0]["within_budget"])
        check("cycle2 latency_ok=False", not result["cycles_detail"][1]["latency_ok"])
        check("cycle2 within_budget=True despite latency",
              result["cycles_detail"][1]["within_budget"])
        # verify evidence note
        con2 = sqlite3.connect(db_path)
        row = con2.execute(
            "SELECT evidence_json FROM harness_evidence WHERE check_name=?",
            ("cost_envelope_check",),
        ).fetchone()
        con2.close()
        if row:
            ev = json.loads(row[0])
            check("evidence has latency_handling",
                  "latency_handling" in ev)
            check("evidence latency=informational",
                  "informational" in ev.get("latency_handling", ""))
        written = json.loads(Path(metrics_path).read_text(encoding="utf-8"))
        check("metrics cost_within_envelope=True",
              written["cost_within_envelope"])
    finally:
        _cleanup(orig_db, orig_metrics, db_path, metrics_path)


def test_reeval_from() -> None:
    """reeval_from doc cycles_detail tu file, re-tinh budget."""
    print("  [reeval_from]")
    _, db_path, _, metrics_path = _setup_db()
    orig_db, orig_metrics = tracker.DEFAULT_DB, tracker.METRICS_PATH
    tracker.DEFAULT_DB, tracker.METRICS_PATH = db_path, Path(metrics_path)
    try:
        # Tao cycles_detail file simulating 3 cycles da chay
        cycles_data = [
            {"cycle": 1, "vram_peak_mb": 4763, "returncode": 0, "latency_sec": 2885.3},
            {"cycle": 2, "vram_peak_mb": 5645, "returncode": 0, "latency_sec": 1193.3},
            {"cycle": 3, "vram_peak_mb": 5645, "returncode": -1, "latency_sec": 3600.0},
        ]
        cycles_json = Path(metrics_path).parent / "_test_cycles.json"
        cycles_json.write_text(json.dumps(cycles_data, ensure_ascii=False), encoding="utf-8")

        result = tracker.reeval_from(
            cycles_path=str(cycles_json),
            vram_budget_mb=8000,
            cycle_budget_sec=1800,
            db=db_path,
        )
        # Voi budget 8000: cycle1 4763<=8000 + rc=0 -> within
        #                    cycle2 5645<=8000 + rc=0 -> within
        #                    cycle3 5645<=8000 + rc=-1 -> NOT within
        # => cost_envelope_cycles = 2
        check("reeval cost_within_envelope=False", not result["cost_within_envelope"])
        check("reeval cost_envelope_cycles=2", result["cost_envelope_cycles"] == 2)
        check("reeval status=WARN", result["status"] == "WARN")
        check("cycle1 within_budget", result["cycles_detail"][0]["within_budget"])
        check("cycle2 within_budget", result["cycles_detail"][1]["within_budget"])
        check("cycle3 NOT within_budget", not result["cycles_detail"][2]["within_budget"])
        # verify evidence
        con2 = sqlite3.connect(db_path)
        row = con2.execute(
            "SELECT status, evidence_json FROM harness_evidence WHERE check_name=?",
            ("cost_envelope_check_reeval",),
        ).fetchone()
        con2.close()
        check("reeval evidence written", row is not None)
        if row:
            check("reeval evidence status WARN", row[0] == "WARN")
            ev = json.loads(row[1])
            check("reeval evidence has reeval_source", "reeval_source" in ev)
            check("reeval evidence envelope_criteria", "envelope_criteria" in ev)
        # verify metrics updated
        written = json.loads(Path(metrics_path).read_text(encoding="utf-8"))
        check("reeval metrics cost_within_envelope=False",
              not written["cost_within_envelope"])
        check("reeval metrics cost_envelope_cycles=2",
              written["cost_envelope_cycles"] == 2)
        # cleanup cycles json
        try:
            cycles_json.unlink()
        except Exception:
            pass
    finally:
        _cleanup(orig_db, orig_metrics, db_path, metrics_path)


def test_mock_returns_match_contract() -> None:
    """Verify mock cycle dict matches tracker.run_cycle's return contract."""
    print("  [mock_contract]")
    c = _make_cycle(True, 1)
    required_keys = {"ok", "returncode", "latency_sec", "vram_peak_mb",
                     "block_count", "errors", "wedge", "run_error",
                     "stdout_tail", "stderr_tail"}
    check("all keys present", required_keys.issubset(c.keys()))
    check("ok is bool", isinstance(c["ok"], bool))
    check("latency_sec is number", isinstance(c["latency_sec"], (int, float)))
    check("vram_peak_mb is int", isinstance(c["vram_peak_mb"], int))


def main() -> int:
    global PASS, FAIL
    print("[clm_cost_envelope_tracker_test]")
    test_py_compile()
    test_all_within_budget()
    test_one_over_budget()
    test_latency_informational()
    test_reeval_from()
    test_mock_returns_match_contract()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())