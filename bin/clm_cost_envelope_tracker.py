#!/usr/bin/env python3
"""C6 G5_COST_ENVELOPE â€” do resource envelope qua N chu ky low mode.

Dinh nghia cost cho LOCAL Qwen (khong co $):
  Envelope = VRAM + stability bounded:
    VRAM_peak <= VRAM_BUDGET_MB (low mode dat 8000MB)
    returncode == 0
  LATENCY la INFORMATIONAL (khong lam within_budget=False).
    Ghi latency_sec + latency_ok (vs cycle_budget_sec) trong evidence.
  cost_envelope_cycles = so chu ky sach lien tiep (within_budget).

Usage:
  python clm_cost_envelope_tracker.py --cycles 3 --qsleep-max 3
  python clm_cost_envelope_tracker.py --reeval-from cycles.json --vram-budget-mb 8000
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "qsleep" / "bin"))

HOME = Path(__file__).resolve().parents[1]
DEFAULT_DB = str(HOME / "librarian.db")
METRICS_PATH = HOME / "devine_release_metrics.json"
QNIGHT_RUNNER = HOME / "qsleep" / "bin" / "clm_qnight_runner.py"
MEASURE_VRAM = HOME / "qsleep" / "bin" / "measure_vram.py"
PY = sys.executable


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _read_nvidia_smi() -> dict[str, int]:
    """Return {'used_mib': int, 'total_mib': int}."""
    import csv
    from io import StringIO
    result = subprocess.run(
        ["nvidia-smi", "--query-gpu=memory.used,memory.total", "--format=csv"],
        capture_output=True, text=True, check=True, timeout=30,
    )
    reader = csv.reader(StringIO(result.stdout.strip()))
    next(reader)
    row = next(reader)
    used = int(row[0].strip().replace(" MiB", ""))
    total = int(row[1].strip().replace(" MiB", ""))
    return {"used_mib": used, "total_mib": total}


def poll_vram_peak() -> int:
    samples: list[int] = []
    for _ in range(3):
        try:
            mem = _read_nvidia_smi()
            samples.append(mem["used_mib"])
        except Exception:
            pass
        time.sleep(1)
    return max(samples) if samples else 0


def run_cycle(
    mode: str = "low",
    qsleep_max: int = 3,
    timeout: int = 3600,
) -> dict[str, Any]:
    vram_before = poll_vram_peak()
    start_time = time.time()
    cmd = [PY, str(QNIGHT_RUNNER), "--gpu-mode", mode,
           "--qsleep-max", str(qsleep_max)]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        returncode = proc.returncode
        stdout = proc.stdout or ""
        stderr = proc.stderr or ""
        run_error = None
    except subprocess.TimeoutExpired:
        returncode = -1
        stdout = ""
        stderr = ""
        run_error = "timeout"
    except OSError as exc:
        returncode = -1
        stdout = ""
        stderr = str(exc)
        run_error = f"oserror:{exc}"

    end_time = time.time()
    vram_after = poll_vram_peak()
    vram_peak_mb = max(vram_before, vram_after)
    latency_sec = round(end_time - start_time, 1)

    block_count = 0
    errors_found = 0
    wedge_detected = False
    combined_out = (stdout + stderr).lower()
    wedge_keywords = ["wedge", "downshift", "wedge_detected"]
    for kw in wedge_keywords:
        if kw in combined_out:
            wedge_detected = True
    for line in (stdout + stderr).splitlines():
        if "block" in line.lower() and any(c.isdigit() for c in line):
            import re
            nums = re.findall(r"\d+", line)
            if nums:
                block_count += int(nums[0])
        if "error" in line.lower() and "traceback" not in line.lower():
            errors_found += 1

    ok = returncode == 0 and not wedge_detected and errors_found == 0

    return {
        "ok": ok,
        "returncode": returncode,
        "latency_sec": latency_sec,
        "vram_peak_mb": vram_peak_mb,
        "block_count": block_count,
        "errors": errors_found,
        "wedge": wedge_detected,
        "run_error": run_error,
        "stdout_tail": stdout[-500:] if stdout else "",
        "stderr_tail": stderr[-500:] if stderr else "",
    }


def write_evidence(
    con: sqlite3.Connection,
    check_name: str,
    status: str,
    detail: dict[str, Any],
    run_id: str = "cost_envelope_v0",
) -> None:
    con.execute(
        """INSERT INTO harness_evidence(
            run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id
        ) VALUES(?, 'RELEASE', ?, ?, 'INFO', ?, ?, 'clm_cost_envelope_tracker', ?)""",
        (run_id, check_name, status, json.dumps(detail, sort_keys=True), utc_now(), run_id),
    )
    con.commit()


def update_metrics(
    cost_within_envelope: bool,
    cost_envelope_cycles: int,
    cycles_detail: list[dict[str, Any]],
) -> dict[str, Any]:
    if METRICS_PATH.exists():
        metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    else:
        metrics = {}
    metrics["cost_within_envelope"] = cost_within_envelope
    metrics["cost_envelope_cycles"] = cost_envelope_cycles
    metrics["cost_envelope_detail"] = cycles_detail
    METRICS_PATH.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
    return metrics


def track(
    cycles: int = 3,
    qsleep_max: int = 3,
    mode: str = "low",
    vram_budget_mb: int = 8000,
    cycle_budget_sec: int = 1800,
    db: str | None = None,
) -> dict[str, Any]:
    """Chay N cycle low mode, danh gia cost envelope.

    Envelope criteria (ON DINH):
      vram_peak_mb <= vram_budget_mb AND returncode == 0
    Latency is INFORMATIONAL only (khong gay within_budget=False).
    """
    db_path = db or DEFAULT_DB
    cycles_detail: list[dict[str, Any]] = []
    within_count = 0

    for i in range(1, cycles + 1):
        print(f"[cost_envelope] cycle {i}/{cycles} ...")
        result = run_cycle(mode=mode, qsleep_max=qsleep_max)
        vram_ok = result["vram_peak_mb"] <= vram_budget_mb
        latency_ok = result["latency_sec"] <= cycle_budget_sec
        returncode_ok = result["returncode"] == 0
        within_budget = vram_ok and returncode_ok

        cycle_rec = {
            "cycle": i,
            "within_budget": within_budget,
            "vram_peak_mb": result["vram_peak_mb"],
            "vram_ok": vram_ok,
            "latency_sec": result["latency_sec"],
            "latency_ok": latency_ok,
            "block_count": result["block_count"],
            "wedge": result["wedge"],
            "errors": result["errors"],
            "returncode": result["returncode"],
        }
        cycles_detail.append(cycle_rec)
        if within_budget:
            within_count += 1
        print(f"  -> within={within_budget} vram={result['vram_peak_mb']}MB "
              f"latency={result['latency_sec']}s (informational)")

    cost_within_envelope = within_count == cycles
    cost_envelope_cycles = within_count

    budget = {
        "vram_budget_mb": vram_budget_mb,
        "cycle_budget_sec": cycle_budget_sec,
        "mode": mode,
        "qsleep_max": qsleep_max,
        "note": "latency informational for --cpu-moe background; envelope is VRAM+stability bounded",
    }
    status = "PASS" if cost_envelope_cycles >= 3 else "WARN"

    con = sqlite3.connect(db_path)
    try:
        write_evidence(con, "cost_envelope_check", status, {
            "cycles": cycles_detail,
            "budget": budget,
            "cost_within_envelope": cost_within_envelope,
            "cost_envelope_cycles": cost_envelope_cycles,
            "envelope_criteria": "vram_peak_mb <= vram_budget_mb AND returncode == 0",
            "latency_handling": "informational only (khong lam within_budget=False)",
        })
    finally:
        con.close()

    update_metrics(cost_within_envelope, cost_envelope_cycles, cycles_detail)

    return {
        "cost_within_envelope": cost_within_envelope,
        "cost_envelope_cycles": cost_envelope_cycles,
        "status": status,
        "cycles_detail": cycles_detail,
        "budget": budget,
    }


def reeval_from(
    cycles_path: str,
    vram_budget_mb: int = 8000,
    cycle_budget_sec: int = 1800,
    db: str | None = None,
) -> dict[str, Any]:
    """Doc cycles_detail tu file JSON, re-tinh cost envelope voi budget moi.

    KHONG chay qnight lai -- chi re-evaluate budget logic
    va ghi harness_evidence + devine_release_metrics.json.
    """
    db_path = db or DEFAULT_DB
    cycles_detail: list[dict[str, Any]] = json.loads(Path(cycles_path).read_text(encoding="utf-8"))
    within_count = 0

    for rec in cycles_detail:
        vram_ok = rec["vram_peak_mb"] <= vram_budget_mb
        rec["vram_ok"] = vram_ok
        rec["latency_ok"] = rec.get("latency_sec", 0) <= cycle_budget_sec
        rec["within_budget"] = vram_ok and rec.get("returncode", -1) == 0
        if rec["within_budget"]:
            within_count += 1
        print(f"  cycle {rec['cycle']}: within={rec['within_budget']} "
              f"vram={rec['vram_peak_mb']}MB <= {vram_budget_mb}MB "
              f"rc={rec['returncode']}")

    cost_within_envelope = within_count == len(cycles_detail)
    cost_envelope_cycles = within_count

    budget = {
        "vram_budget_mb": vram_budget_mb,
        "cycle_budget_sec": cycle_budget_sec,
        "mode": "reeval",
        "note": "RE-EVAL from saved cycles; latency informational; envelope is VRAM+stability bounded",
    }
    status = "PASS" if cost_envelope_cycles >= len(cycles_detail) else "WARN"

    con = sqlite3.connect(db_path)
    try:
        write_evidence(con, "cost_envelope_check_reeval", status, {
            "cycles": cycles_detail,
            "budget": budget,
            "cost_within_envelope": cost_within_envelope,
            "cost_envelope_cycles": cost_envelope_cycles,
            "reeval_source": cycles_path,
            "envelope_criteria": "vram_peak_mb <= vram_budget_mb AND returncode == 0",
            "latency_handling": "informational only (khong lam within_budget=False)",
        })
    finally:
        con.close()

    update_metrics(cost_within_envelope, cost_envelope_cycles, cycles_detail)

    return {
        "cost_within_envelope": cost_within_envelope,
        "cost_envelope_cycles": cost_envelope_cycles,
        "status": status,
        "cycles_detail": cycles_detail,
        "budget": budget,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="C6 G5_COST_ENVELOPE tracker")
    ap.add_argument("--db", default=None, help="SQLite DB path (default: HOME/librarian.db)")
    ap.add_argument("--cycles", type=int, default=3, help="So chu ky can chay (default: 3)")
    ap.add_argument("--qsleep-max", type=int, default=3, help="qsleep-max per cycle (default: 3)")
    ap.add_argument("--vram-budget-mb", type=int, default=8000, help="VRAM budget MB (default: 8000 -- ~50%% cua 16GB GPU)")
    ap.add_argument("--cycle-budget-sec", type=int, default=1800, help="Cycle budget seconds (default: 1800, informational for --cpu-moe)")
    ap.add_argument("--mode", default="low", choices=["low", "mid", "full"], help="GPU mode (default: low)")
    ap.add_argument("--reeval-from", default=None, help="Re-eval cycles_detail tu file JSON (khong chay qnight)")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.reeval_from:
        result = reeval_from(
            cycles_path=args.reeval_from,
            vram_budget_mb=args.vram_budget_mb,
            cycle_budget_sec=args.cycle_budget_sec,
            db=args.db,
        )
    else:
        result = track(
            cycles=args.cycles,
            qsleep_max=args.qsleep_max,
            mode=args.mode,
            vram_budget_mb=args.vram_budget_mb,
            cycle_budget_sec=args.cycle_budget_sec,
            db=args.db,
        )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["cost_envelope_cycles"] >= 3 else 1


if __name__ == "__main__":
    raise SystemExit(main())
