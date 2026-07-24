#!/usr/bin/env python3
"""Phase 5C test harness for clm_guardrail_report.py.

Self-contained: builds synthetic Phase5A/5B JSONL artifacts, runs the report
script as a subprocess, and verifies manual_report_only safety.
Run: python clm_guardrail_report_test.py
"""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPT = HERE / "clm_guardrail_report.py"

PASS, FAIL = 0, 0


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_jsonl(path: Path, records: list[dict], bad_line: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(r, ensure_ascii=False, sort_keys=True) for r in records]
    if bad_line:
        lines.insert(1, "{not valid json")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def packet(seed: int, risk: str = "high", typ: str = "risk_trend_candidate") -> dict:
    return {
        "packet_id": f"rp_{seed}",
        "candidate_id": f"gr_{seed}",
        "candidate_type": typ,
        "proposed_action": "review_distill_gap_risk",
        "risk_class": risk,
        "priority_score": 0.8,
        "manual_only": False,
    }


def rec(seed: int, recommendation: str = "recommend_accept", risk: str = "high") -> dict:
    return {
        "recommendation_id": f"rc_{seed}",
        "packet_id": f"rp_{seed}",
        "candidate_id": f"gr_{seed}",
        "candidate_type": "risk_trend_candidate",
        "recommendation": recommendation,
        "risk_class": risk,
        "priority_score": 0.8,
        "evidence_strength": "strong",
        "required_tests_to_run_before_apply": ["confirm_no_core_rule_or_retrieval_change"],
        "apply_status": "recommendation_only",
    }


def run_report(tmp: Path, *, packets: Path, recs: Path, e2e: Path, out: Path,
               now: int = 1800000000, extra: list[str] | None = None) -> subprocess.CompletedProcess:
    cmd = [
        sys.executable,
        str(SCRIPT),
        "--packets", str(packets),
        "--recommendations", str(recs),
        "--e2e-meta", str(e2e),
        "--out-dir", str(out),
        "--now-epoch", str(now),
    ]
    if extra:
        cmd.extend(extra)
    return subprocess.run(cmd, cwd=str(tmp), text=True, capture_output=True, timeout=30)


def load_report(out: Path) -> tuple[dict, dict, str]:
    report = json.loads((out / "trigger-report.json").read_text(encoding="utf-8"))
    meta = json.loads((out / "trigger-run_meta.json").read_text(encoding="utf-8"))
    md = (out / "weekly-trigger-report.md").read_text(encoding="utf-8")
    return report, meta, md


def make_inputs(tmp: Path, *, malformed_recs: bool = False, e2e_exists: bool = True) -> tuple[Path, Path, Path]:
    packets = tmp / "review-packets.jsonl"
    recs = tmp / "recommendations.jsonl"
    e2e = tmp / "integrated-run_meta.json"
    write_jsonl(packets, [packet(1), packet(2, risk="medium-high", typ="preserve_guardrail_signal")])
    write_jsonl(
        recs,
        [rec(1, "recommend_accept", "high"), rec(2, "needs_more_evidence", "medium-high")],
        bad_line=malformed_recs,
    )
    if e2e_exists:
        e2e.write_text(json.dumps({"mode": "dry_run", "mutations": 0}, sort_keys=True), encoding="utf-8")
    return packets, recs, e2e


def test_happy_path() -> None:
    print("[T1] happy path")
    tmp = Path(tempfile.mkdtemp(prefix="grr_t1_"))
    packets, recs, e2e = make_inputs(tmp)
    out = tmp / "out"
    cp = run_report(tmp, packets=packets, recs=recs, e2e=e2e, out=out)
    check("exit 0", cp.returncode == 0, cp.stderr)
    report, meta, md = load_report(out)
    check("manual_report_only", report["mode"] == "manual_report_only" and meta["mode"] == "manual_report_only")
    check("mutations 0", report["mutations"] == 0 and meta["mutations"] == 0)
    check("Phase5C", report["phase"] == "Phase5C" and meta["phase"] == "Phase5C")
    check("counts", report["counts"]["packets"] == 2 and report["counts"]["recommendations"] == 2)
    check("top accept labelled not approval",
          report["top_accepts"][0]["label"] == "recommendation_not_approval")
    check("markdown safety wording",
          "KHONG phai approval" in md and "Khong apply/writeback/DB mutation" in md)
    examples = "\n".join(report["next_run_examples"])
    check("examples have no write/apply flags",
          not re.search(r"--(?:write|apply|promote|approve|approval|deploy|commit)\b", examples, re.I))


def test_malformed_and_missing() -> None:
    print("[T2] malformed and missing inputs")
    tmp = Path(tempfile.mkdtemp(prefix="grr_t2_"))
    packets, recs, e2e = make_inputs(tmp, malformed_recs=True, e2e_exists=False)
    out = tmp / "out"
    cp = run_report(tmp, packets=packets, recs=recs, e2e=e2e, out=out)
    check("malformed run exit 0", cp.returncode == 0, cp.stderr)
    report, meta, _ = load_report(out)
    fired = set(report["triggers"]["fired"])
    check("malformed_input fired", "malformed_input" in fired, str(fired))
    check("e2e_not_fresh fired", "e2e_not_fresh" in fired, str(fired))
    check("meta preserves trigger list", set(meta["triggers_fired"]) == fired)

    out2 = tmp / "missing_all"
    cp2 = run_report(tmp, packets=tmp / "no_packets.jsonl", recs=tmp / "no_recs.jsonl",
                     e2e=tmp / "no_meta.json", out=out2)
    check("all-missing exit 0", cp2.returncode == 0, cp2.stderr)
    report2, _, _ = load_report(out2)
    check("all-missing counts zero",
          report2["counts"]["packets"] == 0 and report2["counts"]["recommendations"] == 0)


def test_idempotency() -> None:
    print("[T3] idempotency with fixed now")
    tmp = Path(tempfile.mkdtemp(prefix="grr_t3_"))
    packets, recs, e2e = make_inputs(tmp)
    out = tmp / "out"
    cp1 = run_report(tmp, packets=packets, recs=recs, e2e=e2e, out=out, now=1800000001)
    h1 = sha256(out / "trigger-report.json") if cp1.returncode == 0 else ""
    cp2 = run_report(tmp, packets=packets, recs=recs, e2e=e2e, out=out, now=1800000001)
    h2 = sha256(out / "trigger-report.json") if cp2.returncode == 0 else ""
    check("both runs exit 0", cp1.returncode == 0 and cp2.returncode == 0, cp1.stderr + cp2.stderr)
    check("trigger-report deterministic", h1 == h2 and h1 != "", f"{h1} {h2}")


def test_static_safety() -> None:
    print("[T4] static safety")
    src = SCRIPT.read_text(encoding="utf-8")
    check("no sqlite/db/network/subprocess imports",
          not re.search(r"\b(import|from)\s+(sqlite3|requests|urllib|httpx|subprocess|shutil|schedule|croniter|apscheduler)\b", src))
    sql_mutation = re.search(
        r"\b(INSERT\s+(?:OR\s+\w+\s+)?INTO|REPLACE\s+INTO|UPDATE\s+[A-Za-z_]|DELETE\s+FROM|"
        r"CREATE\s+(?:TABLE|INDEX)|ALTER\s+TABLE|DROP\s+(?:TABLE|INDEX))\b",
        src,
        re.I,
    )
    check("no SQL DML/DDL", sql_mutation is None, str(sql_mutation.group(0) if sql_mutation else ""))
    check("no delete/move filesystem ops",
          not re.search(r"\b(os\.remove|os\.unlink|shutil\.rmtree|Move-Item|Remove-Item)\b", src))
    check("no dangerous argparse flags",
          not re.search(r"add_argument\([^\n]*(--write|--apply|--promote|--approve|--approval|--deploy|--commit)", src, re.I))


def main() -> int:
    if not SCRIPT.exists():
        print(f"missing script: {SCRIPT}")
        return 1
    test_happy_path()
    test_malformed_and_missing()
    test_idempotency()
    test_static_safety()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
