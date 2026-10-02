#!/usr/bin/env python3
"""Phase 6A test harness for clm_guardrail_pipeline_e2e.py.

Covers: py_compile, live E2E dry-run (4 packets / 4 recommendations),
no-mutation static scan, subprocess failure (missing Phase5A), malformed
Phase5A output fail-closed, count mismatch, apply_status violation,
idempotency, stress (1000 packets via Phase5B), path-with-spaces, and
summary/run_meta schema validity.

Run:  python clm_guardrail_pipeline_e2e_test.py
Exit 0 = all PASS; non-zero = at least one FAIL.
"""
from __future__ import annotations

import importlib.util
import json
import os
import py_compile
import subprocess
import sys
import tempfile
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
BIN = Path(__file__).resolve().parent
ORCH = BIN / "clm_guardrail_pipeline_e2e.py"
PHASE5A = BIN / "clm_guardrail_review_packet.py"
PHASE5B = BIN / "clm_guardrail_recommendation.py"
DB = HOME / "librarian.db"

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(cond), detail))
    flag = "PASS" if cond else "FAIL"
    print(f"[{flag}] {name}" + (f" :: {detail}" if detail else ""))


def load_orch():
    spec = importlib.util.spec_from_file_location("clm_e2e", ORCH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load orchestrator module from {ORCH}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def make_packet(i: int) -> dict:
    return {
        "packet_id": f"rp_test{i:06d}",
        "candidate_id": "x" * 67,
        "source_digest_id": f"dg_{i}",
        "candidate_type": "coverage_gap",
        "proposed_action": "review",
        "risk_class": "medium",
        "priority_score": 0.55,
        "status_at_generation": "pending",
        "eligibility_result": "eligible",
        "skip_reason": None,
        "required_tests": ["verify_missing_dimensions"],
        "apply_status": "review_only",
        "manual_only": False,
        "evidence_json": {"count": 4},
        "generated_at": "2026-01-01T00:00:00+00:00",
        "generator_version": "5A.test",
    }


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n")


def fake_5b_meta(packets_seen: int, recs: int, dup: int = 0, dropped: int = 0) -> dict:
    return {
        "generator_version": "5B.test",
        "packets_seen": packets_seen,
        "duplicate_packet_ids": dup,
        "recommendations_generated": recs,
        "dropped_by_limit": dropped,
        "rec_counts": {"needs_more_evidence": recs},
        "risk_counts": {"medium": recs},
    }


def fake_5a_meta(candidates: int, packets: int) -> dict:
    return {
        "generator_version": "5A.test",
        "candidates_seen": candidates,
        "packets_generated": packets,
        "skipped": 0,
        "risk_counts": {"medium": packets},
    }


# ---------------------------------------------------------------------------
# 1. py_compile all new files
# ---------------------------------------------------------------------------
def t_pycompile() -> None:
    ok = True
    detail = ""
    for f in (ORCH, BIN / "clm_guardrail_pipeline_e2e_test.py"):
        try:
            py_compile.compile(str(f), doraise=True)
        except Exception as exc:
            ok = False
            detail = f"{f.name}: {exc}"
    check("py_compile_new_files", ok, detail)


# ---------------------------------------------------------------------------
# 2. no-mutation static scan
# ---------------------------------------------------------------------------
def t_static_scan() -> None:
    src = ORCH.read_text(encoding="utf-8")
    forbidden = [
        "import sqlite3", "sqlite3", ".connect(", "connect(",
        "INSERT INTO", "UPDATE ", "DELETE FROM", "CREATE TABLE",
        "--write",
    ]
    hits = [tok for tok in forbidden if tok in src]
    check("static_no_db_mutation", not hits, f"hits={hits}")


# ---------------------------------------------------------------------------
# 3. live E2E dry-run -> 4 packets / 4 recommendations
# ---------------------------------------------------------------------------
def t_live_e2e(base: Path) -> Path:
    work = base / "live run with spaces"
    argv = [sys.executable, str(ORCH), "--db", str(DB),
            "--work-dir", str(work)]
    proc = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace")
    ok = proc.returncode == 0
    check("live_e2e_returncode_0", ok, proc.stderr.strip()[:200])
    if not ok:
        return work
    a = json.loads((work / "phase5a" / "run_meta.json").read_text(encoding="utf-8"))
    b = json.loads((work / "phase5b" / "run_meta.json").read_text(encoding="utf-8"))
    check("live_e2e_4_packets", a.get("packets_generated") == 4,
          f"packets_generated={a.get('packets_generated')}")
    check("live_e2e_4_recommendations", b.get("recommendations_generated") == 4,
          f"recommendations_generated={b.get('recommendations_generated')}")
    return work


# ---------------------------------------------------------------------------
# 4. schema validity of integrated outputs
# ---------------------------------------------------------------------------
def t_schema(work: Path) -> None:
    summ = work / "integrated-summary.md"
    meta_p = work / "integrated-run_meta.json"
    manifest_p = work / "manifest.json"
    check("schema_summary_exists", summ.exists())
    check("schema_run_meta_exists", meta_p.exists())
    check("schema_manifest_exists", manifest_p.exists())
    if not meta_p.exists():
        return
    meta = json.loads(meta_p.read_text(encoding="utf-8"))
    required = ["orchestrator_version", "mode", "mutations", "generator_versions",
               "child_runs", "counts", "output_sha256", "verification"]
    miss = [k for k in required if k not in meta]
    check("schema_run_meta_keys", not miss, f"missing={miss}")
    check("schema_mode_dry_run", meta.get("mode") == "dry_run", str(meta.get("mode")))
    check("schema_mutations_zero", meta.get("mutations") == 0, str(meta.get("mutations")))
    cr_ok = all({"command", "returncode", "duration_s"} <= set(r) for r in meta.get("child_runs", []))
    check("schema_child_runs_fields", cr_ok and len(meta.get("child_runs", [])) == 2)
    sha = meta.get("output_sha256", {})
    check("schema_sha256_present", all(sha.get(k) for k in
          ["phase5a_review_packets", "phase5b_recommendations", "integrated_summary"]))


# ---------------------------------------------------------------------------
# 5. idempotency: rerun -> no duplicate lines, deterministic except time
# ---------------------------------------------------------------------------
def t_idempotency(base: Path) -> None:
    work = base / "idem run"
    argv = [sys.executable, str(ORCH), "--db", str(DB), "--work-dir", str(work)]
    r1 = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace")
    rec_p = work / "phase5b" / "recommendations.jsonl"
    lines1 = [l for l in rec_p.read_text(encoding="utf-8").splitlines() if l.strip()]
    r2 = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace")
    lines2 = [l for l in rec_p.read_text(encoding="utf-8").splitlines() if l.strip()]
    check("idem_both_runs_ok", r1.returncode == 0 and r2.returncode == 0)
    check("idem_same_line_count", len(lines1) == len(lines2), f"{len(lines1)} vs {len(lines2)}")

    def strip_time(lines):
        out = []
        for l in lines:
            o = json.loads(l)
            o.pop("generated_at", None)
            out.append(json.dumps(o, sort_keys=True))
        return sorted(out)
    check("idem_deterministic_content", strip_time(lines1) == strip_time(lines2))


# ---------------------------------------------------------------------------
# 6. subprocess failure: missing Phase5A script -> clean error, no partial
# ---------------------------------------------------------------------------
def t_missing_script(base: Path) -> None:
    work = base / "missing script run"
    bogus = base / "does not exist 5a.py"
    argv = [sys.executable, str(ORCH), "--db", str(DB), "--work-dir", str(work),
            "--phase5a-script", str(bogus)]
    proc = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace")
    check("missing_script_returncode_1", proc.returncode == 1, f"rc={proc.returncode}")
    check("missing_script_clean_msg", "phase5a_script_missing" in proc.stderr, proc.stderr.strip()[:160])
    check("missing_script_no_partial", not (work / "integrated-summary.md").exists())


# ---------------------------------------------------------------------------
# 7. malformed Phase5A output -> orchestrator fails closed
# ---------------------------------------------------------------------------
def t_malformed(mod, base: Path) -> None:
    work = base / "malformed dir"
    a_dir = work / "phase5a"
    b_dir = work / "phase5b"
    a_dir.mkdir(parents=True, exist_ok=True)
    b_dir.mkdir(parents=True, exist_ok=True)
    (a_dir / "review-packets.jsonl").write_text("{not valid json\n", encoding="utf-8")
    (a_dir / "run_meta.json").write_text(json.dumps(fake_5a_meta(1, 1)), encoding="utf-8")
    write_jsonl(b_dir / "recommendations.jsonl", [])
    (b_dir / "run_meta.json").write_text(json.dumps(fake_5b_meta(0, 0)), encoding="utf-8")
    failed = False
    try:
        mod.verify_outputs(a_dir, b_dir, 100, 100)
    except mod.PipelineError as exc:
        failed = "malformed" in str(exc)
    check("malformed_fail_closed", failed)


# ---------------------------------------------------------------------------
# 8. count mismatch detection
# ---------------------------------------------------------------------------
def t_count_mismatch(mod, base: Path) -> None:
    work = base / "mismatch dir"
    a_dir = work / "phase5a"
    b_dir = work / "phase5b"
    write_jsonl(a_dir / "review-packets.jsonl", [make_packet(i) for i in range(4)])
    (a_dir / "run_meta.json").write_text(json.dumps(fake_5a_meta(4, 4)), encoding="utf-8")
    write_jsonl(b_dir / "recommendations.jsonl",
                [{"recommendation": "needs_more_evidence", "apply_status": "recommendation_only",
                  "risk_class": "medium", "priority_score": 0.5} for _ in range(2)])
    # meta claims it only saw 3 packets though Phase5A produced 4 -> input mismatch
    (b_dir / "run_meta.json").write_text(json.dumps(fake_5b_meta(3, 2)), encoding="utf-8")
    failed = False
    try:
        mod.verify_outputs(a_dir, b_dir, 100, 100)
    except mod.PipelineError as exc:
        failed = "mismatch" in str(exc)
    check("count_mismatch_detected", failed)


# ---------------------------------------------------------------------------
# 9. apply_status violation detection
# ---------------------------------------------------------------------------
def t_apply_status_violation(mod, base: Path) -> None:
    work = base / "violation dir"
    a_dir = work / "phase5a"
    b_dir = work / "phase5b"
    write_jsonl(a_dir / "review-packets.jsonl", [make_packet(0)])
    (a_dir / "run_meta.json").write_text(json.dumps(fake_5a_meta(1, 1)), encoding="utf-8")
    write_jsonl(b_dir / "recommendations.jsonl",
                [{"recommendation": "recommend_accept", "apply_status": "approved",
                  "risk_class": "medium", "priority_score": 0.8}])
    (b_dir / "run_meta.json").write_text(json.dumps(fake_5b_meta(1, 1)), encoding="utf-8")
    failed = False
    try:
        mod.verify_outputs(a_dir, b_dir, 100, 100)
    except mod.PipelineError as exc:
        failed = "apply_status_violation" in str(exc) or "approval_token_violation" in str(exc)
    check("apply_status_violation_detected", failed)


# ---------------------------------------------------------------------------
# 10. stress: 1000 packets through the real Phase5B path
# ---------------------------------------------------------------------------
def t_stress(base: Path) -> None:
    work = base / "stress run with spaces"
    work.mkdir(parents=True, exist_ok=True)
    infile = work / "review-packets.jsonl"
    write_jsonl(infile, [make_packet(i) for i in range(1000)])
    out = work / "out"
    argv = [sys.executable, str(PHASE5B), "--in-file", str(infile),
            "--out-dir", str(out), "--max-recommendations", "1000"]
    proc = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace")
    ok = proc.returncode == 0
    check("stress_5b_returncode_0", ok, proc.stderr.strip()[:160])
    if ok:
        meta = json.loads((out / "run_meta.json").read_text(encoding="utf-8"))
        check("stress_1000_recs", meta.get("recommendations_generated") == 1000,
              f"recs={meta.get('recommendations_generated')}")
        recs = [l for l in (out / "recommendations.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
        all_ro = all(json.loads(l).get("apply_status") == "recommendation_only" for l in recs)
        check("stress_all_recommendation_only", all_ro)


def main() -> int:
    check("scripts_exist", PHASE5A.exists() and PHASE5B.exists() and ORCH.exists())
    mod = load_orch()

    t_pycompile()
    t_static_scan()

    with tempfile.TemporaryDirectory(prefix="e2e test ") as td:
        base = Path(td)
        work = t_live_e2e(base)
        t_schema(work)
        t_idempotency(base)
        t_missing_script(base)
        t_malformed(mod, base)
        t_count_mismatch(mod, base)
        t_apply_status_violation(mod, base)
        t_stress(base)

    passed = sum(1 for _, ok, _ in RESULTS if ok)
    total = len(RESULTS)
    print(f"\n=== {passed}/{total} PASS ===")
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
