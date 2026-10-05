#!/usr/bin/env python3
"""Phase 6A - Manual E2E Integration Orchestrator (dry-run, no mutation).

Deterministically runs Phase5A (review packet generator) then Phase5B
(recommendation generator), verifies the outputs, and emits ONE integrated
report for Anh/ClauC.

HARD CONSTRAINTS:
- This orchestrator NEVER touches a database. It does not open, query, or
  mutate any DB; it does not perform any DML on source tables; it never
  applies, approves, or writes back any status. (A static self-scan in the
  test harness enforces this.)
- It only invokes the existing Phase5A / Phase5B Python scripts via
  subprocess (using sys.executable), and only writes integrated report files
  under the staging pipeline directory plus the child output dirs.
- Default mode is dry_run. The child write flag is NEVER passed.
- No LLM/model call, no council call.

Outputs (under <work-dir>, default staging/gemma-guardrail-pipeline):
  integrated-summary.md
  integrated-run_meta.json
  manifest.json
  phase5a/   (child Phase5A output dir)
  phase5b/   (child Phase5B output dir)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from clm_lib.utf8_stdout import force_utf8_stdout
from clm_lib.error_format import err_type_and_tail
force_utf8_stdout()

ORCHESTRATOR_VERSION = "6A.1"

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
BIN = Path(__file__).resolve().parent
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_WORK = HOME / "staging" / "gemma-guardrail-pipeline"
DEFAULT_PHASE5A = BIN / "clm_guardrail_review_packet.py"
DEFAULT_PHASE5B = BIN / "clm_guardrail_recommendation.py"

PHASE5A_JSONL = "review-packets.jsonl"
PHASE5B_JSONL = "recommendations.jsonl"
PHASE5A_META = "run_meta.json"
PHASE5B_META = "run_meta.json"

ALLOWED_RECOMMENDATIONS = (
    "recommend_accept",
    "recommend_reject",
    "needs_more_evidence",
    "manual_only_blocked",
)
REQUIRED_APPLY_STATUS = "recommendation_only"
# Tokens that would indicate a recommendation was treated as an approval/apply.
APPROVAL_TOKENS = ("approved", "applied", "accepted_apply", "writeback", "auto_apply")


class PipelineError(Exception):
    """Raised on any verification or subprocess failure (fail-closed)."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str | None:
    if not path.exists() or not path.is_file():
        return None
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def read_jsonl(path: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return (valid_objects, malformed_lines). Raises if file missing."""
    if not path.exists():
        raise PipelineError(f"output_missing:{path}")
    objs: list[dict[str, Any]] = []
    bad: list[dict[str, Any]] = []
    for idx, raw in enumerate(path.read_text(encoding="utf-8").splitlines()):
        line = raw.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception as exc:
            bad.append({"line": idx + 1, "error": str(exc)[:120]})
            continue
        if not isinstance(obj, dict):
            bad.append({"line": idx + 1, "error": "not_an_object"})
            continue
        objs.append(obj)
    return objs, bad


def read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise PipelineError(f"meta_missing:{path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise PipelineError(f"meta_malformed:{path}:{err_type_and_tail(exc, 120)}")
    if not isinstance(data, dict):
        raise PipelineError(f"meta_not_object:{path}")
    return data


def run_child(label: str, argv: list[str]) -> dict[str, Any]:
    """Run a child script via subprocess. Deterministic, captures everything."""
    start = datetime.now(timezone.utc)
    try:
        proc = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
    except FileNotFoundError as exc:
        raise PipelineError(f"{label}_executable_not_found:{exc}")
    end = datetime.now(timezone.utc)
    duration = round((end - start).total_seconds(), 4)
    record = {
        "label": label,
        "command": argv,
        "returncode": proc.returncode,
        "duration_s": duration,
        "stdout_tail": (proc.stdout or "")[-2000:],
        "stderr_tail": (proc.stderr or "")[-2000:],
    }
    if proc.returncode != 0:
        raise PipelineError(
            f"{label}_failed:returncode={proc.returncode}:{(proc.stderr or '').strip()[:200]}",
            record,
        )
    return record


def verify_outputs(
    phase5a_dir: Path,
    phase5b_dir: Path,
    max_packets: int,
    max_recs: int,
) -> dict[str, Any]:
    """Fail-closed verification of both phases' outputs."""
    errors: list[str] = []

    # --- Phase5A ---
    a_jsonl = phase5a_dir / PHASE5A_JSONL
    a_meta = read_json(phase5a_dir / PHASE5A_META)
    packets, a_bad = read_jsonl(a_jsonl)
    if a_bad:
        errors.append(f"phase5a_malformed_lines:{len(a_bad)}")
    packets_generated = len(packets)

    # --- Phase5B ---
    b_jsonl = phase5b_dir / PHASE5B_JSONL
    b_meta = read_json(phase5b_dir / PHASE5B_META)
    recs, b_bad = read_jsonl(b_jsonl)
    if b_bad:
        errors.append(f"phase5b_malformed_lines:{len(b_bad)}")
    recs_generated = len(recs)

    packets_seen_by_5b = int(b_meta.get("packets_seen", -1))

    # Phase5A jsonl must be exactly what Phase5B read as input.
    if packets_seen_by_5b != packets_generated:
        errors.append(
            f"input_count_mismatch:phase5a_packets={packets_generated},"
            f"phase5b_packets_seen={packets_seen_by_5b}"
        )

    # packet count == recommendation count, unless an explicit max limit clipped.
    limits_set = (max_packets >= 0 and max_packets < packets_generated) or (
        max_recs >= 0 and max_recs < packets_generated
    )
    dup = int(b_meta.get("duplicate_packet_ids", 0) or 0)
    dropped = int(b_meta.get("dropped_by_limit", 0) or 0)
    expected_recs = packets_generated - dup - dropped
    if not limits_set and dropped == 0 and recs_generated != expected_recs:
        errors.append(
            f"count_mismatch:packets={packets_generated},"
            f"recommendations={recs_generated},expected={expected_recs}"
        )

    # Every recommendation must be recommendation_only, never an approval.
    bad_status = 0
    approval_violations = 0
    bad_enum = 0
    for r in recs:
        if str(r.get("apply_status")) != REQUIRED_APPLY_STATUS:
            bad_status += 1
        rec_val = str(r.get("recommendation") or "")
        if rec_val not in ALLOWED_RECOMMENDATIONS:
            bad_enum += 1
        blob = json.dumps(r, ensure_ascii=False).lower()
        if any(tok in blob for tok in APPROVAL_TOKENS):
            approval_violations += 1
    if bad_status:
        errors.append(f"apply_status_violation:{bad_status}_not_{REQUIRED_APPLY_STATUS}")
    if bad_enum:
        errors.append(f"recommendation_enum_violation:{bad_enum}")
    if approval_violations:
        errors.append(f"approval_token_violation:{approval_violations}")

    if errors:
        raise PipelineError("verification_failed:" + " | ".join(errors))

    return {
        "phase5a_meta": a_meta,
        "phase5b_meta": b_meta,
        "candidates_seen": int(a_meta.get("candidates_seen", 0) or 0),
        "packets_generated": packets_generated,
        "recommendations_generated": recs_generated,
        "packets_seen_by_5b": packets_seen_by_5b,
        "duplicate_packet_ids": dup,
        "dropped_by_limit": dropped,
        "rec_counts": dict(b_meta.get("rec_counts") or {}),
        "risk_counts": dict(b_meta.get("risk_counts") or a_meta.get("risk_counts") or {}),
        "phase5a_skipped": int(a_meta.get("skipped", 0) or 0),
        "phase5b_skipped": int(b_meta.get("skipped", 0) or 0),
        "phase5a_malformed": len(a_bad),
        "phase5b_malformed": len(b_bad),
        "phase5a_generator_version": str(a_meta.get("generator_version") or ""),
        "phase5b_generator_version": str(b_meta.get("generator_version") or ""),
        "limits_set": bool(limits_set),
    }


def build_manifest(work_dir: Path, phase5a_dir: Path, phase5b_dir: Path) -> dict[str, Any]:
    def entry(p: Path) -> dict[str, Any]:
        lines = 0
        if p.exists() and p.suffix == ".jsonl":
            lines = sum(1 for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip())
        return {
            "path": str(p),
            "exists": p.exists(),
            "sha256": sha256_file(p),
            "size_bytes": p.stat().st_size if p.exists() else None,
            "lines": lines if p.suffix == ".jsonl" else None,
        }

    files = {
        "phase5a_review_packets": entry(phase5a_dir / PHASE5A_JSONL),
        "phase5a_summary": entry(phase5a_dir / "summary.md"),
        "phase5a_run_meta": entry(phase5a_dir / PHASE5A_META),
        "phase5b_recommendations": entry(phase5b_dir / PHASE5B_JSONL),
        "phase5b_summary": entry(phase5b_dir / "summary.md"),
        "phase5b_run_meta": entry(phase5b_dir / PHASE5B_META),
        "integrated_summary": entry(work_dir / "integrated-summary.md"),
        "integrated_run_meta": entry(work_dir / "integrated-run_meta.json"),
    }
    return {
        "orchestrator_version": ORCHESTRATOR_VERSION,
        "work_dir": str(work_dir),
        "phase5a_dir": str(phase5a_dir),
        "phase5b_dir": str(phase5b_dir),
        "files": files,
    }


def write_integrated_summary(path: Path, v: dict[str, Any], work_dir: Path,
                             phase5a_dir: Path, phase5b_dir: Path) -> None:
    L: list[str] = []
    L.append("# Guardrail Pipeline Integrated Summary (Phase 6A)")
    L.append("")
    L.append(f"- orchestrator_version: {ORCHESTRATOR_VERSION}")
    L.append(f"- mode: dry_run (no apply, no DB mutation, mutations=0)")
    L.append(f"- phase5a_generator_version: {v['phase5a_generator_version']}")
    L.append(f"- phase5b_generator_version: {v['phase5b_generator_version']}")
    L.append("")
    L.append("## Counts")
    L.append(f"- candidates_seen: {v['candidates_seen']}")
    L.append(f"- packets_generated: {v['packets_generated']}")
    L.append(f"- recommendations_generated: {v['recommendations_generated']}")
    L.append(f"- duplicate_packet_ids: {v['duplicate_packet_ids']}")
    L.append(f"- dropped_by_limit: {v['dropped_by_limit']}")
    L.append("")
    L.append("## Recommendations by type")
    if v["rec_counts"]:
        for k, n in sorted(v["rec_counts"].items()):
            L.append(f"- {k}: {n}")
    else:
        L.append("- (none)")
    L.append("")
    L.append("## Risk counts")
    if v["risk_counts"]:
        for k, n in sorted(v["risk_counts"].items()):
            L.append(f"- {k}: {n}")
    else:
        L.append("- (none)")
    L.append("")
    L.append("## Skipped / malformed / errors")
    L.append(f"- phase5a_skipped: {v['phase5a_skipped']}")
    L.append(f"- phase5b_skipped: {v['phase5b_skipped']}")
    L.append(f"- phase5a_malformed_lines: {v['phase5a_malformed']}")
    L.append(f"- phase5b_malformed_lines: {v['phase5b_malformed']}")
    L.append(f"- verification_errors: 0 (PASS; orchestrator fails closed otherwise)")
    L.append("")
    L.append("## Output paths")
    L.append(f"- phase5a_review_packets: {phase5a_dir / PHASE5A_JSONL}")
    L.append(f"- phase5b_recommendations: {phase5b_dir / PHASE5B_JSONL}")
    L.append(f"- integrated_run_meta: {work_dir / 'integrated-run_meta.json'}")
    L.append(f"- manifest: {work_dir / 'manifest.json'}")
    L.append("")
    L.append("## Next human action (Anh/ClauC)")
    L.append("- Phase6A KHONG apply. Day la dry-run review-only + recommendation-only.")
    L.append("- Doc recommendations.jsonl; voi cac dong `recommend_accept`, chay "
             "`required_tests_to_run_before_apply` truoc khi quyet dinh.")
    L.append("- Cac dong `manual_only_blocked` phai review tay (cham core_rule/MCP/retrieval/backend).")
    L.append("- Khong co buoc apply/approve nao da chay; mutations=0.")
    L.append("")
    path.write_text("\n".join(L), encoding="utf-8")


def write_integrated_run_meta(path: Path, v: dict[str, Any], child_records: list[dict[str, Any]],
                              outputs_sha: dict[str, str | None], started: str, finished: str,
                              total_duration: float) -> None:
    meta = {
        "orchestrator_version": ORCHESTRATOR_VERSION,
        "started_at": started,
        "finished_at": finished,
        "total_duration_s": total_duration,
        "mode": "dry_run",
        "mutations": 0,
        "python_executable": sys.executable,
        "generator_versions": {
            "phase5a": v["phase5a_generator_version"],
            "phase5b": v["phase5b_generator_version"],
        },
        "child_runs": [
            {
                "label": r["label"],
                "command": r["command"],
                "returncode": r["returncode"],
                "duration_s": r["duration_s"],
            }
            for r in child_records
        ],
        "counts": {
            "candidates_seen": v["candidates_seen"],
            "packets_generated": v["packets_generated"],
            "recommendations_generated": v["recommendations_generated"],
            "packets_seen_by_5b": v["packets_seen_by_5b"],
            "duplicate_packet_ids": v["duplicate_packet_ids"],
            "dropped_by_limit": v["dropped_by_limit"],
        },
        "rec_counts": v["rec_counts"],
        "risk_counts": v["risk_counts"],
        "output_sha256": outputs_sha,
        "verification": "PASS",
    }
    path.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")


def orchestrate(args: argparse.Namespace) -> dict[str, Any]:
    started = utc_now()
    t0 = datetime.now(timezone.utc)

    phase5a = Path(args.phase5a_script)
    phase5b = Path(args.phase5b_script)
    if not phase5a.exists():
        raise PipelineError(f"phase5a_script_missing:{phase5a}")
    if not phase5b.exists():
        raise PipelineError(f"phase5b_script_missing:{phase5b}")

    work_dir = Path(args.work_dir)
    phase5a_dir = work_dir / "phase5a"
    phase5b_dir = work_dir / "phase5b"
    work_dir.mkdir(parents=True, exist_ok=True)
    phase5a_dir.mkdir(parents=True, exist_ok=True)
    phase5b_dir.mkdir(parents=True, exist_ok=True)

    py = sys.executable

    # --- Phase5A (review-only; child write flag never passed) ---
    a_argv = [py, str(phase5a), "--db", str(args.db),
              "--out-dir", str(phase5a_dir),
              "--max-packets", str(args.max_packets)]
    if args.candidate_id:
        a_argv += ["--candidate-id", args.candidate_id]
    rec_a = run_child("phase5a", a_argv)

    # --- Phase5B (recommendation-only) reads Phase5A jsonl ---
    a_jsonl = phase5a_dir / PHASE5A_JSONL
    if not a_jsonl.exists():
        raise PipelineError(f"phase5a_jsonl_missing_after_run:{a_jsonl}")
    b_argv = [py, str(phase5b), "--in-file", str(a_jsonl),
              "--out-dir", str(phase5b_dir),
              "--max-recommendations", str(args.max_recommendations)]
    rec_b = run_child("phase5b", b_argv)

    child_records = [rec_a, rec_b]

    v = verify_outputs(phase5a_dir, phase5b_dir, args.max_packets, args.max_recommendations)

    write_integrated_summary(work_dir / "integrated-summary.md", v, work_dir, phase5a_dir, phase5b_dir)

    outputs_sha = {
        "phase5a_review_packets": sha256_file(phase5a_dir / PHASE5A_JSONL),
        "phase5b_recommendations": sha256_file(phase5b_dir / PHASE5B_JSONL),
        "integrated_summary": sha256_file(work_dir / "integrated-summary.md"),
    }

    finished = utc_now()
    total_duration = round((datetime.now(timezone.utc) - t0).total_seconds(), 4)

    write_integrated_run_meta(
        work_dir / "integrated-run_meta.json", v, child_records,
        outputs_sha, started, finished, total_duration,
    )

    manifest = build_manifest(work_dir, phase5a_dir, phase5b_dir)
    (work_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")

    return {
        "ok": True,
        "work_dir": str(work_dir),
        "candidates_seen": v["candidates_seen"],
        "packets_generated": v["packets_generated"],
        "recommendations_generated": v["recommendations_generated"],
        "rec_counts": v["rec_counts"],
        "child_records": child_records,
        "duration_s": total_duration,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Phase 6A - manual E2E orchestrator for the guardrail review pipeline (dry-run only).")
    parser.add_argument("--db", default=str(DEFAULT_DB), help=f"librarian.db for Phase5A (default: {DEFAULT_DB})")
    parser.add_argument("--work-dir", default=str(DEFAULT_WORK), help="Integrated staging output dir")
    parser.add_argument("--phase5a-script", default=str(DEFAULT_PHASE5A), help="Path to Phase5A script")
    parser.add_argument("--phase5b-script", default=str(DEFAULT_PHASE5B), help="Path to Phase5B script")
    parser.add_argument("--candidate-id", help="Restrict Phase5A to one candidate_id")
    parser.add_argument("--max-packets", type=int, default=100, help="Phase5A max packets")
    parser.add_argument("--max-recommendations", type=int, default=100, help="Phase5B max recommendations")
    args = parser.parse_args()

    if args.max_packets < 0 or args.max_recommendations < 0:
        print("ERROR: max limits must be >= 0", file=sys.stderr)
        return 2

    try:
        result = orchestrate(args)
    except PipelineError as exc:
        print(f"E2E FAIL: {exc}", file=sys.stderr)
        return 1

    print("E2E PASS (dry_run, mutations=0)")
    print(f"Work dir: {result['work_dir']}")
    print(f"Candidates seen: {result['candidates_seen']}")
    print(f"Packets generated: {result['packets_generated']}")
    print(f"Recommendations generated: {result['recommendations_generated']}")
    print(f"Rec counts: {result['rec_counts']}")
    print(f"Total duration_s: {result['duration_s']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
