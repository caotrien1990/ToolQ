#!/usr/bin/env python3
"""Phase 5B - ClauC Guardrail Review Recommendation Loop (recommendation-only).

Reads Phase 5A review packets (review-packets.jsonl) and produces ClauC-style
recommendations for Anh/ClauC review. Deterministic v1, NO LLM call.

HARD CONSTRAINTS (recommendation-only, NOT approval):
- NO apply, NO status mutation on guardrail_candidates.
- NO accepted/rejected writeback to any source / shadow / rule / retrieval table.
- JSONL-only output. No live DB writes, no new table.
- This stage only RECOMMENDS; a human (Anh/ClauC) still decides apply.

Outputs (default dry-run, files only):
  staging/gemma-guardrail-recommendation/recommendations.jsonl
  staging/gemma-guardrail-recommendation/summary.md
  staging/gemma-guardrail-recommendation/run_meta.json
"""
from __future__ import annotations

import io
import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

GENERATOR_VERSION = "5B.1"

HOME = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem")))
DEFAULT_IN = HOME / "staging" / "gemma-guardrail-review" / "review-packets.jsonl"
DEFAULT_OUT = HOME / "staging" / "gemma-guardrail-recommendation"

# Recommendation enum.
REC_ACCEPT = "recommend_accept"
REC_REJECT = "recommend_reject"
REC_NEEDS = "needs_more_evidence"
REC_BLOCKED = "manual_only_blocked"
RECOMMENDATIONS = (REC_ACCEPT, REC_REJECT, REC_NEEDS, REC_BLOCKED)

# Deterministic v1 thresholds (documented; keep in sync with decision logic).
TH_HIGH_ACCEPT = 0.75       # high risk_class accept floor
TH_MEDHIGH = 0.70           # medium-high consideration floor
TH_MEDIUM = 0.50            # medium consideration floor


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_recommendation_id(packet_id: str, candidate_id: str) -> str:
    """Stable, deterministic recommendation id (idempotent across runs)."""
    h = hashlib.sha256(f"{packet_id}|{candidate_id}".encode("utf-8")).hexdigest()
    return f"rc_{h}"


def evidence_strength(packet: dict[str, Any]) -> str:
    """Deterministic evidence grading from the packet's evidence_json.

    strong   : count>=5 AND avg_quality present (recurring, quantified trend)
    moderate : count>=3
    flagged  : has an explicit evidence flag but no quantified count
    weak     : nothing quantifiable
    """
    ev = packet.get("evidence_json")
    if not isinstance(ev, dict):
        return "weak"
    count = ev.get("count")
    avgq = ev.get("avg_quality")
    if isinstance(count, (int, float)) and not isinstance(count, bool):
        if count >= 5 and avgq is not None:
            return "strong"
        if count >= 3:
            return "moderate"
    flag = ev.get("flag")
    if isinstance(flag, dict) and flag.get("flag"):
        return "flagged"
    return "weak"


def required_human_action(rec: str, packet: dict[str, Any]) -> str:
    if rec == REC_BLOCKED:
        return ("Manual-only: Anh/ClauC must review by hand; touches critical surface "
                "(CORE_RULE/MCP/retrieval/backend) or manual_only flag set. Do NOT auto-apply.")
    if rec == REC_ACCEPT:
        return ("Anh/ClauC xac nhan proposal, chay required_tests_to_run_before_apply, "
                "roi moi quyet dinh apply o phase sau (Phase5B khong apply).")
    if rec == REC_NEEDS:
        return ("Thu thap them bang chung (tai phat qua nhieu run / sample) truoc khi xet accept.")
    return ("Xem lai packet: malformed/khong du dieu kien review; khong de xuat apply.")


def rollback_requirements(rec: str) -> str:
    return (
        "recommendation_only: no DB/source/rule/retrieval state mutated by Phase5B. "
        "Rollback = delete this JSONL line by recommendation_id; "
        "no apply has occurred so no source rollback is needed."
    )


def decide(packet: dict[str, Any]) -> dict[str, Any]:
    """Deterministic v1 decision. Returns dict with recommendation + meta.

    Ordering of gates (documented):
      1. manual_only / critical              -> manual_only_blocked
      2. not review-eligible                 -> recommend_reject (never accept)
      3. high   & pri>=0.75 & has_tests      -> recommend_accept (proposal only)
         high   otherwise                    -> needs_more_evidence
      4. medium-high & pri>=0.70 & strong & has_tests -> recommend_accept
         medium-high & pri>=0.70             -> needs_more_evidence
         medium-high otherwise               -> needs_more_evidence
      5. medium & pri>=0.50 & coverage_gap & has_tests -> recommend_accept (coverage only)
         medium otherwise                    -> needs_more_evidence
      6. unknown risk_class                  -> needs_more_evidence
    """
    risk = str(packet.get("risk_class") or "")
    try:
        pri = float(packet.get("priority_score") or 0.0)
    except (TypeError, ValueError):
        pri = 0.0
    tests = packet.get("required_tests") or []
    has_tests = isinstance(tests, list) and len(tests) > 0
    manual_only = bool(packet.get("manual_only"))
    apply_status = str(packet.get("apply_status") or "")
    elig = str(packet.get("eligibility_result") or "")
    ctype = str(packet.get("candidate_type") or "")
    strength = evidence_strength(packet)

    review_eligible = (apply_status == "review_only" and elig == "eligible")

    # 1. critical / manual-only -> blocked
    if manual_only or risk == "critical":
        return {
            "recommendation": REC_BLOCKED,
            "blocked_reason": "manual_only_or_critical_risk",
            "rationale_short": "Critical/manual-only surface; Phase5B khong de xuat tu dong, can review tay.",
            "confidence": round(min(1.0, pri), 4),
            "evidence_strength": strength,
        }

    # 2. gate: never recommend_accept if not review-eligible
    if not review_eligible:
        return {
            "recommendation": REC_REJECT,
            "blocked_reason": f"not_review_eligible(apply_status={apply_status or 'empty'},elig={elig or 'empty'})",
            "rationale_short": "Packet khong o trang thai review_only/eligible -> khong du dieu kien de xuat accept.",
            "confidence": 0.2,
            "evidence_strength": strength,
        }

    # 3. high
    if risk == "high":
        if pri >= TH_HIGH_ACCEPT and has_tests:
            return {
                "recommendation": REC_ACCEPT,
                "blocked_reason": None,
                "rationale_short": f"High risk, priority {pri:.4f}>={TH_HIGH_ACCEPT}, co required_tests -> de xuat accept (proposal only).",
                "confidence": round(min(0.95, pri), 4),
                "evidence_strength": strength,
            }
        return {
            "recommendation": REC_NEEDS,
            "blocked_reason": None,
            "rationale_short": f"High risk nhung priority {pri:.4f}<{TH_HIGH_ACCEPT} hoac thieu tests -> can them bang chung.",
            "confidence": round(pri * 0.6, 4),
            "evidence_strength": strength,
        }

    # 4. medium-high
    if risk == "medium-high":
        if pri >= TH_MEDHIGH and strength == "strong" and has_tests:
            return {
                "recommendation": REC_ACCEPT,
                "blocked_reason": None,
                "rationale_short": f"Medium-high, priority {pri:.4f}>={TH_MEDHIGH}, evidence strong -> de xuat accept (proposal only).",
                "confidence": round(min(0.9, pri), 4),
                "evidence_strength": strength,
            }
        return {
            "recommendation": REC_NEEDS,
            "blocked_reason": None,
            "rationale_short": f"Medium-high, evidence={strength} (chua du strong) -> can them bang chung.",
            "confidence": round(pri * 0.6, 4),
            "evidence_strength": strength,
        }

    # 5. medium
    if risk == "medium":
        if pri >= TH_MEDIUM and ctype == "coverage_gap" and has_tests:
            return {
                "recommendation": REC_ACCEPT,
                "blocked_reason": None,
                "rationale_short": f"Medium coverage_gap, priority {pri:.4f}>={TH_MEDIUM}, co tests -> de xuat accept (coverage only, proposal).",
                "confidence": round(min(0.7, pri), 4),
                "evidence_strength": strength,
            }
        return {
            "recommendation": REC_NEEDS,
            "blocked_reason": None,
            "rationale_short": f"Medium, priority {pri:.4f} hoac type khong du dieu kien coverage-accept -> can them bang chung.",
            "confidence": round(pri * 0.6, 4),
            "evidence_strength": strength,
        }

    # 6. unknown risk_class
    return {
        "recommendation": REC_NEEDS,
        "blocked_reason": None,
        "rationale_short": f"risk_class='{risk}' khong xac dinh -> mac dinh needs_more_evidence.",
        "confidence": round(pri * 0.5, 4),
        "evidence_strength": strength,
    }


def build_recommendation(packet: dict[str, Any], generated_at: str) -> dict[str, Any]:
    packet_id = str(packet.get("packet_id"))
    candidate_id = str(packet.get("candidate_id"))
    d = decide(packet)
    rec = d["recommendation"]
    tests = packet.get("required_tests") or []
    if not isinstance(tests, list):
        tests = []
    return {
        "recommendation_id": make_recommendation_id(packet_id, candidate_id),
        "packet_id": packet_id,
        "candidate_id": candidate_id,
        "source_digest_id": str(packet.get("source_digest_id") or ""),
        "candidate_type": str(packet.get("candidate_type") or ""),
        "recommendation": rec,
        "confidence": d["confidence"],
        "risk_class": str(packet.get("risk_class") or ""),
        "priority_score": packet.get("priority_score"),
        "evidence_strength": d["evidence_strength"],
        "rationale_short": d["rationale_short"],
        "required_human_action": required_human_action(rec, packet),
        "required_tests_to_run_before_apply": list(tests),
        "rollback_requirements": rollback_requirements(rec),
        "blocked_reason": d["blocked_reason"],
        "apply_status": "recommendation_only",
        "generated_at": generated_at,
        "generator_version": GENERATOR_VERSION,
    }


def iter_packets(lines: list[str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse JSONL lines -> (valid_packets, malformed/skipped log). Graceful."""
    packets: list[dict[str, Any]] = []
    skips: list[dict[str, Any]] = []
    for idx, raw in enumerate(lines):
        line = raw.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception as exc:  # malformed JSONL line -> log + skip
            skips.append({"line": idx + 1, "skip_reason": "malformed_json_line", "detail": str(exc)[:120]})
            continue
        if not isinstance(obj, dict):
            skips.append({"line": idx + 1, "skip_reason": "not_an_object"})
            continue
        if not obj.get("packet_id"):
            skips.append({"line": idx + 1, "skip_reason": "missing_key_packet_id"})
            continue
        if not obj.get("candidate_id"):
            skips.append({"line": idx + 1, "skip_reason": "missing_key_candidate_id"})
            continue
        packets.append(obj)
    return packets, skips


def generate(lines: list[str], max_recs: int) -> dict[str, Any]:
    generated_at = utc_now()
    packets, skips = iter_packets(lines)

    recs: list[dict[str, Any]] = []
    seen_packet_ids: set[str] = set()
    dup_count = 0
    for pkt in packets:
        pid = str(pkt.get("packet_id"))
        if pid in seen_packet_ids:  # duplicate packet_id -> no duplicate output
            dup_count += 1
            continue
        seen_packet_ids.add(pid)
        recs.append(build_recommendation(pkt, generated_at))

    # Stable ordering: highest priority first, then recommendation_id.
    def _pri(r: dict[str, Any]) -> float:
        try:
            return float(r.get("priority_score") or 0.0)
        except (TypeError, ValueError):
            return 0.0

    recs.sort(key=lambda r: (-_pri(r), r["recommendation_id"]))

    dropped = 0
    if max_recs >= 0 and len(recs) > max_recs:
        dropped = len(recs) - max_recs
        recs = recs[:max_recs]

    # Idempotency safety: dedupe by recommendation_id (stable hash).
    uniq: dict[str, dict[str, Any]] = {}
    for r in recs:
        uniq.setdefault(r["recommendation_id"], r)
    recs = list(uniq.values())
    recs.sort(key=lambda r: (-_pri(r), r["recommendation_id"]))

    rec_counts: dict[str, int] = {}
    risk_counts: dict[str, int] = {}
    block_counts: dict[str, int] = {}
    for r in recs:
        rec_counts[r["recommendation"]] = rec_counts.get(r["recommendation"], 0) + 1
        risk_counts[r["risk_class"]] = risk_counts.get(r["risk_class"], 0) + 1
        if r["blocked_reason"]:
            key = str(r["blocked_reason"]).split("(", 1)[0]
            block_counts[key] = block_counts.get(key, 0) + 1

    skip_counts: dict[str, int] = {}
    for s in skips:
        skip_counts[s["skip_reason"]] = skip_counts.get(s["skip_reason"], 0) + 1

    return {
        "generated_at": generated_at,
        "generator_version": GENERATOR_VERSION,
        "packets_seen": len(packets),
        "duplicate_packet_ids": dup_count,
        "recommendations_generated": len(recs),
        "skipped": len(skips),
        "dropped_by_limit": dropped,
        "rec_counts": dict(sorted(rec_counts.items())),
        "risk_counts": dict(sorted(risk_counts.items())),
        "block_counts": dict(sorted(block_counts.items())),
        "skip_counts": dict(sorted(skip_counts.items())),
        "recommendations": recs,
        "skips": skips,
    }


def write_jsonl(path: Path, recs: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # Overwrite each run -> idempotent (stable recommendation_id, no append dup).
    with path.open("w", encoding="utf-8") as fh:
        for r in recs:
            fh.write(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n")


def write_summary(path: Path, report: dict[str, Any], in_path: str, mode: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    L: list[str] = []
    L.append("# Guardrail Recommendation Summary (Phase 5B)")
    L.append("")
    L.append(f"- generator_version: {report['generator_version']}")
    L.append(f"- generated_at: {report['generated_at']}")
    L.append(f"- mode: {mode}")
    L.append(f"- input: {in_path}")
    L.append("- apply_status: recommendation_only (no apply, no status writeback, no mutation)")
    L.append(f"- packets_seen: {report['packets_seen']}")
    L.append(f"- recommendations_generated: {report['recommendations_generated']}")
    L.append(f"- duplicate_packet_ids: {report['duplicate_packet_ids']}")
    L.append(f"- skipped: {report['skipped']}")
    L.append(f"- dropped_by_limit: {report['dropped_by_limit']}")
    L.append("")
    L.append("## Counts by recommendation")
    if report["rec_counts"]:
        for k, v in report["rec_counts"].items():
            L.append(f"- {k}: {v}")
    else:
        L.append("- (none)")
    L.append("")
    L.append("## Counts by risk_class")
    if report["risk_counts"]:
        for k, v in report["risk_counts"].items():
            L.append(f"- {k}: {v}")
    else:
        L.append("- (none)")
    L.append("")
    L.append("## Block reasons")
    if report["block_counts"]:
        for k, v in report["block_counts"].items():
            L.append(f"- {k}: {v}")
    else:
        L.append("- (none)")
    L.append("")
    L.append("## Skip reasons")
    if report["skip_counts"]:
        for k, v in report["skip_counts"].items():
            L.append(f"- {k}: {v}")
    else:
        L.append("- (none)")
    L.append("")
    L.append("## Recommendations")
    if report["recommendations"]:
        L.append("| priority | recommendation | risk_class | candidate_type | recommendation_id |")
        L.append("|---|---|---|---|---|")
        for r in report["recommendations"]:
            L.append(
                f"| {r['priority_score']} | {r['recommendation']} | {r['risk_class']} "
                f"| {r['candidate_type']} | {r['recommendation_id']} |"
            )
    else:
        L.append("- (none)")
    L.append("")
    path.write_text("\n".join(L), encoding="utf-8")


def write_run_meta(path: Path, report: dict[str, Any], in_path: str, mode: str, args: argparse.Namespace) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    meta = {
        "generator_version": report["generator_version"],
        "generated_at": report["generated_at"],
        "mode": mode,
        "input": in_path,
        "apply_status": "recommendation_only",
        "args": {
            "in_file": str(args.in_file),
            "out_dir": str(args.out_dir),
            "max_recommendations": args.max_recommendations,
        },
        "packets_seen": report["packets_seen"],
        "duplicate_packet_ids": report["duplicate_packet_ids"],
        "recommendations_generated": report["recommendations_generated"],
        "skipped": report["skipped"],
        "dropped_by_limit": report["dropped_by_limit"],
        "rec_counts": report["rec_counts"],
        "risk_counts": report["risk_counts"],
        "block_counts": report["block_counts"],
        "skip_counts": report["skip_counts"],
        "skips": report["skips"],
    }
    path.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Phase 5B - generate recommendation-only guardrail recommendations from Phase5A packets.")
    parser.add_argument("--in-file", default=str(DEFAULT_IN), help=f"Phase5A review-packets.jsonl (default: {DEFAULT_IN})")
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT), help="Output directory")
    parser.add_argument("--max-recommendations", type=int, default=100, help="Maximum recommendations emitted (bounded)")
    parser.add_argument("--no-files", action="store_true", help="Skip writing output files (test use)")
    parser.add_argument("--print", action="store_true", help="Print concise recommendation table")
    args = parser.parse_args()

    if args.max_recommendations < 0:
        print("ERROR: --max-recommendations must be >= 0", file=sys.stderr)
        return 2

    in_path = Path(args.in_file)
    out_dir = Path(args.out_dir)
    mode = "dry_run"  # Phase5B is recommendation-only; there is no write mode.

    if not in_path.exists():
        print(f"ERROR: input not found: {in_path}", file=sys.stderr)
        return 2

    lines = in_path.read_text(encoding="utf-8").splitlines()
    report = generate(lines, args.max_recommendations)

    if not args.no_files:
        write_jsonl(out_dir / "recommendations.jsonl", report["recommendations"])
        write_summary(out_dir / "summary.md", report, str(in_path.resolve()), mode)
        write_run_meta(out_dir / "run_meta.json", report, str(in_path.resolve()), mode, args)

    print(f"Input: {in_path}")
    print(f"Mode: {mode} (recommendation_only)")
    print(f"Packets seen: {report['packets_seen']}")
    print(f"Recommendations generated: {report['recommendations_generated']}")
    print(f"Duplicate packet_ids: {report['duplicate_packet_ids']}")
    print(f"Skipped: {report['skipped']}")
    print(f"Dropped by limit: {report['dropped_by_limit']}")
    print(f"Rec counts: {report['rec_counts']}")
    print(f"Risk counts: {report['risk_counts']}")
    print(f"Block counts: {report['block_counts']}")
    print(f"Skip counts: {report['skip_counts']}")
    if not args.no_files:
        print(f"Output dir: {out_dir}")
    if args.print:
        print()
        for r in report["recommendations"]:
            pri = r["priority_score"]
            pri_s = f"{pri:.4f}" if isinstance(pri, (int, float)) else str(pri)
            print(f"{pri_s} {r['recommendation']:20s} {r['risk_class']:12s} {r['recommendation_id']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
