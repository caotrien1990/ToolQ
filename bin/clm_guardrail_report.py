#!/usr/bin/env python3
"""Phase 5C - ClauC Manual Weekly / Trigger Report Layer (manual_report_only).

Reads Phase 5A review packets + Phase 5B recommendations (+ optional E2E meta)
and produces a MANUAL summary/trigger report for Anh/ClauC to decide what to
inspect next. Deterministic v1, NO LLM call, NO scheduler.

HARD CONSTRAINTS (manual_report_only):
- mode = manual_report_only, mutations = 0.
- NO apply, NO approval, NO writeback, NO DB mutation, NO cron/automation.
- Read-only over JSONL artifacts; emits files only.
- recommend_accept is reported as a RECOMMENDATION, never an approval.

Outputs (default, files only):
  staging/gemma-guardrail-report/weekly-trigger-report.md
  staging/gemma-guardrail-report/trigger-report.json
  staging/gemma-guardrail-report/trigger-run_meta.json
"""
from __future__ import annotations

import io
import sys
import argparse
import hashlib
import json
import os
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

REPORTER_VERSION = "5C.1"
PHASE_LABEL = "Phase5C"
REPORT_MODE = "manual_report_only"

HOME = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem")))
DEFAULT_PACKETS = HOME / "staging" / "gemma-guardrail-review" / "review-packets.jsonl"
DEFAULT_RECS = HOME / "staging" / "gemma-guardrail-recommendation" / "recommendations.jsonl"
DEFAULT_E2E = HOME / "staging" / "gemma-guardrail-pipeline" / "integrated-run_meta.json"
DEFAULT_OUT = HOME / "staging" / "gemma-guardrail-report"

REC_ACCEPT = "recommend_accept"
REC_NEEDS = "needs_more_evidence"
REC_BLOCKED = "manual_only_blocked"

DEFAULT_STALE_HOURS = 48
DEFAULT_TOP = 20


def utc_now_iso(now_epoch: float) -> str:
    return datetime.fromtimestamp(now_epoch, tz=timezone.utc).isoformat()


def sha256_file(path: Path) -> str | None:
    if not path.exists():
        return None
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def file_mtime(path: Path) -> float | None:
    try:
        return path.stat().st_mtime
    except OSError:
        return None


def load_jsonl(path: Path) -> tuple[list[dict[str, Any]], int, int]:
    """Return (records, malformed_count, total_nonblank_lines). Never raises on bad lines."""
    records: list[dict[str, Any]] = []
    malformed = 0
    total = 0
    if not path.exists():
        return records, malformed, total
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if not s:
                continue
            total += 1
            try:
                obj = json.loads(s)
            except (ValueError, json.JSONDecodeError):
                malformed += 1
                continue
            if isinstance(obj, dict):
                records.append(obj)
            else:
                malformed += 1
    return records, malformed, total


def build_counts(packets: list[dict], recs: list[dict]) -> dict[str, Any]:
    by_rec = Counter(r.get("recommendation", "unknown") for r in recs)
    by_risk = Counter(r.get("risk_class", "unknown") for r in recs)
    by_ctype = Counter(p.get("candidate_type", "unknown") for p in packets)
    by_action = Counter(p.get("proposed_action", "unknown") for p in packets)
    return {
        "packets": len(packets),
        "recommendations": len(recs),
        "by_recommendation": dict(sorted(by_rec.items())),
        "by_risk_class": dict(sorted(by_risk.items())),
        "by_candidate_type": dict(sorted(by_ctype.items())),
        "by_proposed_action": dict(sorted(by_action.items())),
    }


def top_accepts(recs: list[dict], top_n: int) -> list[dict[str, Any]]:
    accepts = [r for r in recs if r.get("recommendation") == REC_ACCEPT]
    accepts.sort(key=lambda r: (float(r.get("priority_score") or 0.0), str(r.get("recommendation_id") or "")), reverse=True)
    out = []
    for r in accepts[:top_n]:
        out.append({
            "recommendation_id": r.get("recommendation_id"),
            "packet_id": r.get("packet_id"),
            "candidate_type": r.get("candidate_type"),
            "risk_class": r.get("risk_class"),
            "priority_score": r.get("priority_score"),
            "evidence_strength": r.get("evidence_strength"),
            "required_tests_to_run_before_apply": r.get("required_tests_to_run_before_apply", []),
            "label": "recommendation_not_approval",
        })
    return out


def needs_more_list(recs: list[dict], top_n: int) -> list[dict[str, Any]]:
    needs = [r for r in recs if r.get("recommendation") == REC_NEEDS]
    needs.sort(key=lambda r: (float(r.get("priority_score") or 0.0), str(r.get("recommendation_id") or "")), reverse=True)
    out = []
    for r in needs[:top_n]:
        out.append({
            "recommendation_id": r.get("recommendation_id"),
            "packet_id": r.get("packet_id"),
            "candidate_type": r.get("candidate_type"),
            "risk_class": r.get("risk_class"),
            "evidence_strength": r.get("evidence_strength"),
            "missing_evidence_or_tests": r.get("required_tests_to_run_before_apply", []),
        })
    return out


def manual_blocked_list(packets: list[dict], recs: list[dict], top_n: int) -> list[dict[str, Any]]:
    out = []
    seen = set()
    for r in recs:
        if r.get("recommendation") == REC_BLOCKED or r.get("blocked_reason"):
            key = r.get("recommendation_id") or r.get("packet_id")
            if key in seen:
                continue
            seen.add(key)
            out.append({
                "recommendation_id": r.get("recommendation_id"),
                "packet_id": r.get("packet_id"),
                "blocked_reason": r.get("blocked_reason"),
                "candidate_type": r.get("candidate_type"),
            })
    for p in packets:
        if p.get("manual_only") is True:
            key = p.get("packet_id")
            if key in seen:
                continue
            seen.add(key)
            out.append({
                "recommendation_id": None,
                "packet_id": p.get("packet_id"),
                "blocked_reason": "packet.manual_only=true",
                "candidate_type": p.get("candidate_type"),
            })
    return out[:top_n]


def compute_triggers(
    counts: dict,
    needs: list,
    blocked: list,
    accepts: list,
    malformed_total: int,
    stale_inputs: list[str],
    e2e_state: dict,
) -> dict[str, Any]:
    high_accept = any(a.get("risk_class") == "high" for a in accepts)
    reasons = {
        "high_accept_present": bool(high_accept),
        "evidence_gap_present": len(needs) > 0,
        "manual_only_present": len(blocked) > 0,
        "count_mismatch": counts["packets"] != counts["recommendations"],
        "malformed_input": malformed_total > 0,
        "stale_input": len(stale_inputs) > 0,
        "e2e_not_fresh": bool(e2e_state.get("not_fresh")),
    }
    fired = [k for k, v in reasons.items() if v]
    return {
        "reasons": reasons,
        "fired": fired,
        "warn_only": ["e2e_not_fresh"],
        "any_blocking_fired": any(reasons[k] for k in reasons if k not in ("e2e_not_fresh",)),
        "stale_inputs": stale_inputs,
    }


def human_checklist(triggers: dict, counts: dict, accepts: list, needs: list, blocked: list) -> list[str]:
    r = triggers["reasons"]
    items = []
    if r["high_accept_present"]:
        items.append(
            f"[ ] Soat {sum(1 for a in accepts if a.get('risk_class')=='high')} muc recommend_accept risk=high "
            "(DAY LA DE XUAT, KHONG PHAI APPROVAL): doc top accepts, chay required_tests_to_run_before_apply.")
    if r["evidence_gap_present"]:
        items.append(
            f"[ ] {len(needs)} muc needs_more_evidence: thu thap them bang chung / chay test con thieu truoc khi xet accept.")
    if r["manual_only_present"]:
        items.append(f"[ ] {len(blocked)} muc manual_only/critical: review tay, KHONG auto-apply.")
    if r["count_mismatch"]:
        items.append(
            f"[ ] count_mismatch: packets={counts['packets']} != recommendations={counts['recommendations']}; "
            "kiem tra lai Phase5A/5B input dong bo.")
    if r["malformed_input"]:
        items.append("[ ] malformed_input: co dong JSONL hong; re-gen artifact Phase5A/5B truoc khi tin counts.")
    if r["stale_input"]:
        items.append(
            "[ ] stale_input: artifact qua cu (> nguong gio); chay lai Phase5A/5B hoac dung --allow-stale neu co chu y.")
    if r["e2e_not_fresh"]:
        items.append("[ ] (warn) e2e_not_fresh: E2E meta thieu hoac cu hon input; chay lai E2E dry-run de doi chieu.")
    if not items:
        items.append("[ ] Khong co trigger nao kich hoat; khong can hanh dong gap. Co the bo qua chu ky nay.")
    items.append("[ ] LUU Y: Phase5C la BAO CAO TAY. Khong co apply/approval/writeback/DB mutation o buoc nay.")
    return items


def next_run_examples(args: argparse.Namespace) -> list[str]:
    py = "<python>"
    script = str(Path(__file__).resolve())
    return [
        f'{py} "{script}" --packets "{args.packets}" --recommendations "{args.recommendations}" '
        f'--e2e-meta "{args.e2e_meta}" --out-dir "{args.out_dir}"',
        f'{py} "{script}" --stale-hours 48   # canh bao neu artifact cu hon 48h',
        f'{py} "{script}" --allow-stale      # bo qua stale trigger khi da co chu y',
        f'{py} "{script}" --top 50           # mo rong top list',
        "# CHU Y: tat ca deu manual_report_only - khong apply, khong cron, khong DB mutation.",
    ]


def render_markdown(report: dict, checklist: list[str], examples: list[str]) -> str:
    c = report["counts"]
    t = report["triggers"]
    lines: list[str] = []
    lines.append(f"# Gemma Guardrail — Weekly / Trigger Report ({PHASE_LABEL})")
    lines.append("")
    lines.append(f"- mode: `{report['mode']}`  |  mutations: `{report['mutations']}`  |  reporter: `{report['reporter_version']}`")
    lines.append(f"- generated_at: {report['generated_at']}")
    lines.append("- **Nhac lai: recommend_accept = DE XUAT, KHONG phai approval. Khong apply/writeback/DB mutation.**")
    lines.append("")
    lines.append("## Inputs (path + sha256)")
    for key, info in report["inputs"].items():
        lines.append(f"- `{key}`: `{info['path']}`")
        lines.append(f"  - exists={info['exists']} sha256=`{info['sha256']}` age_hours={info['age_hours']} "
                     f"records={info.get('records')} malformed={info.get('malformed')}")
    lines.append("")
    lines.append("## Counts")
    lines.append(f"- packets: **{c['packets']}**  |  recommendations: **{c['recommendations']}**")
    lines.append(f"- by_recommendation: {json.dumps(c['by_recommendation'], ensure_ascii=False)}")
    lines.append(f"- by_risk_class: {json.dumps(c['by_risk_class'], ensure_ascii=False)}")
    lines.append(f"- by_candidate_type: {json.dumps(c['by_candidate_type'], ensure_ascii=False)}")
    lines.append(f"- by_proposed_action: {json.dumps(c['by_proposed_action'], ensure_ascii=False)}")
    lines.append("")
    lines.append("## Trigger reasons")
    for k, v in t["reasons"].items():
        tag = " (warn-only)" if k in t["warn_only"] else ""
        lines.append(f"- `{k}`: **{v}**{tag}")
    lines.append(f"- fired: {t['fired']}")
    lines.append("")
    lines.append(f"## Top priority recommend_accept (RECOMMENDATION, NOT approval) — {len(report['top_accepts'])} muc")
    if not report["top_accepts"]:
        lines.append("- (none)")
    for a in report["top_accepts"]:
        lines.append(f"- `{a['recommendation_id']}` risk={a['risk_class']} prio={a['priority_score']} "
                     f"ev={a['evidence_strength']} type={a['candidate_type']} — label={a['label']}")
        lines.append(f"  - tests_before_apply: {a['required_tests_to_run_before_apply']}")
    lines.append("")
    lines.append(f"## needs_more_evidence — {len(report['needs_more_evidence'])} muc")
    if not report["needs_more_evidence"]:
        lines.append("- (none)")
    for n in report["needs_more_evidence"]:
        lines.append(f"- `{n['recommendation_id']}` risk={n['risk_class']} ev={n['evidence_strength']} "
                     f"type={n['candidate_type']}")
        lines.append(f"  - missing_evidence_or_tests: {n['missing_evidence_or_tests']}")
    lines.append("")
    lines.append(f"## manual_only / critical blocked — {len(report['manual_blocked'])} muc")
    if not report["manual_blocked"]:
        lines.append("- (none)")
    for b in report["manual_blocked"]:
        lines.append(f"- packet=`{b['packet_id']}` reason={b['blocked_reason']} type={b['candidate_type']}")
    lines.append("")
    lines.append("## Human action checklist (Anh/ClauC)")
    for item in checklist:
        lines.append(f"- {item}")
    lines.append("")
    lines.append("## Next-run command examples (manual only)")
    lines.append("```")
    for ex in examples:
        lines.append(ex)
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Phase5C manual weekly/trigger report (manual_report_only).")
    p.add_argument("--packets", default=str(DEFAULT_PACKETS))
    p.add_argument("--recommendations", default=str(DEFAULT_RECS))
    p.add_argument("--e2e-meta", default=str(DEFAULT_E2E))
    p.add_argument("--out-dir", default=str(DEFAULT_OUT))
    p.add_argument("--stale-hours", type=float, default=DEFAULT_STALE_HOURS)
    p.add_argument("--allow-stale", action="store_true", help="Do not fire stale_input trigger.")
    p.add_argument("--top", type=int, default=DEFAULT_TOP, help="Bound top/needs/blocked list size.")
    p.add_argument("--now-epoch", type=float, default=None, help="Override 'now' (test hook for staleness).")
    return p.parse_args(argv)


def generate_report(args: argparse.Namespace) -> dict[str, Any]:
    now_epoch = args.now_epoch if args.now_epoch is not None else time.time()
    packets_path = Path(args.packets)
    recs_path = Path(args.recommendations)
    e2e_path = Path(args.e2e_meta)

    packets, p_malformed, p_total = load_jsonl(packets_path)
    recs, r_malformed, r_total = load_jsonl(recs_path)

    inputs: dict[str, dict[str, Any]] = {}
    stale_inputs: list[str] = []

    def add_input(key: str, path: Path, records: int | None, malformed: int | None) -> None:
        mt = file_mtime(path)
        age_h = round((now_epoch - mt) / 3600.0, 4) if mt is not None else None
        if (not args.allow_stale) and age_h is not None and age_h > args.stale_hours:
            stale_inputs.append(key)
        inputs[key] = {
            "path": str(path),
            "exists": path.exists(),
            "sha256": sha256_file(path),
            "mtime_epoch": mt,
            "age_hours": age_h,
            "records": records,
            "malformed": malformed,
        }

    add_input("packets", packets_path, len(packets), p_malformed)
    add_input("recommendations", recs_path, len(recs), r_malformed)
    add_input("e2e_meta", e2e_path, None, None)

    # e2e freshness (warn only).
    e2e_state: dict[str, Any] = {"not_fresh": False, "detail": "fresh"}
    e2e_mt = inputs["e2e_meta"]["mtime_epoch"]
    in_mts = [inputs["packets"]["mtime_epoch"], inputs["recommendations"]["mtime_epoch"]]
    in_mts = [m for m in in_mts if m is not None]
    if not e2e_path.exists() or e2e_mt is None:
        e2e_state = {"not_fresh": True, "detail": "e2e_meta_missing"}
    elif in_mts and e2e_mt < max(in_mts):
        e2e_state = {"not_fresh": True, "detail": "e2e_meta_older_than_inputs"}

    counts = build_counts(packets, recs)
    accepts = top_accepts(recs, args.top)
    needs = needs_more_list(recs, args.top)
    blocked = manual_blocked_list(packets, recs, args.top)
    malformed_total = p_malformed + r_malformed

    triggers = compute_triggers(counts, needs, blocked, accepts, malformed_total, stale_inputs, e2e_state)

    report = {
        "phase": PHASE_LABEL,
        "mode": REPORT_MODE,
        "mutations": 0,
        "reporter_version": REPORTER_VERSION,
        "generated_at": utc_now_iso(now_epoch),
        "inputs": inputs,
        "counts": counts,
        "top_accepts": accepts,
        "needs_more_evidence": needs,
        "manual_blocked": blocked,
        "e2e_state": e2e_state,
        "triggers": triggers,
        "malformed_total": malformed_total,
    }
    return report


def write_outputs(report: dict, args: argparse.Namespace) -> dict[str, str]:
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    checklist = human_checklist(report["triggers"], report["counts"],
                                report["top_accepts"], report["needs_more_evidence"],
                                report["manual_blocked"])
    examples = next_run_examples(args)
    report["human_action_checklist"] = checklist
    report["next_run_examples"] = examples

    md = render_markdown(report, checklist, examples)
    md_path = out_dir / "weekly-trigger-report.md"
    json_path = out_dir / "trigger-report.json"
    meta_path = out_dir / "trigger-run_meta.json"

    # trigger-report.json: deterministic payload (timestamp isolated for idempotency).
    deterministic = {k: v for k, v in report.items() if k != "generated_at"}
    json_path.write_text(json.dumps(deterministic, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    md_path.write_text(md, encoding="utf-8")

    meta = {
        "phase": PHASE_LABEL,
        "mode": REPORT_MODE,
        "mutations": 0,
        "reporter_version": REPORTER_VERSION,
        "generated_at": report["generated_at"],
        "inputs": {k: {"path": v["path"], "sha256": v["sha256"], "age_hours": v["age_hours"]}
                   for k, v in report["inputs"].items()},
        "counts": report["counts"],
        "triggers_fired": report["triggers"]["fired"],
        "any_blocking_fired": report["triggers"]["any_blocking_fired"],
        "outputs": {
            "weekly_trigger_report_md": str(md_path),
            "trigger_report_json": str(json_path),
            "trigger_report_json_sha256": hashlib.sha256(json_path.read_bytes()).hexdigest(),
        },
    }
    meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")

    return {"md": str(md_path), "json": str(json_path), "meta": str(meta_path)}


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = generate_report(args)
    paths = write_outputs(report, args)
    t = report["triggers"]
    print(f"[{PHASE_LABEL}] mode={REPORT_MODE} mutations=0 "
          f"packets={report['counts']['packets']} recs={report['counts']['recommendations']} "
          f"fired={t['fired']}")
    for label, pth in paths.items():
        print(f"  wrote {label}: {pth}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
