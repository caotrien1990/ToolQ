#!/usr/bin/env python3
"""Phase 5A - Guardrail Review Packet Foundation (review-only).

Reads Phase4 `guardrail_candidates` and generates review packets for ClauC/Anh.
NO apply, NO source/retrieval/rule mutation. Default dry-run writes files only.
Optional shadow table `guardrail_review_packets` written ONLY with --write.

Hard constraints:
- Only reads guardrail_candidates (+ no other source tables).
- Only writes the shadow table guardrail_review_packets (with --write).
- Never mutates raw_turns / distilled_points / rag_chunks / vector_chunks /
  memory_quality_scores / memory_quality_digests / CORE_RULE / retrieval.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from clm_lib.utf8_stdout import force_utf8_stdout
force_utf8_stdout()

GENERATOR_VERSION = "5A.1"

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_OUT = HOME / "staging" / "gemma-guardrail-review"

CANDIDATE_ID_LEN = 67  # "gr_" + sha256(64)

# Shadow table is the ONLY table this script is ever allowed to write.
CREATE_PACKET_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS guardrail_review_packets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    packet_id TEXT UNIQUE NOT NULL,
    candidate_id TEXT NOT NULL,
    candidate_hash TEXT,
    source_digest_id TEXT,
    candidate_type TEXT,
    proposed_action TEXT,
    risk_class TEXT,
    priority_score REAL,
    status_at_generation TEXT,
    eligibility_result TEXT,
    skip_reason TEXT,
    apply_status TEXT NOT NULL DEFAULT 'review_only',
    packet_json TEXT NOT NULL,
    generated_at TEXT NOT NULL,
    generator_version TEXT NOT NULL
)
"""
CREATE_PACKET_INDEX_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_grp_candidate ON guardrail_review_packets(candidate_id)",
    "CREATE INDEX IF NOT EXISTS idx_grp_risk ON guardrail_review_packets(risk_class)",
]

# Words that escalate a candidate to critical / manual-only.
CRITICAL_TOKENS = ("core_rule", "corerule", "mcp", "retrieval", "backend")
# Words marking a high-risk distill/encoding/raw-rag review.
HIGH_TOKENS = ("distill", "encoding", "raw_rag", "rag_mismatch", "_risk")

REQUIRED_TESTS = {
    "risk_trend_candidate": [
        "confirm_dimension_recurrence_across_runs",
        "sample_false_positive_check",
        "confirm_no_core_rule_or_retrieval_change",
    ],
    "preserve_guardrail_signal": [
        "verify_frustration_rows_not_demoted",
        "sample_guardrail_rows",
    ],
    "coverage_gap": [
        "verify_missing_dimensions",
        "rerun_audit_coverage_readonly",
    ],
    "noise_threshold_candidate": [
        "validate_noise_share",
        "review_demotion_threshold_impact",
    ],
    "rag_mismatch_candidate": [
        "inspect_rag_generation_sample",
        "confirm_no_retrieval_mutation",
    ],
    "score_integrity_candidate": [
        "recount_null_quality_scores",
        "verify_import_idempotency",
    ],
}
DEFAULT_REQUIRED_TESTS = ["manual_review_required"]

REVIEW_QUESTIONS = {
    "risk_trend_candidate": "Co nen nang risk dimension nay thanh guardrail cua harness khong (sau khi xac nhan tai phat)?",
    "preserve_guardrail_signal": "Xac nhan giu nguyen tin hieu user-frustration, khong demote thanh noise?",
    "coverage_gap": "Coverage gap nay co lam sai lech quality trend khong, co can audit lai khong?",
    "noise_threshold_candidate": "Co nen siet nguong demote low-signal sau review thu cong khong?",
    "rag_mismatch_candidate": "Co drift giua distill va RAG generation can dieu tra khong?",
    "score_integrity_candidate": "Co can chay lai deterministic score import cho cac dong null khong?",
}
DEFAULT_REVIEW_QUESTION = "Candidate nay co dang de chuyen thanh guardrail/rule khong? Can review thu cong."

RISK_WEIGHT = {"critical": 1.0, "high": 0.8, "medium-high": 0.6, "medium": 0.4}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_json(raw: str | None, fallback: Any) -> tuple[Any, bool]:
    """Return (value, malformed_flag). Graceful on bad/empty JSON."""
    if raw is None or raw == "":
        return fallback, False
    try:
        return json.loads(raw), False
    except Exception:
        return fallback, True


def parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        text = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def make_packet_id(candidate_id: str) -> str:
    """Stable, deterministic packet id (idempotent across runs)."""
    h = hashlib.sha256(candidate_id.encode("utf-8")).hexdigest()
    return f"rp_{h}"


def classify_risk(candidate: dict[str, Any]) -> str:
    ctype = str(candidate.get("candidate_type") or "")
    action = str(candidate.get("proposed_action") or "")
    payload = str(candidate.get("action_payload_json") or "")
    # Critical tokens (core_rule/mcp/retrieval/backend) are specific enough to
    # scan the payload too. HIGH tokens (e.g. "_risk") must NOT scan the payload,
    # otherwise a coverage_gap listing risk-dimension names would falsely escalate.
    crit_blob = f"{ctype} {action} {payload}".lower()
    high_blob = f"{ctype} {action}".lower()

    if any(tok in crit_blob for tok in CRITICAL_TOKENS):
        return "critical"
    if ctype == "preserve_guardrail_signal":
        return "medium-high"
    if ctype == "risk_trend_candidate" or any(tok in high_blob for tok in HIGH_TOKENS):
        return "high"
    # data_cleanup / noise / coverage / score-integrity buckets.
    return "medium"


def priority_score(confidence: float, risk_class: str) -> float:
    w = RISK_WEIGHT.get(risk_class, 0.4)
    return round(min(1.0, max(0.0, confidence)) * 0.6 + w * 0.4, 4)


def evidence_summary(evidence: dict[str, Any], malformed: bool) -> str:
    if malformed:
        return "malformed_evidence_json: review raw candidate row manually."
    parts: list[str] = []
    if "dimension" in evidence:
        parts.append(f"dimension={evidence.get('dimension')}")
    if "count" in evidence:
        parts.append(f"count={evidence.get('count')}")
    if "avg_quality" in evidence:
        parts.append(f"avg_quality={evidence.get('avg_quality')}")
    flag = evidence.get("flag")
    if isinstance(flag, dict) and flag.get("flag"):
        parts.append(f"flag={flag.get('flag')}")
    top = evidence.get("top_sources")
    if isinstance(top, list):
        parts.append(f"top_sources={len(top)}")
    if not parts:
        parts.append(f"keys={sorted(evidence.keys())[:6]}")
    return "; ".join(str(p) for p in parts)


def eligibility(candidate: dict[str, Any], now: datetime) -> tuple[str, str | None]:
    """Return (eligibility_result, skip_reason)."""
    cid = str(candidate.get("candidate_id") or "")
    status = str(candidate.get("status") or "")
    apply_status = str(candidate.get("apply_status") or "")

    if len(cid) != CANDIDATE_ID_LEN:
        return "skipped", f"bad_id_length:{len(cid)}"
    if apply_status != "candidate_only":
        return "skipped", f"non_candidate_apply_status:{apply_status or 'empty'}"
    if status != "pending":
        return "skipped", f"status_not_pending:{status or 'empty'}"
    exp = parse_iso(candidate.get("ttl_expires_at"))
    if exp is None:
        return "skipped", "ttl_unparseable"
    if exp < now:
        return "skipped", "ttl_expired"
    return "eligible", None


def build_packet(candidate: dict[str, Any], generated_at: str) -> dict[str, Any]:
    cid = str(candidate.get("candidate_id") or "")
    ctype = str(candidate.get("candidate_type") or "")
    evidence, ev_malformed = load_json(candidate.get("evidence_json"), {})
    _payload, pl_malformed = load_json(candidate.get("action_payload_json"), {})
    risk_class = classify_risk(candidate)
    conf = float(candidate.get("confidence") or 0.0)

    notes: list[str] = []
    if ev_malformed:
        notes.append("evidence_json_malformed")
    if pl_malformed:
        notes.append("action_payload_json_malformed")
    if risk_class == "critical":
        notes.append("critical_manual_only: touches CORE_RULE/MCP/retrieval/backend")

    return {
        "packet_id": make_packet_id(cid),
        "candidate_id": cid,
        "candidate_hash": str(candidate.get("dedup_hash") or ""),
        "dedup_hash": str(candidate.get("dedup_hash") or ""),
        "source_digest_id": str(candidate.get("source_digest_id") or ""),
        "candidate_type": ctype,
        "proposed_action": str(candidate.get("proposed_action") or ""),
        "risk_class": risk_class,
        "priority_score": priority_score(conf, risk_class),
        "status_at_generation": str(candidate.get("status") or ""),
        "eligibility_result": "eligible",
        "skip_reason": None,
        "evidence_summary": evidence_summary(evidence if isinstance(evidence, dict) else {}, ev_malformed),
        "evidence_pointer": f"guardrail_candidates.candidate_id={cid}.evidence_json",
        "evidence_json": evidence if isinstance(evidence, dict) else {},
        "proposed_review_question": REVIEW_QUESTIONS.get(ctype, DEFAULT_REVIEW_QUESTION),
        "required_tests": REQUIRED_TESTS.get(ctype, DEFAULT_REQUIRED_TESTS),
        "rollback_note": (
            "review_only packet: no DB/source state mutated. "
            "Rollback = delete this JSONL line and/or the guardrail_review_packets row by packet_id."
        ),
        "apply_status": "review_only",
        "manual_only": risk_class == "critical",
        "notes": notes,
        "generated_at": generated_at,
        "generator_version": GENERATOR_VERSION,
    }


def fetch_candidates(conn: sqlite3.Connection, candidate_id: str | None) -> list[dict[str, Any]]:
    cols = [r[1] for r in conn.execute("PRAGMA table_info(guardrail_candidates)").fetchall()]
    if not cols:
        return []
    where, params = "", []
    if candidate_id:
        where = "WHERE candidate_id = ?"
        params.append(candidate_id)
    # READ-ONLY select on the single allowed input table.
    rows = conn.execute(
        f"SELECT * FROM guardrail_candidates {where} ORDER BY created_at DESC",
        params,
    ).fetchall()
    return [dict(zip(cols, r)) for r in rows]


def generate(conn: sqlite3.Connection, candidate_id: str | None, max_packets: int) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    generated_at = utc_now()
    candidates = fetch_candidates(conn, candidate_id)

    packets: list[dict[str, Any]] = []
    skips: list[dict[str, Any]] = []
    for cand in candidates:
        result, reason = eligibility(cand, now)
        if result == "eligible":
            packets.append(build_packet(cand, generated_at))
        else:
            skips.append({
                "candidate_id": str(cand.get("candidate_id") or ""),
                "candidate_type": str(cand.get("candidate_type") or ""),
                "status_at_generation": str(cand.get("status") or ""),
                "eligibility_result": "skipped",
                "skip_reason": reason,
            })

    # Stable ordering then bounded cap.
    packets.sort(key=lambda p: (-p["priority_score"], p["candidate_id"]))
    dropped = 0
    if max_packets >= 0 and len(packets) > max_packets:
        dropped = len(packets) - max_packets
        packets = packets[:max_packets]

    risk_counts: dict[str, int] = {}
    for p in packets:
        risk_counts[p["risk_class"]] = risk_counts.get(p["risk_class"], 0) + 1
    skip_counts: dict[str, int] = {}
    for s in skips:
        key = str(s["skip_reason"]).split(":", 1)[0]
        skip_counts[key] = skip_counts.get(key, 0) + 1

    return {
        "generated_at": generated_at,
        "generator_version": GENERATOR_VERSION,
        "candidates_seen": len(candidates),
        "packets_generated": len(packets),
        "skipped": len(skips),
        "dropped_by_limit": dropped,
        "risk_counts": dict(sorted(risk_counts.items())),
        "skip_counts": dict(sorted(skip_counts.items())),
        "packets": packets,
        "skips": skips,
    }


def write_jsonl(path: Path, packets: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # Overwrite each run -> idempotent (stable packet_id, no append duplicates).
    with path.open("w", encoding="utf-8") as fh:
        for p in packets:
            fh.write(json.dumps(p, ensure_ascii=False, sort_keys=True) + "\n")


def write_summary(path: Path, report: dict[str, Any], db_path: str, mode: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines: list[str] = []
    lines.append("# Guardrail Review Packet Summary (Phase 5A)")
    lines.append("")
    lines.append(f"- generator_version: {report['generator_version']}")
    lines.append(f"- generated_at: {report['generated_at']}")
    lines.append(f"- mode: {mode}")
    lines.append(f"- db: {db_path}")
    lines.append(f"- apply_status: review_only (no apply, no mutation)")
    lines.append(f"- candidates_seen: {report['candidates_seen']}")
    lines.append(f"- packets_generated: {report['packets_generated']}")
    lines.append(f"- skipped: {report['skipped']}")
    lines.append(f"- dropped_by_limit: {report['dropped_by_limit']}")
    lines.append("")
    lines.append("## Counts by risk_class")
    if report["risk_counts"]:
        for k, v in report["risk_counts"].items():
            lines.append(f"- {k}: {v}")
    else:
        lines.append("- (none)")
    lines.append("")
    lines.append("## Skip reasons")
    if report["skip_counts"]:
        for k, v in report["skip_counts"].items():
            lines.append(f"- {k}: {v}")
    else:
        lines.append("- (none)")
    lines.append("")
    lines.append("## Packets")
    if report["packets"]:
        lines.append("| priority | risk_class | candidate_type | proposed_action | packet_id |")
        lines.append("|---|---|---|---|---|")
        for p in report["packets"]:
            lines.append(
                f"| {p['priority_score']} | {p['risk_class']} | {p['candidate_type']} "
                f"| {p['proposed_action']} | {p['packet_id']} |"
            )
    else:
        lines.append("- (none)")
    lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")


def write_run_meta(path: Path, report: dict[str, Any], db_path: str, mode: str, args: argparse.Namespace) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    meta = {
        "generator_version": report["generator_version"],
        "generated_at": report["generated_at"],
        "mode": mode,
        "db": db_path,
        "apply_status": "review_only",
        "args": {
            "candidate_id": args.candidate_id,
            "max_packets": args.max_packets,
            "write": bool(args.write),
            "out_dir": str(args.out_dir),
        },
        "candidates_seen": report["candidates_seen"],
        "packets_generated": report["packets_generated"],
        "skipped": report["skipped"],
        "dropped_by_limit": report["dropped_by_limit"],
        "risk_counts": report["risk_counts"],
        "skip_counts": report["skip_counts"],
        "skips": report["skips"],
    }
    path.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")


def write_shadow_table(conn: sqlite3.Connection, report: dict[str, Any]) -> dict[str, int]:
    conn.execute(CREATE_PACKET_TABLE_SQL)
    for sql in CREATE_PACKET_INDEX_SQL:
        conn.execute(sql)
    # INSERT OR REPLACE keyed on UNIQUE packet_id -> idempotent, no duplicate rows.
    sql = """
    INSERT OR REPLACE INTO guardrail_review_packets (
        packet_id, candidate_id, candidate_hash, source_digest_id, candidate_type,
        proposed_action, risk_class, priority_score, status_at_generation,
        eligibility_result, skip_reason, apply_status, packet_json,
        generated_at, generator_version
    ) VALUES (
        :packet_id, :candidate_id, :candidate_hash, :source_digest_id, :candidate_type,
        :proposed_action, :risk_class, :priority_score, :status_at_generation,
        :eligibility_result, :skip_reason, :apply_status, :packet_json,
        :generated_at, :generator_version
    )
    """
    written = 0
    for p in report["packets"]:
        conn.execute(sql, {
            "packet_id": p["packet_id"],
            "candidate_id": p["candidate_id"],
            "candidate_hash": p["candidate_hash"],
            "source_digest_id": p["source_digest_id"],
            "candidate_type": p["candidate_type"],
            "proposed_action": p["proposed_action"],
            "risk_class": p["risk_class"],
            "priority_score": p["priority_score"],
            "status_at_generation": p["status_at_generation"],
            "eligibility_result": p["eligibility_result"],
            "skip_reason": p["skip_reason"],
            "apply_status": p["apply_status"],
            "packet_json": json.dumps(p, ensure_ascii=False, sort_keys=True),
            "generated_at": p["generated_at"],
            "generator_version": p["generator_version"],
        })
        written += 1
    conn.commit()
    return {"shadow_rows_written": written}


def main() -> int:
    parser = argparse.ArgumentParser(description="Phase 5A - generate review-only guardrail review packets.")
    parser.add_argument("--db", default=str(DEFAULT_DB), help=f"Path to librarian.db (default: {DEFAULT_DB})")
    parser.add_argument("--candidate-id", help="Restrict to a single candidate_id")
    parser.add_argument("--max-packets", type=int, default=100, help="Maximum packets emitted (bounded output)")
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT), help="Output directory for JSONL/summary/run_meta")
    parser.add_argument("--write", action="store_true", help="Also write the guardrail_review_packets shadow table")
    parser.add_argument("--no-files", action="store_true", help="Skip writing output files (DB/test use)")
    parser.add_argument("--print", action="store_true", help="Print concise packet table")
    args = parser.parse_args()

    if args.max_packets < 0:
        print("ERROR: --max-packets must be >= 0", file=sys.stderr)
        return 2

    out_dir = Path(args.out_dir)
    db_path = str(Path(args.db).resolve())
    mode = "write" if args.write else "dry_run"

    from clm_lib.writer_admission import connect_writer
    conn = connect_writer(args.db, timeout=5., writer="guardrail_review")
    try:
        report = generate(conn, args.candidate_id, args.max_packets)

        shadow_result = {"shadow_rows_written": 0}
        if args.write:
            shadow_result = write_shadow_table(conn, report)
        report["write_result"] = shadow_result

        if not args.no_files:
            write_jsonl(out_dir / "review-packets.jsonl", report["packets"])
            write_summary(out_dir / "summary.md", report, db_path, mode)
            write_run_meta(out_dir / "run_meta.json", report, db_path, mode, args)

        print(f"DB: {db_path}")
        print(f"Mode: {mode}")
        print(f"Candidates seen: {report['candidates_seen']}")
        print(f"Packets generated: {report['packets_generated']}")
        print(f"Skipped: {report['skipped']}")
        print(f"Dropped by limit: {report['dropped_by_limit']}")
        print(f"Risk counts: {report['risk_counts']}")
        print(f"Skip counts: {report['skip_counts']}")
        if args.write:
            print(f"Shadow rows written: {shadow_result['shadow_rows_written']}")
        if not args.no_files:
            print(f"Output dir: {out_dir}")

        if args.print:
            print()
            for p in report["packets"]:
                print(f"{p['priority_score']:.4f} {p['risk_class']:12s} {p['candidate_type']:26s} {p['packet_id']}")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
