#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from clm_lib.utf8_stdout import force_utf8_stdout
force_utf8_stdout()

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_OUT = HOME / "staging" / "gemma-guardrail-candidates"

CREATE_CANDIDATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS guardrail_candidates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    candidate_id TEXT UNIQUE NOT NULL,
    source_digest_id TEXT NOT NULL,
    source_run_ids_json TEXT NOT NULL DEFAULT '[]',
    candidate_type TEXT NOT NULL,
    trigger_name TEXT NOT NULL,
    trigger_score REAL NOT NULL DEFAULT 0.0,
    trigger_threshold TEXT NOT NULL DEFAULT '',
    confidence REAL NOT NULL DEFAULT 0.0,
    severity TEXT NOT NULL DEFAULT 'low',
    proposed_action TEXT NOT NULL,
    action_payload_json TEXT NOT NULL DEFAULT '{}',
    evidence_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'pending',
    apply_status TEXT NOT NULL DEFAULT 'candidate_only',
    ttl_expires_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    dedup_hash TEXT UNIQUE NOT NULL
)
"""

CREATE_INDEX_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_guardrail_candidates_status ON guardrail_candidates(status, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_guardrail_candidates_digest ON guardrail_candidates(source_digest_id)",
    "CREATE INDEX IF NOT EXISTS idx_guardrail_candidates_type ON guardrail_candidates(candidate_type)",
]

RISK_DIMS = {
    "noise_risk",
    "raw_rag_mismatch_risk",
    "encoding_corruption_risk",
    "distill_gap_risk",
    "semantic_duplicate",
    "stale_risk",
    "vector_gap_risk",
}

POSITIVE_DIMS = {"frustration_guardrail", "action_item_signal"}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def ttl(days: int) -> str:
    return (datetime.now(timezone.utc) + timedelta(days=days)).isoformat()


def clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


def load_json(raw: str | None, fallback: Any) -> Any:
    if not raw:
        return fallback
    try:
        return json.loads(raw)
    except Exception:
        return fallback


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def make_dedup_hash(
    source_digest_id: str,
    candidate_type: str,
    trigger_name: str,
    stable_key: dict[str, Any],
) -> str:
    stable = canonical_json({
        "source_digest_id": source_digest_id,
        "candidate_type": candidate_type,
        "trigger_name": trigger_name,
        "stable_key": stable_key,
    })
    return hashlib.sha256(stable.encode("utf-8")).hexdigest()


def make_candidate_id(dedup_hash: str) -> str:
    return f"gr_{dedup_hash}"


def init_table(conn: sqlite3.Connection) -> None:
    conn.execute(CREATE_CANDIDATE_TABLE_SQL)
    for sql in CREATE_INDEX_SQL:
        conn.execute(sql)
    conn.commit()


def query_digests(conn: sqlite3.Connection, digest_id: str | None, limit: int | None) -> list[dict[str, Any]]:
    where = ""
    params: list[Any] = []
    if digest_id:
        where = "WHERE digest_id = ?"
        params.append(digest_id)
    limit_sql = ""
    if limit:
        limit_sql = "LIMIT ?"
        params.append(limit)
    rows = conn.execute(
        f"SELECT * FROM memory_quality_digests {where} ORDER BY created_at DESC {limit_sql}",
        params,
    ).fetchall()
    cols = [r[1] for r in conn.execute("PRAGMA table_info(memory_quality_digests)").fetchall()]
    return [dict(zip(cols, r)) for r in rows]


def query_score_rollup(conn: sqlite3.Connection, run_ids: list[str]) -> dict[str, Any]:
    if not run_ids:
        return {"row_count": 0, "risk_by_dim": {}, "positive_by_dim": {}, "top_sources": []}

    placeholders = ",".join("?" for _ in run_ids)
    rows = conn.execute(
        f"""
        SELECT source_id, raw_turn_id, dimension, score, confidence, severity, quality_score
        FROM memory_quality_scores
        WHERE run_id IN ({placeholders})
        ORDER BY source_id, dimension
        """,
        run_ids,
    ).fetchall()
    cols = ["source_id", "raw_turn_id", "dimension", "score", "confidence", "severity", "quality_score"]
    dict_rows = [dict(zip(cols, r)) for r in rows]

    risk_by_dim: dict[str, float] = {}
    positive_by_dim: dict[str, float] = {}
    source_risk: dict[str, dict[str, Any]] = {}

    for row in dict_rows:
        dim = str(row.get("dimension") or "")
        score = float(row.get("score") or 0.0)
        confidence = float(row.get("confidence") or 0.0)
        weighted = score * confidence
        if dim in RISK_DIMS:
            risk_by_dim[dim] = risk_by_dim.get(dim, 0.0) + weighted
            sid = str(row.get("source_id") or "unknown")
            entry = source_risk.setdefault(sid, {"source_id": sid, "raw_turn_id": row.get("raw_turn_id"), "risk": 0.0, "dims": {}})
            entry["risk"] += weighted
            entry["dims"][dim] = round(weighted, 4)
        elif dim in POSITIVE_DIMS:
            positive_by_dim[dim] = positive_by_dim.get(dim, 0.0) + weighted

    top_sources = sorted(source_risk.values(), key=lambda r: r["risk"], reverse=True)[:5]
    for item in top_sources:
        item["risk"] = round(float(item["risk"]), 4)

    return {
        "row_count": len(dict_rows),
        "risk_by_dim": {k: round(v, 4) for k, v in sorted(risk_by_dim.items())},
        "positive_by_dim": {k: round(v, 4) for k, v in sorted(positive_by_dim.items())},
        "top_sources": top_sources,
    }


def severity_from_confidence(confidence: float) -> str:
    if confidence >= 0.75:
        return "high"
    if confidence >= 0.55:
        return "medium"
    return "low"


def build_candidate(
    digest: dict[str, Any],
    candidate_type: str,
    trigger_name: str,
    trigger_score: float,
    trigger_threshold: str,
    confidence: float,
    proposed_action: str,
    action_payload: dict[str, Any],
    evidence: dict[str, Any],
    ttl_days: int,
    stable_key: dict[str, Any] | None = None,
) -> dict[str, Any]:
    source_digest_id = str(digest["digest_id"])
    evidence = dict(evidence)
    evidence.setdefault("digest_id", source_digest_id)
    stable_key = dict(stable_key or {})
    dedup_hash = make_dedup_hash(source_digest_id, candidate_type, trigger_name, stable_key)
    created_at = utc_now()
    return {
        "candidate_id": make_candidate_id(dedup_hash),
        "source_digest_id": source_digest_id,
        "source_run_ids_json": digest.get("source_run_ids_json") or "[]",
        "candidate_type": candidate_type,
        "trigger_name": trigger_name,
        "trigger_score": round(float(trigger_score), 4),
        "trigger_threshold": trigger_threshold,
        "confidence": round(clamp(float(confidence)), 4),
        "severity": severity_from_confidence(confidence),
        "proposed_action": proposed_action,
        "action_payload_json": canonical_json(action_payload),
        "evidence_json": canonical_json(evidence),
        "status": "pending" if confidence >= 0.4 else "rejected",
        "apply_status": "candidate_only",
        "ttl_expires_at": ttl(ttl_days),
        "created_at": created_at,
        "dedup_hash": dedup_hash,
    }


def generate_candidates(
    conn: sqlite3.Connection,
    digests: list[dict[str, Any]],
    ttl_days: int,
    max_candidates: int,
) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []

    for digest in digests:
        dim_counts = load_json(digest.get("dimension_counts_json"), {})
        avg_quality = load_json(digest.get("avg_quality_json"), {})
        anomaly_flags = load_json(digest.get("anomaly_flags_json"), [])
        source_run_ids = load_json(digest.get("source_run_ids_json"), [])
        rollup = query_score_rollup(conn, source_run_ids)
        row_count = int(digest.get("row_count") or 0)

        for flag in anomaly_flags:
            flag_name = str(flag.get("flag") or "unknown")
            if flag_name == "dimension_count_zero":
                missing = flag.get("missing_dims") or []
                confidence = clamp(0.45 + 0.05 * min(len(missing), 5))
                candidates.append(build_candidate(
                    digest=digest,
                    candidate_type="coverage_gap",
                    trigger_name=flag_name,
                    trigger_score=float(len(missing)),
                    trigger_threshold="missing expected dimensions > 0",
                    confidence=confidence,
                    proposed_action="review_audit_coverage",
                    action_payload={
                        "candidate_only": True,
                        "suggestion": "Review batch coverage before trusting quality trend.",
                        "missing_dimensions": missing,
                    },
                    evidence={"flag": flag, "row_count": row_count},
                    ttl_days=ttl_days,
                    stable_key={"missing_dimensions": sorted(missing)},
                ))
            elif flag_name == "noise_risk_share_gt_0_30":
                share = float(flag.get("share") or 0.0)
                candidates.append(build_candidate(
                    digest=digest,
                    candidate_type="noise_threshold_candidate",
                    trigger_name=flag_name,
                    trigger_score=share,
                    trigger_threshold="noise_risk share > 0.30",
                    confidence=clamp(0.55 + share),
                    proposed_action="consider_noise_demote_rule",
                    action_payload={
                        "candidate_only": True,
                        "suggestion": "Consider stricter low-signal demotion after human review.",
                    },
                    evidence={"flag": flag, "rollup": rollup},
                    ttl_days=ttl_days,
                    stable_key={"threshold": "noise_risk_share_gt_0_30"},
                ))
            elif flag_name == "raw_rag_mismatch_share_gt_0_20":
                share = float(flag.get("share") or 0.0)
                candidates.append(build_candidate(
                    digest=digest,
                    candidate_type="rag_mismatch_candidate",
                    trigger_name=flag_name,
                    trigger_score=share,
                    trigger_threshold="raw_rag_mismatch_risk share > 0.20",
                    confidence=clamp(0.60 + share),
                    proposed_action="inspect_rag_generation",
                    action_payload={
                        "candidate_only": True,
                        "suggestion": "Inspect distill-to-RAG generation for mismatch drift.",
                    },
                    evidence={"flag": flag, "rollup": rollup},
                    ttl_days=ttl_days,
                    stable_key={"threshold": "raw_rag_mismatch_share_gt_0_20"},
                ))
            elif flag_name == "frustration_guardrail_present":
                count = int(flag.get("count") or 0)
                candidates.append(build_candidate(
                    digest=digest,
                    candidate_type="preserve_guardrail_signal",
                    trigger_name=flag_name,
                    trigger_score=float(count),
                    trigger_threshold="frustration_guardrail count > 0",
                    confidence=clamp(0.60 + min(count, 5) * 0.05),
                    proposed_action="preserve_user_frustration_context",
                    action_payload={
                        "candidate_only": True,
                        "suggestion": "Do not classify user frustration rows as low-value noise.",
                    },
                    evidence={"flag": flag, "positive_by_dim": rollup.get("positive_by_dim", {})},
                    ttl_days=ttl_days,
                    stable_key={"threshold": "frustration_guardrail_present"},
                ))
            elif flag_name == "null_quality_score_gt_0":
                null_count = int(flag.get("null_count") or 0)
                candidates.append(build_candidate(
                    digest=digest,
                    candidate_type="score_integrity_candidate",
                    trigger_name=flag_name,
                    trigger_score=float(null_count),
                    trigger_threshold="null quality_score > 0",
                    confidence=clamp(0.50 + min(null_count, 10) * 0.03),
                    proposed_action="repair_score_import_metadata",
                    action_payload={
                        "candidate_only": True,
                        "suggestion": "Re-run deterministic score import/upsert for rows with null quality_score.",
                    },
                    evidence={"flag": flag},
                    ttl_days=ttl_days,
                    stable_key={"threshold": "null_quality_score_gt_0"},
                ))

        for dim, quality in avg_quality.items():
            if dim not in RISK_DIMS or quality is None:
                continue
            q = float(quality)
            count = int(dim_counts.get(dim, 0) or 0)
            if count >= 2 and q >= 0.65:
                confidence = clamp(0.45 + q * 0.45 + min(count, 5) * 0.03)
                candidates.append(build_candidate(
                    digest=digest,
                    candidate_type="risk_trend_candidate",
                    trigger_name=f"{dim}_avg_quality_high",
                    trigger_score=q,
                    trigger_threshold="risk dimension avg_quality >= 0.65 and count >= 2",
                    confidence=confidence,
                    proposed_action=f"review_{dim}",
                    action_payload={
                        "candidate_only": True,
                        "dimension": dim,
                        "suggestion": "Review whether this recurring risk should become a harness guardrail.",
                    },
                    evidence={
                        "dimension": dim,
                        "count": count,
                        "avg_quality": q,
                        "top_sources": rollup.get("top_sources", []),
                    },
                    ttl_days=ttl_days,
                    stable_key={"dimension": dim, "threshold": "risk_avg_quality_ge_0_65_count_ge_2"},
                ))

    deduped: dict[str, dict[str, Any]] = {}
    for candidate in candidates:
        deduped.setdefault(candidate["dedup_hash"], candidate)
    ordered = sorted(
        deduped.values(),
        key=lambda c: (c["status"] != "pending", -float(c["confidence"]), c["candidate_type"]),
    )
    return ordered[:max_candidates]


def insert_candidates(conn: sqlite3.Connection, candidates: list[dict[str, Any]]) -> dict[str, int]:
    inserted = 0
    skipped = 0
    sql = """
    INSERT OR IGNORE INTO guardrail_candidates (
        candidate_id, source_digest_id, source_run_ids_json, candidate_type,
        trigger_name, trigger_score, trigger_threshold, confidence, severity,
        proposed_action, action_payload_json, evidence_json, status, apply_status,
        ttl_expires_at, created_at, dedup_hash
    ) VALUES (
        :candidate_id, :source_digest_id, :source_run_ids_json, :candidate_type,
        :trigger_name, :trigger_score, :trigger_threshold, :confidence, :severity,
        :proposed_action, :action_payload_json, :evidence_json, :status, :apply_status,
        :ttl_expires_at, :created_at, :dedup_hash
    )
    """
    for candidate in candidates:
        cur = conn.execute(sql, candidate)
        if cur.rowcount:
            inserted += 1
        else:
            skipped += 1
    conn.commit()
    return {"inserted": inserted, "skipped_existing": skipped}


def mark_stale(conn: sqlite3.Connection) -> int:
    now = utc_now()
    cur = conn.execute(
        """
        UPDATE guardrail_candidates
        SET status = 'stale'
        WHERE status = 'pending' AND ttl_expires_at < ?
        """,
        (now,),
    )
    conn.commit()
    return int(cur.rowcount)


def json_ready(candidate: dict[str, Any]) -> dict[str, Any]:
    out = dict(candidate)
    for key in ("source_run_ids_json", "action_payload_json", "evidence_json"):
        if key in out:
            out[key[:-5] if key.endswith("_json") else key] = load_json(out[key], {})
            del out[key]
    return out


def write_json(path: str, payload: Any) -> None:
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate candidate-only guardrail proposals from Q/Gemma shadow scores.")
    parser.add_argument("--db", default=str(DEFAULT_DB), help=f"Path to librarian.db (default: {DEFAULT_DB})")
    parser.add_argument("--digest-id", help="Specific memory_quality_digests.digest_id to process")
    parser.add_argument("--digest-limit", type=int, default=5, help="Newest digests to read when --digest-id is omitted")
    parser.add_argument("--max-candidates", type=int, default=10, help="Maximum candidates produced per run")
    parser.add_argument("--ttl-days", type=int, default=7, help="TTL for pending candidates")
    parser.add_argument("--write", action="store_true", help="Write candidates into guardrail_candidates table")
    parser.add_argument("--mark-stale", action="store_true", help="Mark expired pending candidates stale")
    parser.add_argument("--json-out", default=str(DEFAULT_OUT / "guardrail-candidates-dryrun.json"), help="Write generated candidates as JSON")
    parser.add_argument("--print", action="store_true", help="Print concise candidate table")
    args = parser.parse_args()

    if args.max_candidates < 1:
        print("ERROR: --max-candidates must be >= 1", file=sys.stderr)
        return 2
    if args.ttl_days < 1:
        print("ERROR: --ttl-days must be >= 1", file=sys.stderr)
        return 2

    from clm_lib.writer_admission import connect_writer
    conn = connect_writer(args.db, timeout=5., writer="guardrail_candidate")
    try:
        if args.write or args.mark_stale:
            init_table(conn)

        stale_count = mark_stale(conn) if args.mark_stale else 0
        digests = query_digests(conn, args.digest_id, args.digest_limit)
        if not digests:
            print("ERROR: no matching memory_quality_digests rows", file=sys.stderr)
            return 1

        candidates = generate_candidates(conn, digests, args.ttl_days, args.max_candidates)
        result = {
            "ok": True,
            "mode": "write" if args.write else "dry_run",
            "db": str(Path(args.db).resolve()),
            "digests_seen": len(digests),
            "candidates_generated": len(candidates),
            "stale_marked": stale_count,
            "write_result": {"inserted": 0, "skipped_existing": 0},
            "candidates": [json_ready(c) for c in candidates],
        }

        if args.write:
            result["write_result"] = insert_candidates(conn, candidates)

        if args.json_out:
            write_json(args.json_out, result)

        print(f"DB: {args.db}")
        print(f"Mode: {result['mode']}")
        print(f"Digests seen: {result['digests_seen']}")
        print(f"Candidates generated: {result['candidates_generated']}")
        if args.mark_stale:
            print(f"Stale marked: {stale_count}")
        if args.write:
            print(f"Inserted: {result['write_result']['inserted']}")
            print(f"Skipped existing: {result['write_result']['skipped_existing']}")
        if args.json_out:
            print(f"JSON written to: {args.json_out}")

        if args.print:
            print()
            id_width = max(20, *(len(c["candidate_id"]) for c in candidates)) if candidates else 20
            print(f"{'candidate_id':{id_width}s} {'type':28s} {'conf':>6s} {'status':10s} action")
            print("-" * (id_width + 72))
            for candidate in candidates:
                print(
                    f"{candidate['candidate_id']:{id_width}s} "
                    f"{candidate['candidate_type'][:28]:28s} "
                    f"{candidate['confidence']:6.2f} "
                    f"{candidate['status']:10s} "
                    f"{candidate['proposed_action']}"
                )
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
