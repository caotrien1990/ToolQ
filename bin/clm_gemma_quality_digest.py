#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
DEFAULT_DB = HOME / "librarian.db"
DIGEST_OUT = HOME / "staging" / "gemma-quality-digest"

CREATE_DIGEST_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS memory_quality_digests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    digest_id TEXT UNIQUE NOT NULL,
    window_label TEXT NOT NULL,
    created_at TEXT NOT NULL,
    run_count INTEGER NOT NULL DEFAULT 0,
    row_count INTEGER NOT NULL DEFAULT 0,
    dimension_counts_json TEXT NOT NULL DEFAULT '{}',
    avg_score_json TEXT NOT NULL DEFAULT '{}',
    avg_quality_json TEXT NOT NULL DEFAULT '{}',
    anomaly_flags_json TEXT NOT NULL DEFAULT '[]',
    source_run_ids_json TEXT NOT NULL DEFAULT '[]',
    summary_md TEXT NOT NULL DEFAULT ''
)
"""

DIMENSIONS_ORDERED = [
    "semantic_duplicate",
    "raw_rag_mismatch_risk",
    "distill_gap_risk",
    "encoding_corruption_risk",
    "noise_risk",
    "frustration_guardrail",
    "stale_risk",
    "vector_gap_risk",
    "action_item_signal",
]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_digest_id(window_label: str) -> str:
    raw = f"{window_label}-{utc_now()}"
    h = hashlib.sha256(raw.encode()).hexdigest()[:12]
    safe_label = re.sub(r'[^a-zA-Z0-9_-]+', '_', window_label)[:32]
    return f"digest-{safe_label}-{h}"


def query_scores(conn: sqlite3.Connection, run_id_like: str | None = None) -> List[Dict[str, Any]]:
    if run_id_like:
        rows = conn.execute(
            "SELECT * FROM memory_quality_scores WHERE run_id LIKE ? ORDER BY run_id, dimension",
            (f"%{run_id_like}%",),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM memory_quality_scores ORDER BY run_id, dimension"
        ).fetchall()
    col_names = [d[1] for d in conn.execute("PRAGMA table_info(memory_quality_scores)").fetchall()]
    return [dict(zip(col_names, r)) for r in rows]


def compute_digest(rows: List[Dict[str, Any]], window_label: str) -> Dict[str, Any]:
    run_ids_set: set = set()
    dim_counts: Dict[str, int] = {}
    dim_scores: Dict[str, List[float]] = {}
    dim_quality: Dict[str, List[float]] = {}
    anomaly_flags: List[Dict[str, Any]] = []

    for r in rows:
        run_ids_set.add(r.get("run_id", "unknown"))
        dim = r.get("dimension", "unknown")
        dim_counts[dim] = dim_counts.get(dim, 0) + 1
        if dim not in dim_scores:
            dim_scores[dim] = []
            dim_quality[dim] = []
        sc = r.get("score")
        if sc is not None:
            dim_scores[dim].append(float(sc))
        ql = r.get("quality_score")
        if ql is not None:
            dim_quality[dim].append(float(ql))

    source_run_ids = sorted(run_ids_set)
    row_count = len(rows)
    run_count = len(run_ids_set)

    dim_counts_json = {}
    avg_score_json = {}
    avg_quality_json = {}
    for dim in DIMENSIONS_ORDERED:
        cnt = dim_counts.get(dim, 0)
        dim_counts_json[dim] = cnt
        scores = dim_scores.get(dim, [])
        quals = dim_quality.get(dim, [])
        avg_score_json[dim] = round(sum(scores) / len(scores), 4) if scores else None
        avg_quality_json[dim] = round(sum(quals) / len(quals), 4) if quals else None

    for dim in dim_counts:
        if dim not in DIMENSIONS_ORDERED:
            dim_counts_json[dim] = dim_counts[dim]
            scores = dim_scores.get(dim, [])
            quals = dim_quality.get(dim, [])
            avg_score_json[dim] = round(sum(scores) / len(scores), 4) if scores else None
            avg_quality_json[dim] = round(sum(quals) / len(quals), 4) if quals else None

    expected_dims = {"semantic_duplicate", "raw_rag_mismatch_risk", "distill_gap_risk",
                     "encoding_corruption_risk", "noise_risk", "frustration_guardrail"}
    missing = [d for d in expected_dims if dim_counts.get(d, 0) == 0]
    if missing:
        anomaly_flags.append({
            "flag": "dimension_count_zero",
            "detail": f"expected dimensions missing from window: {missing}",
            "missing_dims": missing,
        })

    noise_share = dim_counts.get("noise_risk", 0) / max(row_count, 1)
    if noise_share > 0.30:
        anomaly_flags.append({
            "flag": "noise_risk_share_gt_0_30",
            "detail": f"noise_risk share={noise_share:.4f}",
            "share": round(noise_share, 4),
        })

    rag_share = dim_counts.get("raw_rag_mismatch_risk", 0) / max(row_count, 1)
    if rag_share > 0.20:
        anomaly_flags.append({
            "flag": "raw_rag_mismatch_share_gt_0_20",
            "detail": f"raw_rag_mismatch_risk share={rag_share:.4f}",
            "share": round(rag_share, 4),
        })

    if dim_counts.get("frustration_guardrail", 0) > 0:
        anomaly_flags.append({
            "flag": "frustration_guardrail_present",
            "detail": "positive signal: frustration guardrail rows present in window",
            "count": dim_counts["frustration_guardrail"],
        })

    null_quality = sum(1 for r in rows if r.get("quality_score") is None)
    if null_quality > 0:
        anomaly_flags.append({
            "flag": "null_quality_score_gt_0",
            "detail": f"{null_quality} rows have NULL quality_score",
            "null_count": null_quality,
        })

    dim_lines = []
    dim_lines.append(f"| Dimension | Count | Avg Score | Avg Quality |")
    dim_lines.append(f"|-----------|-------|-----------|-------------|")
    for dim in DIMENSIONS_ORDERED:
        cnt = dim_counts_json.get(dim, 0)
        asc = avg_score_json.get(dim)
        aql = avg_quality_json.get(dim)
        asc_s = f"{asc:.4f}" if asc is not None else "-"
        aql_s = f"{aql:.4f}" if aql is not None else "-"
        dim_lines.append(f"| {dim} | {cnt} | {asc_s} | {aql_s} |")

    anomaly_lines = []
    if anomaly_flags:
        anomaly_lines.append("### Anomaly Flags")
        for af in anomaly_flags:
            anomaly_lines.append(f"- **{af['flag']}**: {af['detail']}")

    summary_md = (
        f"# Quality Digest: {window_label}\n\n"
        f"- **Window**: {window_label}\n"
        f"- **Created**: {utc_now()}\n"
        f"- **Run count**: {run_count}\n"
        f"- **Row count**: {row_count}\n"
        f"- **Source run IDs**: {', '.join(source_run_ids)}\n\n"
        f"## Dimension Summary\n\n"
        + "\n".join(dim_lines) + "\n\n"
        + ("\n".join(anomaly_lines) if anomaly_lines else "No anomaly flags.\n")
    )

    return {
        "digest_id": make_digest_id(window_label),
        "window_label": window_label,
        "created_at": utc_now(),
        "run_count": run_count,
        "row_count": row_count,
        "dimension_counts_json": json.dumps(dim_counts_json, ensure_ascii=False),
        "avg_score_json": json.dumps(avg_score_json, ensure_ascii=False),
        "avg_quality_json": json.dumps(avg_quality_json, ensure_ascii=False),
        "anomaly_flags_json": json.dumps(anomaly_flags, ensure_ascii=False),
        "source_run_ids_json": json.dumps(source_run_ids, ensure_ascii=False),
        "summary_md": summary_md,
    }


def init_digest_table(conn: sqlite3.Connection):
    conn.execute(CREATE_DIGEST_TABLE_SQL)
    conn.commit()


def insert_digest(conn: sqlite3.Connection, digest: Dict[str, Any]):
    conn.execute(
        "INSERT OR REPLACE INTO memory_quality_digests "
        "(digest_id, window_label, created_at, run_count, row_count, "
        "dimension_counts_json, avg_score_json, avg_quality_json, "
        "anomaly_flags_json, source_run_ids_json, summary_md) "
        "VALUES (:digest_id, :window_label, :created_at, :run_count, :row_count, "
        ":dimension_counts_json, :avg_score_json, :avg_quality_json, "
        ":anomaly_flags_json, :source_run_ids_json, :summary_md)",
        digest,
    )
    conn.commit()


def print_digest_summary(digest: Dict[str, Any]):
    print(f"=== QUALITY DIGEST ===")
    print(f"Digest ID: {digest['digest_id']}")
    print(f"Window:    {digest['window_label']}")
    print(f"Created:   {digest['created_at']}")
    print(f"Runs:      {digest['run_count']}")
    print(f"Rows:      {digest['row_count']}")
    print(f"Source runs: {', '.join(json.loads(digest['source_run_ids_json']))}")
    print()
    dim_counts = json.loads(digest["dimension_counts_json"])
    avg_scores = json.loads(digest["avg_score_json"])
    avg_quality = json.loads(digest["avg_quality_json"])
    print(f"{'Dimension':30s} {'Count':>5s} {'AvgScore':>10s} {'AvgQuality':>12s}")
    print("-" * 60)
    for dim in DIMENSIONS_ORDERED:
        cnt = dim_counts.get(dim, 0)
        asc = avg_scores.get(dim)
        aql = avg_quality.get(dim)
        asc_s = f"{asc:.4f}" if asc is not None else "N/A"
        aql_s = f"{aql:.4f}" if aql is not None else "N/A"
        print(f"{dim:30s} {cnt:5d} {asc_s:>10s} {aql_s:>12s}")
    print()
    anomaly_flags = json.loads(digest["anomaly_flags_json"])
    if anomaly_flags:
        print("Anomaly Flags:")
        for af in anomaly_flags:
            print(f"  {af['flag']}: {af['detail']}")
    else:
        print("No anomaly flags.")
    print()


def main():
    parser = argparse.ArgumentParser(description="Generate quality digest from memory_quality_scores")
    parser.add_argument("--db", default=str(DEFAULT_DB), help=f"Path to librarian.db (default: {DEFAULT_DB})")
    parser.add_argument("--window-label", default="default", help="Window label for this digest")
    parser.add_argument("--run-id-like", help="SQL LIKE filter for run_id (e.g. 'run-20260620-%')")
    parser.add_argument("--write", action="store_true", help="Write digest into memory_quality_digests table")
    parser.add_argument("--summary-md-out", help="Write summary_md to file path")
    parser.add_argument("--json-out", help="Write full digest JSON to file path")
    args = parser.parse_args()

    conn = sqlite3.connect(args.db)
    init_digest_table(conn)

    if args.run_id_like:
        cur = conn.execute("SELECT COUNT(*) FROM memory_quality_scores WHERE run_id LIKE ?", (f"%{args.run_id_like}%",))
        pre_count = cur.fetchone()[0]
        print(f"Pre-filter rows (run_id LIKE '%{args.run_id_like}%'): {pre_count}")
    else:
        cur = conn.execute("SELECT COUNT(*) FROM memory_quality_scores")
        pre_count = cur.fetchone()[0]
        print(f"Total memory_quality_scores rows: {pre_count}")

    rows = query_scores(conn, args.run_id_like)
    if not rows:
        print("ERROR: no matching rows in memory_quality_scores", file=sys.stderr)
        sys.exit(1)

    digest = compute_digest(rows, args.window_label)
    print_digest_summary(digest)

    if args.write:
        insert_digest(conn, digest)
        print(f"Written to memory_quality_digests in {args.db}")
        cur = conn.execute("SELECT COUNT(*) FROM memory_quality_digests")
        print(f"Total digests in table: {cur.fetchone()[0]}")

    if args.summary_md_out:
        out_path = os.path.abspath(args.summary_md_out)
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(digest["summary_md"])
        print(f"Summary MD written to: {out_path}")

    if args.json_out:
        out_path = os.path.abspath(args.json_out)
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        digest_out = {k: v for k, v in digest.items()}
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(digest_out, f, indent=2, ensure_ascii=False)
        print(f"Digest JSON written to: {out_path}")

    conn.close()


if __name__ == "__main__":
    main()
