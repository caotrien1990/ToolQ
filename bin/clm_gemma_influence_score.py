#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any, Dict, List

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
DEFAULT_DB = HOME / "librarian.db"

POSITIVE_DIMS = {"frustration_guardrail", "action_item_signal"}
RISK_DIMS = {"noise_risk", "raw_rag_mismatch_risk", "encoding_corruption_risk",
             "distill_gap_risk", "semantic_duplicate"}


def compute_influence(rows: List[Dict[str, Any]], limit: int | None = None) -> List[Dict[str, Any]]:
    scored: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    for r in rows:
        sid = r["source_id"]
        if sid not in scored:
            scored[sid] = {"rows": []}
        scored[sid]["rows"].append(r)

    results: List[Dict[str, Any]] = []
    sids_sorted = sorted(scored.keys())
    if limit:
        sids_sorted = sids_sorted[:limit]

    for sid in sids_sorted:
        group = scored[sid]
        dim_rows = group["rows"]

        pos_sum = 0.0
        risk_sum = 0.0
        max_conf = 0.0
        dim_details: Dict[str, float] = {}
        reasons: List[str] = []

        for dr in dim_rows:
            dim = dr.get("dimension", "")
            sc = float(dr.get("score", 0.0) or 0.0)
            conf = float(dr.get("confidence", 0.0) or 0.0)
            dim_details[dim] = sc
            if conf > max_conf:
                max_conf = conf
            if dim in POSITIVE_DIMS:
                pos_sum += sc
                reasons.append(f"{dim}={sc:.2f}")
            elif dim in RISK_DIMS:
                risk_sum += sc
                reasons.append(f"{dim}={sc:.2f}")

        raw_multiplier = 1.0 + pos_sum * 0.25 - risk_sum * 0.35
        multiplier = max(0.5, min(1.25, raw_multiplier))
        reason_short = "; ".join(reasons) if reasons else "no scores"

        source_row_id = dim_rows[0].get("source_row_id")
        raw_turn_id = dim_rows[0].get("raw_turn_id")

        results.append({
            "source_id": sid,
            "raw_turn_id": raw_turn_id,
            "source_row_id": source_row_id,
            "multiplier": round(multiplier, 4),
            "multiplier_raw": round(raw_multiplier, 4),
            "positive_boost": round(pos_sum, 4),
            "demote_risk": round(risk_sum, 4),
            "confidence": round(max_conf, 4),
            "confidence_method": "max",
            "source_scores_json": json.dumps(dim_details, ensure_ascii=False),
            "reason_short": reason_short,
            "apply_status": "dry_run_only",
        })

    return results


def query_scores(conn: sqlite3.Connection, run_id_like: str | None = None,
                 source_id_filter: str | None = None) -> List[Dict[str, Any]]:
    conditions: List[str] = []
    params: List[str] = []
    if run_id_like:
        conditions.append("run_id LIKE ?")
        params.append(f"%{run_id_like}%")
    if source_id_filter:
        conditions.append("source_id = ?")
        params.append(source_id_filter)

    where = ""
    if conditions:
        where = "WHERE " + " AND ".join(conditions)

    sql = f"SELECT * FROM memory_quality_scores {where} ORDER BY source_id, dimension"
    rows = conn.execute(sql, params).fetchall()
    col_names = [d[1] for d in conn.execute("PRAGMA table_info(memory_quality_scores)").fetchall()]
    return [dict(zip(col_names, r)) for r in rows]


def print_influence_table(results: List[Dict[str, Any]]):
    if not results:
        print("(no results)")
        return
    cols = ["source_id", "raw_turn_id", "multiplier", "positive_boost",
            "demote_risk", "confidence", "apply_status", "reason_short"]
    header = " | ".join(f"{c:25s}" if c == "source_id" else f"{c:14s}" for c in cols)
    sep = "-" * len(header)
    print(header)
    print(sep)
    for r in results:
        vals = [
            f"{r['source_id']:25s}",
            f"{str(r['raw_turn_id'] or ''):14s}",
            f"{r['multiplier']:14.4f}",
            f"{r['positive_boost']:14.4f}",
            f"{r['demote_risk']:14.4f}",
            f"{r['confidence']:14.4f}",
            f"{r['apply_status']:14s}",
            r['reason_short'],
        ]
        print(" | ".join(vals))


def main():
    parser = argparse.ArgumentParser(
        description="Compute influence multipliers from memory_quality_scores (Phase 3 dry-run)"
    )
    parser.add_argument("--db", default=str(DEFAULT_DB),
                        help=f"Path to librarian.db (default: {DEFAULT_DB})")
    parser.add_argument("--run-id-like", help="SQL LIKE filter for run_id")
    parser.add_argument("--limit", type=int, help="Max source groups to process")
    parser.add_argument("--source-id", help="Single source_id to compute")
    parser.add_argument("--json-out", help="Write results as JSON array to file path")
    parser.add_argument("--print-influence", action="store_true",
                        help="Print influence table to stdout")
    args = parser.parse_args()

    conn = sqlite3.connect(args.db)

    cur = conn.execute("SELECT COUNT(*) FROM memory_quality_scores")
    total = cur.fetchone()[0]
    print(f"DB: {args.db}")
    print(f"Total memory_quality_scores rows: {total}")

    rows = query_scores(conn, args.run_id_like, args.source_id)
    if not rows:
        print("ERROR: no matching rows in memory_quality_scores", file=sys.stderr)
        sys.exit(1)

    results = compute_influence(rows, args.limit)
    print(f"Source groups computed: {len(results)}")

    if args.print_influence:
        print()
        print_influence_table(results)

    if args.json_out:
        out_path = os.path.abspath(args.json_out)
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        json_ready = []
        for r in results:
            entry = dict(r)
            entry["source_scores_json"] = json.loads(entry["source_scores_json"])
            json_ready.append(entry)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(json_ready, f, indent=2, ensure_ascii=False)
        print(f"JSON written to: {out_path}")

    conn.close()


if __name__ == "__main__":
    main()
