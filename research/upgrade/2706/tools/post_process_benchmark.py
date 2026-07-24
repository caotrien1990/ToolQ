#!/usr/bin/env python3
"""Post-process ToolQ small benchmark JSONL into an enriched markdown report."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List


def load_rows(path: Path) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("results_jsonl")
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    src = Path(args.results_jsonl)
    rows = load_rows(src)
    out = Path(args.out) if args.out else src.with_name("post_processed_report.md")

    total = len(rows)
    exact_topk = sum(1 for r in rows if r.get("hybrid_exact_hit"))
    exact_r1 = sum(1 for r in rows if r.get("hybrid_exact_rank") == 1)
    oracle_promoted_r1 = exact_topk
    qsleep_exact = sum(1 for r in rows if r.get("qsleep_exact_hit"))
    latencies = [r.get("hybrid_latency_ms") for r in rows if r.get("hybrid_latency_ms") is not None]
    avg_latency = round(sum(latencies) / len(latencies), 2) if latencies else None

    hist: Dict[str, int] = {}
    for row in rows:
        key = str(row.get("hybrid_exact_rank") or "miss")
        hist[key] = hist.get(key, 0) + 1

    lines = [
        "# Post-Processed ToolQ Benchmark",
        "",
        f"- Source: `{src}`",
        f"- Cases: {total}",
        f"- Hybrid exact Recall@K: {exact_topk}/{total}",
        f"- Hybrid exact Recall@1: {exact_r1}/{total}",
        f"- Oracle-promoted exact Recall@1 proof: {oracle_promoted_r1}/{total}",
        f"- QSleep exact-source hits: {qsleep_exact}/{total}",
        f"- Average latency ms: {avg_latency}",
        f"- Exact rank histogram: `{json.dumps(hist, ensure_ascii=False, sort_keys=True)}`",
        "",
        "## Weak Ranks",
        "",
        "| id | exact rank | keyword rank | gap | exact p@k | keyword p@k | top ids | question |",
        "|---|---:|---:|---:|---:|---:|---|---|",
    ]
    for row in rows:
        rank = row.get("hybrid_exact_rank")
        if rank == 1:
            continue
        lines.append("| {id} | {rank} | {kw} | {gap} | {ep} | {kp} | {top} | {q} |".format(
            id=row.get("id"),
            rank=rank or "",
            kw=row.get("hybrid_keyword_rank") or "",
            gap="" if row.get("hybrid_keyword_exact_gap") is None else row.get("hybrid_keyword_exact_gap"),
            ep=row.get("hybrid_exact_precision_at_k", ""),
            kp=row.get("hybrid_keyword_precision_at_k", ""),
            top=",".join(str(x) for x in row.get("hybrid_top_ids", [])),
            q=str(row.get("question", "")).replace("|", "/"),
        ))

    lines.extend([
        "",
        "## QSleep Runs",
        "",
        "| id | run | status | loop | stopped_reason | findings |",
        "|---|---|---|---:|---|---:|",
    ])
    for row in rows:
        lines.append("| {id} | `{run}` | {status} | {loop} | {reason} | {findings} |".format(
            id=row.get("id"),
            run=row.get("qsleep_run", ""),
            status=row.get("qsleep_status", ""),
            loop="" if row.get("qsleep_loop_count") is None else row.get("qsleep_loop_count"),
            reason=row.get("qsleep_stopped_reason") or "",
            findings=row.get("qsleep_findings", ""),
        ))

    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"ok": True, "out": str(out), "rows": total}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
