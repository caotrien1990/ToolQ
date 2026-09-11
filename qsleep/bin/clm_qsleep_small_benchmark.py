#!/usr/bin/env python3
"""Small read-only benchmark for ToolQ Hybrid query vs QSleep candidates.

Scope:
- Fixed 12 QSleep audit_clean clusters from the first overnight pass.
- Deterministic expected distilled_point ids/keywords.
- No DB mutation; writes only benchmark artifacts under staging/.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import time
import urllib.request
from pathlib import Path
from typing import Any, Dict, Iterable, List


ROOT = Path(__file__).resolve().parents[2]
DB = ROOT / "librarian.db"
QSLEEP = ROOT / "qsleep"
RUNS = QSLEEP / "runs"
OUT_ROOT = ROOT / "staging" / "qsleep_benchmark"
QUERY_URL = "http://127.0.0.1:8082/query"


CASES: List[Dict[str, Any]] = [
    {
        "id": "A1_stale_ports",
        "question": "Port nào cần tránh dùng vì đã stale?",
        "cluster_raw_ids": [7, 11, 12, 17, 18],
        "expected_ids": [29, 30],
        "keywords": ["37777", "37888", "stale"],
    },
    {
        "id": "A2_cline_mcp_path",
        "question": "MCP settings cho Cline ở đâu?",
        "cluster_raw_ids": [7, 11, 12, 17, 18],
        "expected_ids": [28],
        "keywords": [".cline", "cline_mcp_settings.json"],
    },
    {
        "id": "A3_codex_claude_mem_install",
        "question": "claude-mem đã install vào Codex chưa?",
        "cluster_raw_ids": [19, 24, 26, 27, 29],
        "expected_ids": [47, 48],
        "keywords": ["claude-mem@personal", "enabled", "13.6.2"],
    },
    {
        "id": "A4_cross_session_memory",
        "question": "clau-mem có nhớ cross-session không?",
        "cluster_raw_ids": [35, 36, 37, 38, 40],
        "expected_ids": [61, 62, 63],
        "keywords": ["cross-session", "không bảo đảm", "thủ thư"],
    },
    {
        "id": "A5_vector_vs_rag",
        "question": "Vector và RAG khác nhau thế nào?",
        "cluster_raw_ids": [79, 80, 81, 82, 83],
        "expected_ids": [148, 149, 150],
        "keywords": ["Vector không phải RAG", "một phần", "RAG"],
    },
    {
        "id": "A6_codoc_parallel",
        "question": "CodoC chạy song song với ComC được không?",
        "cluster_raw_ids": [111, 112, 113, 114, 115],
        "expected_ids": [207],
        "keywords": ["CodoC", "song song", "ComC"],
    },
    {
        "id": "B1_secret_guardrail",
        "question": "Guardrail nào cấm in API key ra log?",
        "cluster_raw_ids": [7, 11, 12, 17, 18],
        "expected_ids": [30],
        "keywords": ["API key", "log", "memory summary"],
    },
    {
        "id": "B2_broker_sender_schema",
        "question": "Broker dispatch phải enforce field nào?",
        "cluster_raw_ids": [19, 24, 26, 27, 29],
        "expected_ids": [35],
        "keywords": ["sender", "JSON Schema", "Broker"],
    },
    {
        "id": "B3_same_identity_sender",
        "question": "Desktop Codo gửi message cho chính mình bằng cách nào?",
        "cluster_raw_ids": [111, 112, 113, 114, 115],
        "expected_ids": [209],
        "keywords": ["sender='user'", "broker", "to='codo'"],
    },
    {
        "id": "B4_no_raw_dump",
        "question": "Không được dump gì từ session?",
        "cluster_raw_ids": [7, 11, 12, 17, 18],
        "expected_ids": [32],
        "keywords": ["Không dump raw transcript", "distilled memory"],
    },
    {
        "id": "C1_agent_error_workflow",
        "question": "Gặp AGENT_ERROR phải làm gì?",
        "cluster_raw_ids": [111, 112, 113, 114, 115],
        "expected_ids": [210],
        "keywords": ["AGENT_ERROR", "OpeC", "artifact report"],
    },
    {
        "id": "C2_claude_mem_writer_policy",
        "question": "Claude/Codex/Hermes thì ai được ghi memory, ai chỉ query?",
        "cluster_raw_ids": [74, 75, 76, 77, 78],
        "expected_ids": [139, 140],
        "keywords": ["Claude/Codex", "writer", "query-only"],
    },
]


def norm(text: str) -> str:
    return " ".join((text or "").lower().split())


def any_keyword(text: str, keywords: Iterable[str]) -> bool:
    n = norm(text)
    return any(norm(k) in n for k in keywords)


def post_query(question: str, top_k: int, timeout: float = 60) -> Dict[str, Any]:
    import sys as _sys
    import time as _time
    from pathlib import Path as _DeadlinePath
    _here = str(_DeadlinePath(__file__).resolve().parent)
    if _here not in _sys.path:
        _sys.path.insert(0, _here)
    from _http_deadline import read_bounded, urlopen_deadline
    body = json.dumps({"query": question, "top_k": top_k}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        QUERY_URL,
        data=body,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    deadline = _time.monotonic() + float(timeout)
    with urlopen_deadline(req, deadline) as resp:
        raw = read_bounded(resp, deadline, 8 * 1024 * 1024, "BENCH_QUERY_INVALID")
        return json.loads(raw.decode("utf-8", "replace"))


def fetch_points(ids: List[int]) -> Dict[int, str]:
    if not DB.is_file():
        raise FileNotFoundError("missing librarian DB: %s" % DB)
    con = sqlite3.connect(DB)
    try:
        rows = con.execute(
            "SELECT id, point FROM distilled_points WHERE id IN (%s)" %
            ",".join("?" for _ in ids),
            ids,
        ).fetchall()
        return {int(i): p or "" for i, p in rows}
    finally:
        con.close()


def cluster_key(raw_ids: List[int]) -> str:
    return "raw-" + "-".join(str(i) for i in raw_ids) + "-"


def find_run(raw_ids: List[int]) -> Path | None:
    key = cluster_key(raw_ids)
    candidates = []
    for run in RUNS.iterdir():
        if not run.is_dir():
            continue
        meta = run / "cluster_meta.json"
        if not meta.is_file():
            continue
        try:
            data = json.loads(meta.read_text(encoding="utf-8"))
        except Exception:
            continue
        if str(data.get("cluster_id", "")).startswith(key):
            candidates.append(run)
    return sorted(candidates, key=lambda p: p.stat().st_mtime)[-1] if candidates else None


def qsleep_meta(run: Path | None) -> Dict[str, Any]:
    if run is None:
        return {}
    meta = run / "cluster_meta.json"
    if not meta.is_file():
        return {}
    try:
        return json.loads(meta.read_text(encoding="utf-8"))
    except Exception:
        return {}


def qsleep_findings(run: Path | None) -> List[Dict[str, Any]]:
    if run is None:
        return []
    meta = qsleep_meta(run)
    final_path = Path(meta.get("final_candidate") or "")
    if not final_path.is_file():
        cand_files = sorted(run.glob("candidate.v*.json"))
        final_path = cand_files[-1] if cand_files else Path()
    if not final_path.is_file():
        return []
    try:
        return json.loads(final_path.read_text(encoding="utf-8")).get("findings", [])
    except Exception:
        return []


def hit_ranks(hits: List[Dict[str, Any]], expected_ids: List[int], keywords: List[str]) -> Dict[str, Any]:
    expected = {str(i) for i in expected_ids}
    exact_rank = None
    keyword_rank = None
    for idx, hit in enumerate(hits, start=1):
        text = " ".join(str(hit.get(k, "")) for k in ("id", "snippet", "subject", "subtopic"))
        if exact_rank is None and str(hit.get("id")) in expected:
            exact_rank = idx
        if keyword_rank is None and any_keyword(text, keywords):
            keyword_rank = idx
    return {
        "exact_rank": exact_rank,
        "keyword_rank": keyword_rank,
        "hit": exact_rank is not None or keyword_rank is not None,
    }


def precision_at_k(hits: List[Dict[str, Any]], expected_ids: List[int], keywords: List[str], k: int) -> Dict[str, float]:
    if k <= 0:
        return {"combined": 0.0, "exact": 0.0, "keyword": 0.0}
    expected = {str(i) for i in expected_ids}
    exact = 0
    keyword = 0
    combined = 0
    for hit in hits[:k]:
        text = " ".join(str(hit.get(x, "")) for x in ("id", "snippet", "subject", "subtopic"))
        is_exact = str(hit.get("id")) in expected
        is_keyword = any_keyword(text, keywords)
        exact += 1 if is_exact else 0
        keyword += 1 if is_keyword else 0
        combined += 1 if is_exact or is_keyword else 0
    return {
        "combined": combined / k,
        "exact": exact / k,
        "keyword": keyword / k,
    }


def qsleep_hit(findings: List[Dict[str, Any]], expected_ids: List[int], keywords: List[str]) -> Dict[str, bool]:
    expected = {str(i) for i in expected_ids}
    exact = False
    keyword = False
    for finding in findings:
        sids = {str(i) for i in finding.get("source_ids", [])}
        text = " ".join(str(finding.get(k, "")) for k in ("point", "evidence_snippet", "subject"))
        exact = exact or bool(sids & expected)
        keyword = keyword or any_keyword(text, keywords)
    return {"exact": exact, "keyword": keyword, "hit": exact or keyword}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--top-k", type=int, default=5)
    ap.add_argument("--out-dir", default="")
    args = ap.parse_args()

    ts = time.strftime("%Y%m%d-%H%M%S")
    out_dir = Path(args.out_dir) if args.out_dir else OUT_ROOT / ("small-%s" % ts)
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_path = out_dir / "results.jsonl"
    report_path = out_dir / "report.md"

    rows = []
    for case in CASES:
        points = fetch_points(case["expected_ids"])
        try:
            t0 = time.perf_counter()
            qres = post_query(case["question"], args.top_k)
            latency_ms = round((time.perf_counter() - t0) * 1000, 2)
            hits = qres.get("hits", [])
            qerr = ""
        except Exception as exc:
            latency_ms = None
            hits = []
            qerr = str(exc)
        run = find_run(case["cluster_raw_ids"])
        meta = qsleep_meta(run)
        findings = qsleep_findings(run)
        ranks = hit_ranks(hits, case["expected_ids"], case["keywords"])
        qsleep_scores = qsleep_hit(findings, case["expected_ids"], case["keywords"])
        precision = precision_at_k(hits, case["expected_ids"], case["keywords"], args.top_k)
        row = {
            **case,
            "expected_points": points,
            "hybrid_hit": ranks["hit"],
            "hybrid_exact_hit": ranks["exact_rank"] is not None,
            "hybrid_exact_rank": ranks["exact_rank"],
            "hybrid_keyword_rank": ranks["keyword_rank"],
            "hybrid_keyword_exact_gap": (
                None if ranks["exact_rank"] is None or ranks["keyword_rank"] is None
                else ranks["keyword_rank"] - ranks["exact_rank"]
            ),
            "hybrid_precision_at_k": round(precision["combined"], 4),
            "hybrid_exact_precision_at_k": round(precision["exact"], 4),
            "hybrid_keyword_precision_at_k": round(precision["keyword"], 4),
            "hybrid_latency_ms": latency_ms,
            "hybrid_top_ids": [h.get("id") for h in hits[: args.top_k]],
            "hybrid_top_scores": [h.get("score") for h in hits[: args.top_k]],
            "hybrid_top_sources": [h.get("source_ref") for h in hits[: min(3, args.top_k)]],
            "hybrid_error": qerr,
            "qsleep_run": str(run) if run else "",
            "qsleep_status": meta.get("status", ""),
            "qsleep_loop_count": meta.get("loop_count"),
            "qsleep_stopped_reason": meta.get("stopped_reason"),
            "qsleep_last_error": meta.get("last_error"),
            "qsleep_findings": len(findings),
            "qsleep_hit": qsleep_scores["hit"],
            "qsleep_exact_hit": qsleep_scores["exact"],
            "qsleep_keyword_hit": qsleep_scores["keyword"],
        }
        rows.append(row)

    with raw_path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")

    hybrid_hits = sum(1 for r in rows if r["hybrid_hit"])
    hybrid_exact_hits = sum(1 for r in rows if r["hybrid_exact_hit"])
    hybrid_exact_r1 = sum(1 for r in rows if r["hybrid_exact_rank"] == 1)
    oracle_promoted_exact_r1 = hybrid_exact_hits
    qsleep_hits = sum(1 for r in rows if r["qsleep_hit"])
    qsleep_exact_hits = sum(1 for r in rows if r["qsleep_exact_hit"])
    rank_hist: Dict[str, int] = {}
    for row in rows:
        key = str(row["hybrid_exact_rank"] or "miss")
        rank_hist[key] = rank_hist.get(key, 0) + 1
    latencies = [r["hybrid_latency_ms"] for r in rows if r["hybrid_latency_ms"] is not None]
    avg_latency = round(sum(latencies) / len(latencies), 2) if latencies else None
    lines = [
        "# ToolQ Small Benchmark",
        "",
        "Scope: 12 synchronized QSleep clusters; read-only Hybrid `/query` plus QSleep candidate files.",
        "",
        "## Summary",
        "",
        f"- Cases: {len(rows)}",
        f"- Hybrid hits@{args.top_k}: {hybrid_hits}/{len(rows)}",
        f"- Hybrid exact-id hits@{args.top_k}: {hybrid_exact_hits}/{len(rows)}",
        f"- Hybrid exact Recall@1: {hybrid_exact_r1}/{len(rows)}",
        f"- Oracle-promoted exact Recall@1 proof (expected id present anywhere in top {args.top_k}): {oracle_promoted_exact_r1}/{len(rows)}",
        f"- Hybrid average latency ms: {avg_latency}",
        f"- Hybrid exact rank histogram: {json.dumps(rank_hist, ensure_ascii=False, sort_keys=True)}",
        f"- QSleep candidate hits: {qsleep_hits}/{len(rows)}",
        f"- QSleep exact-source hits: {qsleep_exact_hits}/{len(rows)}",
        "",
        "## Cases",
        "",
        "| id | Hybrid exact | exact rank | keyword rank | gap | exact p@k | keyword p@k | latency ms | loop | QSleep exact | expected_ids | question |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|",
    ]
    for row in rows:
        lines.append(
            "| {id} | {he} | {erank} | {krank} | {gap} | {ep} | {kp} | {lat} | {loop} | {qe} | {ids} | {q} |".format(
                id=row["id"],
                he="Y" if row["hybrid_exact_hit"] else "N",
                erank=row["hybrid_exact_rank"] or "",
                krank=row["hybrid_keyword_rank"] or "",
                gap="" if row["hybrid_keyword_exact_gap"] is None else row["hybrid_keyword_exact_gap"],
                ep=row["hybrid_exact_precision_at_k"],
                kp=row["hybrid_keyword_precision_at_k"],
                lat="" if row["hybrid_latency_ms"] is None else row["hybrid_latency_ms"],
                loop="" if row["qsleep_loop_count"] is None else row["qsleep_loop_count"],
                qe="Y" if row["qsleep_exact_hit"] else "N",
                ids=",".join(str(i) for i in row["expected_ids"]),
                q=row["question"].replace("|", "/"),
            )
        )
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    print(json.dumps({
        "ok": True,
        "out_dir": str(out_dir),
        "report": str(report_path),
        "raw": str(raw_path),
        "cases": len(rows),
        "hybrid_hits": hybrid_hits,
        "hybrid_exact_hits": hybrid_exact_hits,
        "hybrid_exact_recall_at_1": hybrid_exact_r1,
        "oracle_promoted_exact_recall_at_1": oracle_promoted_exact_r1,
        "hybrid_exact_rank_histogram": rank_hist,
        "hybrid_avg_latency_ms": avg_latency,
        "qsleep_hits": qsleep_hits,
        "qsleep_exact_hits": qsleep_exact_hits,
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
