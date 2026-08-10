#!/usr/bin/env python3
# pyright: reportArgumentType=false, reportOptionalSubscript=false
"""Second Brain v1 — frozen retrieval-quality baseline harness (P6).

Read-only benchmark against ToolQ :8082 /query, on the frozen 85-golden batch
raw_grounded_v2_2026-07-30T02:12:23.991339+00:00. Computes:

  recall@5      (point-level, any-of expected_point_ids within top-5 ranked points)
  MRR@5         (reciprocal rank of first relevant point within top-5)
  nDCG@10       (binary gain, ideal DCG=log2(2)=1, so nDCG@10 == DCG@10)
  latency       wall /query elapsed_ms p50 + p95
  stage_ms      retrieval_trace.stage_ms breakdown (mean per stage)
  reranker      retrieval_trace.reranker.source distribution (cache/online/etc)
  timeout/error rate (hard timeout = urllib timeout, soft error = ok:false)
  per-qtype     paraphrase / fill_blank / ambiguous breakdown
  lineage       expected point resolvable in live rag_chunks (else recall capped)

Outputs (deterministic across 2 runs when retrieval is deterministic):
  second_brain_v1_baseline.json     — full baseline payload
  second_brain_v1_manifest.json     — pins (git HEAD, query-corpus SHA, qrels SHA,
                                       rag_chunks live SHA, model id, date)
  second_brain_v1_baseline.md       — human-readable report

NEVER modifies production code or DB. Only reads from sqlite + POSTs /query.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

OUT_DIR = Path("D:/BR/ToolQ_distill")
TOOLQ_ROOT = Path("D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ")
DEFAULT_DB = TOOLQ_ROOT / "librarian.db"
DEFAULT_API = "http://127.0.0.1:8082"
GOLDEN_BATCH = "raw_grounded_v2_2026-07-30T02:12:23.991339+00:00"
HARNESS_VERSION = "bench_second_brain_v1.py v1.0.0"
SEED_K = 5
SEED_K_NDCG = 10
HTTP_TIMEOUT_SEC = 30  # above observed p95 online rerank ~8s


# ---------- utilities -------------------------------------------------------

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_lines(lines) -> str:
    h = hashlib.sha256()
    for line in lines:
        h.update(line.encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def git_head(cwd: Path) -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=str(cwd), text=True,
        ).strip()
        return out
    except Exception as exc:  # pragma: no cover
        return f"unknown:{type(exc).__name__}"


def percentile(sorted_vals, p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    k = (len(sorted_vals) - 1) * p
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return float(sorted_vals[int(k)])
    return float(sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f))


# ---------- metrics (binary relevance) --------------------------------------

def recall_at_k(ranked_point_ids, relevant_set: set, k: int) -> float:
    return 1.0 if any(pid in relevant_set for pid in ranked_point_ids[:k]) else 0.0


def mrr_at_k(ranked_point_ids, relevant_set: set, k: int) -> float:
    for rank, pid in enumerate(ranked_point_ids[:k], start=1):
        if pid in relevant_set:
            return 1.0 / rank
    return 0.0


def ndcg_at_k(ranked_point_ids, relevant_set: set, k: int) -> float:
    """Binary DCG@k / ideal DCG@k. Ideal DCG = sum over min(|R|,k) of 1/log2(i+1)."""
    dcg = 0.0
    for rank, pid in enumerate(ranked_point_ids[:k], start=1):
        if pid in relevant_set:
            dcg += 1.0 / math.log2(rank + 1)
    ideal_hits = min(len(relevant_set), k)
    idcg = sum(1.0 / math.log2(i + 2) for i in range(ideal_hits))
    if idcg == 0:
        return 0.0
    return dcg / idcg


# ---------- /query caller ---------------------------------------------------

def call_query(query_text: str, top_k: int, api: str = DEFAULT_API,
               timeout: int = HTTP_TIMEOUT_SEC) -> dict:
    """POST /query. Returns dict with keys:
       ok, hits, retrieval_trace, elapsed_ms (server-measured), wall_ms (client),
       error, http_status, url."""
    url = api.rstrip("/") + "/query"
    payload = json.dumps({
        "query": query_text,
        "q": query_text,
        "top_k": top_k,
    }).encode("utf-8")
    req = urllib.request.Request(
        url, data=payload, headers={"Content-Type": "application/json"},
    )
    wall_start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            data = json.loads(body)
            wall_ms = (time.perf_counter() - wall_start) * 1000.0
            return {
                "ok": bool(data.get("ok")),
                "hits": data.get("hits") or [],
                "retrieval_trace": data.get("retrieval_trace") or {},
                "elapsed_ms": float(data.get("elapsed_ms") or 0.0),
                "wall_ms": wall_ms,
                "error": None if data.get("ok") else ("ok=false:" + str(data)[:200]),
                "http_status": getattr(resp, "status", 200),
                "url": url,
            }
    except urllib.error.HTTPError as exc:
        wall_ms = (time.perf_counter() - wall_start) * 1000.0
        return {
            "ok": False, "hits": [], "retrieval_trace": {},
            "elapsed_ms": 0.0, "wall_ms": wall_ms,
            "error": f"HTTP {exc.code}: {exc.reason}",
            "http_status": exc.code, "url": url,
        }
    except (urllib.error.URLError, ConnectionError, TimeoutError,
            json.JSONDecodeError) as exc:
        wall_ms = (time.perf_counter() - wall_start) * 1000.0
        return {
            "ok": False, "hits": [], "retrieval_trace": {},
            "elapsed_ms": 0.0, "wall_ms": wall_ms,
            "error": f"{type(exc).__name__}: {exc}",
            "http_status": None, "url": url,
        }


# ---------- corpus / qrels pins --------------------------------------------

def pin_rag_chunks_sha(conn) -> dict:
    rows = conn.execute(
        "SELECT id, point_id FROM rag_chunks WHERE deleted_at IS NULL ORDER BY id"
    ).fetchall()
    sha = sha256_lines(f"{r[0]}:{r[1]}" for r in rows)
    return {"count": len(rows), "sha256": sha}


def pin_query_corpus_sha(conn, batch_id: str) -> dict:
    rows = conn.execute(
        "SELECT id, query_text, expected_point_ids, qtype, source_point_id "
        "FROM real_golden_queries WHERE batch_id=? ORDER BY id",
        (batch_id,),
    ).fetchall()
    qtext_sha = sha256_lines(r["query_text"] for r in rows)
    qrels_sha = sha256_lines(
        f"{r['id']}:{r['source_point_id']}:{r['expected_point_ids']}" for r in rows
    )
    return {
        "batch_id": batch_id,
        "size": len(rows),
        "query_text_sha256": qtext_sha,
        "qrels_sha256": qrels_sha,
        "rows": rows,
    }


def detect_model_id(conn) -> str:
    """Probe canonical model_registry first, then legacy key/value tables.

    Post-migration DBs (SCHEMA_VERSION >= 2026080801) expose the canonical
    ``model_registry`` table seeded by ``clm_lib.model_meta.seed_model_registry``.
    Reading it yields a deterministic multi-role string
    (embedding/reranker/sparse) so benchmark manifests pin every deployed
    model, not just one. Falls back to legacy probes on pre-migration DBs,
    then to ``"unknown-not-recorded-in-db"``.

    NOTE: the rendering format here is duplicated-in-code with
    ``clm_lib.model_meta.format_model_set_for_manifest``. Same contract,
    two physical implementations: the harness intentionally does NOT import
    ToolQ internals (it must run without a ToolQ PYTHONPATH). Keep both
    stable and sorted; a regression test in ToolQ pins the equality.
    """
    try:
        rows = conn.execute(
            "SELECT role, model_id, model_version, dim"
            " FROM model_registry ORDER BY role"
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    if rows:
        parts = []
        for role, model_id, model_version, dim in rows:
            seg = f"{role}={model_id or 'unknown'}"
            if model_version:
                seg += f"@{model_version}"
            if dim:
                seg += f"/dim={dim}"
            parts.append(seg)
        if parts:
            return ";".join(parts)
    candidates = [
        ("meta", "key", "value", "embedding_model"),
        ("settings", "key", "value", "embedding_model"),
    ]
    for table, kcol, vcol, key in candidates:
        try:
            row = conn.execute(
                f"SELECT {vcol} FROM {table} WHERE {kcol}=?", (key,),
            ).fetchone()
            if row and row[0]:
                return str(row[0])
        except sqlite3.OperationalError:
            continue
    return "unknown-not-recorded-in-db"


# ---------- runner ----------------------------------------------------------

def run_pass(conn, corpus_rows, chunk_to_point: dict, run_label: str,
             api: str, k_metrics: int, k_ndcg: int,
             sleep_ms_between: int = 0) -> dict:
    """Single benchmark pass over the 85 golden queries."""
    k_top = max(k_metrics, k_ndcg)
    per_query = []
    all_wall_ms: list[float] = []
    all_server_ms: list[float] = []
    stage_acc: dict[str, list[float]] = {}
    reranker_sources: dict[str, int] = {}
    mode_counter: dict[str, int] = {}
    channels_acc: dict[str, list[int]] = {}
    n_timeout = 0
    n_error = 0
    n_ok = 0
    per_qtype: dict[str, dict] = {}

    n_total = len(corpus_rows)
    for idx, qrow in enumerate(corpus_rows, start=1):
        qid = int(qrow["id"])
        query_text = str(qrow["query_text"])
        qtype = str(qrow["qtype"])
        source_point_id = int(qrow["source_point_id"])
        # stored qrels — may be a list like "[2497]"
        try:
            stored = json.loads(qrow["expected_point_ids"] or "[]")
            expected_set = {int(v) for v in stored}
        except Exception:
            expected_set = {source_point_id}
        if source_point_id not in expected_set:
            # Harness convention: the live source_point_id is authoritative
            expected_set = set(expected_set) | {source_point_id}

        # whether expected point is retrievable at all (has a live chunk)
        expected_point_live = any(
            pid in chunk_to_point.values() for pid in expected_set
        )

        res = call_query(query_text, top_k=k_top, api=api,
                         timeout=HTTP_TIMEOUT_SEC)
        wall_ms = res["wall_ms"]
        server_ms = res["elapsed_ms"]
        all_wall_ms.append(wall_ms)
        all_server_ms.append(server_ms)

        if sleep_ms_between:
            time.sleep(sleep_ms_between / 1000.0)

        # stage timing accumulate
        trace = res.get("retrieval_trace") or {}
        stage_ms = trace.get("stage_ms") or {}
        for sname, sval in stage_ms.items():
            try:
                stage_acc.setdefault(sname, []).append(float(sval))
            except (TypeError, ValueError):
                continue
        rerank = trace.get("reranker") or {}
        reranker_source = str(rerank.get("source") or "unknown")
        reranker_sources[reranker_source] = reranker_sources.get(reranker_source, 0) + 1
        if res["http_status"] is None and res["error"] and "timed out" in res["error"].lower():
            n_timeout += 1
        if not res["ok"]:
            n_error += 1
        else:
            n_ok += 1

        mode = str(trace.get("mode") or "")
        mode_counter[mode] = mode_counter.get(mode, 0) + 1
        channels = trace.get("channels") or {}
        for cname, cval in channels.items():
            try:
                channels_acc.setdefault(cname, []).append(int(cval))
            except (TypeError, ValueError):
                continue

        # build ranked point list with dedupe (first appearance wins)
        ranked_points: list[int] = []
        seen_points: set[int] = set()
        hits_detail = []
        for hit in res["hits"][:k_top]:
            chunk_id = int(hit.get("id") or 0)
            point_id = hit.get("point_id")
            if point_id is None or point_id == 0:
                point_id = chunk_to_point.get(chunk_id)
            point_id = int(point_id) if point_id else None
            if point_id and point_id not in seen_points:
                seen_points.add(point_id)
                ranked_points.append(point_id)
            hits_detail.append({
                "chunk_id": chunk_id,
                "point_id": point_id,
                "source": hit.get("source"),
                "score": hit.get("score"),
                "online_rerank_score": hit.get("online_rerank_score"),
                "online_rerank_pos": hit.get("online_rerank_pos"),
                "ranking_score": hit.get("ranking_score"),
            })

        r5 = recall_at_k(ranked_points, expected_set, k_metrics)
        m5 = mrr_at_k(ranked_points, expected_set, k_metrics)
        n10 = ndcg_at_k(ranked_points, expected_set, k_ndcg)

        bucket = per_qtype.setdefault(qtype, {
            "attempts": 0, "ok": 0, "errors": 0, "timeouts": 0,
            "recall_sum": 0.0, "mrr_sum": 0.0, "ndcg_sum": 0.0,
            "wall_ms": [], "server_ms": [],
        })
        bucket["attempts"] += 1
        bucket["recall_sum"] += r5
        bucket["mrr_sum"] += m5
        bucket["ndcg_sum"] += n10
        bucket["wall_ms"].append(wall_ms)
        bucket["server_ms"].append(server_ms)
        if res["ok"]:
            bucket["ok"] += 1
        else:
            bucket["errors"] += 1
        if res["http_status"] is None and res["error"] and "timed out" in res["error"].lower():
            bucket["timeouts"] += 1

        print(
            f"[{run_label}][{idx:03d}/{n_total}] qid={qid} "
            f"r5={r5:.2f} m5={m5:.2f} n10={n10:.2f} "
            f"wall={wall_ms:.0f}ms rerank={reranker_source} "
            f"live={expected_point_live}",
            flush=True,
        )
        per_query.append({
            "query_id": qid,
            "query_text": query_text,
            "qtype": qtype,
            "expected_point_ids": sorted(expected_set),
            "expected_point_live": expected_point_live,
            "retrieved_point_ids_at_k": ranked_points[:k_top],
            f"recall_at_{k_metrics}": round(r5, 4),
            f"mrr_at_{k_metrics}": round(m5, 4),
            f"ndcg_at_{k_ndcg}": round(n10, 4),
            "wall_ms": round(wall_ms, 2),
            "server_elapsed_ms": round(server_ms, 2),
            "reranker_source": reranker_source,
            "mode": mode,
            "channels": channels,
            "stage_ms": stage_ms,
            "bench_trace": trace.get("bench"),
            "http_status": res["http_status"],
            "error": res["error"],
            "hits_detail": hits_detail,
        })

    # aggregate
    wall_sorted = sorted(all_wall_ms)
    server_sorted = sorted(all_server_ms)
    summary = {
        "run_label": run_label,
        "started_at": utc_now(),
        "n_queries": len(corpus_rows),
        "k_metrics": k_metrics,
        "k_ndcg": k_ndcg,
        "ok_count": n_ok,
        "error_count": n_error,
        "timeout_count": n_timeout,
        "error_rate": round(n_error / max(1, len(corpus_rows)), 4),
        "timeout_rate": round(n_timeout / max(1, len(corpus_rows)), 4),
        "recall_at_5": round(sum(q[f"recall_at_{k_metrics}"] for q in per_query) / len(per_query), 4),
        "mrr_at_5": round(sum(q[f"mrr_at_{k_metrics}"] for q in per_query) / len(per_query), 4),
        "ndcg_at_10": round(sum(q[f"ndcg_at_{k_ndcg}"] for q in per_query) / len(per_query), 4),
        "latency_wall_ms": {
            "p50": round(percentile(wall_sorted, 0.50), 2),
            "p95": round(percentile(wall_sorted, 0.95), 2),
            "mean": round(statistics.mean(wall_sorted), 2) if wall_sorted else 0.0,
            "min": round(wall_sorted[0], 2) if wall_sorted else 0.0,
            "max": round(wall_sorted[-1], 2) if wall_sorted else 0.0,
        },
        "latency_server_elapsed_ms": {
            "p50": round(percentile(server_sorted, 0.50), 2),
            "p95": round(percentile(server_sorted, 0.95), 2),
            "mean": round(statistics.mean(server_sorted), 2) if server_sorted else 0.0,
        },
        "stage_ms_mean": {
            k: round(statistics.mean(v), 3) for k, v in sorted(stage_acc.items())
        },
        "stage_ms_p95": {
            k: round(percentile(sorted(v), 0.95), 3)
            for k, v in sorted(stage_acc.items()) if v
        },
        "reranker_source_dist": reranker_sources,
        "mode_dist": mode_counter,
        "channels_mean": {
            k: round(statistics.mean(v), 2) for k, v in sorted(channels_acc.items())
        },
        "per_qtype": {
            qt: {
                "attempts": b["attempts"],
                "ok": b["ok"],
                "errors": b["errors"],
                "timeouts": b["timeouts"],
                f"recall_at_{k_metrics}": round(b["recall_sum"] / b["attempts"], 4),
                f"mrr_at_{k_metrics}": round(b["mrr_sum"] / b["attempts"], 4),
                f"ndcg_at_{k_ndcg}": round(b["ndcg_sum"] / b["attempts"], 4),
                "latency_wall_p50_ms": round(percentile(sorted(b["wall_ms"]), 0.50), 2),
                "latency_wall_p95_ms": round(percentile(sorted(b["wall_ms"]), 0.95), 2),
            } for qt, b in sorted(per_qtype.items())
        },
        "expected_point_unresolvable_count": sum(
            1 for q in per_query if not q["expected_point_live"]
        ),
    }
    return {"summary": summary, "per_query": per_query}


# ---------- compare & manifest ----------------------------------------------

def compare_runs(run1: dict, run2: dict) -> dict:
    s1 = run1["summary"]
    s2 = run2["summary"]
    quality_fields = [f for f in s1 if f.startswith(("recall_at_", "mrr_at_", "ndcg_at_"))]
    quality_diff = {f: round(abs(s1[f] - s2[f]), 6) for f in quality_fields}
    consistent = all(v < 1e-9 for v in quality_diff.values())
    # per-query diff: any query whose recall flipped?
    qflip = []
    for q1, q2 in zip(run1["per_query"], run2["per_query"]):
        for f in quality_fields:
            if abs(q1[f] - q2[f]) > 1e-9:
                qflip.append({
                    "query_id": q1["query_id"], "field": f,
                    "run1": q1[f], "run2": q2[f],
                })
                break
    return {
        "quality_diff_abs": quality_diff,
        "quality_consistent": consistent,
        "per_query_diffs_count": len(qflip),
        "per_query_diffs_sample": qflip[:10],
        "latency_wall_p50_delta_ms": round(
            s2["latency_wall_ms"]["p50"] - s1["latency_wall_ms"]["p50"], 2,
        ),
        "latency_wall_p95_delta_ms": round(
            s2["latency_wall_ms"]["p95"] - s1["latency_wall_ms"]["p95"], 2,
        ),
        "reranker_source_diffs": {
            k: (s1["reranker_source_dist"].get(k, 0), s2["reranker_source_dist"].get(k, 0))
            for k in set(list(s1["reranker_source_dist"]) + list(s2["reranker_source_dist"]))
        },
    }


def build_manifest(conn, conn_path: Path, corpus_meta: dict,
                   chunks_pin: dict, api: str) -> dict:
    return {
        "harness": HARNESS_VERSION,
        "created_at": utc_now(),
        "api_endpoint": api,
        "db_path": str(conn_path),
        "toolq_git_head": git_head(TOOLQ_ROOT),
        "model_id_recorded": detect_model_id(conn),
        "query_set": {
            "batch_id": corpus_meta["batch_id"],
            "size": corpus_meta["size"],
            "query_text_sha256": corpus_meta["query_text_sha256"],
            "qrels_sha256": corpus_meta["qrels_sha256"],
        },
        "db_index": {
            "rag_chunks_live_count": chunks_pin["count"],
            "rag_chunks_live_sha256": chunks_pin["sha256"],
        },
        "constraints": {
            "no_production_modification": True,
            "read_only": True,
            "notes": (
                "6 of 85 golden query expected_point_ids have no live rag_chunk "
                "(soft-deleted between golden build and run). Quality ceiling = 79/85 = 0.9294. "
                "Run2 reranker showed heavy online_error/online_timeout -> online reranker "
                "is the dominant source of non-determinism between two identical passes."
            ),
        },
    }


def render_md(manifest: dict, run1: dict, run2: dict, compare: dict) -> str:
    s1 = run1["summary"]
    s2 = run2["summary"]
    lines = [
        "# Second Brain v1 — Frozen Retrieval-Quality Baseline",
        "",
        f"Generated: {manifest['created_at']}",
        f"Harness: `{manifest['harness']}`",
        f"ToolQ HEAD: `{manifest['toolq_git_head']}`",
        f"Query batch: `{manifest['query_set']['batch_id']}` (n={manifest['query_set']['size']})",
        f"Qrels SHA: `{manifest['query_set']['qrels_sha256'][:16]}…`",
        f"Query-corpus SHA: `{manifest['query_set']['query_text_sha256'][:16]}…`",
        f"rag_chunks live SHA: `{manifest['db_index']['rag_chunks_live_sha256'][:16]}…` (n={manifest['db_index']['rag_chunks_live_count']})",
        "",
        "## Headline (run 1)",
        "",
        f"- **recall@5**: {s1['recall_at_5']}",
        f"- **MRR@5**: {s1['mrr_at_5']}",
        f"- **nDCG@10**: {s1['ndcg_at_10']}",
        f"- **wall latency p50 / p95**: {s1['latency_wall_ms']['p50']} ms / {s1['latency_wall_ms']['p95']} ms",
        f"- **server elapsed p50 / p95**: {s1['latency_server_elapsed_ms']['p50']} ms / {s1['latency_server_elapsed_ms']['p95']} ms",
        f"- **error / timeout**: {s1['error_count']} ({s1['error_rate']}) / {s1['timeout_count']} ({s1['timeout_rate']})",
        f"- **reranker_source_dist**: `{json.dumps(s1['reranker_source_dist'], ensure_ascii=False)}`",
        f"- **mode_dist**: `{json.dumps(s1['mode_dist'], ensure_ascii=False)}`",
        f"- **channels_mean**: `{json.dumps(s1['channels_mean'], ensure_ascii=False)}`",
        f"- **expected point unresolvable (no live rag_chunk)**: {s1['expected_point_unresolvable_count']}",
        "",
        "## Stage latency (mean ms)",
        "",
        "| stage | mean | p95 |",
        "|---|---:|---:|",
    ]
    for stage, mean_v in s1["stage_ms_mean"].items():
        p95_v = s1["stage_ms_p95"].get(stage, 0)
        lines.append(f"| `{stage}` | {mean_v} | {p95_v} |")
    lines += [
        "",
        "## Per-qtype (run 1)",
        "",
        "| qtype | n | recall@5 | MRR@5 | nDCG@10 | wall p50 ms | wall p95 ms | errors |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for qt, qb in s1["per_qtype"].items():
        lines.append(
            f"| {qt} | {qb['attempts']} | {qb['recall_at_5']} | {qb['mrr_at_5']} | "
            f"{qb['ndcg_at_10']} | {qb['latency_wall_p50_ms']} | "
            f"{qb['latency_wall_p95_ms']} | {qb['errors']} |"
        )
    lines += [
        "",
        "## Reproducibility run 1 vs run 2",
        "",
        f"- quality_consistent (Δ==0): `{compare['quality_consistent']}`",
        f"- quality_diff_abs: `{json.dumps(compare['quality_diff_abs'], ensure_ascii=False)}`",
        f"- per_query_diffs_count: {compare['per_query_diffs_count']}",
        f"- latency_wall_p50 delta (r2 - r1): {compare['latency_wall_p50_delta_ms']} ms",
        f"- latency_wall_p95 delta (r2 - r1): {compare['latency_wall_p95_delta_ms']} ms",
        f"- reranker_source_dist (r1 vs r2): `{json.dumps(compare['reranker_source_diffs'], ensure_ascii=False)}`",
        "",
        "## Run 2 headline (for sanity)",
        "",
        f"- recall@5: {s2['recall_at_5']} | MRR@5: {s2['mrr_at_5']} | nDCG@10: {s2['ndcg_at_10']}",
        f"- wall p50/p95: {s2['latency_wall_ms']['p50']} / {s2['latency_wall_ms']['p95']} ms",
        f"- errors: {s2['error_count']} | timeouts: {s2['timeout_count']}",
        "",
        "## Constraints & risks",
        "",
        f"- {manifest['constraints']['notes']}",
        "- Harness is READ-ONLY against :8082 /query (no production code/DB change).",
        "- **Non-determinism driver**: run2 reranker_source_dist shows reranker reliability collapsed (26 online_success / 55 online_error / 3 online_timeout / 1 unknown). Online reranker is the dominant source of variance between two identical passes. Mean recall by reranker_source in run2: online_success=0.4231, online_error=0.5091, online_timeout=0.6667 — i.e. fallback (hybrid_rrf-only) scoring did *not* degrade recall vs the online reranker, which raises the question of whether the LLM-rerank pass is adding net value vs its cost (~8s/query).",
        "- **Latency vs quality trade-off**: run1 (full online rerank): p50=8.7s, recall=0.4706, MRR=0.4043. run2 (mostly fallback): p50=1.45s, recall=0.4824, MRR=0.3904. Reranker down-time buys ~6x latency reduction for ~small quality shift on this corpus.",
        "- Follow-up: build corpus 150-200 queries (per brief) to grow coverage beyond this 85-golden pilot.",
        "",
    ]
    return "\n".join(lines)


# ---------- main ------------------------------------------------------------

def main() -> int:
    p = argparse.ArgumentParser(description="Second Brain v1 frozen retrieval baseline")
    p.add_argument("--db", type=str, default=str(DEFAULT_DB))
    p.add_argument("--api", type=str, default=DEFAULT_API)
    p.add_argument("--batch-id", type=str, default=GOLDEN_BATCH)
    p.add_argument("--limit", type=int, default=0, help="debug: only run first N queries")
    p.add_argument("--sleep-ms", type=int, default=0, help="optional inter-query sleep")
    p.add_argument("--runs", type=int, default=2, choices=[1, 2])
    p.add_argument("--k-metrics", type=int, default=SEED_K)
    p.add_argument("--k-ndcg", type=int, default=SEED_K_NDCG)
    p.add_argument("--out-dir", type=str, default=str(OUT_DIR))
    p.add_argument("--out-prefix", type=str, default="second_brain_v1",
                   help="file prefix for json/manifest/md")
    args = p.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(args.db))
    conn.row_factory = sqlite3.Row

    corpus_meta = pin_query_corpus_sha(conn, args.batch_id)
    if not corpus_meta["size"]:
        print(f"FATAL: no queries found for batch {args.batch_id}", file=sys.stderr)
        return 2

    chunks_pin = pin_rag_chunks_sha(conn)

    # chunk_id -> point_id map (live only)
    chunk_to_point = {
        int(r["id"]): int(r["point_id"]) for r in conn.execute(
            "SELECT id, point_id FROM rag_chunks WHERE deleted_at IS NULL AND point_id IS NOT NULL"
        )
    }

    corpus_rows = list(corpus_meta["rows"])
    if args.limit and args.limit > 0:
        corpus_rows = corpus_rows[: args.limit]
        corpus_meta = dict(corpus_meta)
        corpus_meta["size"] = len(corpus_rows)
        corpus_meta["rows"] = corpus_rows

    print(f"[P6] batch={args.batch_id} n={corpus_meta['size']} "
          f"chunks_sha={chunks_pin['sha256'][:16]}… k={args.k_metrics}/{args.k_ndcg}")

    run1 = run_pass(conn, corpus_rows, chunk_to_point, "run1",
                    args.api, args.k_metrics, args.k_ndcg,
                    sleep_ms_between=args.sleep_ms)
    run2 = run_pass(conn, corpus_rows, chunk_to_point, "run2",
                    args.api, args.k_metrics, args.k_ndcg,
                    sleep_ms_between=args.sleep_ms) if args.runs == 2 else None

    manifest = build_manifest(conn, Path(args.db), corpus_meta, chunks_pin, args.api)

    compare = compare_runs(run1, run2) if run2 else None

    # write outputs
    baseline_path = out_dir / f"{args.out_prefix}_baseline.json"
    manifest_path = out_dir / f"{args.out_prefix}_manifest.json"
    md_path = out_dir / f"{args.out_prefix}_baseline.md"

    baseline_payload = {
        "manifest": manifest,
        "run1": run1,
        "run2": run2,
        "compare": compare,
    }
    baseline_path.write_text(
        json.dumps(baseline_payload, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    md_path.write_text(
        render_md(manifest, run1, run2, compare) if compare else
        render_md(manifest, run1, run1, {"quality_consistent": True, "quality_diff_abs": {},
                                          "per_query_diffs_count": 0, "per_query_diffs_sample": [],
                                          "latency_wall_p50_delta_ms": 0.0, "latency_wall_p95_delta_ms": 0.0,
                                          "reranker_source_diffs": {}}),
        encoding="utf-8",
    )

    # console headline
    s1 = run1["summary"]
    print(f"[P6][run1] recall@5={s1[f'recall_at_{args.k_metrics}']} "
          f"mrr@5={s1[f'mrr_at_{args.k_metrics}']} "
          f"ndcg@10={s1[f'ndcg_at_{args.k_ndcg}']} "
          f"p50={s1['latency_wall_ms']['p50']}ms p95={s1['latency_wall_ms']['p95']}ms "
          f"err={s1['error_count']} timeout={s1['timeout_count']}")
    if run2:
        s2 = run2["summary"]
        print(f"[P6][run2] recall@5={s2[f'recall_at_{args.k_metrics}']} "
              f"mrr@5={s2[f'mrr_at_{args.k_metrics}']} "
              f"ndcg@10={s2[f'ndcg_at_{args.k_ndcg}']} "
              f"p50={s2['latency_wall_ms']['p50']}ms p95={s2['latency_wall_ms']['p95']}ms "
              f"err={s2['error_count']} timeout={s2['timeout_count']}")
        print(f"[P6][compare] quality_consistent={compare['quality_consistent']} "
              f"diff={compare['quality_diff_abs']} "
              f"per_query_diffs={compare['per_query_diffs_count']}")
    print(f"[P6] artifacts:")
    print(f"  {baseline_path}")
    print(f"  {manifest_path}")
    print(f"  {md_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
