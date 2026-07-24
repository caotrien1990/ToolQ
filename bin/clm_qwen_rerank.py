#!/usr/bin/env python3
"""Qwen3.6 offline reranker for ToolQ hybrid search results.

Single-call LLM reranking: sends query + candidate snippets to Qwen3.6
(enable_thinking=false, temperature=0, json_object response) and returns
IDs ordered by relevance. No DB mutations.

Benchmark integration: fetches hybrid TOP-20 via /query, reranks to top_k,
computes recall@k / MRR@k for comparison with no-rerank baseline.
"""

from __future__ import annotations

import argparse
import os
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

TOOLQ_BIN = Path(__file__).resolve().parent
TOOLQ_ROOT = TOOLQ_BIN.parent

# Cloud opt-in (Anh 13-07): QBACKEND=cloud + QBACKEND_URL/_MODEL/_KEY route LLM
# calls to a cloud model (e.g. GLM 5.2 via LTNAI). Unset / != cloud keeps the
# local llama-server on :8088 unchanged. --qwen-url/--qwen-model still override.
_QCLOUD = os.environ.get("QBACKEND", "").strip().lower() == "cloud"
DEFAULT_QWEN_URL = (os.environ.get("QBACKEND_URL", "").strip() or "http://127.0.0.1:8088") if _QCLOUD else "http://127.0.0.1:8088"
DEFAULT_QWEN_MODEL = (os.environ.get("QBACKEND_MODEL", "").strip() or "qwen-local") if _QCLOUD else "qwen-local"
DEFAULT_QWEN_KEY = os.environ.get("QBACKEND_KEY", "").strip() if _QCLOUD else ""
DEFAULT_API = "http://127.0.0.1:8082"
DEFAULT_TIMEOUT_SEC = 120
REAL_TABLE = "real_golden_queries"
OUTPUT_FILE = TOOLQ_ROOT / "real_query_benchmark_rerank.json"


def rerank_candidates(
    query: str,
    candidates: list[dict[str, Any]],
    *,
    top_k: int = 5,
    base_url: str = DEFAULT_QWEN_URL,
    model_name: str = DEFAULT_QWEN_MODEL,
    timeout_sec: int = DEFAULT_TIMEOUT_SEC,
) -> list[int]:
    """Rerank candidates by relevance to query using Qwen3.6.

    Returns list of candidate IDs ordered by relevance (most relevant first).
    Falls back to original order on parse failure or unreachable server.
    """
    if not candidates:
        return []
    if len(candidates) <= top_k:
        return [c["id"] for c in candidates]

    original_ids = [c["id"] for c in candidates]

    candidate_lines = []
    for c in candidates:
        snippet = str(c.get("text", ""))[:500]
        candidate_lines.append(f"- id={c['id']}: {snippet}")
    candidate_block = "\n".join(candidate_lines)

    user_prompt = (
        f"Query: {query}\n\n"
        f"Candidates:\n{candidate_block}\n\n"
        "Rank these candidates by relevance to the query. "
        'Return ONLY a JSON object: {"ranked_ids": [id1, id2, ...]} '
        "with the most relevant first. Include ALL candidate IDs."
    )

    payload = {
        "model": model_name,
        "messages": [
            {
                "role": "system",
                "content": (
                    "You are a search result reranker. "
                    "Return ONLY one JSON object with key ranked_ids (array of integer IDs). "
                    "No markdown. No explanation."
                ),
            },
            {"role": "user", "content": user_prompt},
        ],
        "temperature": 0.0,
        "max_tokens": 256,
        "stream": False,
        "response_format": {"type": "json_object"},
        "chat_template_kwargs": {"enable_thinking": False},
    }

    try:
        ranked_ids = _call_qwen_rerank(base_url, model_name, timeout_sec, payload)
        if ranked_ids and len(ranked_ids) >= len(candidates) * 0.5:
            return ranked_ids[:top_k]
    except Exception:
        pass

    return original_ids[:top_k]


def _call_qwen_rerank(
    base_url: str,
    model_name: str,
    timeout_sec: int,
    payload: dict,
) -> list[int] | None:
    """Call Qwen server and parse ranked_ids from response."""
    url = base_url.rstrip("/")
    url += "/chat/completions" if url.endswith("/v1") else "/v1/chat/completions"
    data = json.dumps(payload).encode("utf-8")
    _headers = {"Content-Type": "application/json"}
    if DEFAULT_QWEN_KEY:
        _headers["Authorization"] = "Bearer " + DEFAULT_QWEN_KEY
    req = urllib.request.Request(
        url, data=data, headers=_headers, method="POST"
    )

    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        raw = resp.read().decode("utf-8", errors="replace")

    parsed = json.loads(raw)
    choices = parsed.get("choices") or []
    if not choices:
        return None

    message = choices[0].get("message") or {}
    content = str(message.get("content") or "")
    if not content.strip():
        return None

    return _parse_ranked_ids(content)


def _parse_ranked_ids(content: str) -> list[int] | None:
    """Parse ranked_ids from model output. Returns None on failure."""
    try:
        parsed = json.loads(content.strip())
        if isinstance(parsed, dict) and "ranked_ids" in parsed:
            ids = [int(x) for x in parsed["ranked_ids"]]
            return ids if ids else None
    except (json.JSONDecodeError, ValueError, TypeError):
        pass

    decoder = json.JSONDecoder()
    for idx, char in enumerate(content):
        if char != "{":
            continue
        try:
            candidate, _ = decoder.raw_decode(content[idx:])
            if isinstance(candidate, dict) and "ranked_ids" in candidate:
                ids = [int(x) for x in candidate["ranked_ids"]]
                return ids if ids else None
        except (json.JSONDecodeError, ValueError):
            continue

    return None


def hybrid_search(query: str, top_k: int = 20, api: str = DEFAULT_API) -> list[dict]:
    """Fetch hybrid search results from /query API."""
    url = f"{api}/query"
    payload = json.dumps({"query": query, "top_k": top_k}).encode("utf-8")
    try:
        req = urllib.request.Request(
            url, data=payload, headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data.get("hits", []) if data.get("ok") else []
    except Exception:
        return []


def hits_to_candidates(hits: list[dict], conn=None) -> list[dict]:
    """Convert /query hits to rerank candidates with text snippets."""
    candidates = []
    for h in hits:
        cid = h.get("id")
        if not cid:
            continue
        subject = h.get("subject", "") or ""
        subtopic = h.get("subtopic", "") or ""
        snippet = h.get("snippet", "") or ""
        text = f"{subject} | {subtopic} | {snippet}"
        point_id = h.get("point_id")
        if not point_id and conn:
            row = conn.execute(
                "SELECT point_id FROM rag_chunks WHERE id=?", (int(cid),)
            ).fetchone()
            point_id = row["point_id"] if row else cid
        candidates.append({"id": int(point_id or cid), "text": text})
    return candidates


def recall_at_k(retrieved_ids: list[int], relevant_ids: set[int], k: int) -> float:
    return 1.0 if any(pid in relevant_ids for pid in retrieved_ids[:k]) else 0.0


def mrr_at_k(retrieved_ids: list[int], relevant_ids: set[int], k: int) -> float:
    for rank, pid in enumerate(retrieved_ids[:k], start=1):
        if pid in relevant_ids:
            return 1.0 / rank
    return 0.0


def run_rerank_benchmark(
    conn,
    *,
    k: int = 5,
    api: str = DEFAULT_API,
    base_url: str = DEFAULT_QWEN_URL,
    model_name: str = DEFAULT_QWEN_MODEL,
    timeout_sec: int = DEFAULT_TIMEOUT_SEC,
    retrieve_k: int = 20,
) -> dict:
    """Run benchmark with Qwen reranking on real_golden_queries."""
    queries = conn.execute(
        f"SELECT id, query_text, expected_point_ids, qtype, source_point_id "
        f"FROM {REAL_TABLE} ORDER BY id"
    ).fetchall()
    if not queries:
        return {"error": "no queries in real_golden_queries table"}

    per_query = []
    totals = {"recall": 0.0, "mrr": 0.0}
    per_qtype: dict[str, dict] = {}
    misses = []
    total_rerank_ms = 0.0

    for q in queries:
        query_text = q["query_text"]
        expected = set(json.loads(q["expected_point_ids"]))
        qtype = q["qtype"]

        hits = hybrid_search(query_text, top_k=retrieve_k, api=api)
        candidates = hits_to_candidates(hits, conn)

        start_ms = time.perf_counter()
        ranked_ids = rerank_candidates(
            query_text,
            candidates,
            top_k=k,
            base_url=base_url,
            model_name=model_name,
            timeout_sec=timeout_sec,
        )
        rerank_ms = (time.perf_counter() - start_ms) * 1000.0
        total_rerank_ms += rerank_ms

        r = recall_at_k(ranked_ids, expected, k)
        m = mrr_at_k(ranked_ids, expected, k)

        result = {
            "query_id": q["id"],
            "query_text": query_text,
            "qtype": qtype,
            "expected": sorted(expected),
            "retrieved_ids": ranked_ids,
            "recall_at_5": round(r, 4),
            "mrr_at_5": round(m, 4),
            "rerank_latency_ms": round(rerank_ms, 1),
        }
        per_query.append(result)
        totals["recall"] += r
        totals["mrr"] += m
        if r == 0:
            misses.append(result)
        if qtype not in per_qtype:
            per_qtype[qtype] = {"recall": 0.0, "mrr": 0.0, "n": 0, "misses": 0}
        per_qtype[qtype]["recall"] += r
        per_qtype[qtype]["mrr"] += m
        per_qtype[qtype]["n"] += 1
        if r == 0:
            per_qtype[qtype]["misses"] += 1

    n = len(queries)
    for qt in per_qtype:
        per_qtype[qt]["recall"] = round(per_qtype[qt]["recall"] / per_qtype[qt]["n"], 4)
        per_qtype[qt]["mrr"] = round(per_qtype[qt]["mrr"] / per_qtype[qt]["n"], 4)

    return {
        "benchmark": "real_query_rerank_v1",
        "mode": "rerank",
        "k": k,
        "retrieve_k": retrieve_k,
        "n_queries": n,
        "overall": {
            "recall_at_5": round(totals["recall"] / n, 4),
            "mrr_at_5": round(totals["mrr"] / n, 4),
        },
        "per_qtype": per_qtype,
        "per_query": per_query,
        "misses": [
            {"query": m["query_text"][:120], "qtype": m["qtype"], "expected": m["expected"]}
            for m in misses[:10]
        ],
        "miss_count": len(misses),
        "avg_rerank_latency_ms": round(total_rerank_ms / n, 1),
        "total_rerank_latency_ms": round(total_rerank_ms, 1),
    }


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="ToolQ Qwen3.6 Reranker")
    p.add_argument("--db", default=str(TOOLQ_ROOT / "librarian.db"))
    p.add_argument("--run-benchmark", action="store_true", help="Run rerank benchmark")
    p.add_argument("--test", action="store_true", help="Run unit tests")
    p.add_argument("--k", type=int, default=5)
    p.add_argument("--retrieve-k", type=int, default=20)
    p.add_argument("--api", default=DEFAULT_API)
    p.add_argument("--qwen-url", default=DEFAULT_QWEN_URL)
    p.add_argument("--qwen-model", default=DEFAULT_QWEN_MODEL)
    p.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_SEC)
    return p.parse_args(argv)


def test_rerank_basic() -> bool:
    """Unit test: rerank_candidates with unreachable server -> fallback."""
    candidates = [
        {"id": 101, "text": "config model gpt-4o temperature"},
        {"id": 102, "text": "council worker brainstorm"},
        {"id": 103, "text": "vector embedding retrieval"},
    ]
    result = rerank_candidates(
        "vector search",
        candidates,
        top_k=2,
        base_url="http://127.0.0.1:99999",
        timeout_sec=1,
    )
    assert isinstance(result, list), "result should be list"
    assert len(result) <= 2, f"expected <=2, got {len(result)}"
    assert all(isinstance(x, int) for x in result), "all IDs should be int"
    return True


def test_parse_ranked_ids() -> bool:
    """Unit test: _parse_ranked_ids robustness."""
    assert _parse_ranked_ids('{"ranked_ids": [3, 1, 2]}') == [3, 1, 2]
    assert _parse_ranked_ids('xxx {"ranked_ids": [5, 4]} yyy') == [5, 4]
    assert _parse_ranked_ids("not json at all") is None
    assert _parse_ranked_ids("{}") is None
    assert _parse_ranked_ids('{"other": [1]}') is None
    return True


def test_fallback_on_bad_server() -> bool:
    """Unit test: fallback to original order when server unreachable."""
    candidates = [
        {"id": 10, "text": "aaa"},
        {"id": 20, "text": "bbb"},
        {"id": 30, "text": "ccc"},
    ]
    result = rerank_candidates(
        "test query",
        candidates,
        top_k=2,
        base_url="http://127.0.0.1:99999",
        timeout_sec=1,
    )
    assert result == [10, 20], f"expected fallback [10, 20], got {result}"
    return True


def test_empty_candidates() -> bool:
    assert rerank_candidates("q", [], top_k=5) == []
    return True


def test_fewer_than_topk() -> bool:
    candidates = [{"id": 1, "text": "a"}, {"id": 2, "text": "b"}]
    result = rerank_candidates("q", candidates, top_k=5)
    assert result == [1, 2]
    return True


def main(argv=None) -> int:
    args = parse_args(argv)

    if args.test:
        tests = [
            test_parse_ranked_ids,
            test_fallback_on_bad_server,
            test_empty_candidates,
            test_fewer_than_topk,
            test_rerank_basic,
        ]
        passed = failed = 0
        for t in tests:
            try:
                t()
                print(f"  PASS {t.__name__}")
                passed += 1
            except Exception as e:
                print(f"  FAIL {t.__name__}: {e}")
                failed += 1
        print(f"\n{passed}/{passed + failed} tests passed")
        return 1 if failed else 0

    if args.run_benchmark:
        import sqlite3

        conn = sqlite3.connect(args.db)
        conn.row_factory = sqlite3.Row

        print(f"Running rerank benchmark (retrieve_k={args.retrieve_k}, k={args.k})...")
        result = run_rerank_benchmark(
            conn,
            k=args.k,
            api=args.api,
            base_url=args.qwen_url,
            model_name=args.qwen_model,
            timeout_sec=args.timeout,
            retrieve_k=args.retrieve_k,
        )

        OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT_FILE.write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        overall = result.get("overall", {})
        print(f"\nRecall@5 (rerank): {overall.get('recall_at_5', 0):.4f}")
        print(f"MRR@5 (rerank):    {overall.get('mrr_at_5', 0):.4f}")
        print(f"Avg latency/query: {result.get('avg_rerank_latency_ms', 0):.0f} ms")
        print(f"Results: {OUTPUT_FILE}")

        conn.close()
        return 0

    print("Use --test or --run-benchmark")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
