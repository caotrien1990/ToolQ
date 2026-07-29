#!/usr/bin/env python3
"""Real query benchmark for ToolQ librarian hybrid search (V1).

Creates a golden set of real Vietnamese natural-language queries mapped to
known distilled_points, runs hybrid search (FTS + vector_chunks_v2 via /query API),
and computes recall@k / mrr@k with per-qtype breakdown + miss analysis.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sqlite3
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path

TOOLQ_BIN = Path(__file__).resolve().parent
TOOLQ_ROOT = TOOLQ_BIN.parent
sys.path.insert(0, str(TOOLQ_BIN))

REAL_TABLE = "real_golden_queries"
DEFAULT_API = "http://127.0.0.1:8082"
OUTPUT_FILE = TOOLQ_ROOT / "real_query_benchmark_v1.json"

VIET_STOPWORDS = {
    "với", "của", "có", "đã", "không", "các", "nhưng", "trong", "được",
    "một", "là", "vào", "này", "cũng", "cho", "thì", "sẽ", "tôi", "anh",
    "bạn", "nó", "họ", "chúng", "đó", "kia", "này", "ấy", "đây", "nên",
    "vì", "khi", "rằng", "nếu", "hay", "còn", "mà", "những", "cái", "để",
    "rất", "lên", "ra", "về", "qua", "lại", "đi", "ở", "đang", "the",
    "and", "for", "this", "that", "with", "from", "have", "has", "was",
    "were", "are", "will", "would", "could", "should", "been", "being",
    "can", "not", "but", "all", "any", "each", "every", "both", "few",
    "more", "most", "other", "some", "such", "only", "own", "same", "so",
    "than", "too", "very", "just", "now", "then", "here", "there", "when",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def init_table(conn: sqlite3.Connection) -> None:
    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS {REAL_TABLE} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            query_text TEXT NOT NULL,
            expected_point_ids TEXT NOT NULL,
            qtype TEXT NOT NULL,
            source_point_id INTEGER NOT NULL,
            built_at TEXT NOT NULL,
            batch_id TEXT NOT NULL
        )
    """)
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_rgq_qtype ON {REAL_TABLE}(qtype)")
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_rgq_batch ON {REAL_TABLE}(batch_id, id)")
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_rgq_source ON {REAL_TABLE}(source_point_id)")
    conn.commit()


def extract_vn_keywords(text: str, n: int = 6) -> list[str]:
    text = re.sub(r'<[^>]+>', ' ', text)
    text = re.sub(r'[#*`_~\[\](){}\\|]', ' ', text)
    text = re.sub(r'[^\w\sđĐàáảãạăằắẳẵặâầấẩẫậèéẻẽẹêềếểễệìíỉĩịòóỏõọôồốổỗộơờớởỡợùúủũụưừứửữựýỳỷỹỵ]', ' ', text, flags=re.IGNORECASE)
    text = text.lower()
    words = re.findall(r'[\w]{3,}', text, flags=re.UNICODE)
    words = [w for w in words if w not in VIET_STOPWORDS]
    freq: dict[str, int] = {}
    for w in words:
        freq[w] = freq.get(w, 0) + 1
    scored = [(w, freq[w] * len(w)) for w in set(words)]
    scored.sort(key=lambda x: x[1], reverse=True)
    return [w for w, _ in scored[:n]]


def build_real_set(conn: sqlite3.Connection, n_paraphrase: int = 2,
                   n_fill_blank: int = 2, n_ambiguous: int = 1) -> dict:
    total = n_paraphrase + n_fill_blank + n_ambiguous
    if total < 1:
        raise ValueError("benchmark profile must contain at least one query")
    batch_id = f"raw_grounded_v2_{utc_now()}"
    history_before = conn.execute(f"SELECT COUNT(*) FROM {REAL_TABLE}").fetchone()[0]

    rows = conn.execute(
        """
        SELECT dp.id, dp.raw_turn_id, dp.subject, dp.point, dp.subtopic,
               dp.evidence_snippet, rt.user_prompt, rt.assistant_response,
               rt.content_hash, MIN(rc.id) AS rag_chunk_id
        FROM distilled_points dp
        JOIN raw_turns rt ON rt.id=dp.raw_turn_id AND rt.deleted_at IS NULL
        JOIN rag_chunks rc ON rc.point_id=dp.id
                          AND rc.raw_turn_id=dp.raw_turn_id
                          AND rc.deleted_at IS NULL
        WHERE dp.qwen_verify_status = 'semantic_verified'
          AND dp.deleted_at IS NULL
          AND coalesce(rt.redacted, 0) = 0
          AND length(coalesce(dp.point, '')) > 150
          AND length(coalesce(rt.user_prompt, '') || coalesce(rt.assistant_response, '')) > 0
          AND dp.id NOT IN (SELECT source_point_id FROM real_golden_queries)
        GROUP BY dp.id, dp.raw_turn_id, dp.subject, dp.point, dp.subtopic,
                 dp.evidence_snippet, rt.user_prompt, rt.assistant_response, rt.content_hash
        ORDER BY dp.id DESC
        LIMIT ?
        """,
        (max(total * 100, total),),
    ).fetchall()

    candidates: list[tuple[sqlite3.Row, list[str]]] = []
    for row in rows:
        raw_text = str(row["user_prompt"] or "") + "\n" + str(row["assistant_response"] or "")
        point_keywords = extract_vn_keywords(str(row["point"] or ""), n=16)
        raw_keywords = set(extract_vn_keywords(raw_text, n=40))
        shared_keywords = [word for word in point_keywords if word in raw_keywords]
        if len(shared_keywords) >= 2:
            candidates.append((row, shared_keywords))

    selected: list[tuple[sqlite3.Row, list[str]]] = []
    selected_ids: set[int] = set()
    seen_raw_ids: set[int] = set()
    for row, shared in candidates:
        raw_id = int(row["raw_turn_id"])
        if raw_id in seen_raw_ids:
            continue
        selected.append((row, shared))
        selected_ids.add(int(row["id"]))
        seen_raw_ids.add(raw_id)
        if len(selected) == total:
            break
    if len(selected) < total:
        for row, shared in candidates:
            if int(row["id"]) in selected_ids:
                continue
            selected.append((row, shared))
            selected_ids.add(int(row["id"]))
            if len(selected) == total:
                break
    if len(selected) < total:
        raise RuntimeError(
            f"insufficient fresh raw-grounded candidates with >=2 shared keywords: "
            f"required={total} found={len(selected)}"
        )

    from random import Random as _Rng
    rng = _Rng(42)
    insert_rows: list[tuple] = []
    query_mix: list[str] = (
        ["paraphrase"] * n_paraphrase
        + ["fill_blank"] * n_fill_blank
        + ["ambiguous"] * n_ambiguous
    )
    for qtype, (row, shared_keywords) in zip(query_mix, selected):
        keyword_phrase = " ".join(shared_keywords[:3])
        if qtype == "paraphrase":
            templates = [
                "Tôi muốn tìm hiểu về {kw}. Có ghi chú hay phân tích gì không?",
                "Hệ thống có gì liên quan đến {kw} không?",
                "Gần đây có thảo luận hay quyết định gì về {kw}?",
                "Cho tôi xem các điểm phân tích về chủ đề {kw}.",
            ]
        elif qtype == "fill_blank":
            templates = [
                "Nội dung đã ghi nhận về {kw} là gì?",
                "Chi tiết nào đã được lưu về {kw}?",
                "Ghi chú nguồn nói gì về {kw}?",
            ]
        else:
            templates = [
                "Có gì đáng chú ý về {kw}?",
                "Tóm tắt tình hình liên quan đến {kw}.",
                "Cập nhật quan trọng về {kw} là gì?",
            ]
        point_id = int(row["id"])
        query_text = rng.choice(templates).format(kw=keyword_phrase)
        insert_rows.append((
            query_text, json.dumps([point_id]), qtype, point_id, utc_now(), batch_id,
        ))

    conn.executemany(
        f"INSERT INTO {REAL_TABLE}(query_text, expected_point_ids, qtype, "
        "source_point_id, built_at, batch_id) VALUES (?, ?, ?, ?, ?, ?)",
        insert_rows,
    )
    conn.commit()
    history_after = conn.execute(f"SELECT COUNT(*) FROM {REAL_TABLE}").fetchone()[0]
    source_rows = [row for row, _shared in selected]
    return {
        "batch_id": batch_id, "built": len(insert_rows), "paraphrase": n_paraphrase,
        "fill_blank": n_fill_blank, "ambiguous": n_ambiguous,
        "source_point_ids": [int(row["id"]) for row in source_rows],
        "source_raw_turn_ids": [int(row["raw_turn_id"]) for row in source_rows],
        "shared_keywords": [shared[:3] for _row, shared in selected],
        "history_before": int(history_before), "history_after": int(history_after),
        "history_preserved": history_after == history_before + len(insert_rows),
    }


def query_endpoint_candidates(api: str = DEFAULT_API) -> list[str]:
    """Return compatible query URLs whether *api* is a base URL or full route."""
    base = (api or DEFAULT_API).rstrip("/")
    if base.endswith("/query") or base.endswith("/pre_search"):
        return [base]
    if base.endswith("/api/v2") or base.endswith("/api"):
        return [base + "/query"]
    return [base + "/query", base + "/api/query"]


def hybrid_search_with_status(query: str, top_k: int = 5,
                              api: str = DEFAULT_API) -> dict:
    payload = json.dumps({"query": query, "q": query, "top_k": top_k}).encode("utf-8")
    tried: list[str] = []
    last_error: str | None = None
    for url in query_endpoint_candidates(api):
        tried.append(url)
        try:
            request = urllib.request.Request(
                url, data=payload, headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(request, timeout=15) as response:
                data = json.loads(response.read().decode("utf-8"))
            if data.get("ok"):
                return {"ok": True, "hits": data.get("hits", []),
                        "url": url, "tried": tried, "error": None}
            last_error = "ok=false: " + str(data)[:160]
        except urllib.error.HTTPError as exc:
            last_error = f"HTTP {exc.code} at {url}"
            if exc.code in (404, 405):
                continue
            break
        except (urllib.error.URLError, ConnectionError, TimeoutError,
                json.JSONDecodeError) as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            break
    return {"ok": False, "hits": [], "url": None,
            "tried": tried, "error": last_error or "query API contract failed"}


def hybrid_search(query: str, top_k: int = 5,
                  api: str = DEFAULT_API) -> list[dict] | None:
    result = hybrid_search_with_status(query, top_k=top_k, api=api)
    if result["ok"]:
        return result["hits"]
    error_text = result.get("error")
    tried = result.get("tried")
    print(f"  [WARN] API failed for {query[:60]!r}: {error_text}; tried={tried}",
          file=sys.stderr)
    return None


def recall_at_k(retrieved_ids: list[int], relevant_ids: set[int], k: int) -> float:
    return 1.0 if any(pid in relevant_ids for pid in retrieved_ids[:k]) else 0.0


def mrr_at_k(retrieved_ids: list[int], relevant_ids: set[int], k: int) -> float:
    for rank, pid in enumerate(retrieved_ids[:k], start=1):
        if pid in relevant_ids:
            return 1.0 / rank
    return 0.0
def _benchmark_excerpt(value: object, limit: int = 200) -> str:
    text = " ".join(str(value or "").split())
    return text[:limit]


def source_provenance(conn: sqlite3.Connection, point_id: int) -> dict:
    row = conn.execute(
        """
        SELECT dp.id AS point_id, dp.raw_turn_id, dp.point, dp.evidence_snippet,
               rt.user_prompt, rt.assistant_response, rt.prompt_sha256,
               rt.response_sha256, rt.content_hash, rt.redacted,
               rc.id AS rag_chunk_id, rc.raw_turn_id AS rag_raw_turn_id,
               rc.chunk_text AS rag_chunk_text
        FROM distilled_points dp
        JOIN raw_turns rt ON rt.id=dp.raw_turn_id AND rt.deleted_at IS NULL
        JOIN rag_chunks rc ON rc.point_id=dp.id
                          AND rc.raw_turn_id=dp.raw_turn_id
                          AND rc.deleted_at IS NULL
        WHERE dp.id=? AND dp.deleted_at IS NULL
        ORDER BY rc.id
        LIMIT 1
        """,
        (point_id,),
    ).fetchone()
    if not row:
        raise RuntimeError(f"benchmark source point {point_id} lacks raw->distilled->rag lineage")

    raw_prompt = str(row["user_prompt"] or "")
    raw_response = str(row["assistant_response"] or "")
    raw_text = f"{raw_prompt}\n{raw_response}"
    evidence = str(row["evidence_snippet"] or "")
    normalized_raw = " ".join(raw_text.lower().split())
    normalized_evidence = " ".join(evidence.lower().split())
    point_keywords = set(extract_vn_keywords(str(row["point"] or ""), n=16))
    raw_keywords = set(extract_vn_keywords(raw_text, n=40))
    shared_keywords = sorted(point_keywords & raw_keywords)
    keyword_overlap = (len(shared_keywords) / len(point_keywords)
                       if point_keywords else 0.0)
    redacted = bool(row["redacted"])
    return {
        "point_id": int(row["point_id"]), "raw_turn_id": int(row["raw_turn_id"]),
        "rag_chunk_id": int(row["rag_chunk_id"]),
        "rag_raw_turn_id": int(row["rag_raw_turn_id"]),
        "source_traceable": int(row["raw_turn_id"]) == int(row["rag_raw_turn_id"]),
        "evidence_in_raw": bool(normalized_evidence and normalized_evidence in normalized_raw),
        "point_raw_keyword_overlap": round(keyword_overlap, 4),
        "shared_keywords": shared_keywords[:8],
        "raw_content_hash": str(row["content_hash"] or ""),
        "raw_prompt_sha256": str(row["prompt_sha256"] or ""),
        "raw_response_sha256": str(row["response_sha256"] or ""),
        "raw_prompt_length": len(raw_prompt), "raw_response_length": len(raw_response),
        "raw_prompt_excerpt": "[redacted]" if redacted else _benchmark_excerpt(raw_prompt, 160),
        "raw_response_excerpt": "[redacted]" if redacted else _benchmark_excerpt(raw_response, 160),
        "distilled_point_excerpt": _benchmark_excerpt(row["point"], 240),
        "evidence_excerpt": _benchmark_excerpt(evidence, 160),
        "rag_chunk_excerpt": _benchmark_excerpt(row["rag_chunk_text"], 240),
    }

def run_benchmark(
    conn: sqlite3.Connection,
    k: int = 5,
    api: str = DEFAULT_API,
    use_api: bool = True,
    batch_id: str | None = None,
    repeats: int = 1,
) -> dict:
    if not use_api:
        return {"ok": False, "error_name": "DIRECT_MODE_UNSUPPORTED",
                "reason": "Raw-grounded benchmark requires the live query API"}
    if repeats < 1:
        return {"ok": False, "error_name": "INVALID_REPEATS", "reason": "repeats must be >= 1"}

    selected_batch = batch_id
    if not selected_batch:
        row = conn.execute(
            f"SELECT batch_id FROM {REAL_TABLE} ORDER BY built_at DESC, id DESC LIMIT 1"
        ).fetchone()
        selected_batch = str(row[0]) if row else ""
    queries = conn.execute(
        f"SELECT id, query_text, expected_point_ids, qtype, source_point_id "
        f"FROM {REAL_TABLE} WHERE batch_id=? ORDER BY id",
        (selected_batch,),
    ).fetchall()
    if not queries:
        return {"ok": False, "error_name": "EMPTY_BENCHMARK_BATCH",
                "reason": "no queries in selected benchmark batch", "batch_id": selected_batch}

    metric_recall = f"recall_at_{k}"
    metric_mrr = f"mrr_at_{k}"
    per_query: list[dict] = []
    per_qtype: dict[str, dict] = {}
    misses: list[dict] = []
    totals = {"recall": 0.0, "mrr": 0.0, "same_raw": 0.0}
    success_totals = {"recall": 0.0, "mrr": 0.0, "same_raw": 0.0}
    api_errors = 0
    api_failures: list[dict] = []
    successful_attempts = 0
    traceable_sources = 0

    for query_row in queries:
        query_text = query_row["query_text"]
        qtype = query_row["qtype"]
        source_point_id = int(query_row["source_point_id"])
        expected = {source_point_id}
        stored_expected = {int(value) for value in json.loads(query_row["expected_point_ids"])}
        provenance = source_provenance(conn, source_point_id)
        traceable_sources += int(bool(provenance["source_traceable"]))
        source_raw_id = provenance.get("raw_turn_id")
        attempts: list[dict] = []

        for repeat_index in range(1, repeats + 1):
            start_ms = int(time.time() * 1000)
            search_status = hybrid_search_with_status(query_text, top_k=k, api=api)
            elapsed_ms = int(time.time() * 1000) - start_ms
            api_error = not bool(search_status["ok"])
            hits = list(search_status["hits"]) if not api_error else []
            if api_error:
                api_errors += 1
                api_failures.append({
                    "query_id": query_row["id"], "repeat": repeat_index,
                    "query": query_text[:120], "error": search_status.get("error"),
                    "tried": search_status.get("tried", []),
                })
            else:
                successful_attempts += 1

            retrieved_ids: list[int] = []
            retrieved_raw_ids: list[int | None] = []
            hit_info: list[dict] = []
            for hit in hits[:k]:
                chunk_id = int(hit.get("id", 0) or 0)
                chunk_row = conn.execute(
                    "SELECT point_id, raw_turn_id FROM rag_chunks WHERE id=?",
                    (chunk_id,),
                ).fetchone() if chunk_id else None
                point_id = int(hit.get("point_id", 0) or 0)
                if not point_id and chunk_row:
                    point_id = int(chunk_row["point_id"])
                raw_id = None
                lineage_valid = None
                if point_id:
                    raw_row = conn.execute(
                        "SELECT raw_turn_id FROM distilled_points WHERE id=?", (point_id,),
                    ).fetchone()
                    raw_id = int(raw_row["raw_turn_id"]) if raw_row else None
                    if chunk_row:
                        lineage_valid = (
                            int(chunk_row["point_id"]) == point_id
                            and int(chunk_row["raw_turn_id"]) == raw_id
                        )
                    if point_id not in retrieved_ids:
                        retrieved_ids.append(point_id)
                        retrieved_raw_ids.append(raw_id)
                hit_info.append({
                    "chunk_id": chunk_id or None, "point_id": point_id or None,
                    "raw_turn_id": raw_id, "lineage_valid": lineage_valid,
                    "score": hit.get("score"), "source": hit.get("source"),
                    "subtopic": str(hit.get("subtopic", ""))[:100],
                })

            recall = recall_at_k(retrieved_ids, expected, k)
            mrr = mrr_at_k(retrieved_ids, expected, k)
            same_raw = 1.0 if source_raw_id is not None and source_raw_id in retrieved_raw_ids[:k] else 0.0
            totals["recall"] += recall
            totals["mrr"] += mrr
            totals["same_raw"] += same_raw
            if not api_error:
                success_totals["recall"] += recall
                success_totals["mrr"] += mrr
                success_totals["same_raw"] += same_raw

            attempt = {
                "repeat": repeat_index, "status": "api_error" if api_error else "ok",
                "error": search_status.get("error") if api_error else None,
                "endpoint": search_status.get("url"), "tried": search_status.get("tried", []),
                metric_recall: round(recall, 4), metric_mrr: round(mrr, 4),
                f"same_raw_hit_at_{k}": round(same_raw, 4),
                "retrieved_ids": retrieved_ids, "retrieved_hits": hit_info,
                "latency_ms": elapsed_ms,
            }
            attempts.append(attempt)
            bucket = per_qtype.setdefault(qtype, {
                "recall": 0.0, "mrr": 0.0, "same_raw": 0.0,
                "attempts": 0, "api_errors": 0,
            })
            bucket["recall"] += recall
            bucket["mrr"] += mrr
            bucket["same_raw"] += same_raw
            bucket["attempts"] += 1
            bucket["api_errors"] += int(api_error)
            if not api_error and recall == 0 and len(misses) < 10:
                misses.append({
                    "query_id": query_row["id"], "repeat": repeat_index,
                    "status": attempt["status"], "qtype": qtype,
                    "query": query_text[:120], "expected": [source_point_id],
                    "got": retrieved_ids, "source_raw_id": source_raw_id,
                })

        successful = [item for item in attempts if item["status"] == "ok"]
        per_query.append({
            "query_id": query_row["id"], "query_text": query_text, "qtype": qtype,
            "expected_point_id": source_point_id,
            "discarded_legacy_expected_ids": sorted(stored_expected - expected),
            "source_provenance": provenance, "attempts": attempts,
            metric_recall: round(sum(item[metric_recall] for item in attempts) / repeats, 4),
            metric_mrr: round(sum(item[metric_mrr] for item in attempts) / repeats, 4),
            "successful_attempts": len(successful),
        })

    total_attempts = len(queries) * repeats
    for bucket in per_qtype.values():
        count = bucket["attempts"]
        bucket[metric_recall] = round(bucket.pop("recall") / count, 4)
        bucket[metric_mrr] = round(bucket.pop("mrr") / count, 4)
        bucket[f"same_raw_hit_at_{k}"] = round(bucket.pop("same_raw") / count, 4)

    success_metrics = None
    if successful_attempts:
        success_metrics = {
            metric_recall: round(success_totals["recall"] / successful_attempts, 4),
            metric_mrr: round(success_totals["mrr"] / successful_attempts, 4),
            f"same_raw_hit_at_{k}": round(success_totals["same_raw"] / successful_attempts, 4),
        }
    return {
        "ok": api_errors == 0,
        "error_name": None if api_errors == 0 else "QUERY_API_ERRORS",
        "benchmark": "real_query_raw_grounded_v2", "batch_id": selected_batch,
        "k": k, "repeats": repeats, "n_queries": len(queries),
        "n_attempts": total_attempts, "api_error_count": api_errors,
        "source_traceability": {"traceable": traceable_sources, "total": len(queries)},
        "overall": {
            metric_recall: round(totals["recall"] / total_attempts, 4),
            metric_mrr: round(totals["mrr"] / total_attempts, 4),
            f"same_raw_hit_at_{k}": round(totals["same_raw"] / total_attempts, 4),
        },
        "successful_only": success_metrics, "per_qtype": per_qtype,
        "per_query": per_query, "retrieval_misses": misses,
        "retrieval_miss_count": sum(
            1 for item in per_query for attempt in item["attempts"]
            if attempt["status"] == "ok" and attempt[metric_recall] == 0
        ),
        "end_to_end_failure_count": sum(
            1 for item in per_query for attempt in item["attempts"]
            if attempt[metric_recall] == 0
        ),
        "api_failures": api_failures[:10],
    }


def test_metrics() -> bool:
    """Quick sanity check that metric functions work correctly."""
    assert recall_at_k([1, 2, 3], {3}, 5) == 1.0
    assert recall_at_k([1, 2, 3], {5}, 5) == 0.0
    assert recall_at_k([1, 2], {3}, 5) == 0.0
    assert abs(mrr_at_k([1, 2, 3], {3}, 5) - 1.0 / 3) < 0.01
    assert abs(mrr_at_k([3, 1, 2], {3}, 5) - 1.0) < 0.01
    assert mrr_at_k([1, 2], {3}, 5) == 0.0
    return True


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Raw-grounded query benchmark for ToolQ librarian")
    p.add_argument("--db", type=str, default=str(TOOLQ_ROOT / "librarian.db"))
    p.add_argument("--build", action="store_true")
    p.add_argument("--run", action="store_true")
    p.add_argument("--test", action="store_true", help="Run unit tests for metric functions")
    p.add_argument("--k", type=int, default=5)
    p.add_argument("--api", type=str, default=DEFAULT_API)
    p.add_argument("--direct", action="store_true", help="Unsupported compatibility flag; API retrieval is required")
    p.add_argument("--paraphrase", type=int, default=2)
    p.add_argument("--fill-blank", type=int, default=2)
    p.add_argument("--ambiguous", type=int, default=1)
    p.add_argument("--batch-id", type=str, default=None)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--output-dir", type=str, default=str(TOOLQ_ROOT / "benchmark_reports"))
    return p.parse_args(argv)


def benchmark_output_path(output_dir: str | Path) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return Path(output_dir) / f"real_query_benchmark_v1_{stamp}.json"


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.test:
        print(json.dumps({"test_metrics": test_metrics()}, ensure_ascii=False))
        return 0

    conn = sqlite3.connect(args.db)
    conn.row_factory = sqlite3.Row
    init_table(conn)
    exit_code = 0
    built_batch = None

    if args.build:
        built = build_real_set(
            conn, n_paraphrase=args.paraphrase,
            n_fill_blank=args.fill_blank, n_ambiguous=args.ambiguous,
        )
        built_batch = built["batch_id"]
        print(json.dumps(built, ensure_ascii=False, indent=2))

    if args.run:
        result = run_benchmark(
            conn, k=args.k, api=args.api, use_api=not args.direct,
            batch_id=args.batch_id or built_batch, repeats=args.repeats,
        )
        output_file = benchmark_output_path(args.output_dir)
        output_file.parent.mkdir(parents=True, exist_ok=True)
        result["artifact"] = str(output_file)
        output_file.write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8",
        )
        print(json.dumps(result, ensure_ascii=not sys.stdout.isatty(), indent=2))
        if not result.get("ok", False):
            exit_code = 2

    if not args.build and not args.run and not args.test:
        cnt = conn.execute(f"SELECT COUNT(*) FROM {REAL_TABLE}").fetchone()[0]
        print(json.dumps({"real_golden_queries": cnt, "message": "Use --build and/or --run"}, ensure_ascii=False, indent=2))

    conn.close()
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
