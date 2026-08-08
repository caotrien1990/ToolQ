#!/usr/bin/env python3
"""Corpus build v2 for real_golden_queries benchmark.

Extends build_real_set from clm_real_query_benchmark.py with:
- semantic dedupe against existing query set (Jaccard over keyword sets)
- explicit qtype/intent + keyword_phrase surface for review
- nDCG@k metric (binary relevance) for future benchmark reruns

Additive only: does not modify clm_real_query_benchmark.py.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from random import Random as _Rng
from typing import Iterable

TOOLQ_BIN = Path(__file__).resolve().parent
TOOLQ_ROOT = TOOLQ_BIN.parent
sys.path.insert(0, str(TOOLQ_BIN))

# Reuse v1 extractors/stopwords so keyword behavior stays aligned with the
# existing 200 queries already in real_golden_queries.
from clm_real_query_benchmark import (
    REAL_TABLE,
    VIET_STOPWORDS,
    extract_vn_keywords,
    init_table,
)

DEFAULT_DB = TOOLQ_ROOT / "librarian.db"
DEFAULT_OUTPUT_JSON = Path("D:/BR/ToolQ_distill/corpus_v2_batch.json")
DEFAULT_JACCARD_THRESHOLD = 0.6


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# nDCG
# ---------------------------------------------------------------------------

def dcg_at_k(retrieved_ids: Iterable[int], relevant_ids: set[int], k: int) -> float:
    """Binary DCG_k: sum_{i=1..k} rel_i / log2(i+1). rel is 0/1."""
    score = 0.0
    for i, pid in enumerate(list(retrieved_ids)[:k], start=1):
        if pid in relevant_ids:
            score += 1.0 / math.log2(i + 1)
    return score


def idcg_at_k(relevant_ids: set[int], k: int) -> float:
    """Ideal DCG_k when every relevant item sits at the top."""
    n_rel = min(len(relevant_ids), k)
    return sum(1.0 / math.log2(i + 1) for i in range(1, n_rel + 1))


def ndcg_at_k(retrieved_ids: Iterable[int], relevant_ids: set[int], k: int) -> float:
    if not relevant_ids:
        return 0.0
    ideal = idcg_at_k(relevant_ids, k)
    if ideal <= 0.0:
        return 0.0
    return dcg_at_k(retrieved_ids, relevant_ids, k) / ideal


# ---------------------------------------------------------------------------
# Dedupe semantic (Jaccard over keyword sets)
# ---------------------------------------------------------------------------

_KEYWORD_RE = re.compile(r"[\w]{3,}", flags=re.UNICODE)


def query_keyword_set(query_text: str) -> set[str]:
    """Lower-cased meaningful token set for an existing query_text."""
    text = re.sub(r"[^\w\s]", " ", query_text.lower())
    return {t for t in _KEYWORD_RE.findall(text) if t not in VIET_STOPWORDS}


def jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    union = len(a | b)
    return (len(a & b) / union) if union else 0.0


def load_existing_keyword_sets(conn: sqlite3.Connection) -> list[set[str]]:
    rows = conn.execute(f"SELECT query_text FROM {REAL_TABLE}").fetchall()
    return [query_keyword_set(str(row[0])) for row in rows]


def is_semantic_dup(
    new_keywords: Iterable[str],
    existing_sets: list[set[str]],
    threshold: float = DEFAULT_JACCARD_THRESHOLD,
) -> bool:
    new_set = {w.lower() for w in new_keywords if w}
    if not new_set:
        return False
    for old in existing_sets:
        if jaccard(new_set, old) >= threshold:
            return True
    return False


# ---------------------------------------------------------------------------
# Build v2
# ---------------------------------------------------------------------------

TEMPLATES: dict[str, list[str]] = {
    "paraphrase": [
        "Tôi muốn tìm hiểu về {kw}. Có ghi chú hay phân tích gì không?",
        "Hệ thống có gì liên quan đến {kw} không?",
        "Gần đây có thảo luận hay quyết định gì về {kw}?",
        "Cho tôi xem các điểm phân tích về chủ đề {kw}.",
    ],
    "fill_blank": [
        "Nội dung đã ghi nhận về {kw} là gì?",
        "Chi tiết nào đã được lưu về {kw}?",
        "Ghi chú nguồn nói gì về {kw}?",
    ],
    "ambiguous": [
        "Có gì đáng chú ý về {kw}?",
        "Tóm tắt tình hình liên quan đến {kw}.",
        "Cập nhật quan trọng về {kw} là gì?",
    ],
}


def fetch_candidates(conn: sqlite3.Connection, limit: int) -> list[sqlite3.Row]:
    """Same SQL contract as v1 build_real_set."""
    return conn.execute(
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
        (limit,),
    ).fetchall()


def select_dedup(
    pool: list[tuple[sqlite3.Row, list[str]]],
    existing_kw_sets: list[set[str]],
    total: int,
    jaccard_threshold: float,
) -> list[tuple[sqlite3.Row, list[str]]]:
    """Pick `total` rows; one-raw-turn first pass, then Jaccard-dedupe keyword phrases."""
    selected: list[tuple[sqlite3.Row, list[str]]] = []
    selected_ids: set[int] = set()
    seen_raw: set[int] = set()
    used_phrases: list[set[str]] = list(existing_kw_sets)

    def _try_take(row: sqlite3.Row, shared: list[str]) -> bool:
        pid = int(row["id"])
        if pid in selected_ids:
            return False
        phrase = {w.lower() for w in shared[:3]}
        if not phrase:
            return False
        for prior in used_phrases:
            if jaccard(phrase, prior) >= jaccard_threshold:
                return False
        selected.append((row, shared))
        selected_ids.add(pid)
        used_phrases.append(phrase)
        return True

    for row, shared in pool:
        raw_id = int(row["raw_turn_id"])
        if raw_id in seen_raw:
            continue
        if _try_take(row, shared):
            seen_raw.add(raw_id)
        if len(selected) == total:
            break
    if len(selected) < total:
        for row, shared in pool:
            _try_take(row, shared)
            if len(selected) == total:
                break
    if len(selected) < total:
        raise RuntimeError(
            f"insufficient candidates after dedupe: required={total} got={len(selected)}"
        )
    return selected


def build_corpus_v2(
    conn: sqlite3.Connection,
    n_paraphrase: int,
    n_fill_blank: int,
    n_ambiguous: int,
    seed: int = 42,
    jaccard_threshold: float = DEFAULT_JACCARD_THRESHOLD,
    batch_id: str | None = None,
    insert: bool = True,
) -> dict:
    """Build new batch. Returns report dict; writes rows iff insert=True."""
    total = n_paraphrase + n_fill_blank + n_ambiguous
    if total < 1:
        raise ValueError("total must be >= 1")

    init_table(conn)
    rows = fetch_candidates(conn, limit=max(total * 100, total))
    existing_kw_sets = load_existing_keyword_sets(conn)

    pool: list[tuple[sqlite3.Row, list[str]]] = []
    for row in rows:
        raw_text = str(row["user_prompt"] or "") + "\n" + str(row["assistant_response"] or "")
        point_keywords = extract_vn_keywords(str(row["point"] or ""), n=16)
        raw_keywords = set(extract_vn_keywords(raw_text, n=40))
        shared = [w for w in point_keywords if w in raw_keywords]
        if len(shared) >= 2:
            pool.append((row, shared))

    selected = select_dedup(pool, existing_kw_sets, total, jaccard_threshold)
    rng = _Rng(seed)
    if batch_id is None:
        batch_id = f"raw_grounded_v2_{utc_now()}"
    query_mix: list[str] = (
        ["paraphrase"] * n_paraphrase
        + ["fill_blank"] * n_fill_blank
        + ["ambiguous"] * n_ambiguous
    )

    insert_rows: list[tuple] = []
    review_rows: list[dict] = []
    for qtype, (row, shared) in zip(query_mix, selected):
        keyword_phrase = " ".join(shared[:3])
        point_id = int(row["id"])
        template = rng.choice(TEMPLATES[qtype])
        query_text = template.format(kw=keyword_phrase)
        built_at = utc_now()
        insert_rows.append((
            query_text, json.dumps([point_id]), qtype, point_id, built_at, batch_id,
        ))
        review_rows.append({
            "query_text": query_text,
            "expected_point_ids": [point_id],
            "qtype": qtype,
            "intent": qtype,
            "keyword_phrase": keyword_phrase,
            "shared_keywords": list(shared),
            "source_point_id": point_id,
            "source_raw_turn_id": int(row["raw_turn_id"]),
            "batch_id": batch_id,
            "built_at": built_at,
        })

    history_before = conn.execute(f"SELECT COUNT(*) FROM {REAL_TABLE}").fetchone()[0]
    if insert:
        conn.executemany(
            f"INSERT INTO {REAL_TABLE}(query_text, expected_point_ids, qtype, "
            "source_point_id, built_at, batch_id) VALUES (?, ?, ?, ?, ?, ?)",
            insert_rows,
        )
        conn.commit()
    history_after = conn.execute(f"SELECT COUNT(*) FROM {REAL_TABLE}").fetchone()[0]
    expected_after = history_before + (len(insert_rows) if insert else 0)

    return {
        "ok": True,
        "batch_id": batch_id,
        "built": len(insert_rows),
        "paraphrase": n_paraphrase,
        "fill_blank": n_fill_blank,
        "ambiguous": n_ambiguous,
        "history_before": int(history_before),
        "history_after": int(history_after),
        "history_match": history_after == expected_after,
        "seed": seed,
        "jaccard_threshold": jaccard_threshold,
        "inserted": bool(insert),
        "queries": review_rows,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", type=str, default=str(DEFAULT_DB))
    p.add_argument("--build", action="store_true")
    p.add_argument("--paraphrase", type=int, default=54)
    p.add_argument("--fill-blank", type=int, default=41)
    p.add_argument("--ambiguous", type=int, default=20)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--jaccard-threshold", type=float, default=DEFAULT_JACCARD_THRESHOLD)
    p.add_argument("--output-json", type=str, default=str(DEFAULT_OUTPUT_JSON))
    p.add_argument("--dry-run", action="store_true",
                   help="Compute selection and write review JSON without inserting to DB")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not args.build:
        print(json.dumps({"message": "use --build"}, ensure_ascii=False))
        return 0

    conn = sqlite3.connect(args.db)
    conn.row_factory = sqlite3.Row
    try:
        report = build_corpus_v2(
            conn,
            n_paraphrase=args.paraphrase,
            n_fill_blank=args.fill_blank,
            n_ambiguous=args.ambiguous,
            seed=args.seed,
            jaccard_threshold=args.jaccard_threshold,
            insert=not args.dry_run,
        )
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8",
        )
        report["output_json"] = str(out_path)
        summary = {k: v for k, v in report.items() if k != "queries"}
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
