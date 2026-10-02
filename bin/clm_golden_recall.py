#!/usr/bin/env python3
"""Golden query recall benchmark for librarian vector search.

Creates a golden set of known-item queries from semantic_verified distilled
points, then runs retrieval benchmarks (recall@k, nDCG@k, MRR@k) against the
vector_chunks_v2 index.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

# Import vector search primitives
sys.path.insert(0, str(Path(__file__).resolve().parent))
from clm_librarian_vector import embed, dot, blob_to_vec, DIM

GOLDEN_TABLE = "golden_queries"
BENCHMARK_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1]) / "librarian.db"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def init_golden_table(conn: sqlite3.Connection) -> None:
    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS {GOLDEN_TABLE} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            query_text TEXT NOT NULL,
            expected_point_id INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            batch_id TEXT NOT NULL
        )
    """)


def first_n_words(text: str | None, n: int = 9) -> str:
    """Return first n words from text. Default 9 gives 8-10 word range."""
    if not text:
        return ""
    words = text.strip().split()
    return " ".join(words[:n])


def build_golden_set(conn: sqlite3.Connection, n: int = 50, seed: int = 42) -> dict:
    """Build a golden query set from semantic_verified distilled points.

    Selects points that are semantic_verified AND have a corresponding
    vector_chunks_v2 entry. query_text = subject + first 8-10 words of point.
    Uses fixed seed for reproducibility.
    """
    batch_id = f"golden_build_s{seed}_n{n}_{utc_now()}"

    # Delete previous rows with same batch signature (idempotent)
    # We match on seed+n so re-running same params replaces old entries
    conn.execute(f"DELETE FROM {GOLDEN_TABLE} WHERE batch_id LIKE ?", (f"golden_build_s{seed}_n{n}_%",))

    # Find eligible points (semantic_verified + have vc2 entry)
    rows = conn.execute("""
        SELECT DISTINCT dp.id AS point_id, dp.subject, dp.point,
                        dp.qwen_verify_status
        FROM distilled_points dp
        JOIN vector_chunks_v2 vc ON vc.point_id = dp.id
        WHERE dp.qwen_verify_status = 'semantic_verified'
    """).fetchall()

    if not rows:
        conn.commit()
        return {"batch_id": batch_id, "built": 0, "total_eligible": 0}

    rng = random.Random(seed)
    indices = list(range(len(rows)))
    rng.shuffle(indices)
    selected = [rows[i] for i in indices[:n]]

    built = 0
    for row in selected:
        subject = (row["subject"] or "").strip()
        point_text = row["point"] or ""
        prefix = first_n_words(point_text, 9)
        parts = [p for p in (subject, prefix) if p]
        query_text = " ".join(parts)
        if not query_text:
            continue
        conn.execute(
            f"INSERT INTO {GOLDEN_TABLE}(query_text, expected_point_id, created_at, batch_id) VALUES (?, ?, ?, ?)",
            (query_text, row["point_id"], utc_now(), batch_id),
        )
        built += 1
    conn.commit()

    return {"batch_id": batch_id, "built": built, "total_eligible": len(rows)}


# ── Metric functions (known-item, single relevant) ──────────────────────────

def recall_at_k(retrieved_ids: list[int], relevant_ids: set[int], k: int) -> float:
    """Recall@k for known-item: 1 if relevant in top-k, else 0."""
    top_k = retrieved_ids[:k]
    return 1.0 if any(rid in relevant_ids for rid in top_k) else 0.0


def ndcg_at_k(retrieved_ids: list[int], relevant_ids: set[int], k: int) -> float:
    """nDCG@k for known-item: DCG = 1/log2(rank+1), IDCG = 1."""
    for rank, rid in enumerate(retrieved_ids[:k], start=1):
        if rid in relevant_ids:
            return 1.0 / math.log2(rank + 1)
    return 0.0


def mrr_at_k(retrieved_ids: list[int], relevant_ids: set[int], k: int) -> float:
    """MRR@k for known-item: 1/rank if relevant in top-k, else 0."""
    for rank, rid in enumerate(retrieved_ids[:k], start=1):
        if rid in relevant_ids:
            return 1.0 / rank
    return 0.0


def vector_search_v2(conn: sqlite3.Connection, query: str, top_k: int) -> list[dict]:
    """Search vector_chunks_v2 by cosine similarity, return top-k results.

    Returns list of {point_id, score} sorted descending by score.
    """
    qvec = embed(query)
    rows = conn.execute("""
        SELECT v.point_id, v.vector_blob
        FROM vector_chunks_v2 v
    """).fetchall()

    scored = []
    for row in rows:
        v = blob_to_vec(row["vector_blob"])
        score = dot(qvec, v)
        scored.append({"point_id": row["point_id"], "score": score})

    scored.sort(key=lambda x: x["score"], reverse=True)
    return scored[:top_k]


def run_benchmark(conn: sqlite3.Connection, k: int = 5) -> dict:
    """Run recall benchmark over all golden queries.

    For each golden query: embed -> vector search -> compute per-query metrics.
    Averages across all queries.
    """
    queries = conn.execute(
        f"SELECT id, query_text, expected_point_id FROM {GOLDEN_TABLE} ORDER BY id"
    ).fetchall()

    if not queries:
        return {
            "recall_at_5": 0.0, "recall_at_10": 0.0,
            "ndcg_at_5": 0.0, "mrr_at_5": 0.0,
            "n_queries": 0,
        }

    total_recall_5 = 0.0
    total_recall_10 = 0.0
    total_ndcg_5 = 0.0
    total_mrr_5 = 0.0

    for q in queries:
        retrieved = vector_search_v2(conn, q["query_text"], max(k, 10))
        retrieved_ids = [r["point_id"] for r in retrieved]
        relevant = {q["expected_point_id"]}

        total_recall_5 += recall_at_k(retrieved_ids, relevant, k)
        total_recall_10 += recall_at_k(retrieved_ids, relevant, 10)
        total_ndcg_5 += ndcg_at_k(retrieved_ids, relevant, k)
        total_mrr_5 += mrr_at_k(retrieved_ids, relevant, k)

    n = len(queries)
    return {
        "recall_at_5": round(total_recall_5 / n, 4),
        "recall_at_10": round(total_recall_10 / n, 4),
        "ndcg_at_5": round(total_ndcg_5 / n, 4),
        "mrr_at_5": round(total_mrr_5 / n, 4),
        "n_queries": n,
    }


# ── CLI ─────────────────────────────────────────────────────────────────────

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Golden recall benchmark")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--build-golden", action="store_true")
    parser.add_argument("--n", type=int, default=50)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--k", type=int, default=5)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    conn = sqlite3.connect(str(args.db))
    conn.row_factory = sqlite3.Row

    init_golden_table(conn)

    if args.build_golden:
        result = build_golden_set(conn, n=args.n, seed=args.seed)
        print(json.dumps(result, ensure_ascii=False, indent=2))

    if args.run:
        result = run_benchmark(conn, k=args.k)
        # Write baseline JSON
        baseline_path = BENCHMARK_DIR / "golden_recall_baseline.json"
        baseline_path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))

    if not args.build_golden and not args.run:
        n_golden = conn.execute(f"SELECT COUNT(*) FROM {GOLDEN_TABLE}").fetchone()[0]
        result = {"golden_queries": n_golden, "message": "Use --build-golden and/or --run"}
        print(json.dumps(result, ensure_ascii=False, indent=2))

    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
