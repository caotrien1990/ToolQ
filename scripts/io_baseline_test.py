# -*- coding: utf-8 -*-
"""io_baseline_test.py — Phase 0: I/O baseline measurement for librarian.db.

Measures random read latency on current DB (before vec table creation).
This is Test A from the Phan bien analysis.

Usage:
    python scripts/io_baseline_test.py [--db librarian.db] [--samples 1000]
"""

import random
import sqlite3
import sys
import time
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "librarian.db"


def percentile(data, p):
    """Calculate percentile from sorted list."""
    if not data:
        return 0.0
    k = (len(data) - 1) * p / 100
    f = int(k)
    c = f + 1
    if c >= len(data):
        return data[-1]
    return data[f] + (k - f) * (data[c] - data[f])


def measure_random_reads(conn, table, samples=1000):
    """Measure random row lookups on a table."""
    # Get random rowids
    try:
        rowids = [r[0] for r in conn.execute(f"SELECT rowid FROM {table} ORDER BY RANDOM() LIMIT {samples}")]
    except Exception as e:
        print(f"  ERROR getting rowids from {table}: {e}")
        return None

    if not rowids:
        print(f"  No rows in {table}")
        return None

    # Measure random reads
    latencies = []
    for rid in rowids:
        t0 = time.perf_counter()
        conn.execute(f"SELECT * FROM {table} WHERE rowid = ?", (rid,))
        elapsed = (time.perf_counter() - t0) * 1000  # ms
        latencies.append(elapsed)

    latencies.sort()
    return {
        "table": table,
        "samples": len(latencies),
        "p50_ms": round(percentile(latencies, 50), 2),
        "p95_ms": round(percentile(latencies, 95), 2),
        "p99_ms": round(percentile(latencies, 99), 2),
        "max_ms": round(max(latencies), 2),
        "min_ms": round(min(latencies), 2),
        "avg_ms": round(sum(latencies) / len(latencies), 2),
    }


def measure_fts_search(conn, samples=100):
    """Measure FTS search latency."""
    queries = [
        "ToolQ",
        "vector search",
        "distill pipeline",
        "admission guard",
        "backend guard",
        "semantic embed",
        "qnight runner",
        "pre_search",
        "rag_chunks",
        "benchmark",
    ]

    latencies = []
    for _ in range(samples):
        q = random.choice(queries)
        t0 = time.perf_counter()
        try:
            conn.execute(
                "SELECT rowid FROM rag_chunks_fts WHERE rag_chunks_fts MATCH ? LIMIT 10",
                (q,)
            )
        except Exception:
            pass
        elapsed = (time.perf_counter() - t0) * 1000
        latencies.append(elapsed)

    latencies.sort()
    return {
        "operation": "FTS_search",
        "samples": len(latencies),
        "p50_ms": round(percentile(latencies, 50), 2),
        "p95_ms": round(percentile(latencies, 95), 2),
        "p99_ms": round(percentile(latencies, 99), 2),
    }


def main():
    db_path = DB_PATH
    samples = 1000

    for i, arg in enumerate(sys.argv[1:], 1):
        if arg == "--db" and i < len(sys.argv) - 1:
            db_path = Path(sys.argv[i + 1])
        elif arg == "--samples" and i < len(sys.argv) - 1:
            samples = int(sys.argv[i + 1])

    print(f"DB: {db_path}")
    print(f"DB size: {db_path.stat().st_size / 1e9:.2f} GB")
    print(f"Samples: {samples}")
    print()

    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")

    results = []

    # Test random reads on key tables
    for table in ["rag_chunks", "distilled_points", "raw_turns", "vector_chunks_semantic"]:
        print(f"Measuring random reads on {table}...", end=" ", flush=True)
        r = measure_random_reads(conn, table, samples=min(samples, 500))
        if r:
            results.append(r)
            print(f"p50={r['p50_ms']}ms p95={r['p95_ms']}ms p99={r['p99_ms']}ms")
        else:
            print("SKIPPED")

    # Test FTS search
    print(f"Measuring FTS search latency...", end=" ", flush=True)
    fts = measure_fts_search(conn, samples)
    results.append(fts)
    print(f"p50={fts['p50_ms']}ms p95={fts['p95_ms']}ms p99={fts['p99_ms']}ms")

    conn.close()

    # Summary
    print("\n=== I/O Baseline Summary ===")
    for r in results:
        if "table" in r:
            print(f"  {r['table']}: p50={r['p50_ms']}ms p95={r['p95_ms']}ms p99={r['p99_ms']}ms max={r['max_ms']}ms")
        else:
            print(f"  {r['operation']}: p50={r['p50_ms']}ms p95={r['p95_ms']}ms p99={r['p99_ms']}ms")

    # Save results
    import json
    out_path = DB_PATH.parent / "metrics" / "io_baseline.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump({"db_path": str(db_path), "db_size_bytes": db_path.stat().st_size, "samples": samples, "results": results}, f, indent=2)
    print(f"\nResults saved to {out_path}")


if __name__ == "__main__":
    main()
