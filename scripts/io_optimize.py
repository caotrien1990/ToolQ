# -*- coding: utf-8 -*-
"""io_optimize.py — Same-DB I/O optimization (Option B).

Increases PRAGMA cache_size for HOT tables, VACUUM compacts file,
re-measures I/O baseline. Anh approved 28/08.

Usage:
    python scripts/io_optimize.py [--db librarian.db] [--cache-mb 512] [--vacuum]
"""

import sqlite3
import sys
import time
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "librarian.db"


def percentile(data, p):
    if not data:
        return 0.0
    k = (len(data) - 1) * p / 100
    f = int(k)
    c = min(f + 1, len(data) - 1)
    return data[f] + (k - f) * (data[c] - data[f])


def get_current_settings(conn):
    settings = {}
    for p in ['cache_size', 'mmap_size', 'page_size', 'journal_mode',
              'synchronous', 'temp_store', 'busy_timeout']:
        settings[p] = conn.execute(f'PRAGMA {p}').fetchone()[0]
    return settings


def measure_random_reads(conn, table, samples=500):
    try:
        rowids = [r[0] for r in conn.execute(
            f"SELECT rowid FROM [{table}] ORDER BY RANDOM() LIMIT {samples}"
        )]
    except Exception:
        return None
    if not rowids:
        return None
    latencies = []
    for rid in rowids:
        t0 = time.perf_counter()
        conn.execute(f"SELECT * FROM [{table}] WHERE rowid = ?", (rid,))
        elapsed = (time.perf_counter() - t0) * 1000
        latencies.append(elapsed)
    latencies.sort()
    return {
        "p50_ms": round(percentile(latencies, 50), 2),
        "p95_ms": round(percentile(latencies, 95), 2),
        "p99_ms": round(percentile(latencies, 99), 2),
    }


def main():
    db_path = DB_PATH
    cache_mb = 512
    do_vacuum = False

    for i, arg in enumerate(sys.argv[1:], 1):
        if arg == "--db" and i < len(sys.argv) - 1:
            db_path = Path(sys.argv[i + 1])
        elif arg == "--cache-mb" and i < len(sys.argv) - 1:
            cache_mb = int(sys.argv[i + 1])
        elif arg == "--vacuum":
            do_vacuum = True

    print(f"DB: {db_path}")
    print(f"DB size: {db_path.stat().st_size / 1e9:.2f} GB")
    print(f"Target cache: {cache_mb} MB")
    print(f"Vacuum: {do_vacuum}")
    print()

    # --- BEFORE ---
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    before_settings = get_current_settings(conn)
    print("=== BEFORE Optimization ===")
    for k, v in before_settings.items():
        print(f"  {k} = {v}")

    before_io = {}
    for table in ["rag_chunks", "distilled_points", "vector_chunks_semantic"]:
        r = measure_random_reads(conn, table, samples=300)
        if r:
            before_io[table] = r
            print(f"  {table}: p50={r['p50_ms']}ms p95={r['p95_ms']}ms p99={r['p99_ms']}ms")
    conn.close()

    # --- OPTIMIZE ---
    print("\n=== Applying Optimization ===")

    # 1. Increase cache_size
    cache_pages = (cache_mb * 1024 * 1024) // 4096  # 4KB pages
    print(f"  cache_size: {before_settings['cache_size']} -> -{cache_mb} ({cache_pages} pages)")

    # 2. VACUUM
    if do_vacuum:
        print("  VACUUM started...", end=" ", flush=True)
        t0 = time.perf_counter()
        conn = sqlite3.connect(str(db_path))
        conn.execute(f"PRAGMA cache_size = -{cache_mb}")
        conn.execute("VACUUM")
        vac_time = time.perf_counter() - t0
        new_size = db_path.stat().st_size
        print(f"done ({vac_time:.1f}s, {new_size / 1e9:.2f} GB)")
        conn.close()
    else:
        print("  VACUUM skipped (use --vacuum to enable)")

    # 3. Re-measure with new cache
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(f"PRAGMA cache_size = -{cache_mb}")
    conn.execute("PRAGMA synchronous = NORMAL")  # safe with WAL

    after_settings = get_current_settings(conn)
    print("\n=== AFTER Optimization ===")
    for k, v in after_settings.items():
        print(f"  {k} = {v}")

    after_io = {}
    for table in ["rag_chunks", "distilled_points", "vector_chunks_semantic"]:
        r = measure_random_reads(conn, table, samples=300)
        if r:
            after_io[table] = r
            print(f"  {table}: p50={r['p50_ms']}ms p95={r['p95_ms']}ms p99={r['p99_ms']}ms")

    # 4. FTS search
    queries = ["ToolQ", "vector search", "distill pipeline", "admission guard",
               "backend guard", "semantic embed"]
    import random
    fts_lats = []
    for _ in range(100):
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
        fts_lats.append(elapsed)
    fts_lats.sort()
    fts_after = {
        "p50_ms": round(percentile(fts_lats, 50), 2),
        "p95_ms": round(percentile(fts_lats, 95), 2),
        "p99_ms": round(percentile(fts_lats, 99), 2),
    }
    print(f"  FTS search: p50={fts_after['p50_ms']}ms p95={fts_after['p95_ms']}ms p99={fts_after['p99_ms']}ms")
    conn.close()

    # --- COMPARISON ---
    print("\n=== Comparison ===")
    print(f"  {'Table':<30} {'Before p50':>12} {'After p50':>12} {'Delta':>10}")
    for table in before_io:
        b = before_io[table]["p50_ms"]
        a = after_io.get(table, {}).get("p50_ms", 0)
        delta = a - b
        print(f"  {table:<30} {b:>10.2f}ms {a:>10.2f}ms {delta:>+8.2f}ms")

    # --- SAVE ---
    import json
    out_path = db_path.parent / "metrics" / "io_optimized.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump({
            "db_path": str(db_path),
            "db_size_bytes": db_path.stat().st_size,
            "cache_mb": cache_mb,
            "vacuum": do_vacuum,
            "before_settings": before_settings,
            "after_settings": after_settings,
            "before_io": before_io,
            "after_io": after_io,
            "fts_after": fts_after,
        }, f, indent=2)
    print(f"\nResults saved to {out_path}")


if __name__ == "__main__":
    main()
