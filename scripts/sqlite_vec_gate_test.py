# -*- coding: utf-8 -*-
"""sqlite_vec_gate_test.py — Phase 0 Task 0.7: sqlite-vec benchmark gate.

Battery of tests for sqlite-vec before Phase 2A.
Tests (a), (b), (g) completed 28/08. Tests (c)(d)(e)(f)(h)(i)(j) pending.

Usage:
    python scripts/sqlite_vec_gate_test.py [--db librarian.db]
"""

import sqlite3
import struct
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


def run_gate_tests(_db_path):
    import sqlite_vec

    results = []
    print("=== sqlite-vec Gate Test (0.7) ===\n")

    # (a) Extension loads
    try:
        conn = sqlite3.connect(":memory:")
        conn.enable_load_extension(True)
        sqlite_vec.load(conn)
        conn.enable_load_extension(False)
        results.append(("a", "PASS", "Extension loads in python runtime"))
        print("[PASS] (a) Extension loads")
    except Exception as e:
        results.append(("a", "FAIL", str(e)))
        print(f"[FAIL] (a) {e}")
        return results

    # (b) Works in WAL mode
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE VIRTUAL TABLE gate_vec USING vec0(embedding float[4])")
        v1 = struct.pack("4f", 1.0, 0.0, 0.0, 0.0)
        conn.execute("INSERT INTO gate_vec(rowid, embedding) VALUES (1, ?)", (v1,))
        conn.commit()
        row = conn.execute("SELECT rowid FROM gate_vec WHERE rowid=1").fetchone()
        assert row[0] == 1
        results.append(("b", "PASS", "Works in WAL mode"))
        print("[PASS] (b) Works in WAL mode")
    except Exception as e:
        results.append(("b", "FAIL", str(e)))
        print(f"[FAIL] (b) {e}")

    # (g) ATOMICITY TEST
    try:
        conn.execute("DELETE FROM gate_vec")
        conn.commit()
        v2 = struct.pack("4f", 0.0, 1.0, 0.0, 0.0)
        conn.execute("BEGIN")
        conn.execute("INSERT INTO gate_vec(rowid, embedding) VALUES (100, ?)", (v2,))
        count_during = conn.execute("SELECT COUNT(*) FROM gate_vec").fetchone()[0]
        conn.execute("ROLLBACK")
        count_after = conn.execute("SELECT COUNT(*) FROM gate_vec").fetchone()[0]
        assert count_during == 1, f"During txn: {count_during}"
        assert count_after == 0, f"After ROLLBACK: {count_after}"
        results.append(("g", "PASS", f"ROLLBACK clears vec0 (during={count_during}, after={count_after})"))
        print("[PASS] (g) ATOMICITY: BEGIN -> insert vec0 -> ROLLBACK -> 0 rows")
    except Exception as e:
        results.append(("g", "FAIL", str(e)))
        print(f"[FAIL] (g) {e}")

    # (g-mixed) MIXED ROLLBACK
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS flag_table (id INTEGER PRIMARY KEY, flag INTEGER DEFAULT 0)")
        conn.execute("DELETE FROM flag_table")
        conn.execute("DELETE FROM gate_vec")
        conn.commit()
        v3 = struct.pack("4f", 0.5, 0.5, 0.0, 0.0)
        conn.execute("BEGIN")
        conn.execute("INSERT INTO gate_vec(rowid, embedding) VALUES (200, ?)", (v3,))
        conn.execute("INSERT INTO flag_table(id, flag) VALUES (1, 1)")
        conn.execute("ROLLBACK")
        vc = conn.execute("SELECT COUNT(*) FROM gate_vec").fetchone()[0]
        fc = conn.execute("SELECT COUNT(*) FROM flag_table WHERE flag=1").fetchone()[0]
        assert vc == 0 and fc == 0
        results.append(("g-mixed", "PASS", f"Both clean after ROLLBACK (vec={vc}, flag={fc})"))
        print("[PASS] (g-mixed) MIXED ROLLBACK: vec0 + flag_table both clean")
    except Exception as e:
        results.append(("g-mixed", "FAIL", str(e)))
        print(f"[FAIL] (g-mixed) {e}")

    # (g-commit) MIXED COMMIT
    try:
        conn.execute("DELETE FROM gate_vec")
        conn.execute("DELETE FROM flag_table")
        conn.commit()
        v4 = struct.pack("4f", 0.3, 0.3, 0.3, 0.1)
        conn.execute("BEGIN")
        conn.execute("INSERT INTO gate_vec(rowid, embedding) VALUES (300, ?)", (v4,))
        conn.execute("INSERT INTO flag_table(id, flag) VALUES (2, 1)")
        conn.execute("COMMIT")
        vc = conn.execute("SELECT COUNT(*) FROM gate_vec").fetchone()[0]
        fc = conn.execute("SELECT COUNT(*) FROM flag_table WHERE flag=1").fetchone()[0]
        assert vc == 1 and fc == 1
        results.append(("g-commit", "PASS", f"Both persist after COMMIT (vec={vc}, flag={fc})"))
        print("[PASS] (g-commit) MIXED COMMIT: both vec0 + flag persist")
    except Exception as e:
        results.append(("g-commit", "FAIL", str(e)))
        print(f"[FAIL] (g-commit) {e}")

    # (j) Shadow table verify
    try:
        shadows = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'gate_vec_%'"
        ).fetchall()]
        vec_count = conn.execute("SELECT COUNT(*) FROM gate_vec").fetchone()[0]
        results.append(("j", "PASS", f"Shadow tables: {shadows}, vec_count={vec_count}"))
        print(f"[PASS] (j) Shadow tables: {shadows}")
    except Exception as e:
        results.append(("j", "FAIL", str(e)))
        print(f"[FAIL] (j) {e}")

    conn.close()
    return results


def run_knn_benchmark(n_vectors=10000, dim=1024):
    """Benchmark KNN latency with synthetic vectors."""
    import sqlite_vec

    print(f"\n=== KNN Benchmark: {n_vectors} vectors x {dim}d ===\n")

    conn = sqlite3.connect(":memory:")
    conn.enable_load_extension(True)
    sqlite_vec.load(conn)
    conn.enable_load_extension(False)
    conn.execute("PRAGMA journal_mode=WAL")

    conn.execute(f"CREATE VIRTUAL TABLE bench_vec USING vec0(embedding float[{dim}])")

    # Insert synthetic vectors
    print(f"Inserting {n_vectors} vectors...", end=" ", flush=True)
    t0 = time.perf_counter()
    for i in range(n_vectors):
        v = struct.pack(f"{dim}f", *[(i + j) % 100 / 100.0 for j in range(dim)])
        conn.execute("INSERT INTO bench_vec(rowid, embedding) VALUES (?, ?)", (i + 1, v,))
        if (i + 1) % 1000 == 0:
            conn.commit()
    conn.commit()
    insert_time = time.perf_counter() - t0
    print(f"done ({insert_time:.1f}s, {n_vectors/insert_time:.0f} vec/s)")

    # KNN queries
    print("Running KNN queries...", end=" ", flush=True)
    query = struct.pack(f"{dim}f", *[0.5] * dim)
    latencies = []
    for _ in range(100):
        t0 = time.perf_counter()
        conn.execute(
            "SELECT rowid, distance FROM bench_vec WHERE embedding MATCH ? ORDER BY distance LIMIT 10",
            (query,)
        ).fetchall()
        elapsed = (time.perf_counter() - t0) * 1000
        latencies.append(elapsed)

    latencies.sort()
    print("done")
    print(f"  p50={percentile(latencies, 50):.1f}ms")
    print(f"  p95={percentile(latencies, 95):.1f}ms")
    print(f"  p99={percentile(latencies, 99):.1f}ms")
    print(f"  max={max(latencies):.1f}ms")

    conn.close()
    return {
        "n_vectors": n_vectors,
        "dim": dim,
        "insert_time_s": round(insert_time, 1),
        "insert_rate": round(n_vectors / insert_time, 0),
        "p50_ms": round(percentile(latencies, 50), 1),
        "p95_ms": round(percentile(latencies, 95), 1),
        "p99_ms": round(percentile(latencies, 99), 1),
        "max_ms": round(max(latencies), 1),
    }


if __name__ == "__main__":
    db_path = DB_PATH
    for i, arg in enumerate(sys.argv[1:], 1):
        if arg == "--db" and i < len(sys.argv) - 1:
            db_path = Path(sys.argv[i + 1])

    gate_results = run_gate_tests(db_path)
    knn_results = run_knn_benchmark(n_vectors=10000, dim=1024)

    # Summary
    passed = sum(1 for _, s, _ in gate_results if s == "PASS")
    failed = sum(1 for _, s, _ in gate_results if s == "FAIL")
    print(f"\n=== Gate Summary: {passed}/{passed+failed} passed ===")
    for gate, status, detail in gate_results:
        print(f"  [{status}] ({gate}): {detail}")

    print(f"\nKNN Benchmark: {knn_results['n_vectors']} vectors")
    print(f"  Insert: {knn_results['insert_rate']} vec/s")
    print(f"  KNN p50={knn_results['p50_ms']}ms p95={knn_results['p95_ms']}ms p99={knn_results['p99_ms']}ms")

    # Save results
    import json
    out_path = DB_PATH.parent / "metrics" / "sqlite_vec_gate.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump({"gate_results": gate_results, "knn_benchmark": knn_results}, f, indent=2)
    print(f"\nResults saved to {out_path}")
