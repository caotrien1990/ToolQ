#!/usr/bin/env python3
"""Tests for clm_golden_recall — runs against backup DB copy."""

from __future__ import annotations

import json
import math
import sqlite3
import sys
from pathlib import Path

TOOLQ_BIN = Path(r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\bin")
TOOLQ_ROOT = TOOLQ_BIN.parent
BACKUP_DB = TOOLQ_ROOT / r"backups\devine_cp01_20260701\librarian_cp01.db"

sys.path.insert(0, str(TOOLQ_BIN))

import clm_golden_recall as G
import py_compile


def test_py_compile() -> None:
    py_compile.compile(str(TOOLQ_BIN / "clm_golden_recall.py"), doraise=True)
    print("  PASS py_compile")


def test_metric_functions() -> None:
    # relevant at rank 1 -> recall@5=1, mrr=1, ndcg=1
    assert G.recall_at_k([101, 202, 303], {101}, 5) == 1.0
    assert G.ndcg_at_k([101, 202, 303], {101}, 5) == 1.0
    assert G.mrr_at_k([101, 202, 303], {101}, 5) == 1.0

    # relevant at rank 6 (outside k=5) -> recall@5=0
    assert G.recall_at_k([1, 2, 3, 4, 5, 99], {99}, 5) == 0.0
    assert G.recall_at_k([1, 2, 3, 4, 5, 99], {99}, 10) == 1.0

    # nDCG at rank 3 = 1/log2(4) = 0.5
    expected = 1.0 / math.log2(4)
    assert abs(G.ndcg_at_k([10, 20, 30], {30}, 5) - expected) < 1e-9

    print("  PASS metric_functions")


def test_build_golden_set() -> None:
    conn = sqlite3.connect(str(BACKUP_DB))
    conn.row_factory = sqlite3.Row
    G.init_golden_table(conn)
    conn.execute(f"DELETE FROM {G.GOLDEN_TABLE}")

    n_eligible = conn.execute("""
        SELECT COUNT(DISTINCT dp.id)
        FROM distilled_points dp
        JOIN vector_chunks_v2 vc ON vc.point_id = dp.id
        WHERE dp.qwen_verify_status = 'semantic_verified'
    """).fetchone()[0]

    result = G.build_golden_set(conn, n=50, seed=42)
    assert result["built"] == n_eligible, f"built {result['built']} != eligible {n_eligible}"

    count = conn.execute(f"SELECT COUNT(*) FROM {G.GOLDEN_TABLE}").fetchone()[0]
    assert count == n_eligible, f"got {count} rows, expected {n_eligible}"

    conn.close()
    print("  PASS build_golden_set")


def test_idempotent_build() -> None:
    conn = sqlite3.connect(str(BACKUP_DB))
    conn.row_factory = sqlite3.Row
    G.init_golden_table(conn)
    conn.execute(f"DELETE FROM {G.GOLDEN_TABLE}")

    G.build_golden_set(conn, n=50, seed=42)
    n1 = conn.execute(f"SELECT COUNT(*) FROM {G.GOLDEN_TABLE}").fetchone()[0]

    G.build_golden_set(conn, n=50, seed=42)
    n2 = conn.execute(f"SELECT COUNT(*) FROM {G.GOLDEN_TABLE}").fetchone()[0]

    assert n1 == n2, f"idempotent fail: before={n1} after={n2}"
    conn.close()
    print("  PASS idempotent_build")


def test_run_benchmark() -> None:
    conn = sqlite3.connect(str(BACKUP_DB))
    conn.row_factory = sqlite3.Row
    G.init_golden_table(conn)
    conn.execute(f"DELETE FROM {G.GOLDEN_TABLE}")
    G.build_golden_set(conn, n=50, seed=42)

    result = G.run_benchmark(conn, k=5)
    expected = {"recall_at_5", "recall_at_10", "ndcg_at_5", "mrr_at_5", "n_queries"}
    assert expected.issubset(result.keys()), f"missing {expected - result.keys()}"
    assert result["n_queries"] > 0

    conn.close()
    print("  PASS run_benchmark")


def main() -> int:
    tests = [
        test_py_compile,
        test_metric_functions,
        test_build_golden_set,
        test_idempotent_build,
        test_run_benchmark,
    ]
    passed = 0
    failed = 0
    for t in tests:
        try:
            t()
            passed += 1
        except Exception as e:
            print(f"  FAIL {t.__name__}: {e}")
            failed += 1

    total = passed + failed
    print(f"\n{'='*40}")
    print(f"  {passed}/{total} tests passed")
    if failed:
        print(f"  {failed} FAILURES")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
