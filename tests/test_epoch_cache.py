"""Isolated tests for 3.9/3.11 epoch cache keys."""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib import epoch_cache as ec  # noqa: E402


def test_bump_in_same_transaction_rollback():
    conn = sqlite3.connect(":memory:")
    ec.apply_schema(conn)
    conn.execute("BEGIN")
    conn.execute("CREATE TABLE t(x INT)")
    conn.execute("INSERT INTO t VALUES(1)")
    epoch = ec.bump_corpus_epoch(conn, "ingest", "2026-09-04T00:00:00Z")
    assert epoch == 1
    conn.execute("ROLLBACK")
    assert ec.current_epochs(conn)["corpus_epoch"] == 0
    conn.close()


def test_backfill_does_not_use_corpus_bump():
    conn = sqlite3.connect(":memory:")
    ec.apply_schema(conn)
    assert ec.bump_vector_index_epoch(conn, "p5", "t", 0) is None
    assert ec.bump_vector_index_epoch(conn, "p5", "t", 3) == 1
    assert ec.current_epochs(conn)["corpus_epoch"] == 0
    conn.close()


def test_cache_key_zone_norm_and_policy():
    a = ec.cache_key("  Hello   World ", zone=" ToolQ ", planner_class="prose",
                     source_weight_snapshot="s", corpus_epoch=1, vector_index_epoch=2,
                     retrieval_policy_version=1)
    b = ec.cache_key("hello world", zone="toolq", planner_class="prose",
                     source_weight_snapshot="s", corpus_epoch=1, vector_index_epoch=2,
                     retrieval_policy_version=1)
    assert a == b
    c = ec.cache_key("hello world", zone="toola", planner_class="prose",
                     source_weight_snapshot="s", corpus_epoch=1, vector_index_epoch=2,
                     retrieval_policy_version=1)
    assert a[1] != c[1]
    d = ec.cache_key("hello world", zone="toolq", planner_class="prose",
                     source_weight_snapshot="s", corpus_epoch=2, vector_index_epoch=2,
                     retrieval_policy_version=1)
    assert a[2] != d[2]


def test_policy_file_version_at_least_one():
    assert ec.load_policy_version() >= 1
