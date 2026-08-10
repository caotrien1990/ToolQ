"""Regression tests for the P1a candidate-depth gate (CLM_CAND_DEPTH).

Background: the 2026-08-10 P0 pool fix (rerank pool = rrf_fused[:30]) lifted
recall@5 0.583 -> 0.714 but left B_rrf_cut = 11 deterministic misses. In each
the gold chunk sat at mid-rank (~11-40) inside exactly ONE channel (usually
sparse or hash_vector) and was evicted from rrf_fused: RRF k=60 + weighted
fusion + top_k=candidate_k=50 filled the fused list with higher-ranked docs
from the other channels before the gold's RRF score could place.

The fix gates candidate depth on CLM_CAND_DEPTH: default "0" is byte-identical
to P0 (candidate_k stays at the CLM_QUERY_CANDIDATE_K default, 50); "1" doubles
the per-channel AND fused depth (50 -> 100, still capped at 200) so a mid-rank
gold can enter rrf_fused. The rerank pool bound (_RERANK_TOPN=30) and the
served top_k are unchanged.

These tests pin (a) OFF parity, (b) ON doubling with the 200 cap, and (c) that
a mid-rank gold excluded from rrf_fused at candidate_k=50 is admitted at
candidate_k=100 while the rerank pool stays bounded at 30.
"""
from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None


def _routes():
    spec = importlib.util.spec_from_file_location(
        "routes_read_cand_depth_test", BIN / "clm_lib" / "routes_read.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _hit(cid, source="fts", score=1.0):
    return {
        "id": cid,
        "raw_turn_id": cid,
        "score": score,
        "source": source,
        "writer": "w",
        "project": "p",
        "subject": "s",
        "subtopic": "t",
        "snippet": f"doc-{cid}",
        "source_ref": "x:1",
        "mood": "neutral",
        "priority": 1,
    }


# --- _scoped_candidate_limit gate ------------------------------------------


def test_cand_depth_off_preserves_p0_default(monkeypatch):
    """Feature OFF (flag unset or "0") must be byte-identical to P0: the
    unscoped candidate bound stays at the CLM_QUERY_CANDIDATE_K default (50)."""
    mod = _routes()
    monkeypatch.delenv("CLM_CAND_DEPTH", raising=False)
    monkeypatch.delenv("CLM_QUERY_CANDIDATE_K", raising=False)
    conn = sqlite3.connect(":memory:")
    assert mod._scoped_candidate_limit(conn, 5, [], []) == 50
    # Explicit "0" is identical to unset.
    monkeypatch.setenv("CLM_CAND_DEPTH", "0")
    assert mod._scoped_candidate_limit(conn, 5, [], []) == 50


def test_cand_depth_on_doubles_candidate_k(monkeypatch):
    """Feature ON doubles the unscoped candidate bound (50 -> 100)."""
    mod = _routes()
    monkeypatch.delenv("CLM_QUERY_CANDIDATE_K", raising=False)
    monkeypatch.setenv("CLM_CAND_DEPTH", "1")
    conn = sqlite3.connect(":memory:")
    assert mod._scoped_candidate_limit(conn, 5, [], []) == 100


def test_cand_depth_respects_200_cap_and_configured_base(monkeypatch):
    """Doubling is applied to the configured base and still capped at 200 so an
    already-large CLM_QUERY_CANDIDATE_K cannot exceed the hard ceiling."""
    mod = _routes()
    conn = sqlite3.connect(":memory:")
    monkeypatch.setenv("CLM_QUERY_CANDIDATE_K", "80")
    monkeypatch.setenv("CLM_CAND_DEPTH", "1")
    assert mod._scoped_candidate_limit(conn, 5, [], []) == 160
    # 150 * 2 = 300 -> capped at 200.
    monkeypatch.setenv("CLM_QUERY_CANDIDATE_K", "150")
    assert mod._scoped_candidate_limit(conn, 5, [], []) == 200


def test_cand_depth_does_not_change_scoped_search(monkeypatch):
    """Scoped (zone/subzone) search bounds to the live chunk count and is NOT
    affected by CLM_CAND_DEPTH; only the unscoped candidate pool deepens."""
    mod = _routes()
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, deleted_at TEXT)")
    conn.executemany(
        "INSERT INTO rag_chunks(id,deleted_at) VALUES(?,NULL)",
        [(idx,) for idx in range(1, 21)],
    )
    monkeypatch.setenv("CLM_CAND_DEPTH", "1")
    assert mod._scoped_candidate_limit(conn, 3, ["Z1"], []) == 20


# --- B_rrf_cut behaviour via _hybrid_retrieve -------------------------------


def _run_rrf_fused(monkeypatch, *, sparse, hash_vector, fts, semantic, candidate_k):
    """Drive _hybrid_retrieve with the REAL rrf_fuse and capture rrf_fused.

    Unlike test_pool_mode (which stubs the fused ordering to isolate the pool),
    here we need the actual RRF fusion so the test exercises the very k=60 /
    top_k=candidate_k cutoff that evicted the gold. Only the per-channel search
    functions are stubbed to deterministic inputs.
    """
    mod = _routes()
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "1")
    monkeypatch.setenv("CLM_BENCH_TRACE", "1")
    monkeypatch.delenv("CLM_POOL_MODE", raising=False)
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_a, **_k: list(fts), raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_a, **_k: list(hash_vector), raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_a, **_k: (list(semantic), None))
    monkeypatch.setattr(mod, "sparse_query", lambda *_a, **_k: (list(sparse), None), raising=False)
    monkeypatch.setattr(mod, "filter_hits_by_zone", lambda _c, h, _z, _s: h, raising=False)
    monkeypatch.setattr(mod, "_finalize_hit_ranking", lambda h, _q, k: h[:k], raising=False)
    monkeypatch.setattr(mod, "_read_rerank_cache", lambda *_: ({}, "cache_miss"))

    captured: dict[str, list[int]] = {}

    def capture_pool(_query, docs, top_n=None, timeout=None):
        captured["ids"] = [int(d.removeprefix("doc-")) for d in docs]
        return [(i, float(len(docs) - i)) for i in range(len(docs))]

    fake_rerank_mod = type(sys)("clm_lib.rerank")
    fake_rerank_mod.rerank = capture_pool
    fake_rerank_mod._last_error = None
    monkeypatch.setitem(sys.modules, "clm_lib.rerank", fake_rerank_mod)
    if "clm_lib" in sys.modules:
        monkeypatch.setattr(sys.modules["clm_lib"], "rerank", fake_rerank_mod, raising=False)

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER, chunk_text TEXT, point_id INTEGER)")
    all_ids = {
        int(h["id"])
        for h in [*fts, *semantic, *hash_vector, *sparse]
        if isinstance(h, dict)
    }
    conn.executemany(
        "INSERT INTO rag_chunks(id, chunk_text, point_id) VALUES(?,?,NULL)",
        [(cid, f"doc-{cid}") for cid in all_ids],
    )
    trace: dict = {}
    mod._hybrid_retrieve(conn, "q", 5, [], None, candidate_k, trace)
    return trace, captured.get("ids", [])


def _mid_rank_gold_corpus():
    """Gold at sparse rank 11; the other channels contribute 50 higher-ranked
    docs each so the gold's weighted RRF score (0.9/(60+11) = 0.0127) loses to
    their rank-1 contributions (1.0/61 = 0.0164). At fused top_k=50 the 150
    higher contributions from the three non-sparse channels fill the fused list
    before the gold places, so the gold is cut; at top_k=100 there is room for
    the gold to enter rrf_fused."""
    gold = _hit(500, "sparse", 0.05)
    sparse = [_hit(600 + i, "sparse", 0.9 - i * 0.01) for i in range(10)] + [gold]
    # 50 distinct high-scoring docs per non-sparse channel, all disjoint ids.
    fts = [_hit(1 + i, "fts", 0.95 - i * 0.001) for i in range(50)]
    semantic = [_hit(100 + i, "semantic", 0.94 - i * 0.001) for i in range(50)]
    hash_vector = [_hit(200 + i, "hash_vector", 0.93 - i * 0.001) for i in range(50)]
    return gold, sparse, hash_vector, fts, semantic


def test_gold_evicted_at_candidate_k_50_admitted_at_100(monkeypatch):
    """B_rrf_cut mechanism: with the REAL rrf_fuse, a gold at sparse rank 11 is
    absent from rrf_fused at candidate_k=50 (the P0 miss) but present in
    rrf_fused once depth doubles to 100 (the P1a fix). The rerank pool bound
    (_RERANK_TOPN=30) must hold under the deeper pool."""
    gold, sparse, hash_vector, fts, semantic = _mid_rank_gold_corpus()
    trace50, pool50 = _run_rrf_fused(
        monkeypatch, sparse=sparse, hash_vector=hash_vector,
        fts=fts, semantic=semantic, candidate_k=50,
    )
    fused50 = (trace50.get("bench") or {}).get("rrf_fused", [])
    assert 500 not in fused50, f"gold should be cut at k=50, fused[:5]={fused50[:5]}"

    trace100, pool100 = _run_rrf_fused(
        monkeypatch, sparse=sparse, hash_vector=hash_vector,
        fts=fts, semantic=semantic, candidate_k=100,
    )
    fused100 = (trace100.get("bench") or {}).get("rrf_fused", [])
    assert 500 in fused100, "gold must enter rrf_fused once depth doubles to 100"
    # The fused list is deeper but the rerank pool bound is unchanged (<=30).
    assert len(fused100) <= 100
    assert len(pool100) <= 30
