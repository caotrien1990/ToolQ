"""Regression tests for the P0 pool-mode gate (CLM_POOL_MODE).

Background: the 2026-08-10 deterministic re-bucket of 73 N1 misses showed
C_pool_cutoff = 41 / 56%. Gold chunks were present in rrf_fused but were
evicted from the rerank pool because the pool was constructed in channel
baseline order (fts -> semantic -> schema -> hash_vector) plus a sparse
reserve, not in rrf_fused order. The fix gates pool admission on
CLM_POOL_MODE: default "rrf" (pool = deduplicated rrf_fused[:30] with
backfill from the legacy channel union only when the fused list is short),
"legacy" restores the pre-fix channel-order + sparse reserve behaviour for
one-step rollback.

These tests pin both modes and the deterministic bound/dedup guarantees so
a future refactor cannot silently flip the default or drop the gold chunk
again.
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
        "routes_read_pool_mode_test", BIN / "clm_lib" / "routes_read.py"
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


def _run_pool(
    monkeypatch,
    *,
    fts=(),
    semantic=(),
    schema=(),
    hash_vector=(),
    sparse=(),
    fused_order=None,
    pool_mode=None,
    sparse_enabled=True,
    top_k=30,
    candidate_k=100,
):
    """Drive _hybrid_retrieve with stub channels and capture the rerank pool.

    ``fused_order`` lets a test pin the exact rrf_fused ordering independent of
    the per-channel inputs; when None we fall through to the production
    rrf_fuse implementation via a pass-through shim that concatenates groups.
    """
    mod = _routes()
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "1" if sparse_enabled else "0")
    if pool_mode is None:
        monkeypatch.delenv("CLM_POOL_MODE", raising=False)
    else:
        monkeypatch.setenv("CLM_POOL_MODE", pool_mode)
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: list(schema), raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_: list(fts), raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_: list(hash_vector), raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_: (list(semantic), None))
    monkeypatch.setattr(mod, "sparse_query", lambda *_a, **_k: (list(sparse), None), raising=False)
    monkeypatch.setattr(mod, "filter_hits_by_zone", lambda _c, h, _z, _s: h, raising=False)
    monkeypatch.setattr(mod, "_finalize_hit_ranking", lambda h, _q, k: h[:k], raising=False)
    monkeypatch.setattr(mod, "_read_rerank_cache", lambda *_: ({}, "cache_miss"))

    import clm_lib.embed as embed

    if fused_order is None:
        # Pass-through shim: concatenates groups in label order so the
        # rrf_fused view is deterministic given the channel inputs. The real
        # rrf_fuse is exercised separately; here we only care about the pool.
        monkeypatch.setattr(
            embed,
            "rrf_fuse",
            lambda *groups, **_kw: [h for group in groups for h in group],
        )
    else:
        # Return exactly the caller-specified fused ordering. rrf_fuse's
        # contract (one row per chunk id, fused-rank desc) is the input this
        # pool builder assumes, so test data must already satisfy it.
        monkeypatch.setattr(embed, "rrf_fuse", lambda *groups, **_kw: list(fused_order))

    # Install a fake clm_lib.rerank module through sys.modules so the lazy
    # `from clm_lib.rerank import rerank` inside _hybrid_retrieve resolves to
    # OUR capture stub even if a previous test left residue on the clm_lib
    # parent package (test_ws1_rerank_cache_read does
    # `sys.modules["clm_lib"].rerank = fake`, which monkeypatch cannot undo
    # and which otherwise shadows this import).
    captured: dict[str, list[int]] = {}

    def capture_pool(_query, docs, top_n=None, timeout=None):
        captured["ids"] = [int(doc.removeprefix("doc-")) for doc in docs]
        return [(i, float(len(docs) - i)) for i in range(len(docs))]

    fake_rerank_mod = type(sys)("clm_lib.rerank")
    fake_rerank_mod.rerank = capture_pool
    fake_rerank_mod._last_error = None
    monkeypatch.setitem(sys.modules, "clm_lib.rerank", fake_rerank_mod)
    # Also keep the parent-package attribute in sync so neither import path
    # (`import clm_lib.rerank` nor `from clm_lib import rerank`) can leak the
    # stale residue into this test.
    if "clm_lib" in sys.modules:
        monkeypatch.setattr(sys.modules["clm_lib"], "rerank", fake_rerank_mod, raising=False)

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER, chunk_text TEXT, point_id INTEGER)")
    all_ids: set[int] = set()
    for hit in [*fts, *semantic, *schema, *hash_vector, *sparse, *(fused_order or [])]:
        try:
            all_ids.add(int(hit["id"]))
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    conn.executemany(
        "INSERT INTO rag_chunks(id, chunk_text, point_id) VALUES(?,?,NULL)",
        [(cid, f"doc-{cid}") for cid in all_ids],
    )
    trace: dict = {}
    out = mod._hybrid_retrieve(conn, "q", top_k, [], None, candidate_k, trace)
    return captured.get("ids", []), out, trace


# --- legacy mode regression (behaviour must remain byte-identical) ----------


def test_legacy_mode_preserves_channel_order_and_sparse_reserve(monkeypatch):
    """Legacy pool = 25 baseline head + 5 sparse admitted + baseline tail."""
    semantic = [_hit(i, "semantic") for i in range(1, 51)]
    sparse = [_hit(999, "sparse", 9.0)]
    pool, out, trace = _run_pool(
        monkeypatch, semantic=semantic, sparse=sparse, pool_mode="legacy",
    )
    assert pool == [*range(1, 26), 999, *range(26, 30)]
    assert trace["pool_mode"] == "legacy"
    assert trace["sparse_admission"]["pool_mode"] == "legacy"
    assert trace["sparse_admission"]["sparse_only_admitted"] == 1


def test_legacy_mode_sparse_off_matches_pre_reservation_behaviour(monkeypatch):
    """With CLM_SPARSE=0 the legacy pool is the channel-order top-30, no reserve."""
    fts = [_hit(i) for i in range(1, 21)]
    semantic = [_hit(i, "semantic") for i in range(11, 51)]
    pool, _out, trace = _run_pool(
        monkeypatch, fts=fts, semantic=semantic, pool_mode="legacy",
        sparse_enabled=False,
    )
    assert pool == list(range(1, 31))
    # sparse_admission is only emitted when CLM_SPARSE=1; with it off and the
    # legacy branch active the key must be absent (regression vs prior fix).
    assert "sparse_admission" not in trace


# --- rrf mode: pool is rrf_fused[:30] ---------------------------------------


def test_rrf_mode_pool_is_fused_top30_not_channel_order(monkeypatch):
    """P0 regression: gold at rrf_fused rank 0 must enter the pool even when
    the channel baseline order would push it past rank 30."""
    # 40 fts hits occupy the legacy baseline head. The gold chunk only appears
    # in semantic at low rank and would never make the legacy pool, but the
    # fused list puts it first.
    fts = [_hit(i, "fts") for i in range(1, 41)]
    gold = _hit(174, "semantic", 0.001)
    fused = [gold] + fts[:29]
    pool, out, trace = _run_pool(
        monkeypatch, fts=fts, semantic=[gold], fused_order=fused, pool_mode="rrf",
    )
    assert trace["pool_mode"] == "rrf"
    assert pool[0] == 174, f"gold must head the rrf pool, got {pool[:5]}"
    assert 174 in pool
    assert len(pool) == 30


def test_rrf_mode_qid_174_gold_at_fused_pos0_is_admitted(monkeypatch):
    """Direct qid=174 regression: gold rrf_fused pos 0 -> in rerank_input."""
    # Build a realistic many-channel mix where the legacy baseline order would
    # bury the gold under 30 fts/semantic occupants.
    fts = [_hit(i, "fts", 5.0 - i * 0.01) for i in range(1, 25)]
    semantic = [_hit(i, "semantic", 4.0 - i * 0.01) for i in range(25, 45)]
    gold = _hit(174, "schema", 0.5)
    # rrf_fuse would put gold first when it is the only chunk with cross-channel
    # support; simulate that by injecting it at fused rank 0.
    fused = [gold] + fts + semantic[: 30 - 1 - len(fts)]
    pool, out, trace = _run_pool(
        monkeypatch,
        fts=fts,
        semantic=semantic,
        schema=[gold],
        fused_order=fused,
        pool_mode="rrf",
    )
    assert pool[0] == 174
    assert trace["pool_mode"] == "rrf"


def test_rrf_mode_is_default_when_env_missing(monkeypatch):
    """No CLM_POOL_MODE in env -> rrf mode (the P0 fix is on by default)."""
    fts = [_hit(i, "fts") for i in range(1, 41)]
    gold = _hit(777, "semantic")
    fused = [gold] + fts[:29]
    pool, _out, trace = _run_pool(
        monkeypatch, fts=fts, semantic=[gold], fused_order=fused, pool_mode=None,
    )
    assert trace["pool_mode"] == "rrf"
    assert pool[0] == 777


def test_rrf_mode_unknown_value_falls_back_to_rrf(monkeypatch):
    """Defensive: an unrecognised CLM_POOL_MODE value must not silently enable
    the legacy path; default to the new (fixed) behaviour."""
    fts = [_hit(i, "fts") for i in range(1, 41)]
    gold = _hit(888, "semantic")
    fused = [gold] + fts[:29]
    pool, _out, trace = _run_pool(
        monkeypatch, fts=fts, semantic=[gold], fused_order=fused, pool_mode="bogus",
    )
    assert trace["pool_mode"] == "rrf"
    assert pool[0] == 888


# --- rrf mode: dedup, backfill, determinism ---------------------------------


def test_rrf_mode_pool_is_deduplicated(monkeypatch):
    """The pool must never carry the same chunk id twice, even if a malicious
    upstream shim handed us duplicates inside rrf_fused (violating the rrf_fuse
    contract)."""
    dup = _hit(11, "fts", 2.0)
    # Fused head: id 11 twice (contract violation) followed by 20..44 (25 ids)
    # = 27 raw entries, 26 unique ids. fts baseline covers 11..50.
    fused = [dup, dict(dup), *[_hit(i, "fts") for i in range(20, 45)]]
    fts = [dup, *[_hit(i, "fts") for i in range(20, 51)]]
    pool, _out, trace = _run_pool(
        monkeypatch, fts=fts, fused_order=fused, pool_mode="rrf",
    )
    assert len(pool) == len(set(pool)), f"pool must be dedup'd, got {pool}"
    assert pool.count(11) == 1
    # After dedup the fused head contributes 26 unique ids; backfill pulls
    # baseline ids 45..48 to fill the remaining 4 slots.
    assert len(pool) == 30
    assert pool[:3] == [11, 20, 21]


def test_rrf_mode_backfills_from_legacy_when_fused_short(monkeypatch):
    """When rrf_fused has < 30 rows the pool is topped up from the legacy
    channel union in baseline order, never replacing an rrf_fused occupant."""
    sparse = [_hit(999, "sparse", 9.0)]
    # Only 5 fused entries (e.g. tiny corpus); the rest of the pool must come
    # from the channel baseline union.
    fused = [_hit(i, "fts") for i in range(1, 6)]
    fts = [_hit(i, "fts") for i in range(1, 51)]
    pool, _out, trace = _run_pool(
        monkeypatch, fts=fts, sparse=sparse, fused_order=fused, pool_mode="rrf",
    )
    assert len(pool) == 30
    # Fused head must be preserved exactly.
    assert pool[:5] == [1, 2, 3, 4, 5]
    # Backfill pulls from baseline_pool (fts ids 6..30) skipping ids already
    # present; sparse is not admitted under rrf mode (no reserve).
    assert 999 not in pool
    assert pool[5:] == list(range(6, 31))


def test_rrf_mode_backfill_does_not_duplicate_fused_ids(monkeypatch):
    """Backfill must skip any baseline id that is already inside rrf_fused."""
    fused = [_hit(i, "fts") for i in range(1, 11)]
    fts = [_hit(i, "fts") for i in range(1, 51)]
    pool, _out, _trace = _run_pool(
        monkeypatch, fts=fts, fused_order=fused, pool_mode="rrf",
    )
    assert len(pool) == 30
    assert len(pool) == len(set(pool))
    # Head is fused (1..10); tail is baseline continuation starting at 11.
    assert pool[:10] == list(range(1, 11))
    assert pool[10:] == list(range(11, 31))


def test_rrf_mode_pool_is_bounded_and_deterministic(monkeypatch):
    """Pool size <= 30 and identical across two runs with the same inputs."""
    fts = [_hit(i, "fts", 1.0 + i * 0.001) for i in range(1, 60)]
    semantic = [_hit(i, "semantic", 0.5 + i * 0.001) for i in range(30, 90)]
    fused = fts + semantic  # 89 entries, > 30
    first, _out1, _trace1 = _run_pool(
        monkeypatch, fts=fts, semantic=semantic, fused_order=fused, pool_mode="rrf",
    )
    second, _out2, _trace2 = _run_pool(
        monkeypatch, fts=fts, semantic=semantic, fused_order=fused, pool_mode="rrf",
    )
    assert first == second
    assert len(first) == 30
    assert len(set(first)) == 30


def test_rrf_mode_sparse_admission_telemetry_is_emitted_without_reserve(
    monkeypatch,
):
    """CLM_SPARSE=1 still routes sparse through candidate-gen/RRF, but under
    rrf mode no head-of-pool reserve is granted. sparse_admission must report
    retrieved count and pool presence honestly."""
    # 28 fts + 2 sparse = exactly 30 fused entries; both sparse ids fit in pool.
    fts = [_hit(i, "fts") for i in range(1, 29)]
    sparse = [_hit(500, "sparse", 100.0), _hit(501, "sparse", 99.0)]
    fused = fts + sparse
    pool, _out, trace = _run_pool(
        monkeypatch, fts=fts, sparse=sparse, fused_order=fused, pool_mode="rrf",
    )
    admission = trace["sparse_admission"]
    assert admission["pool_mode"] == "rrf"
    assert admission["retrieved"] == 2
    assert admission["sparse_only_admitted"] == 0
    assert admission["baseline_displacement"] == 0
    # Both sparse ids ended up inside the 30-pool because they sat inside
    # rrf_fused[:30]; no reserve was consumed.
    assert admission["sparse_in_pool"] == 2
    assert 500 in pool and 501 in pool
