"""Regression tests for the P1b Lever A (CLM_POOL_SIZE) + Lever B
(CLM_RERANK_BORDER) gates on bin/clm_lib/routes_read.py.

Background: after P0 (pool = rrf_fused[:30]) recall lifted 0.583 -> 0.714;
after P1a (CLM_CAND_DEPTH) recall lifted to 0.726. The 2026-08-10 P1b
re-bucket showed two remaining deterministic miss families:

  C_pool_cutoff = 12  -- gold inside rrf_fused at rank 31-88, cut by the
                         pool-30 bound. Fixed by Lever A: CLM_POOL_SIZE=50
                         widens the rerank pool so a gold at fused rank
                         31-50 enters the reranker. Default "30" is
                         byte-identical to P1a.
  D_rank_gt5     = 13 -- in 8/13 the gold sat at pool (rrf_fused) rank 6-10
                         but the online reranker did not promote it into
                         the served top-5. Fixed by Lever B: when
                         CLM_RERANK_BORDER=1, candidates at pool rank
                         6..10 whose rerank position is outside the top-5
                         receive a small additive boost (0.25 down to 0.05)
                         to online_rerank_score, tipping borderline golds
                         across the cutoff without demoting candidates the
                         reranker already placed at rank 1-5 (E protection).

These tests pin (a) OFF parity with P1a, (b) Lever A pool=50 behaviour,
(c) Lever B border boost, (d) served top_k=5 unchanged, (e) pool stays
bounded and deterministic at 50.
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
        "routes_read_p1b_test", BIN / "clm_lib" / "routes_read.py"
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
    pool_size=None,
    rerank_border=None,
    reranker=None,
    top_k=5,
    candidate_k=100,
):
    """Drive _hybrid_retrieve with stub channels and capture the rerank pool.

    ``reranker`` lets a test inject a deterministic online reranker that
    returns a caller-specified (index, score) list so Lever B's border-boost
    logic can be exercised on real reranker output. When None, the default
    capture_pool preserves pool order (identity permutation, descending
    scores).
    """
    mod = _routes()
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "1")
    if pool_mode is None:
        monkeypatch.delenv("CLM_POOL_MODE", raising=False)
    else:
        monkeypatch.setenv("CLM_POOL_MODE", pool_mode)
    if pool_size is None:
        monkeypatch.delenv("CLM_POOL_SIZE", raising=False)
    else:
        monkeypatch.setenv("CLM_POOL_SIZE", pool_size)
    if rerank_border is None:
        monkeypatch.delenv("CLM_RERANK_BORDER", raising=False)
    else:
        monkeypatch.setenv("CLM_RERANK_BORDER", rerank_border)
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: list(schema), raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_: list(fts), raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_: list(hash_vector), raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_: (list(semantic), None))
    monkeypatch.setattr(mod, "sparse_query", lambda *_a, **_k: (list(sparse), None), raising=False)
    monkeypatch.setattr(mod, "filter_hits_by_zone", lambda _c, h, _z, _s: h, raising=False)
    # Sort by online_rerank_score desc (mirroring _finalize_hit_ranking's
    # dominant relevance term) so Lever B's boost effect is observable in
    # the served top-k ordering. Production adds rrf/literal/priority
    # tie-breakers, but for these tests the rerank score dominates.
    def _finalizer(hits, _q, k):
        def _key(h):
            return (
                float(h.get("online_rerank_score") or 0.0),
                float(h.get("rrf_score") or 0.0),
                -int(h.get("id") or 0),
            )
        return sorted(hits, key=_key, reverse=True)[:k]
    monkeypatch.setattr(mod, "_finalize_hit_ranking", _finalizer, raising=False)
    monkeypatch.setattr(mod, "_read_rerank_cache", lambda *_: ({}, "cache_miss"))

    import clm_lib.embed as embed

    if fused_order is None:
        monkeypatch.setattr(
            embed,
            "rrf_fuse",
            lambda *groups, **_kw: [h for group in groups for h in group],
        )
    else:
        monkeypatch.setattr(embed, "rrf_fuse", lambda *groups, **_kw: list(fused_order))

    captured: dict[str, list[int]] = {}

    if reranker is None:
        def capture_pool(_query, docs, top_n=None, timeout=None):
            captured["ids"] = [int(doc.removeprefix("doc-")) for doc in docs]
            return [(i, float(len(docs) - i)) for i in range(len(docs))]
        reranker_impl = capture_pool
    else:
        def reranker_impl(_query, docs, top_n=None, timeout=None):
            captured["ids"] = [int(doc.removeprefix("doc-")) for doc in docs]
            return reranker(len(docs))

    fake_rerank_mod = type(sys)("clm_lib.rerank")
    fake_rerank_mod.rerank = reranker_impl
    fake_rerank_mod._last_error = None
    monkeypatch.setitem(sys.modules, "clm_lib.rerank", fake_rerank_mod)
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



def test_short_unprovenanced_nonempty_hit_is_not_dropped(monkeypatch):
    hit = _hit(1)
    hit.update({
        "raw_turn_id": 0,
        "source_ref": "",
        "subject": "",
        "subtopic": "",
        "snippet": "doc-1",
    })
    pool, out, _trace = _run_pool(
        monkeypatch, fts=[hit], fused_order=[hit], pool_mode="rrf",
    )
    assert pool == [1]
    assert [item["id"] for item in out] == [1]

# --- Lever A: CLM_POOL_SIZE pool bound ---------------------------------------


def test_lever_a_off_preserves_p1a_pool_bound_30(monkeypatch):
    """Feature OFF (env unset OR explicit "30") must be byte-identical to P1a:
    pool is the deduped rrf_fused[:30]."""
    fts = [_hit(i, "fts") for i in range(1, 61)]
    fused = list(fts)
    # env unset
    pool, _out, trace = _run_pool(
        monkeypatch, fts=fts, fused_order=fused, pool_mode="rrf", pool_size=None,
    )
    assert len(pool) == 30
    assert pool == list(range(1, 31))
    # explicit "30" matches unset
    pool2, _out2, _ = _run_pool(
        monkeypatch, fts=fts, fused_order=fused, pool_mode="rrf", pool_size="30",
    )
    assert pool2 == pool


def test_lever_a_unknown_value_falls_back_to_30(monkeypatch):
    """Defensive: an unrecognised CLM_POOL_SIZE value must not silently widen
    the pool; default to the P1a bound of 30."""
    fts = [_hit(i, "fts") for i in range(1, 61)]
    pool, _out, _ = _run_pool(
        monkeypatch, fts=fts, fused_order=list(fts), pool_mode="rrf",
        pool_size="bogus",
    )
    assert len(pool) == 30
    pool2, _out2, _ = _run_pool(
        monkeypatch, fts=fts, fused_order=list(fts), pool_mode="rrf",
        pool_size="100",  # not in the supported {30,50} allowlist
    )
    assert len(pool2) == 30


def test_lever_a_on_widens_pool_to_50(monkeypatch):
    """CLM_POOL_SIZE=50 widens the rerank pool to the deduped rrf_fused[:50]."""
    fts = [_hit(i, "fts") for i in range(1, 71)]
    pool, _out, _ = _run_pool(
        monkeypatch, fts=fts, fused_order=list(fts), pool_mode="rrf",
        pool_size="50",
    )
    assert len(pool) == 50
    assert pool == list(range(1, 51))


def test_lever_a_on_admits_gold_at_fused_rank_31_to_50(monkeypatch):
    """C_pool_cutoff mechanism: with the pool widened to 50 a gold at fused
    rank 40 (outside the P1a pool of 30) enters the reranker input."""
    fts = [_hit(i, "fts") for i in range(1, 61)]  # 60 fts docs for backfill
    gold = _hit(174, "semantic", 0.5)
    # fused places gold at 0-based index 39 (1-based rank 40)
    fused = fts[:39] + [gold] + fts[39:]
    pool, _out, trace = _run_pool(
        monkeypatch, fts=fts, semantic=[gold], fused_order=fused,
        pool_mode="rrf", pool_size="50",
    )
    assert 174 in pool, f"gold must enter the pool at rank 40, got {pool[:5]}..{pool[-5:]}"
    assert pool.index(174) == 39
    assert len(pool) == 50


def test_lever_a_on_pool_bounded_and_deterministic(monkeypatch):
    """At CLM_POOL_SIZE=50 the pool size is <= 50 and identical across two
    runs with the same inputs."""
    fts = [_hit(i, "fts", 1.0 + i * 0.001) for i in range(1, 80)]
    semantic = [_hit(i, "semantic", 0.5 + i * 0.001) for i in range(40, 120)]
    fused = fts + semantic
    first, _o1, _t1 = _run_pool(
        monkeypatch, fts=fts, semantic=semantic, fused_order=fused,
        pool_mode="rrf", pool_size="50",
    )
    second, _o2, _t2 = _run_pool(
        monkeypatch, fts=fts, semantic=semantic, fused_order=fused,
        pool_mode="rrf", pool_size="50",
    )
    assert first == second
    assert len(first) <= 50
    assert len(set(first)) == len(first)


# --- Lever B: CLM_RERANK_BORDER border boost ---------------------------------


def _constant_reranker(score_map):
    """Return a reranker that emits (pool_index, score) pairs for every pool
    doc, with scores pulled from score_map (keyed by pool index)."""
    def _r(n_docs):
        return [(i, float(score_map.get(i, 0.5))) for i in range(n_docs)]
    return _r


def test_lever_b_off_preserves_p1a_no_border_boost(monkeypatch):
    """Feature OFF (env unset OR "0") must be byte-identical to P1a: the
    online_rerank_score field holds exactly what the reranker returned, with
    no border adjustment. Trace must NOT record rerank_border."""
    # 10 pool entries; reranker leaves order identity with score 0.5 everywhere.
    fts = [_hit(i, "fts") for i in range(1, 11)]
    pool, out, trace = _run_pool(
        monkeypatch, fts=fts, fused_order=list(fts), pool_mode="rrf",
        pool_size=None, rerank_border=None,
        reranker=_constant_reranker({i: 0.5 for i in range(10)}),
    )
    assert "rerank_border" not in trace
    # Confirm identity: every candidate's online_rerank_score is exactly 0.5
    for hit in out:
        assert float(hit.get("online_rerank_score")) == 0.5


def test_lever_b_on_boosts_pool_rank_6_to_10_when_reranker_misses(monkeypatch):
    """CLM_RERANK_BORDER=1 adds a rank-decayed boost to candidates whose pool
    rank is 6..10 AND whose reranker position is outside the top-5.

    Setup: 10 pool entries. Reranker assigns score 0.5 to ranks 1-5 (pool
    positions 0-4, rerank pos 1-5 -> NOT eligible for boost because reranker
    already promoted them) and score 0.4 to ranks 6-10 (pool positions 5-9,
    rerank pos 6-10 -> eligible). After the boost:
      pool rank 6  -> 0.4 + 0.25 = 0.65
      pool rank 7  -> 0.4 + 0.20 = 0.60
      pool rank 8  -> 0.4 + 0.15 = 0.55
      pool rank 9  -> 0.4 + 0.10 = 0.50
      pool rank 10 -> 0.4 + 0.05 = 0.45
    With the finalizer sorted by online_rerank_score desc, the boosted
    border candidates outrank the original top-5 and shift the served top-5
    toward the border band -- this is the D-promotion mechanism.
    """
    fts = [_hit(i, "fts") for i in range(1, 11)]
    # Reranker returns pool-order identity, so rerank_pos == pool_index.
    score_map = {i: (0.5 if i < 5 else 0.4) for i in range(10)}
    pool, out, trace = _run_pool(
        monkeypatch, fts=fts, fused_order=list(fts), pool_mode="rrf",
        pool_size=None, rerank_border="1",
        reranker=_constant_reranker(score_map),
        top_k=10,  # surface the whole pool so every boost is observable
    )
    assert trace.get("rerank_border", {}).get("boosted") == 5
    # _finalize_hit_ranking sorts by online_rerank_score desc; recover the
    # per-pool-idx scores via the reranker's identity permutation
    # (online_rerank_pos == pool_index).
    scores_by_pool_idx = {}
    for hit in out:
        pos = int(hit["online_rerank_pos"])
        scores_by_pool_idx[pos] = float(hit["online_rerank_score"])
    # Ranks 1-5 unchanged (reranker already promoted them)
    for i in range(5):
        assert scores_by_pool_idx[i] == 0.5, f"rank {i+1} must NOT be boosted"
    # Ranks 6-10 boosted by the expected decay
    expected = {5: 0.65, 6: 0.60, 7: 0.55, 8: 0.50, 9: 0.45}
    for idx, want in expected.items():
        got = scores_by_pool_idx[idx]
        assert abs(got - want) < 1e-6, f"rank {idx+1} expected {want}, got {got}"


def test_lever_b_on_does_not_demote_reranker_top5(monkeypatch):
    """E protection: candidates the reranker placed at rerank_pos 1-5 must
    NOT receive the border boost, even if their pool rank is 6..10 (i.e. the
    reranker disagreed with the fused order and promoted a border candidate
    into the served band)."""
    # 10 pool entries. Reranker PERMUTES the pool: it places pool_idx 7 (pool
    # rank 8) at rerank_pos 0 (rerank rank 1) and pushes everything else down.
    # Pool rank 8 would be eligible by rank, but its rerank_pos is 1 -> must
    # NOT be boosted.
    fts = [_hit(i, "fts") for i in range(1, 11)]
    # Reranker output: (pool_index, score) — the order of the tuple list sets
    # the rerank_pos (0-based enumeration order in the production code).
    permutation = [7, 0, 1, 2, 3, 4, 5, 6, 8, 9]

    def perm_reranker(n_docs):
        assert n_docs == 10
        return [(idx, 1.0 - pos * 0.05) for pos, idx in enumerate(permutation)]

    pool, out, trace = _run_pool(
        monkeypatch, fts=fts, fused_order=list(fts), pool_mode="rrf",
        pool_size=None, rerank_border="1", reranker=perm_reranker,
        top_k=10,  # surface the whole pool so every boost decision is observable
    )
    # Boosted count: pool ranks 6..10 = pool_idx 5..9. Of those, which have
    # rerank_pos+1 > 5? permutation[0]=7 -> rerank_pos 0 -> NOT boosted.
    # permutation[1..] = 0,1,2,3,4,5,6,8,9 -> rerank_pos 1..9 -> all >5-1=4 ->
    # rerank_pos+1 = 2..10 -> all are outside top-5? rerank_pos 1..4 = rerank
    # rank 2..5 = INSIDE top-5 -> NOT boosted. Only pool_idx in {5..9} whose
    # rerank_pos+1 > 5 get boosted.
    # permutation: pos0=idx7, pos1=idx0, pos2=idx1, pos3=idx2, pos4=idx3,
    #              pos5=idx4, pos6=idx5, pos7=idx6, pos8=idx8, pos9=idx9
    # pool_idx in {5,6,7,8,9} -> rerank positions: idx5->pos6, idx6->pos7,
    # idx7->pos0, idx8->pos8, idx9->pos9. Of those, rerank_pos+1 > 5 means
    # pos >= 5: idx5 (pos6), idx6 (pos7), idx8 (pos8), idx9 (pos9) -> 4 boosted.
    assert trace.get("rerank_border", {}).get("boosted") == 4
    # The candidate the reranker placed at rerank_pos 0 is pool_idx 7 (id 8).
    # Its score must be exactly what the reranker assigned (1.0) with no
    # additive boost.
    boosted_hit = next(h for h in out if int(h["id"]) == 8)
    assert float(boosted_hit["online_rerank_score"]) == 1.0
    assert int(boosted_hit["online_rerank_pos"]) == 0


def test_lever_b_served_top_k_unchanged(monkeypatch):
    """The served top_k must remain 5 regardless of the border-boost gate."""
    fts = [_hit(i, "fts") for i in range(1, 16)]
    pool, out, _ = _run_pool(
        monkeypatch, fts=fts, fused_order=list(fts), pool_mode="rrf",
        pool_size=None, rerank_border="1", top_k=5,
        reranker=_constant_reranker({i: 0.5 for i in range(15)}),
    )
    assert len(out) == 5


def test_lever_a_and_b_together_served_top_k_unchanged(monkeypatch):
    """Combined gates must not change the served top_k=5."""
    fts = [_hit(i, "fts") for i in range(1, 61)]
    pool, out, _ = _run_pool(
        monkeypatch, fts=fts, fused_order=list(fts), pool_mode="rrf",
        pool_size="50", rerank_border="1", top_k=5,
        reranker=_constant_reranker({i: 0.5 for i in range(50)}),
    )
    assert len(pool) == 50
    assert len(out) == 5
