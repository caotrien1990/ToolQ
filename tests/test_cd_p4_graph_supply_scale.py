"""CD-P4 Pha 1 — SCALE / REGRESSION VALIDATION of GRAPH_SUPPLY with REAL anchors.

Scope (HARD): validation only. No production DB, no service, no commit.
This file builds TEMP/in-memory SQLite DBs only, reuses the deterministic
channel-stub pattern from tests/test_cd_p3_graph_supply.py, and drives the
REAL ``routes_read._hybrid_retrieve`` (feature OFF vs feature ON) plus the
pure ``apply_graph_supply`` + ``_finalize_hit_ranking`` composition.

Pha 1 must prove, on a controlled subset carrying real ``anchor_symbol``
values, that enabling CODE_MEMORY_GRAPH_SUPPLY=1 (AND-ed with
CODE_MEMORY_FILTER_ENABLED=1 and a code intent) does NOT:

  (a) break byte-identical behaviour when the feature is OFF (re-confirmed on
      a larger / real-ish corpus, not just the 4-row CD-P3 seed);
  (b) degrade ranking quality / reorder hits in a way that hurts recall —
      the +0.05 boost must only help or be neutral, never push a relevant hit
      DOWN;
  (c) introduce meaningful latency in the retrieval path (the batch anchor
      join + boost must be bounded — measured and reported);
  (d) break fail-open when the anchor column is missing or a DB error occurs.

Additional deliverable: the MONOTONE-SAFETY / boost-magnitude analysis. The
+0.05 additive boost is applied to ``rrf_score`` BEFORE
``_finalize_hit_ranking``. Because ``ranking_score = rrf_score +
online_rerank_score + 0.018*phrases + 0.006*identifiers + 0.015/rerank_rank``,
an additive +0.05 to ``rrf_score`` flows into ``ranking_score`` 1:1. The
analysis below measures whether an anchored LOW-relevance hit can jump ABOVE
an un-anchored HIGH-relevance hit purely because of the boost, and derives
the maximum safe boost magnitude.

Corpus model (real-ish): a single temp DB is seeded with N distilled_points +
rag_chunks across retrieval_class in {code, documentation, conversation,
legacy, mixed}. A controllable FRACTION of the code-class points carry a real
``anchor_symbol`` (simulating a corpus where CD-P2 JIT anchor has PARTIALLY
populated anchors — e.g. 30-70% anchored). Query set is code-intent so both
the CD-P0-A filter and the CD-P3 supply gate fire.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None

# Scale corpus row count (distilled_points == rag_chunks, 1:1). 8k rows is
# non-trivial yet fast enough to keep the focused suite well under a second.
N_POINTS = 8000
# Fraction of CODE-class points that carry a real anchor_symbol (JIT-partial
# population). 0.5 = 50% anchored — squarely inside the 30-70% brief.
ANCHOR_FRACTION = 0.50
# Latency budget: feature-ON minus feature-OFF wall-clock per retrieval must
# stay below this many milliseconds on the scale corpus. Generous headroom —
# the join is a single batched IN() SELECT; see measured numbers in the test.
LATENCY_BUDGET_MS = 50.0
# Code-intent probe queries (fire both the CD-P0-A filter and CD-P3 supply).
CODE_QUERIES = [
    "fix this bug in my_function",
    "refactor the parse_config method",
    "where is handle_request defined",
]


def _load(name: str, rel: str):
    """Load a module fresh from file so monkeypatch.setattr on its globals is
    isolated per-test. Identical loader to the CD-P3 suite."""
    spec = importlib.util.spec_from_file_location(name, BIN / rel)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Scale corpus fixture
# ---------------------------------------------------------------------------

def _build_scale_corpus(n_points: int, anchor_fraction: float):
    """Build an in-memory DB with the production schema and a real-ish corpus.

    Returns (conn, meta) where meta carries:
      chunk_ids        — list[int] of every rag_chunk id (== point ids, 1:1)
      code_chunk_ids   — chunk ids whose point retrieval_class == 'code'
      anchored_chunks  — set[int] of chunk ids whose point has anchor_symbol
      class_by_chunk   — dict[int, str] chunk_id -> retrieval_class

    Class mix is weighted toward code/documentation (the supply consumers) with
    a tail of conversation/legacy/mixed so the filter has real drops to make.
    Anchors are assigned deterministically (every Kth code point) so the test
    is reproducible without a RNG seed.
    """
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    schema = _load("clm_lib.schema_test_cdp4_seed", "clm_lib/schema.py")
    schema.ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "('w','s','x.md','p','r','h1','2026-08-11T00:00:00Z')"
    )
    rt_id = c.execute("SELECT id FROM raw_turns").fetchone()[0]

    # Deterministic weighted class cycle: code is most frequent, then doc,
    # then conversation, legacy, mixed. ~ 40/25/15/10/10 percent.
    class_cycle = (
        ["code"] * 4 + ["documentation"] * 2 + ["conversation", "legacy"]
        + ["mixed", "code"]
    )
    chunk_ids: list[int] = []
    code_chunk_ids: list[int] = []
    anchored_chunks: set[int] = set()
    class_by_chunk: dict[int, str] = {}
    code_seen = 0
    # Anchor every Kth code point so anchor_fraction of code points anchor.
    # stride = 1/anchor_fraction (e.g. fraction 0.5 -> every 2nd code point).
    stride = max(1, round(1.0 / max(anchor_fraction, 1e-9)))

    for i in range(n_points):
        cls = class_cycle[i % len(class_cycle)]
        c.execute(
            "INSERT INTO distilled_points(raw_turn_id, subject, point, "
            "point_type, confidence, created_at, retrieval_class) "
            "VALUES (?,?,?,?,?,?,?)",
            (rt_id, f"s{i}", f"pt-{i}", "extractive", 0.5,
             "2026-08-11T00:00:00Z", cls),
        )
        pid = c.execute(
            "SELECT id FROM distilled_points WHERE point=?", (f"pt-{i}",)
        ).fetchone()[0]
        c.execute(
            "INSERT INTO rag_chunks(point_id, raw_turn_id, writer, session_id, "
            "subject, chunk_text, created_at) VALUES (?,?,?,?,?,?,?)",
            (pid, rt_id, "w", "s", f"s{i}", f"chunk-{i}",
             "2026-08-11T00:00:00Z"),
        )
        cid = int(c.execute(
            "SELECT id FROM rag_chunks WHERE point_id=?", (pid,)
        ).fetchone()[0])
        chunk_ids.append(cid)
        class_by_chunk[cid] = cls
        if cls == "code":
            code_chunk_ids.append(cid)
            code_seen += 1
            if code_seen % stride == 0:
                c.execute(
                    "UPDATE distilled_points SET anchor_symbol=?, "
                    "anchor_provenance=? WHERE id=?",
                    (f"mod.fn_{i}", "cbm.graph/v1|cbm_index|1723315200000", pid),
                )
                anchored_chunks.add(cid)
    c.commit()
    meta = {
        "chunk_ids": chunk_ids,
        "code_chunk_ids": code_chunk_ids,
        "anchored_chunks": anchored_chunks,
        "class_by_chunk": class_by_chunk,
    }
    return c, meta


def _hit(cid: int) -> dict:
    """Synthetic channel hit; unique raw_turn_id (= cid) so the
    max_per_raw_turn=2 cap never truncates the large candidate set."""
    return {
        "id": cid,
        "raw_turn_id": cid,
        "score": 1.0,
        "source": "fts",
        "writer": "w",
        "project": "p",
        "subject": "s",
        "subtopic": "t",
        "snippet": f"doc-{cid}",
        "source_ref": "x:1",
        "mood": "neutral",
        "priority": 1,
    }


def _install_channel_stubs(mod, monkeypatch, *, fts_hits):
    """Stub every upstream channel so _hybrid_retrieve runs deterministically
    with NO live embedding service, sparse index, or FTS corpus. Identical to
    the CD-P3 stub installer: only fts returns hits, sparse is disabled, the
    online reranker fails open (returns None -> no online_rerank_score)."""
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "0")
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_: list(fts_hits), raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_: ([], None))
    monkeypatch.setattr(mod, "filter_hits_by_zone", lambda _c, h, _z, _s: h,
                        raising=False)
    monkeypatch.setattr(mod, "_read_rerank_cache", lambda *_: ({}, "cache_miss"))
    fake_rerank_mod = type(sys)("clm_lib.rerank")
    fake_rerank_mod.rerank = lambda *a, **k: None
    fake_rerank_mod._last_error = None
    monkeypatch.setitem(sys.modules, "clm_lib.rerank", fake_rerank_mod)
    if "clm_lib" in sys.modules:
        monkeypatch.setattr(sys.modules["clm_lib"], "rerank", fake_rerank_mod,
                            raising=False)


def _run_hybrid(mod, conn, monkeypatch, *, query, hits, top_k=50, candidate_k=200):
    _install_channel_stubs(mod, monkeypatch, fts_hits=hits)
    trace: dict = {}
    out = mod._hybrid_retrieve(conn, query, top_k, [], None, candidate_k, trace)
    return out, trace


def _set_default_env(monkeypatch):
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "0")


@pytest.fixture(scope="module")
def scale_corpus():
    """Module-scoped scale corpus: built once, reused across all tests in the
    file (read-only for retrieval). 8000 points, 50% of code anchored."""
    conn, meta = _build_scale_corpus(N_POINTS, ANCHOR_FRACTION)
    yield conn, meta
    conn.close()


# ---------------------------------------------------------------------------
# (a) Feature OFF byte-identical self-consistency on the scale corpus
# ---------------------------------------------------------------------------

def test_a_off_is_byte_identical_and_repeatable(scale_corpus, monkeypatch):
    """(a) With every flag at default OFF, _hybrid_retrieve on the 8k-row
    corpus must be (i) deterministic across repeated runs and (ii) free of any
    CD-P0-A / CD-P3 trace keys. Re-confirms the frozen OFF-parity invariant on
    a real-ish corpus far larger than the 4-row CD-P3 seed. Self-consistency
    (two identical runs -> identical bytes) is the scale analogue of the P1a
    fixture parity; the dedicated CD-P0-A/CD-P3 fixture tests pin absolute
    parity against the frozen baseline and are re-run alongside this file."""
    conn, meta = scale_corpus
    _set_default_env(monkeypatch)
    # Only feed code+documentation chunks so candidate_k stays meaningful; the
    # OFF path must still return them deterministically. Use a slice to keep
    # wall-clock tight while non-trivial (first 600 code chunks).
    feed = [_hit(cid) for cid in meta["code_chunk_ids"][:600]]
    routes = _load("clm_lib.routes_read_test_cdp4_offparity", "clm_lib/routes_read.py")

    runs = []
    for _ in range(2):
        out, trace = _run_hybrid(
            routes, conn, monkeypatch,
            query="fix this bug in my_function", hits=feed,
        )
        # Flags OFF: neither CD-P0-A filter nor CD-P3 supply may run.
        assert "retrieval_class_filter" not in trace
        assert "graph_supply" not in trace, (
            "flags OFF must skip graph_supply on the scale corpus; trace keys: "
            f"{sorted(trace.keys())}"
        )
        # Serialise the full ordered hit dicts for a byte-level comparison.
        runs.append(json.dumps(
            [{k: v for k, v in h.items()} for h in out],
            sort_keys=True, default=str,
        ))
    assert runs[0] == runs[1], (
        "feature-OFF retrieval on the scale corpus must be deterministic "
        "(byte-identical across repeated runs)"
    )


# ---------------------------------------------------------------------------
# (b) ON never raises, every boosted hit had an anchor and was post-filter
# ---------------------------------------------------------------------------

def test_b_on_never_raises_and_boost_only_anchored_postfilter(
        scale_corpus, monkeypatch):
    """(b) With FILTER=1 AND GRAPH_SUPPLY=1 AND a code intent: retrieval must
    not raise; every hit carrying graph_anchor must (i) have had an anchor in
    the DB and (ii) be a post-filter survivor (code/mixed/documentation class).
    No graph_anchor may leak onto a hit that had NO anchor."""
    conn, meta = scale_corpus
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")

    feed = [_hit(cid) for cid in meta["code_chunk_ids"][:600]]
    routes = _load("clm_lib.routes_read_test_cdp4_onboost", "clm_lib/routes_read.py")
    out, trace = _run_hybrid(
        routes, conn, monkeypatch,
        query="fix this bug in my_function", hits=feed,
    )

    gs = trace.get("graph_supply")
    assert gs is not None and gs["applied"] is True, (
        f"graph_supply must fire under FILTER=1+SUPPLY=1+code; trace: "
        f"{sorted(trace.keys())}"
    )
    assert gs["intent"] == "code"

    allowlist = {"code", "mixed", "documentation"}  # code-intent allowlist
    for h in out:
        cid = int(h["id"])
        if h.get("graph_anchor"):
            # (i) boosted hit really had an anchor in the DB
            assert cid in meta["anchored_chunks"], (
                f"hit {cid} carries graph_anchor but has no anchor_symbol in DB"
            )
            # (ii) boosted hit was a post-filter survivor (code intent)
            assert meta["class_by_chunk"][cid] in allowlist
        else:
            # no leak: an un-anchored hit must NOT carry the marker
            assert "graph_anchor" not in h
    # gs["boosted"] is counted on the PRE-finalize candidate pool that reached
    # the supply block — i.e. AFTER rrf_fuse candidate_k truncation and the
    # rerank-pool selection, BEFORE top_k truncation. So it is bounded above by
    # the number of fed candidates that were anchored AND post-filter survivors
    # (the full-feed count), and internally consistent with gs["total"].
    fed_ids = {int(h["id"]) for h in feed}
    feed_anchored_survivors = sum(
        1 for cid in fed_ids
        if cid in meta["anchored_chunks"]
        and meta["class_by_chunk"][cid] in allowlist
    )
    # Internal consistency of the supply stats.
    assert gs["boosted"] + gs["no_anchor"] == gs["total"], (
        f"boosted({gs['boosted']}) + no_anchor({gs['no_anchor']}) != "
        f"total({gs['total']})"
    )
    # Boosted must not exceed the anchored survivors actually present in the
    # candidate pool (pool is a subset of the feed).
    assert 1 <= gs["boosted"] <= feed_anchored_survivors, (
        f"boosted={gs['boosted']} outside [1, {feed_anchored_survivors}]"
    )
    # Every marker in the truncated output is a subset of the boosted set.
    out_markers = sum(1 for h in out if h.get("graph_anchor"))
    assert out_markers <= gs["boosted"]


# ---------------------------------------------------------------------------
# (c) Hits WITHOUT anchors are NOT reordered relative to each other
# ---------------------------------------------------------------------------

def test_c_unanchored_relative_order_preserved(scale_corpus, monkeypatch):
    """(c) The boost must ONLY move anchored hits; the relative order of
    UN-anchored hits among themselves must be identical OFF vs ON. Extract the
    subsequence of un-anchored hit ids from the OFF result and from the ON
    result and assert the ON subsequence equals the OFF subsequence restricted
    to ids still present (the ON filter may drop some, but must not reshuffle
    the survivors)."""
    conn, meta = scale_corpus
    anchored = meta["anchored_chunks"]
    feed = [_hit(cid) for cid in meta["code_chunk_ids"][:600]]

    # OFF baseline.
    _set_default_env(monkeypatch)
    routes_off = _load("clm_lib.routes_read_test_cdp4_c_off", "clm_lib/routes_read.py")
    out_off, _ = _run_hybrid(
        routes_off, conn, monkeypatch,
        query="fix this bug in my_function", hits=feed,
    )

    # ON.
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    routes_on = _load("clm_lib.routes_read_test_cdp4_c_on", "clm_lib/routes_read.py")
    out_on, _ = _run_hybrid(
        routes_on, conn, monkeypatch,
        query="fix this bug in my_function", hits=feed,
    )

    # Un-anchored id subsequences, in output order.
    off_unanch = [int(h["id"]) for h in out_off if int(h["id"]) not in anchored]
    on_unanch = [int(h["id"]) for h in out_on if int(h["id"]) not in anchored]

    # The ON un-anchored subsequence must preserve the OFF relative order of
    # the ids that survive in both. Build the OFF relative order restricted to
    # ids present in ON, and compare to ON's un-anchored order.
    on_unanch_set = set(on_unanch)
    off_unanch_filtered = [i for i in off_unanch if i in on_unanch_set]
    assert on_unanch == off_unanch_filtered, (
        "un-anchored hits were reordered relative to each other by the boost.\n"
        f"  OFF order (restricted): {off_unanch_filtered[:20]}...\n"
        f"  ON  order             : {on_unanch[:20]}..."
    )


# ---------------------------------------------------------------------------
# (d) Monotone-safety: an anchored relevant hit never moves DOWN; measure
#     whether an anchored LOW-relevance hit can jump an un-anchored HIGH one.
# ---------------------------------------------------------------------------

def _finalize_only(routes, hits, query, top_k):
    """Drive only _finalize_hit_ranking (the sort) so we control rrf_score and
    online_rerank_score exactly. Returns the ordered selected list."""
    return routes._finalize_hit_ranking(list(hits), query, top_k)


def test_d_monotone_safety_boost_never_lowers_anchored():
    """(d-i) MONOTONE-SAFE: applying apply_graph_supply then
    _finalize_hit_ranking must NEVER move an anchored hit to a LOWER rank than
    it would have had without the boost. We craft hits with controlled
    rrf_score and a DOMINANT online_rerank_score (the realistic case, where the
    reranker is live and relevance is carried by 0..1 rerank scores), then
    verify every anchored hit's rank is <= its un-boosted rank (lower number =
    better)."""
    from clm_lib.graph_supply import apply_graph_supply, GRAPH_SUPPLY_BOOST
    routes = _load("clm_lib.routes_read_test_cdp4_d_mono", "clm_lib/routes_read.py")

    # Realistic hit set: online_rerank_score dominates. Relevance is carried by
    # rerank score (higher = more relevant). Anchored hit id=2 is HIGH-relevance
    # (rerank 0.90). Hit id=1 is LOW-relevance (rerank 0.10) and un-anchored.
    base = [
        {"id": 1, "raw_turn_id": 1, "rrf_score": 0.016, "priority": 1,
         "online_rerank_score": 0.10, "subject": "", "subtopic": "",
         "snippet": "", "project": "", "source_ref": ""},
        {"id": 2, "raw_turn_id": 2, "rrf_score": 0.016, "priority": 1,
         "online_rerank_score": 0.90, "subject": "", "subtopic": "",
         "snippet": "", "project": "", "source_ref": ""},
        {"id": 3, "raw_turn_id": 3, "rrf_score": 0.016, "priority": 1,
         "online_rerank_score": 0.50, "subject": "", "subtopic": "",
         "snippet": "", "project": "", "source_ref": ""},
    ]
    anchors = {2: "mod.alpha"}

    def order(hits):
        fin = _finalize_only(routes, hits, "q", 10)
        return [int(h["id"]) for h in fin]

    baseline_order = order([dict(h) for h in base])
    boosted, stats = apply_graph_supply([dict(h) for h in base], anchors, "code")
    boosted_order = order(boosted)

    def rank_of(order_list, cid):
        return order_list.index(cid)

    # The anchored hit (id=2) must NOT move down.
    assert rank_of(boosted_order, 2) <= rank_of(baseline_order, 2), (
        f"anchored high-relevance hit moved DOWN: baseline {baseline_order} -> "
        f"boosted {boosted_order}"
    )
    # Sanity: with rerank dominant, id=2 (0.90) leads both before and after.
    assert boosted_order[0] == 2


def test_d_boost_magnitude_analysis_anchor_low_vs_unanchored_high():
    """(d-ii) BOOST-MAGNITUDE / crossover analysis: derive the exact condition
    under which an anchored LOW-relevance hit could jump ABOVE an un-anchored
    HIGH-relevance hit, and assert the +0.05 boost stays on the SAFE side for
    any realistic rerank gap.

    ranking_score = rrf_score + online_rerank_score + literal(>=0).
    For two hits A (anchored) and U (un-anchored) with equal literal/priority:
      A outranks U  <=>  (rrf_A + boost + rr_A)  >  (rrf_U + rr_U)
      crossover when  boost > (rrf_U - rrf_A) + (rr_U - rr_A).
    rrf scores are ~equal (same channel ranks) so (rrf_U - rrf_A) ~= 0. Thus
    the boost can flip the order ONLY when  rr_U - rr_A < boost, i.e. when the
    un-anchored hit's rerank advantage is SMALLER than 0.05. When the reranker
    is live, a genuinely HIGH-relevance hit beats a genuinely LOW-relevance one
    by far more than 0.05, so the boost can only flip near-ties — which is the
    intended deterministic tie-break. The DANGEROUS case is reranker-DOWN
    (online_rerank_score absent): then ranking_score = rrf_score + literal, and
    +0.05 is large vs rrf (~0.016) and vs a single identifier match (0.006).
    This test MEASURES both regimes and reports the crossover threshold."""
    from clm_lib.graph_supply import apply_graph_supply, GRAPH_SUPPLY_BOOST
    routes = _load("clm_lib.routes_read_test_cdp4_d_mag", "clm_lib/routes_read.py")

    def mk(cid, rrf, rr):
        h = {"id": cid, "raw_turn_id": cid, "rrf_score": rrf, "priority": 1,
             "subject": "", "subtopic": "", "snippet": "", "project": "",
             "source_ref": ""}
        if rr is not None:
            h["online_rerank_score"] = rr
        return h

    def order(hits):
        return [int(x["id"]) for x in _finalize_only(routes, hits, "q", 10)]

    # --- Regime 1: reranker LIVE. HIGH-relevance un-anchored (rr=0.95) vs
    # LOW-relevance anchored (rr=0.10). Gap = 0.85 >> 0.05 -> boost must NOT
    # flip. SAFE.
    hits = [mk(1, 0.016, 0.95), mk(2, 0.016, 0.10)]
    boosted, _ = apply_graph_supply([dict(h) for h in hits], {2: "m.a"}, "code")
    assert order(boosted)[0] == 1, (
        "reranker-live: un-anchored HIGH-relevance hit must keep rank 1; "
        "+0.05 must not flip a 0.85 rerank gap"
    )

    # --- Regime 2: reranker DOWN (no online_rerank_score). ranking = rrf +
    # literal. Anchored hit id=2 has slightly LOWER rrf than id=1. The +0.05
    # boost WILL promote id=2 above id=1. This is by-design deterministic
    # tie-break on near-equal rrf, but it means: with the reranker down, an
    # anchored hit can outrank an un-anchored hit whose rrf advantage is up to
    # 0.05 (i.e. up to ~3 rrf units, ~3 channel-rank steps). Measure & report.
    hits = [mk(1, 0.020, None), mk(2, 0.016, None)]  # id1 rrf higher by 0.004
    base_order = order([dict(h) for h in hits])
    boosted, _ = apply_graph_supply([dict(h) for h in hits], {2: "m.a"}, "code")
    boost_order = order(boosted)
    assert base_order[0] == 1, "without boost, higher rrf (id1) leads"
    # With boost, id2 (anchored) overtakes id1: the flip is REAL when reranker
    # is down. We ASSERT this so the behaviour is pinned, not silent.
    assert boost_order[0] == 2, (
        "reranker-down: +0.05 on rrf_score promotes the anchored hit above a "
        "marginally-higher-rrf un-anchored hit (deterministic tie-break)"
    )

    # --- Crossover threshold measurement: the boost flips two otherwise-tied
    # hits only when the un-anchored rrf advantage < GRAPH_SUPPLY_BOOST.
    # Binary-check the boundary to confirm the threshold equals the boost.
    def flips(rrf_gap):
        hits = [mk(1, 0.016 + rrf_gap, None), mk(2, 0.016, None)]
        boosted, _ = apply_graph_supply([dict(h) for h in hits], {2: "m.a"}, "code")
        return order(boosted)[0] == 2  # True if anchored id2 jumped to rank1

    assert flips(GRAPH_SUPPLY_BOOST - 0.001) is True, (
        "gap just below boost -> anchored hit flips to rank 1"
    )
    assert flips(GRAPH_SUPPLY_BOOST + 0.001) is False, (
        "gap just above boost -> un-anchored hit keeps rank 1 (no flip)"
    )


# ---------------------------------------------------------------------------
# Latency: OFF vs ON wall-clock on the scale corpus (assertion (c) support)
# ---------------------------------------------------------------------------

def test_latency_on_delta_bounded(scale_corpus, monkeypatch):
    """(c) Measure retrieval wall-clock OFF vs ON over the scale corpus and
    assert the ON delta (the batch anchor join + boost pass) is bounded. The
    measured numbers are printed for the report. We run each regime several
    times and take the best (min) to reduce scheduler noise; the assertion uses
    a generous budget (50ms) because the join is a single batched IN() SELECT
    over candidate ids plus a pure in-memory pass."""
    conn, meta = scale_corpus
    feed = [_hit(cid) for cid in meta["code_chunk_ids"][:600]]

    def timed(env_on):
        if env_on:
            monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
            monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
            monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")
        else:
            _set_default_env(monkeypatch)
        routes = _load(
            f"clm_lib.routes_read_test_cdp4_lat_{'on' if env_on else 'off'}",
            "clm_lib/routes_read.py",
        )
        samples = []
        for _ in range(5):
            t0 = time.perf_counter()
            _run_hybrid(routes, conn, monkeypatch,
                        query="fix this bug in my_function", hits=feed)
            samples.append((time.perf_counter() - t0) * 1000.0)
        return min(samples)

    off_ms = timed(False)
    on_ms = timed(True)
    delta = on_ms - off_ms
    print(
        f"\n[CD-P4 Pha1 latency] rows={N_POINTS} candidates=600 "
        f"OFF={off_ms:.2f}ms ON={on_ms:.2f}ms delta={delta:+.2f}ms "
        f"budget={LATENCY_BUDGET_MS}ms"
    )
    assert delta < LATENCY_BUDGET_MS, (
        f"feature-ON retrieval added {delta:.2f}ms (>{LATENCY_BUDGET_MS}ms "
        f"budget) over OFF on {N_POINTS} rows"
    )


# ---------------------------------------------------------------------------
# (d) Fail-open at scale: missing anchor column does not propagate
# ---------------------------------------------------------------------------

def test_d_fail_open_missing_anchor_column_at_scale(scale_corpus, monkeypatch):
    """(d) Simulate a pre-CD-P2 DB (anchor_symbol column missing) by wrapping
    the connection so the anchor SELECT raises. With FILTER=1+SUPPLY=1+code,
    retrieval must NOT raise; every hit is treated as un-anchored (boosted=0)
    and no graph_anchor leaks. Re-confirms fail-open on the scale corpus."""
    conn, meta = scale_corpus

    class _BrokenConn:
        def __init__(self, inner):
            self._inner = inner
        def execute(self, sql, *a, **k):
            if "anchor_symbol" in sql:
                raise sqlite3.OperationalError("no such column: anchor_symbol")
            return self._inner.execute(sql, *a, **k)
        def __getattr__(self, name):
            return getattr(self._inner, name)

    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")

    feed = [_hit(cid) for cid in meta["code_chunk_ids"][:600]]
    routes = _load("clm_lib.routes_read_test_cdp4_broken", "clm_lib/routes_read.py")
    out, trace = _run_hybrid(  # MUST NOT raise
        routes, _BrokenConn(conn), monkeypatch,
        query="fix this bug in my_function", hits=feed,
    )
    assert isinstance(out, list)
    assert trace.get("retrieval_class_filter", {}).get("applied") is True
    for h in out:
        assert "graph_anchor" not in h, (
            "broken DB (missing anchor_symbol) must fail open with no "
            "graph_anchor leak"
        )
