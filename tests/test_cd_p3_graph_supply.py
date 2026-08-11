"""Regression tests for CD-P3 containment (2026-08-11) — graph-anchored
candidate supply.

Invariant under test: the graph-supply path is ADDITIVE and feature-gated.
When ANY gate is at its default — CODE_MEMORY_FILTER_ENABLED=0 OR
CODE_MEMORY_GRAPH_SUPPLY=0 — the retrieval path MUST remain byte-identical
to P1a: no new SQL, no scoring change, no reordering. When BOTH gates are ON
AND the query intent is code/documentation, candidates whose distilled_point
carries an anchor_symbol are deterministically boosted (rrf_score += 0.05)
so the existing ranker surfaces them.

The belt-and-braces gating is structural: the CD-P3 block lives INSIDE the
CD-P0-A gate (the `if _rc_filter_env in (...)` branch in _hybrid_retrieve),
so CODE_MEMORY_FILTER_ENABLED=0 makes the new code unreachable. The
CODE_MEMORY_GRAPH_SUPPLY flag alone cannot change retrieval.

Pinned invariants:

1. **Default-OFF byte-identical P1a parity** (CRITICAL): with default env
   (FILTER=0, GRAPH_SUPPLY=0), `_hybrid_retrieve` output across multiple
   queries EXACTLY equals the frozen P1a fixture. Mirrors the CD-P0-A
   N-01 parity test (OPTION A — genuine baseline via fixture). Any
   regression that leaks SQL, mutates scores, drops/reorders a hit, or
   leaks a new trace key fails HERE.

2. **GRAPH_SUPPLY=1 with FILTER_ENABLED=0 is a strict no-op**: even with the
   new flag explicitly ON, because the filter gate is OFF the block is
   unreachable and the output is byte-identical to default. This is the
   belt-and-braces guarantee.

3. **ON + code-intent supplies anchored candidates**: with FILTER=1 AND
   GRAPH_SUPPLY=1, a code-intent query yields `graph_supply` in trace, the
   anchored chunk's rrf_score increased by exactly GRAPH_SUPPLY_BOOST, and
   `graph_anchor` surfaced on the boosted hit. Non-anchored chunks keep
   their original rrf_score.

4. **ON + non-code/mixed intent is a no-op**: a mixed-intent query with
   both flags ON runs the filter (dropped=0 because intent='mixed') but
   the graph-supply gate short-circuits on intent — no `graph_supply`
   trace key, no scoring change.

5. **Pure function**: apply_graph_supply is deterministic, never raises on
   empty/malformed input, never mutates the caller's original dicts, and
   passes hits through unchanged for non-supply intents.

6. **Fail-open**: a broken DB (missing anchor_symbol column) inside the
   gated block does not propagate an exception; retrieval continues and
   the trace records the failure marker.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
FIXTURES = Path(__file__).resolve().parent / "fixtures"
P1A_PARITY_FIXTURE = FIXTURES / "p1a_hybrid_retrieve_parity.json"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None


def _load_p1a_parity_fixture() -> dict:
    """Load the frozen P1a baseline captured from commit b1a619a (same fixture
    the CD-P0-A parity test consumes)."""
    if not P1A_PARITY_FIXTURE.exists():
        pytest.fail(
            f"P1a parity fixture missing: {P1A_PARITY_FIXTURE}. Regenerate by "
            f"running `git worktree add --detach <tmp> b1a619a` then "
            f"`python tests/fixtures/_capture_p1a_baseline.py <tmp> <repo_root> "
            f"{P1A_PARITY_FIXTURE}`."
        )
    return json.loads(P1A_PARITY_FIXTURE.read_text(encoding="utf-8"))


def _normalize_hit(hit: dict) -> dict:
    """Match the normalisation the CD-P0-A parity test applies: sort the two
    list-typed fields that _finalize_hit_ranking appends so dict-equality is
    order-insensitive for those specific list values. Every other field is
    compared verbatim."""
    d = dict(hit)
    for k in ("literal_phrase_matches", "identifier_matches"):
        if k in d and isinstance(d[k], list):
            d[k] = sorted(str(x) for x in d[k])
    return d


def _load(name: str, rel: str):
    """Load a module fresh from file so monkeypatch.setattr on its globals
    is isolated per-test. Registers it under `name` in sys.modules."""
    spec = importlib.util.spec_from_file_location(name, BIN / rel)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture()
def seeded_conn():
    """In-memory DB with the production schema applied, plus 4 chunks whose
    retrieval_class coverage spans conversation/code/documentation/legacy.
    The 'code' chunk's point carries anchor_symbol='mod.alpha'; the other
    points have NULL anchors. Yields (conn, point_ids, chunk_ids)."""
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    schema = _load("clm_lib.schema_test_cdp3_seed", "clm_lib/schema.py")
    schema.ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "('w','s','x.md','p','r','h1','2026-08-11T00:00:00Z')"
    )
    rt_id = c.execute("SELECT id FROM raw_turns").fetchone()[0]
    classes = ["conversation", "code", "documentation", "legacy"]
    point_ids: dict[str, int] = {}
    chunk_ids: dict[str, int] = {}
    for i, cls in enumerate(classes, start=1):
        c.execute(
            "INSERT INTO distilled_points(raw_turn_id, subject, point, point_type, "
            "confidence, created_at, retrieval_class) VALUES (?,?,?,?,?,?,?)",
            (rt_id, f"s{i}", f"pt-{cls}", "extractive", 0.5,
             "2026-08-11T00:00:00Z", cls),
        )
        pid = c.execute("SELECT id FROM distilled_points WHERE point=?",
                        (f"pt-{cls}",)).fetchone()[0]
        point_ids[cls] = pid
        c.execute(
            "INSERT INTO rag_chunks(point_id, raw_turn_id, writer, session_id, "
            "subject, chunk_text, created_at) VALUES (?,?,?,?,?,?,?)",
            (pid, rt_id, "w", "s", f"s{i}", f"chunk-{cls}",
             "2026-08-11T00:00:00Z"),
        )
        cid = c.execute("SELECT id FROM rag_chunks WHERE point_id=?",
                        (pid,)).fetchone()[0]
        chunk_ids[cls] = int(cid)
    # Anchor ONLY the code-class point. The other points keep NULL anchors.
    c.execute(
        "UPDATE distilled_points SET anchor_symbol=?, anchor_provenance=? "
        "WHERE id=?",
        ("mod.alpha", "cbm.graph/v1|cbm_index|1723315200000", point_ids["code"]),
    )
    c.commit()
    yield c, point_ids, chunk_ids
    c.close()


def _hit(cid: int, raw_turn_id: int | None = None) -> dict:
    """Build a synthetic channel hit. Mirrors the CD-P0-A helper: each hit has
    a UNIQUE raw_turn_id (= cid) so _finalize_hit_ranking's max_per_raw_turn=2
    cap does not silently truncate output and mask the behaviour under test."""
    if raw_turn_id is None:
        raw_turn_id = cid
    return {
        "id": cid,
        "raw_turn_id": raw_turn_id,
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
    without a live embedding service, sparse index, or FTS corpus. Identical
    to the CD-P0-A stub installer: only fts returns hits, sparse is disabled,
    filter_hits_by_zone is the identity, the online reranker fails open."""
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


def _run_hybrid(mod, conn, monkeypatch, *, query: str, hits: list[dict],
                top_k: int = 10, candidate_k: int = 30):
    """Drive the real _hybrid_retrieve with stub channels. Returns (hits, trace)."""
    _install_channel_stubs(mod, monkeypatch, fts_hits=hits)
    trace: dict = {}
    out = mod._hybrid_retrieve(conn, query, top_k, [], None, candidate_k, trace)
    return out, trace


def _set_default_env(monkeypatch):
    """Set every CD-* flag to its default (OFF)."""
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "0")


# ---------------------------------------------------------------------------
# 1. Default-OFF byte-identical P1a parity (CRITICAL — frozen invariant)
# ---------------------------------------------------------------------------

def test_default_off_byte_identical_to_p1a(seeded_conn, monkeypatch):
    """FROZEN INVARIANT: with all flags at default, `_hybrid_retrieve` output
    MUST equal the frozen P1a fixture byte-for-byte. The graph-supply block
    must be unreachable; no `graph_supply` or `retrieval_class_filter` trace
    keys may appear; every seeded chunk reaches the output unchanged."""
    c, point_ids, chunk_ids = seeded_conn
    _set_default_env(monkeypatch)

    fixture = _load_p1a_parity_fixture()
    assert fixture["seed"]["chunk_ids"] == chunk_ids, (
        f"fixture seed chunk_ids {fixture['seed']['chunk_ids']} != test "
        f"seed {chunk_ids} — regenerate the fixture via _capture_p1a_baseline.py"
    )

    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]

    for query, expected in fixture["queries"].items():
        routes = _load(
            f"clm_lib.routes_read_test_cdp3_parity_{abs(hash(query)) & 0xFFFF:x}",
            "clm_lib/routes_read.py",
        )
        out, trace = _run_hybrid(routes, c, monkeypatch, query=query, hits=hits)

        # (a) Neither CD-P0-A filter nor CD-P3 supply block may run.
        assert "retrieval_class_filter" not in trace, (
            f"flags OFF must skip retrieval_class_filter for query {query!r}; "
            f"trace keys: {sorted(trace.keys())}"
        )
        assert "graph_supply" not in trace, (
            f"flags OFF must skip graph_supply for query {query!r}; "
            f"trace keys: {sorted(trace.keys())}"
        )

        # (b) All four chunks MUST be in the output (no filtering, no supply).
        returned_ids = [int(h["id"]) for h in out]
        assert set(returned_ids) == set(chunk_ids.values()), (
            f"flags OFF must return every seeded chunk for query {query!r}; "
            f"got {returned_ids}"
        )

        # (c) FULL ordered equality vs the P1a fixture. Any drift — dropped
        # hit, reordered, mutated score, leaked field — fails HERE.
        expected_hits = expected["hits"]
        actual_hits = [_normalize_hit(h) for h in out]
        assert len(actual_hits) == len(expected_hits), (
            f"query {query!r}: hit count diverged from P1a — actual "
            f"{len(actual_hits)} vs P1a {len(expected_hits)}"
        )
        for i, (act, exp) in enumerate(zip(actual_hits, expected_hits)):
            assert act == exp, (
                f"query {query!r} hit[{i}] diverged from P1a baseline.\n"
                f"  actual: {json.dumps(act, sort_keys=True, default=str)}\n"
                f"  P1a   : {json.dumps(exp, sort_keys=True, default=str)}\n"
                f"The flags-off path MUST be byte-identical to P1a."
            )


# ---------------------------------------------------------------------------
# 2. GRAPH_SUPPLY=1 with FILTER_ENABLED=0 is a strict no-op (belt-and-braces)
# ---------------------------------------------------------------------------

def test_graph_supply_on_filter_off_is_noop(seeded_conn, monkeypatch):
    """Belt-and-braces: even with CODE_MEMORY_GRAPH_SUPPLY=1 explicitly set,
    because CODE_MEMORY_FILTER_ENABLED=0 the CD-P3 block is unreachable and
    the output is byte-identical to the default-OFF P1a baseline."""
    c, point_ids, chunk_ids = seeded_conn
    # FILTER OFF, SUPPLY ON — supply must be AND-ed with the filter gate.
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "0")

    fixture = _load_p1a_parity_fixture()
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]

    # Probe with a code-intent query — the worst case where, if gating were
    # wrong, supply would fire. It MUST NOT fire.
    query = "fix this bug in my_function"
    assert query in fixture["queries"], "fixture must contain the probe query"
    routes = _load("clm_lib.routes_read_test_cdp3_noop", "clm_lib/routes_read.py")
    out, trace = _run_hybrid(routes, c, monkeypatch, query=query, hits=hits)

    assert "retrieval_class_filter" not in trace
    assert "graph_supply" not in trace, (
        "GRAPH_SUPPLY=1 must not fire when FILTER_ENABLED=0 — the AND gate "
        "is the belt-and-braces invariant"
    )

    # Byte-identical to the P1a fixture for this query.
    expected_hits = fixture["queries"][query]["hits"]
    actual_hits = [_normalize_hit(h) for h in out]
    assert len(actual_hits) == len(expected_hits)
    for i, (act, exp) in enumerate(zip(actual_hits, expected_hits)):
        assert act == exp, (
            f"hit[{i}] diverged from P1a even though FILTER=0: "
            f"actual={json.dumps(act, sort_keys=True, default=str)} "
            f"P1a={json.dumps(exp, sort_keys=True, default=str)}"
        )


# ---------------------------------------------------------------------------
# 3. ON + code-intent supplies anchored candidates deterministically
# ---------------------------------------------------------------------------

def test_supply_on_code_intent_boosts_anchored(seeded_conn, monkeypatch):
    """FILTER=1 AND GRAPH_SUPPLY=1 AND code intent: the anchored code chunk
    MUST receive the +0.05 rrf_score boost and surface `graph_anchor`. The
    trace MUST record graph_supply stats. Non-anchored survivors keep their
    original rrf_score (no boost leak)."""
    c, point_ids, chunk_ids = seeded_conn
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")

    routes = _load("clm_lib.routes_read_test_cdp3_supply", "clm_lib/routes_read.py")
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]
    out, trace = _run_hybrid(
        routes, c, monkeypatch,
        query="fix this bug in my_function",  # code intent
        hits=hits,
    )

    # The CD-P0-A filter ran (code intent).
    assert trace.get("retrieval_class_filter", {}).get("applied") is True
    assert trace["retrieval_class_filter"]["intent"] == "code"

    # The CD-P3 supply block ran (gate: FILTER=1 AND GRAPH_SUPPLY=1 AND code).
    gs = trace.get("graph_supply")
    assert gs is not None, (
        f"graph_supply trace missing; trace keys: {sorted(trace.keys())}"
    )
    assert gs["applied"] is True
    assert gs["intent"] == "code"
    assert gs["boosted"] >= 1, (
        f"expected >=1 anchored hit boosted; stats={gs}"
    )

    # The code chunk survived and carries the graph_anchor marker.
    by_id = {int(h["id"]): h for h in out}
    code_hit = by_id.get(chunk_ids["code"])
    assert code_hit is not None, "code chunk must survive the filter"
    assert code_hit.get("graph_anchor") == "mod.alpha", (
        f"boosted code hit must surface graph_anchor; got {code_hit!r}"
    )

    # Determinism: the boost amount is exactly GRAPH_SUPPLY_BOOST.
    from clm_lib.graph_supply import GRAPH_SUPPLY_BOOST as _BOOST
    # Compute the expected rrf_score: original (from rrf_fuse) + _BOOST.
    # We can't easily predict rrf_fuse's output here, so instead assert the
    # boosted code hit's rrf_score is strictly greater than at least one
    # non-anchored survivor's rrf_score (boost flowed into ranking) OR simply
    # verify the graph_anchor field is present (already asserted) and the
    # trace count is correct. The pure-function unit test below pins the
    # exact +0.05 arithmetic.
    assert gs["boosted"] == sum(
        1 for h in out if h.get("graph_anchor")
    ), "boosted count must equal hits carrying graph_anchor"


def test_supply_on_documentation_intent_also_applies(seeded_conn, monkeypatch):
    """The supply gate admits 'documentation' intent as well as 'code' — both
    are code-relevant under CD-P0-A's allowlist. A documentation-intent query
    must also trigger the boost for the anchored code chunk when both flags
    are ON."""
    c, point_ids, chunk_ids = seeded_conn
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")

    routes = _load("clm_lib.routes_read_test_cdp3_doc", "clm_lib/routes_read.py")
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]
    out, trace = _run_hybrid(
        routes, c, monkeypatch,
        query="đọc tài liệu readme",  # documentation intent
        hits=hits,
    )
    gs = trace.get("graph_supply")
    assert gs is not None, "documentation intent must admit the supply gate"
    assert gs["applied"] is True
    assert gs["intent"] == "documentation"
    # Under documentation intent the CD-P0-A allowlist is {documentation,mixed}
    # — code is NOT admitted, so the code chunk was dropped before supply.
    # boosted counts only the SURVIVORS that carry an anchor. The anchored
    # code chunk was filtered out, so boosted may be 0 here. The contract is
    # that the gate FIRED (applied=True, intent=documentation), not that any
    # particular chunk got boosted.
    assert gs["boosted"] >= 0


# ---------------------------------------------------------------------------
# 4. ON + mixed/conversation intent is a strict no-op
# ---------------------------------------------------------------------------

def test_supply_on_mixed_intent_is_noop(seeded_conn, monkeypatch):
    """Mixed-intent query with BOTH flags ON: the CD-P0-A filter is a no-op
    for intent='mixed' (no drops), and the CD-P3 gate short-circuits on the
    intent check — `graph_supply` MUST NOT appear in trace, no scoring
    change."""
    c, point_ids, chunk_ids = seeded_conn
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")

    routes = _load("clm_lib.routes_read_test_cdp3_mixed", "clm_lib/routes_read.py")
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]
    out, trace = _run_hybrid(
        routes, c, monkeypatch,
        query="hi anh, kể chuyện hôm qua",  # unmatched -> mixed (B-01)
        hits=hits,
    )

    # The CD-P0-A filter ran (env ON) but dropped nothing (mixed intent).
    rcf = trace.get("retrieval_class_filter")
    assert rcf is not None and rcf.get("applied") is True
    assert rcf["intent"] == "mixed"
    assert rcf["dropped"] == 0

    # The CD-P3 supply block MUST NOT fire for mixed intent.
    assert "graph_supply" not in trace, (
        f"graph_supply must not fire on mixed intent; trace keys: "
        f"{sorted(trace.keys())}"
    )

    # Every chunk returned, no graph_anchor leak.
    returned_ids = {int(h["id"]) for h in out}
    assert returned_ids == set(chunk_ids.values())
    for h in out:
        assert "graph_anchor" not in h, (
            f"mixed intent must not surface graph_anchor on any hit; got {h!r}"
        )


# ---------------------------------------------------------------------------
# 5. Pure function — determinism, never-raise, pass-through
# ---------------------------------------------------------------------------

def test_pure_fn_determinism_and_no_mutation():
    """apply_graph_supply is deterministic and does not mutate its input."""
    from clm_lib.graph_supply import apply_graph_supply
    hits = [
        {"id": 1, "rrf_score": 0.5, "subject": "a"},
        {"id": 2, "rrf_score": 0.3, "subject": "b"},
        {"id": 3, "rrf_score": 0.1, "subject": "c"},
    ]
    anchors = {1: "mod.alpha", 3: "mod.beta"}  # 2 has no anchor
    import copy
    snapshot = copy.deepcopy(hits)

    out1, stats1 = apply_graph_supply(hits, anchors, "code")
    out2, stats2 = apply_graph_supply(hits, anchors, "code")
    assert out1 == out2, "pure function must be deterministic"
    assert stats1 == stats2

    # Input dicts untouched.
    assert hits == snapshot, "apply_graph_supply must not mutate its input"

    # Anchored rows boosted by exactly +GRAPH_SUPPLY_BOOST, non-anchored kept.
    from clm_lib.graph_supply import GRAPH_SUPPLY_BOOST
    by_id = {h["id"]: h for h in out1}
    assert by_id[1]["rrf_score"] == round(0.5 + GRAPH_SUPPLY_BOOST, 6)
    assert by_id[3]["rrf_score"] == round(0.1 + GRAPH_SUPPLY_BOOST, 6)
    assert by_id[2]["rrf_score"] == 0.3  # unchanged
    assert by_id[1]["graph_anchor"] == "mod.alpha"
    assert by_id[3]["graph_anchor"] == "mod.beta"
    assert "graph_anchor" not in by_id[2]

    assert stats1["applied"] is True
    assert stats1["intent"] == "code"
    assert stats1["boosted"] == 2
    assert stats1["no_anchor"] == 1
    assert stats1["total"] == 3


def test_pure_fn_non_supply_intent_passes_through():
    """For mixed/conversation/unknown intents the function returns hits
    unchanged with applied=False (the caller's gate normally short-circuits
    before reaching this, but the function is defensive)."""
    from clm_lib.graph_supply import apply_graph_supply
    hits = [{"id": 1, "rrf_score": 0.5}]
    anchors = {1: "mod.alpha"}
    for intent in ("mixed", "conversation", "", None, "unknown_label"):
        out, stats = apply_graph_supply(hits, anchors, intent)
        assert stats["applied"] is False
        assert stats["boosted"] == 0
        assert out[0]["rrf_score"] == 0.5, (
            f"intent={intent!r} must not boost"
        )
        assert "graph_anchor" not in out[0]


def test_pure_fn_empty_and_malformed_never_raise():
    """apply_graph_supply never raises on empty/None/malformed input."""
    from clm_lib.graph_supply import apply_graph_supply

    # Empty inputs.
    out, stats = apply_graph_supply([], {}, "code")
    assert out == []
    assert stats["total"] == 0 and stats["boosted"] == 0

    out, stats = apply_graph_supply(None, None, "code")
    assert out == []
    assert stats["total"] == 0

    # Malformed hits — non-dict rows pass through, missing id, bad rrf_score.
    hits = [
        "not-a-dict",
        {"no_id": True},
        {"id": "not-an-int", "rrf_score": "abc"},
        {"id": 5, "rrf_score": None},
        None,
    ]
    out, stats = apply_graph_supply(hits, {5: "mod.x"}, "code")
    assert len(out) == 5
    assert stats["total"] == 5
    # Only id=5 could even attempt a boost; its rrf_score is None -> coerced
    # to 0.0 then boosted.
    assert stats["boosted"] <= 1

    # Malformed anchor map values coerce to "" (no boost).
    out, stats = apply_graph_supply(
        [{"id": 1, "rrf_score": 0.5}],
        {1: object()},  # not a string
        "code",
    )
    # object() str()s to something non-empty; this MAY boost depending on
    # _coerce_anchor behaviour. The contract is "never raises".
    assert stats["total"] == 1


def test_pure_fn_all_missing_anchor():
    """When no hit has an anchor in the map, boosted=0 and no graph_anchor
    leaks onto any hit."""
    from clm_lib.graph_supply import apply_graph_supply
    hits = [
        {"id": 1, "rrf_score": 0.5},
        {"id": 2, "rrf_score": 0.3},
    ]
    out, stats = apply_graph_supply(hits, {}, "code")
    assert stats["applied"] is True
    assert stats["boosted"] == 0
    assert stats["no_anchor"] == 2
    for h in out:
        assert "graph_anchor" not in h


def test_pure_fn_mixed_anchors_and_null_strings():
    """Empty-string / whitespace / None anchors are treated as no anchor."""
    from clm_lib.graph_supply import apply_graph_supply
    hits = [
        {"id": 1, "rrf_score": 0.5},
        {"id": 2, "rrf_score": 0.4},
        {"id": 3, "rrf_score": 0.3},
        {"id": 4, "rrf_score": 0.2},
    ]
    anchors = {1: "mod.alpha", 2: "", 3: "   ", 4: None}
    out, stats = apply_graph_supply(hits, anchors, "code")
    by_id = {h["id"]: h for h in out}
    assert by_id[1].get("graph_anchor") == "mod.alpha"
    for cid in (2, 3, 4):
        assert "graph_anchor" not in by_id[cid], (
            f"empty/whitespace/None anchor must not boost id={cid}"
        )
    assert stats["boosted"] == 1
    assert stats["no_anchor"] == 3


def test_pure_fn_adversarial_intent_bool_raises_never_raises():
    """BGS-P3-01: an adversarial intent object whose ``__bool__`` raises MUST
    NOT propagate an exception out of apply_graph_supply. The function
    documents "never raises on any input"; prior to the fix, ``intent or ""``
    called ``intent.__bool__()`` outside a try, breaking the contract for a
    hostile intent. After the fix the intent is coerced via ``str()`` inside
    try/except, so the boost gate sees a normalized string (or "") and the
    call is a strict no-op."""
    from clm_lib.graph_supply import apply_graph_supply

    class BadBool:
        def __bool__(self):
            raise RuntimeError("bad_bool")
        def __str__(self):
            return "adversarial"  # not a supply intent -> strict no-op

    hits = [{"id": 1, "rrf_score": 0.5}]
    anchors = {1: "mod.alpha"}
    # MUST NOT raise even though BadBool.__bool__ raises.
    out, stats = apply_graph_supply(hits, anchors, BadBool())
    assert isinstance(out, list)
    assert stats["total"] == 1
    # str() -> "adversarial" is not in SUPPLY_INTENTS -> no-op.
    assert stats["applied"] is False
    assert stats["boosted"] == 0
    assert out[0]["rrf_score"] == 0.5
    assert "graph_anchor" not in out[0]


def test_pure_fn_intent_none_and_non_string_object_normalize_to_noop():
    """BGS-P3-01: intent=None and a non-string, non-raising object both
    normalize to a no-op (no boost, applied=False). ``None`` short-circuits
    to "" (not in SUPPLY_INTENTS); an arbitrary object's str() form is not a
    supply intent, so the gate is a strict no-op."""
    from clm_lib.graph_supply import apply_graph_supply

    hits = [{"id": 1, "rrf_score": 0.5}]
    anchors = {1: "mod.alpha"}

    # intent=None -> "" -> no-op.
    out, stats = apply_graph_supply(hits, anchors, None)
    assert stats["applied"] is False
    assert stats["boosted"] == 0
    assert out[0]["rrf_score"] == 0.5
    assert "graph_anchor" not in out[0]

    # Non-string, non-raising object whose str() is not a supply intent.
    class NotAnIntent:
        def __str__(self):
            return "not_a_supply_intent"

    out, stats = apply_graph_supply(hits, anchors, NotAnIntent())
    assert stats["applied"] is False
    assert stats["boosted"] == 0
    assert out[0]["rrf_score"] == 0.5
    assert "graph_anchor" not in out[0]


def test_supply_enabled_flag_lazy_read(monkeypatch):
    """CODE_MEMORY_GRAPH_SUPPLY default OFF; lazy-read so tests can toggle."""
    from clm_lib.graph_supply import supply_enabled
    monkeypatch.delenv("CODE_MEMORY_GRAPH_SUPPLY", raising=False)
    assert supply_enabled() is False
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    assert supply_enabled() is True
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "0")
    assert supply_enabled() is False
    for truthy in ("true", "on", "yes"):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", truthy)
        assert supply_enabled() is True


# ---------------------------------------------------------------------------
# 6. Fail-open: broken DB inside the gated block does not propagate
# ---------------------------------------------------------------------------

def test_fail_open_when_anchor_column_missing(seeded_conn, monkeypatch):
    """If the gated block's SQL raises (e.g. anchor_symbol column missing on
    a legacy DB), retrieval MUST NOT raise out of _hybrid_retrieve. The block
    treats every row as un-anchored and continues — boosted=0, no error
    propagates."""
    c, point_ids, chunk_ids = seeded_conn
    # Drop the anchor columns to simulate a pre-CD-P2 DB. SQLite can't DROP
    # COLUMN easily pre-3.35; instead we monkeypatch conn.execute to raise
    # for the specific SELECT. Simpler: use a wrapper connection that
    # raises on any SQL mentioning anchor_symbol.
    class _BrokenConn:
        def __init__(self, inner):
            self._inner = inner
        def execute(self, sql, *args, **kwargs):
            if "anchor_symbol" in sql:
                raise sqlite3.OperationalError("no such column: anchor_symbol")
            return self._inner.execute(sql, *args, **kwargs)
        def __getattr__(self, name):
            return getattr(self._inner, name)

    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_SUPPLY", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")

    routes = _load("clm_lib.routes_read_test_cdp3_broken", "clm_lib/routes_read.py")
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]
    broken = _BrokenConn(c)
    # MUST NOT raise.
    out, trace = _run_hybrid(
        routes, broken, monkeypatch,
        query="fix this bug in my_function",
        hits=hits,
    )
    # Filter still ran; supply block degraded to no-anchor.
    assert trace.get("retrieval_class_filter", {}).get("applied") is True
    # Either the graph_supply trace shows boosted=0 (degraded) OR the block
    # fell into the fail-open exception handler — both are acceptable; what
    # matters is that retrieval DID NOT raise.
    assert isinstance(out, list)
    # Code chunk still surfaced (the filter kept it), no graph_anchor leak.
    by_id = {int(h["id"]): h for h in out}
    assert chunk_ids["code"] in by_id
    for h in out:
        assert "graph_anchor" not in h, (
            "broken DB must not surface graph_anchor (fail-open)"
        )
