"""Regression tests for CD-P0-A containment (2026-08-11).

Invariant under test: adding the retrieval_class policy MUST be additive and
feature-gated. When all gates are at their default
(CODE_MEMORY_TAXONOMY_ENABLED=0, CODE_MEMORY_FILTER_ENABLED=0,
CODE_MEMORY_LEGACY_COMPAT=1) the retrieval path and the distill INSERT path
MUST remain byte-identical to P1a — no new columns are consulted, no rows are
rewritten, no hits are dropped.

B-02 rewrite (2026-08-11): the previous suite materially false-passed. The
"flags-off parity" test only checked the flag helper function, never called
_hybrid_retrieve. The "legacy admitted/dropped" tests did not execute
filtering. The distill test bypassed insert_point() using direct SQL. This
rewrite drives the REAL code paths end-to-end against an in-memory SQLite
DB, with the semantic/sparse channels stubbed so the retrieval_class filter
and ranking are exercised deterministically. No live embedding service or
backup DB is required.

N-01 rewrite (2026-08-11, same day): the previous "P1a parity" test was
self-comparison — it invoked the CURRENT `_hybrid_retrieve` twice and only
proved the changed code is deterministic against itself. A regression shared
by both current runs would false-pass. This rewrite uses OPTION A: the
genuine P1a behaviour was captured once via `git worktree add` at commit
b1a619a (the last commit before this containment work) into
`tests/fixtures/p1a_hybrid_retrieve_parity.json` by
`tests/fixtures/_capture_p1a_baseline.py`. The parity test now drives the
CURRENT `_hybrid_retrieve` (flags OFF) on the same seed + queries + stubs
and asserts the FULL ordered hit dictionaries — every observable field —
EXACTLY equal the frozen P1a fixture. Any future change that alters the
flags-off output (drops a hit, reorders, mutates a field, leaks a trace key)
fails this test against a ground-truth baseline independent of the current
code.

Pinned invariants:

1. **Flags-off parity**: with default env, _hybrid_retrieve's ordered hit
   list is byte-identical to the frozen P1a fixture across multiple queries.
   We additionally prove the filter block is never entered (no trace key,
   no _detect_query_intent call) and every seeded chunk reaches the output.

2. **Taxonomy writes**: when CODE_MEMORY_TAXONOMY_ENABLED=1, distill's
   insert_point populates retrieval_class from classify_record; when OFF,
   the schema default 'legacy' holds. The REAL insert_point() function is
   invoked — not a SQL mirror.

3. **Filter behaviour**: when CODE_MEMORY_FILTER_ENABLED=1, a code-intent
   query keeps code chunks; an unmatched (ambiguous) query defaults to
   'mixed' (fail-open, B-01) and applies NO filter. The 'conversation'
   intent is not reachable as a default; we assert the allowlist directly
   for the explicit-intent case via _retrieval_class_allowlist.

4. **Legacy compat**: when CODE_MEMORY_FILTER_ENABLED=1 AND
   CODE_MEMORY_LEGACY_COMPAT=1 (default), rows with retrieval_class='legacy'
   are ALWAYS admitted regardless of intent. Setting LEGACY_COMPAT=0 drops
   them. This protects pre-taxonomy corpora from silent recall loss.

5. **Migration idempotence**: ensure_schema() is additive — running it twice
   on a DB that already has the columns adds nothing and does not error.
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
    """Load the frozen P1a baseline captured from commit b1a619a.

    The fixture is produced by tests/fixtures/_capture_p1a_baseline.py run
    inside a `git worktree add` of b1a619a. It contains, for each query, the
    FULL ordered hit list the P1a `_hybrid_retrieve` emitted with the same
    seed + stubs the test uses. Loading it lazily (per-test) keeps import
    time cheap and lets pytest report a clear skip if the fixture is absent.
    """
    if not P1A_PARITY_FIXTURE.exists():
        pytest.fail(
            f"P1a parity fixture missing: {P1A_PARITY_FIXTURE}. Regenerate by "
            f"running `git worktree add --detach <tmp> b1a619a` then "
            f"`python tests/fixtures/_capture_p1a_baseline.py <tmp> <repo_root> "
            f"{P1A_PARITY_FIXTURE}`."
        )
    return json.loads(P1A_PARITY_FIXTURE.read_text(encoding="utf-8"))


def _normalize_hit(hit: dict) -> dict:
    """Match the normalisation the capture script applied: sort list-typed
    fields that _finalize_hit_ranking appends (literal_phrase_matches,
    identifier_matches) so dict-equality is order-insensitive for those
    specific list values. Every other field is compared verbatim."""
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
    Yields (conn, point_ids_by_class, chunk_ids_by_class)."""
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    schema = _load("clm_lib.schema_test_cdp0_seed", "clm_lib/schema.py")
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
    c.commit()
    yield c, point_ids, chunk_ids
    c.close()


def _hit(cid: int, raw_turn_id: int | None = None) -> dict:
    """Build a synthetic channel hit for chunk id ``cid``. The shape matches
    what fts_query/vector_query/etc. emit upstream of the filter.

    ``raw_turn_id`` defaults to the chunk id so each synthetic hit has a
    UNIQUE raw_turn_id. _finalize_hit_ranking caps at max_per_raw_turn=2;
    sharing one raw_turn_id across all seeded chunks would silently truncate
    the output to 2 rows and mask the filter behaviour under test."""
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
    without a live embedding service, sparse index, or FTS corpus.

    Only the ``fts`` channel returns hits; every other channel returns an
    empty list. filter_hits_by_zone is the identity. _read_rerank_cache is
    a miss. clm_lib.rerank.rerank returns None (fail-open — leaves the RRF
    ordering standing)."""
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "0")  # sparse channel disabled entirely
    monkeypatch.setattr(mod, "schema_hint_fast_path", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "fts_query", lambda *_: list(fts_hits), raising=False)
    monkeypatch.setattr(mod, "vector_query", lambda *_: [], raising=False)
    monkeypatch.setattr(mod, "_semantic_hits", lambda *_: ([], None))
    monkeypatch.setattr(mod, "filter_hits_by_zone", lambda _c, h, _z, _s: h,
                        raising=False)
    monkeypatch.setattr(mod, "_read_rerank_cache", lambda *_: ({}, "cache_miss"))
    # Install a fake clm_lib.rerank module through sys.modules so the lazy
    # `from clm_lib.rerank import rerank` inside _hybrid_retrieve resolves
    # to a stub that returns None (fail-open, RRF ordering stands).
    fake_rerank_mod = type(sys)("clm_lib.rerank")
    fake_rerank_mod.rerank = lambda *a, **k: None
    fake_rerank_mod._last_error = None
    monkeypatch.setitem(sys.modules, "clm_lib.rerank", fake_rerank_mod)
    if "clm_lib" in sys.modules:
        monkeypatch.setattr(sys.modules["clm_lib"], "rerank", fake_rerank_mod,
                            raising=False)


def _run_hybrid(mod, conn, monkeypatch, *, query: str, hits: list[dict],
                top_k: int = 10, candidate_k: int = 30):
    """Drive the real _hybrid_retrieve with stub channels. Returns the
    (hits, trace) pair after the filter + ranking pipeline."""
    _install_channel_stubs(mod, monkeypatch, fts_hits=hits)
    trace: dict = {}
    out = mod._hybrid_retrieve(conn, query, top_k, [], None, candidate_k, trace)
    return out, trace


# ---------------------------------------------------------------------------
# 1. Taxonomy constants and classify_retrieval_class mapping
# ---------------------------------------------------------------------------

def test_taxonomy_constants_exposed():
    """B-04: only retrieval_class labels are exposed. The unwired parallel
    POINT_TYPES / POINT_TYPE_TAXONOMY_VERSION / POINT_TYPE_LEGACY_DEFAULT
    constants are REMOVED — exactly ONE authoritative taxonomy field exists."""
    schema = _load("clm_lib.schema_test_cdp0_constants", "clm_lib/schema.py")
    for cls in ("conversation", "code", "documentation", "mixed", "legacy"):
        assert cls in schema.RETRIEVAL_CLASSES
    # B-04 deferral: the parallel point_type taxonomy is gone.
    assert not hasattr(schema, "POINT_TYPES"), (
        "POINT_TYPES must be removed (B-04); point_type taxonomy is deferred"
    )
    assert not hasattr(schema, "POINT_TYPE_TAXONOMY_VERSION"), (
        "POINT_TYPE_TAXONOMY_VERSION must be removed (B-04)"
    )
    assert not hasattr(schema, "POINT_TYPE_LEGACY_DEFAULT"), (
        "POINT_TYPE_LEGACY_DEFAULT must be removed (B-04)"
    )


def test_classify_retrieval_class_mapping():
    cc = _load("clm_lib.code_classifier_test_cdp0", "clm_lib/code_classifier.py")
    Cls = cc.Classification
    base = dict(reason="t", route="manual", ext="md", code_score=0,
                prose_score=0, frontmatter=False)
    assert cc.classify_retrieval_class(Cls(cls="knowledge", **base)) == "conversation"
    assert cc.classify_retrieval_class(Cls(cls="code_dump", **base)) == "code"
    assert cc.classify_retrieval_class(
        Cls(cls="curated_allowlist", **base)) == "documentation"
    assert cc.classify_retrieval_class(Cls(cls="unknown", **base)) == "mixed"
    # Unknown future label and None both default to legacy (fail-safe).
    assert cc.classify_retrieval_class(Cls(cls="never_seen", **base)) == "legacy"
    assert cc.classify_retrieval_class(None) == "legacy"


# ---------------------------------------------------------------------------
# 2. Feature flags default-OFF and lazy-read
# ---------------------------------------------------------------------------

def test_flags_default_off(monkeypatch):
    monkeypatch.delenv("CODE_MEMORY_TAXONOMY_ENABLED", raising=False)
    monkeypatch.delenv("CODE_MEMORY_FILTER_ENABLED", raising=False)
    monkeypatch.delenv("CODE_MEMORY_LEGACY_COMPAT", raising=False)
    cc = _load("clm_lib.code_classifier_test_cdp0_flags", "clm_lib/code_classifier.py")
    assert cc.taxonomy_enabled() is False
    assert cc.filter_enabled() is False
    assert cc.legacy_compat_enabled() is True  # default ON


def test_flags_lazy_read(monkeypatch):
    cc = _load("clm_lib.code_classifier_test_cdp0_lazy", "clm_lib/code_classifier.py")
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "1")
    assert cc.taxonomy_enabled() is True
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "0")
    assert cc.taxonomy_enabled() is False


# ---------------------------------------------------------------------------
# 3. Schema additive columns exist after ensure_schema, benign defaults
# ---------------------------------------------------------------------------

def test_schema_additive_columns(seeded_conn):
    """retrieval_class is the ONLY new taxonomy column (B-04 deferral)."""
    c, _, _ = seeded_conn
    cols = {row[1] for row in c.execute("PRAGMA table_info(distilled_points)")}
    assert "retrieval_class" in cols, "retrieval_class must exist"
    assert "point_subtype" not in cols, (
        "point_subtype must NOT exist after B-04 (unwired parallel taxonomy "
        "removed to keep exactly ONE authoritative taxonomy field)"
    )
    # Default value matches the benign sentinel.
    c.execute(
        "INSERT INTO raw_turns(writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "('w2','s2','y.md','p','r','h2','2026-08-11T00:00:00Z')"
    )
    rt2 = c.execute("SELECT id FROM raw_turns WHERE writer='w2'").fetchone()[0]
    c.execute(
        "INSERT INTO distilled_points(raw_turn_id, subject, point, point_type, "
        "confidence, created_at) VALUES (?,?,?,?,?,?)",
        (rt2, "s", "default-row", "extractive", 0.5, "2026-08-11T00:00:00Z"),
    )
    row = c.execute(
        "SELECT retrieval_class FROM distilled_points WHERE point='default-row'"
    ).fetchone()
    assert row[0] == "legacy", (
        f"default retrieval_class should be legacy, got {row[0]!r}"
    )


def test_ensure_schema_is_idempotent():
    """B-02 migration idempotence: running ensure_schema twice on a DB that
    already has the columns adds nothing and does not error."""
    c = sqlite3.connect(":memory:")
    schema = _load("clm_lib.schema_test_cdp0_idem", "clm_lib/schema.py")
    schema.ensure_schema(c)
    cols_first = {row[1] for row in c.execute("PRAGMA table_info(distilled_points)")}
    count_first = c.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
    # Second application must be a no-op.
    schema.ensure_schema(c)
    cols_second = {row[1] for row in c.execute("PRAGMA table_info(distilled_points)")}
    count_second = c.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
    assert cols_first == cols_second, (
        f"ensure_schema twice must not change the column set: "
        f"{cols_first ^ cols_second}"
    )
    assert count_first == count_second == 0, (
        "ensure_schema twice must not insert phantom rows"
    )
    c.close()


# ---------------------------------------------------------------------------
# 4. Retrieval_class filter behaviour in _hybrid_retrieve (REAL invocation)
# ---------------------------------------------------------------------------

def test_filter_off_parity_with_baseline(seeded_conn, monkeypatch):
    """N-01 flags-OFF parity: current `_hybrid_retrieve` output under
    CODE_MEMORY_FILTER_ENABLED=0 MUST equal the frozen P1a (commit b1a619a)
    baseline byte-for-byte on EVERY observable field and ordering.

    Option used: OPTION A — genuine P1a baseline. The fixture
    tests/fixtures/p1a_hybrid_retrieve_parity.json was produced by running
    tests/fixtures/_capture_p1a_baseline.py inside a `git worktree add` of
    b1a619a, which loaded the P1a bin/clm_lib/routes_read.py and drove its
    `_hybrid_retrieve` with the SAME seed + stubs + queries this test uses.
    The fixture is therefore independent of the current (post-change) code:
    a regression that changes the flags-off path will fail here even if it
    is internally deterministic.

    Coverage:
      (a) the retrieval_class_filter trace key is absent (block never ran),
      (b) _detect_query_intent is never invoked (spy),
      (c) every seeded chunk is in the output (no filtering),
      (d) the FULL ordered hit dictionaries (every observable field, not
          just id+score) EXACTLY equal the frozen P1a fixture across multiple
          queries (ambiguous, code-intent, doc-intent, unmatched)."""
    c, point_ids, chunk_ids = seeded_conn
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "0")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "0")

    fixture = _load_p1a_parity_fixture()
    # Sanity: the fixture's recorded seed must match what this test seeds.
    assert fixture["seed"]["chunk_ids"] == chunk_ids, (
        f"fixture seed chunk_ids {fixture['seed']['chunk_ids']} != test "
        f"seed {chunk_ids} — the fixture was captured against a different "
        f"seed; regenerate it via _capture_p1a_baseline.py"
    )

    # Build candidate hits in deterministic chunk-id order — the same input
    # the capture script fed to P1a.
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]

    # Spy on _detect_query_intent: with the flag OFF it MUST NOT be called
    # (B-03 — env var is checked before any code_classifier import).
    spy = {"called": False}

    for query, expected in fixture["queries"].items():
        routes = _load(
            f"clm_lib.routes_read_test_cdp0_parity_{abs(hash(query)) & 0xFFFF:x}",
            "clm_lib/routes_read.py",
        )
        real_detect = routes._detect_query_intent
        def _spy_detect(q, _real=real_detect):
            spy["called"] = True
            return _real(q)
        monkeypatch.setattr(routes, "_detect_query_intent", _spy_detect)

        out, trace = _run_hybrid(routes, c, monkeypatch, query=query, hits=hits)

        # (a) The filter block must NOT have been entered.
        assert "retrieval_class_filter" not in trace, (
            f"flag OFF must skip the retrieval_class_filter block entirely "
            f"for query {query!r}; trace keys: {sorted(trace.keys())}"
        )
        # (b) _detect_query_intent must NOT have been called.
        assert spy["called"] is False, (
            f"_detect_query_intent must NOT be invoked for query {query!r} "
            f"when CODE_MEMORY_FILTER_ENABLED=0"
        )
        spy["called"] = False  # reset for next query

        # (c) All four chunks MUST be in the final output (no filtering).
        returned_ids = [int(h["id"]) for h in out]
        assert set(returned_ids) == set(chunk_ids.values()), (
            f"flag OFF must return every seeded chunk for query {query!r}; "
            f"got {returned_ids}"
        )

        # (d) FULL ordered equality vs the P1a fixture. Compare every
        # observable field, in order, dict-by-dict. A regression that drops
        # a hit, reorders, mutates ranking_score/rrf_score/channel_ranks/
        # rrf_contributions, or leaks a new field fails HERE.
        expected_hits = expected["hits"]
        actual_hits = [_normalize_hit(h) for h in out]
        assert len(actual_hits) == len(expected_hits), (
            f"query {query!r}: hit count diverged from P1a — "
            f"actual {len(actual_hits)} vs P1a {len(expected_hits)}. "
            f"A future regression in the flags-off path (e.g. accidental "
            f"filtering, ranking change, hit drop) must fail here."
        )
        for i, (act, exp) in enumerate(zip(actual_hits, expected_hits)):
            assert act == exp, (
                f"query {query!r} hit[{i}] diverged from P1a baseline.\n"
                f"  actual: {json.dumps(act, sort_keys=True, default=str)}\n"
                f"  P1a   : {json.dumps(exp, sort_keys=True, default=str)}\n"
                f"The flags-off path MUST be byte-identical to P1a — any "
                f"divergence indicates a containment regression."
            )


def test_intent_detection_fail_open_default():
    """B-01: unmatched non-empty query MUST default to 'mixed' (no filter),
    NOT to 'conversation'. 'conversation' is reserved for explicit signals
    and is never the default."""
    routes = _load("clm_lib.routes_read_test_cdp0_intent", "clm_lib/routes_read.py")
    assert routes._detect_query_intent("") == "mixed"
    assert routes._detect_query_intent("   ") == "mixed"
    assert routes._detect_query_intent("how do I fix this bug in my_function?") == "code"
    assert routes._detect_query_intent("đọc tài liệu readme") == "documentation"
    # B-01: an unmatched non-empty query MUST fail-open to "mixed" — the
    # previous "conversation" default silently dropped code-class rows.
    assert routes._detect_query_intent("hi anh, kể chuyện hôm qua") == "mixed"
    assert routes._detect_query_intent("what did we decide yesterday?") == "mixed"
    # code + doc signal = mixed (no filter).
    assert routes._detect_query_intent("find the bug in the readme docs") == "mixed"


def test_retrieval_class_allowlist():
    routes = _load("clm_lib.routes_read_test_cdp0_allow", "clm_lib/routes_read.py")
    assert routes._retrieval_class_allowlist("code") == frozenset(
        {"code", "mixed", "documentation"})
    assert routes._retrieval_class_allowlist("conversation") == frozenset(
        {"conversation", "documentation", "mixed"})
    assert routes._retrieval_class_allowlist("documentation") == frozenset(
        {"documentation", "mixed"})
    assert routes._retrieval_class_allowlist("mixed") == frozenset(
        {"conversation", "code", "documentation", "mixed"})
    # Unknown intent falls through to the mixed (no-op) allowlist.
    assert routes._retrieval_class_allowlist("never_seen") == frozenset(
        {"conversation", "code", "documentation", "mixed"})


def test_filter_on_code_intent_keeps_code_drops_conversation(
        seeded_conn, monkeypatch):
    """REAL filter invocation: with CODE_MEMORY_FILTER_ENABLED=1 and a code-
    intent query, the code-class chunk MUST be kept; the conversation-class
    chunk MUST be dropped. legacy is admitted by default (LEGACY_COMPAT=1)."""
    c, point_ids, chunk_ids = seeded_conn
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")

    routes = _load("clm_lib.routes_read_test_cdp0_flt_code",
                   "clm_lib/routes_read.py")
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]
    out, trace = _run_hybrid(
        routes, c, monkeypatch,
        query="fix this bug in my_function",  # code intent
        hits=hits,
    )
    returned_ids = {int(h["id"]) for h in out}
    assert chunk_ids["code"] in returned_ids, "code chunk must be kept"
    assert chunk_ids["documentation"] in returned_ids, (
        "documentation chunk admitted under code intent"
    )
    assert chunk_ids["legacy"] in returned_ids, (
        "legacy chunk admitted by LEGACY_COMPAT=1"
    )
    assert chunk_ids["conversation"] not in returned_ids, (
        "conversation chunk must be dropped under code intent"
    )
    assert trace.get("retrieval_class_filter", {}).get("applied") is True
    assert trace["retrieval_class_filter"]["intent"] == "code"
    assert trace["retrieval_class_filter"]["dropped"] == 1
    assert trace["retrieval_class_filter"]["kept_legacy"] == 1


def test_filter_on_ambiguous_query_fail_open_no_filter(
        seeded_conn, monkeypatch):
    """B-01 + B-02: even with CODE_MEMORY_FILTER_ENABLED=1, an unmatched
    (ambiguous) query MUST default to 'mixed' and apply NO filter. This is
    the fail-open contract that protects recall on ordinary ambiguous
    queries."""
    c, point_ids, chunk_ids = seeded_conn
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")

    routes = _load("clm_lib.routes_read_test_cdp0_flt_mixed",
                   "clm_lib/routes_read.py")
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]
    out, trace = _run_hybrid(
        routes, c, monkeypatch,
        query="hi anh, kể chuyện hôm qua",  # no code/doc token -> mixed (B-01)
        hits=hits,
    )
    returned_ids = {int(h["id"]) for h in out}
    # With intent='mixed' the filter is a no-op: every chunk admitted.
    assert returned_ids == set(chunk_ids.values()), (
        f"mixed intent must admit every chunk; got {returned_ids}"
    )
    assert trace["retrieval_class_filter"]["intent"] == "mixed"
    assert trace["retrieval_class_filter"]["dropped"] == 0


def test_filter_on_legacy_compat_off_drops_legacy(seeded_conn, monkeypatch):
    """When CODE_MEMORY_FILTER_ENABLED=1 AND CODE_MEMORY_LEGACY_COMPAT=0, the
    operator opts out of legacy admission: legacy rows are dropped under a
    non-mixed intent (they are not in any allowlist)."""
    c, point_ids, chunk_ids = seeded_conn
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "0")

    routes = _load("clm_lib.routes_read_test_cdp0_flt_nolc",
                   "clm_lib/routes_read.py")
    hits = [_hit(chunk_ids[cls]) for cls in
            ("conversation", "code", "documentation", "legacy")]
    out, trace = _run_hybrid(
        routes, c, monkeypatch,
        query="fix this bug in my_function",  # code intent
        hits=hits,
    )
    returned_ids = {int(h["id"]) for h in out}
    assert chunk_ids["code"] in returned_ids
    assert chunk_ids["legacy"] not in returned_ids, (
        "with LEGACY_COMPAT=0 the legacy chunk must be dropped under code "
        "intent (legacy is not in the code allowlist)"
    )
    assert trace["retrieval_class_filter"]["legacy_compat"] is False


# ---------------------------------------------------------------------------
# 5. Distill INSERT path (REAL insert_point invocation)
# ---------------------------------------------------------------------------

def _make_turn_and_point():
    """Build a minimal RawTurn + Point that insert_point accepts."""
    distill = _load("clm_librarian_distill_test_cdp0_" + os.urandom(4).hex(),
                    "clm_librarian_distill.py")
    turn = distill.RawTurn(
        id=1, writer="w", session_id="s", project="p",
        source_path="x.md", source_line_start=0, source_line_end=0,
        assistant_timestamp="2026-08-11T00:00:00Z",
        user_prompt="hello", assistant_response="world",
        source_type="session",
    )
    point = distill.Point(
        subject="s", subtopic="t", point="p1",
        confidence=0.72, evidence_snippet="e",
        tags=["s"], token_estimate=4,
    )
    return distill, turn, point


def test_insert_point_flag_off_leaves_legacy(monkeypatch):
    """REAL insert_point() invocation with the taxonomy flag OFF. The
    freshly-inserted row MUST keep the schema default 'legacy' — insert_point
    must not touch retrieval_class when CODE_MEMORY_TAXONOMY_ENABLED=0."""
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "0")
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    schema = _load("clm_lib.schema_test_cdp0_doff", "clm_lib/schema.py")
    schema.ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "(1,'w','s','x.md','p','r','h1','2026-08-11T00:00:00Z')"
    )
    distill, turn, point = _make_turn_and_point()
    new_id = distill.insert_point(c, turn, point)
    assert new_id is not None and int(new_id) > 0
    row = c.execute(
        "SELECT retrieval_class FROM distilled_points WHERE id=?", (new_id,)
    ).fetchone()
    assert row[0] == "legacy", (
        f"flag OFF insert_point must leave retrieval_class='legacy', got {row[0]!r}"
    )
    c.close()


def test_insert_point_flag_on_stamps_retrieval_class(monkeypatch):
    """REAL insert_point() invocation with CODE_MEMORY_TAXONOMY_ENABLED=1.
    The row's retrieval_class MUST be stamped from classify_record on the
    source turn — this proves the taxonomy-enabled writer path is wired."""
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "1")
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    schema = _load("clm_lib.schema_test_cdp0_don", "clm_lib/schema.py")
    schema.ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "(1,'w','s','x.md','p','r','h1','2026-08-11T00:00:00Z')"
    )
    distill, turn, point = _make_turn_and_point()
    new_id = distill.insert_point(c, turn, point)
    assert new_id is not None and int(new_id) > 0
    row = c.execute(
        "SELECT retrieval_class FROM distilled_points WHERE id=?", (new_id,)
    ).fetchone()
    # The synthetic turn ("hello"/"world" session prose) classifies as
    # 'knowledge' -> retrieval_class 'conversation'. We do NOT pin the
    # specific label here — only that the writer stamped SOMETHING other
    # than the schema default 'legacy'. Pinning the exact label would
    # over-fit the classifier; the contract under test is that the writer
    # ran and updated the column.
    assert row[0] != "legacy", (
        f"flag ON insert_point must stamp retrieval_class from "
        f"classify_record; got {row[0]!r} (schema default 'legacy' would "
        f"mean the writer never ran)"
    )
    assert row[0] in ("conversation", "code", "documentation", "mixed"), (
        f"stamped retrieval_class must be a valid non-legacy class, got {row[0]!r}"
    )
    c.close()


def test_insert_point_never_writes_point_subtype(monkeypatch):
    """B-04 deferral: insert_point does NOT write any point_subtype column
    (the column does not exist after B-04). Assert by checking that the
    distilled_points table has no such column even after insert_point."""
    monkeypatch.setenv("CODE_MEMORY_TAXONOMY_ENABLED", "1")
    c = sqlite3.connect(":memory:")
    schema = _load("clm_lib.schema_test_cdp0_dnop", "clm_lib/schema.py")
    schema.ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "(1,'w','s','x.md','p','r','h1','2026-08-11T00:00:00Z')"
    )
    distill, turn, point = _make_turn_and_point()
    new_id = distill.insert_point(c, turn, point)
    assert new_id is not None
    cols = {row[1] for row in c.execute("PRAGMA table_info(distilled_points)")}
    assert "point_subtype" not in cols, (
        "B-04: point_subtype column must NOT exist (unwired parallel taxonomy "
        "removed); insert_point must not require it"
    )
    c.close()
