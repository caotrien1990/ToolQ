"""Regression tests for WS1 rerank cache-read + online classification (2026-08-06).

Covers the invariants from WS1 (rerank bottleneck fix) and the round-2 fix
that teaches _hybrid_retrieve to distinguish online_timeout from online_error
by reading clm_lib.rerank._last_error.

Style: pytest + in-memory sqlite. Loads routes_read via importlib so we don't
pull the heavy clm_librarian_api __main__ module; we never call
_bind_api_globals in these tests because _read_rerank_cache only needs `conn`
and stdlib imports.
"""
from __future__ import annotations

import hashlib
import importlib.util
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def _load_routes_read():
    """Load routes_read.py as a standalone module without running __main__."""
    spec = importlib.util.spec_from_file_location(
        "routes_read_ws1_test", BIN / "clm_lib" / "routes_read.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def routes_read():
    return _load_routes_read()


@pytest.fixture()
def mem_conn():
    """In-memory sqlite with rerank_cache + rag_chunks pre-created."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE rerank_cache("
        "query_sha256 TEXT NOT NULL, chunk_id INTEGER NOT NULL, "
        "rank INTEGER NOT NULL, created_at TEXT NOT NULL, "
        "PRIMARY KEY(query_sha256, chunk_id))"
    )
    conn.execute(
        "CREATE TABLE rag_chunks("
        "id INTEGER PRIMARY KEY, deleted_at TEXT, chunk_text TEXT)"
    )
    yield conn
    conn.close()


def _qid(query: str) -> str:
    return hashlib.sha256(query.encode("utf-8")).hexdigest()


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat()


def _seed_chunks(conn, ids, deleted_ids=()):
    for cid in ids:
        deleted = _iso(datetime.now(timezone.utc)) if cid in deleted_ids else None
        conn.execute(
            "INSERT INTO rag_chunks(id, deleted_at, chunk_text) VALUES(?,?,?)",
            (cid, deleted, f"chunk {cid}"),
        )
    conn.commit()


def _seed_cache(conn, query, rows):
    """rows: iterable of (chunk_id, rank, created_at_iso)."""
    qid = _qid(query)
    for cid, rank, created in rows:
        conn.execute(
            "INSERT INTO rerank_cache(query_sha256, chunk_id, rank, created_at) "
            "VALUES(?,?,?,?)",
            (qid, cid, rank, created),
        )
    conn.commit()


# --- _read_rerank_cache invariants -------------------------------------------


def test_cache_valid_row_within_ttl_is_kept(routes_read, mem_conn):
    _seed_chunks(mem_conn, [10, 11, 12])
    now = datetime.now(timezone.utc)
    _seed_cache(mem_conn, "q", [(10, 1, _iso(now - timedelta(hours=1)))])
    cached, src = routes_read._read_rerank_cache(
        mem_conn, "q", {10, 11, 12}, min_hits=1
    )
    assert src == "cache_full"
    assert cached == {10: 1}


def test_cache_row_older_than_ttl_is_dropped(routes_read, mem_conn):
    _seed_chunks(mem_conn, [10, 11, 12])
    stale = datetime.now(timezone.utc) - timedelta(hours=25)
    _seed_cache(mem_conn, "q", [(10, 1, _iso(stale))])
    cached, src = routes_read._read_rerank_cache(
        mem_conn, "q", {10, 11, 12}, min_hits=1
    )
    assert src == "cache_miss"
    assert cached == {}


def test_cache_row_with_deleted_chunk_is_dropped(routes_read, mem_conn):
    _seed_chunks(mem_conn, [10, 11, 12], deleted_ids={10})
    now = datetime.now(timezone.utc)
    _seed_cache(mem_conn, "q", [(10, 1, _iso(now))])
    cached, src = routes_read._read_rerank_cache(
        mem_conn, "q", {10, 11, 12}, min_hits=1
    )
    assert src == "cache_miss"
    assert cached == {}


def test_cache_row_outside_candidate_pool_is_dropped(routes_read, mem_conn):
    _seed_chunks(mem_conn, [10, 11, 12, 99])
    now = datetime.now(timezone.utc)
    _seed_cache(mem_conn, "q", [(99, 1, _iso(now))])
    cached, src = routes_read._read_rerank_cache(
        mem_conn, "q", {10, 11, 12}, min_hits=1
    )
    assert src == "cache_miss"
    assert cached == {}


def test_cache_full_when_valid_hits_reach_min_hits(routes_read, mem_conn):
    _seed_chunks(mem_conn, [10, 11, 12])
    now = datetime.now(timezone.utc)
    _seed_cache(
        mem_conn,
        "q",
        [(10, 1, _iso(now)), (11, 2, _iso(now)), (12, 3, _iso(now))],
    )
    cached, src = routes_read._read_rerank_cache(
        mem_conn, "q", {10, 11, 12}, min_hits=3
    )
    assert src == "cache_full"
    assert cached == {10: 1, 11: 2, 12: 3}


def test_cache_partial_when_below_min_hits(routes_read, mem_conn):
    _seed_chunks(mem_conn, [10, 11, 12])
    now = datetime.now(timezone.utc)
    _seed_cache(mem_conn, "q", [(10, 1, _iso(now))])
    cached, src = routes_read._read_rerank_cache(
        mem_conn, "q", {10, 11, 12}, min_hits=3
    )
    assert src == "cache_partial"
    assert cached == {10: 1}


def test_cache_miss_when_no_valid_rows(routes_read, mem_conn):
    _seed_chunks(mem_conn, [10, 11, 12])
    cached, src = routes_read._read_rerank_cache(
        mem_conn, "q", {10, 11, 12}, min_hits=1
    )
    assert src == "cache_miss"
    assert cached == {}


# --- _hybrid_retrieve rerank block (trace + cache behavior) ------------------


def _make_fake_hits(n=3):
    return [
        {
            "id": 100 + i,
            "raw_turn_id": 1000 + i,
            "rrf_score": 1.0 - i * 0.1,
            "score": 1.0 - i * 0.1,
            "subject": f"s{i}",
            "subtopic": "",
            "snippet": f"snip {i}",
            "source": "fts",
            "source_ref": f"p:{i}",
            "writer": "w",
            "project": "p",
            "mood": "neutral",
            "priority": 1,
        }
        for i in range(n)
    ]


def _install_stub_channels(routes_read, monkeypatch, hits):
    """Replace the four retrieval channels so _hybrid_retrieve doesn't need DB.

    The names below are normally late-bound from clm_librarian_api at request
    time via _bind_api_globals(). In tests we install them directly on the
    module, so setattr with raising=False lets us create new attributes.
    """
    monkeypatch.setattr(routes_read, "schema_hint_fast_path", lambda c, q, k: [], raising=False)
    monkeypatch.setattr(routes_read, "fts_query", lambda c, q, k: list(hits), raising=False)
    monkeypatch.setattr(routes_read, "vector_query", lambda c, q, k: [], raising=False)
    monkeypatch.setattr(routes_read, "_semantic_hits", lambda c, q, k, deadline=None, diagnostics=None: ([], None), raising=False)
    monkeypatch.setattr(routes_read, "sparse_query", lambda c, q, k, trace=None: ([], None), raising=False)
    monkeypatch.setattr(
        routes_read,
        "merge_hits",
        lambda *lists, top_k: [h for lst in lists for h in lst][:top_k],
        raising=False,
    )
    monkeypatch.setattr(
        routes_read, "filter_hits_by_zone", lambda c, h, z, sz: h, raising=False
    )
    # rrf_fuse is imported lazily inside the function; stub the import.
    fake_embed = type(sys)("clm_lib.embed")
    fake_embed.rrf_fuse = lambda *lists, k, top_k, weights, labels: [
        h for lst in lists for h in lst
    ][:top_k]
    monkeypatch.setitem(sys.modules, "clm_lib.embed", fake_embed)


def _install_fake_rerank_module(monkeypatch, rerank_fn, last_error):
    """Install a fake clm_lib.rerank module.

    routes_read does BOTH of these inside _hybrid_retrieve:
      from clm_lib.rerank import rerank as _online_rerank   # line ~334
      import clm_lib.rerank as _rmod_early                  # line ~388

    For the second to see our fake, we need sys.modules['clm_lib.rerank']
    pointing at the fake module, AND we need a parent 'clm_lib' package
    placeholder so the import system doesn't trigger a fresh filesystem load.
    """
    fake_rerank_mod = type(sys)("clm_lib.rerank")
    fake_rerank_mod.rerank = rerank_fn
    fake_rerank_mod._last_error = last_error

    # Ensure a parent package entry exists so `import clm_lib.rerank` resolves
    # to sys.modules['clm_lib.rerank'] instead of reloading from disk.
    if "clm_lib" not in sys.modules:
        fake_pkg = type(sys)("clm_lib")
        fake_pkg.__path__ = []  # mark as package
        monkeypatch.setitem(sys.modules, "clm_lib", fake_pkg)
    monkeypatch.setitem(sys.modules, "clm_lib.rerank", fake_rerank_mod)
    # Also expose the submodule on the parent package so `import clm_lib.rerank`
    # can resolve the attribute after the import.
    # type: ignore[reportAttributeAccessIssue]: the "clm_lib" entry in
    # sys.modules is a synthetic types.ModuleType created two lines above, so
    # attribute assignment is legal at runtime; pyright types ModuleType as
    # having no "rerank" member.
    monkeypatch.setattr(sys.modules["clm_lib"], "rerank", fake_rerank_mod, raising=False)
    return fake_rerank_mod


def _install_chunk_text_table(mem_conn, hits):
    mem_conn.execute(
        "CREATE TABLE IF NOT EXISTS distilled_points("
        "id INTEGER PRIMARY KEY, assist_score REAL)"
    )
    for h in hits:
        mem_conn.execute(
            "INSERT OR REPLACE INTO rag_chunks(id, deleted_at, chunk_text) "
            "VALUES(?,?,?)",
            (h["id"], None, h["snippet"]),
        )
    mem_conn.commit()


def test_cache_full_skips_online_rerank(routes_read, mem_conn, monkeypatch):
    hits = _make_fake_hits(3)
    _install_stub_channels(routes_read, monkeypatch, hits)
    _install_chunk_text_table(mem_conn, hits)

    now = datetime.now(timezone.utc)
    _seed_cache(
        mem_conn,
        "q",
        [(100, 1, _iso(now)), (101, 2, _iso(now)), (102, 3, _iso(now))],
    )

    called = {"online": 0}

    def fake_online(*_a, **_kw):
        called["online"] += 1
        return None

    _install_fake_rerank_module(monkeypatch, fake_online, None)

    trace = {}
    out = routes_read._hybrid_retrieve(
        mem_conn, "q", top_k=3, zones=[], subzones=None, candidate_k=10, trace=trace
    )
    assert called["online"] == 0, "cache_full must NOT call the online reranker"
    assert trace["reranker"]["applied"] is True
    assert trace["reranker"]["source"] == "cache_full"
    assert len(out) == 3


def test_cache_partial_invokes_online_within_query_budget(routes_read, mem_conn, monkeypatch):
    # The budget is pinned here, not inherited. The default moved from 12 s to 20 s,
    # and at 20 s the budget-derived timeout equals the 15 s cap, so the test could
    # no longer tell a budget-bound call from the old fixed 15 s.
    monkeypatch.setenv("CLM_QUERY_DEADLINE_MS", "12000")
    monkeypatch.delenv("CLM_STAGE_BUDGET", raising=False)
    hits = _make_fake_hits(3)
    _install_stub_channels(routes_read, monkeypatch, hits)
    _install_chunk_text_table(mem_conn, hits)

    now = datetime.now(timezone.utc)
    _seed_cache(mem_conn, "q", [(100, 1, _iso(now))])

    captured = {}

    def fake_online(query, docs, top_n=None, timeout=None):
        captured["timeout"] = timeout
        captured["ndocs"] = len(docs)
        # Return ranked order: index 1 best, then 0, then 2.
        return [(1, 0.9), (0, 0.5), (2, 0.1)]

    _install_fake_rerank_module(monkeypatch, fake_online, None)

    trace = {}
    routes_read._hybrid_retrieve(
        mem_conn, "q", top_k=3, zones=[], subzones=None, candidate_k=10, trace=trace
    )
    # FixQ-2612 (ISSUE-10): the reranker no longer gets a fixed 15 s. It gets
    # whatever remains of the whole-query budget (12 s here) minus a 1 s reserve
    # for response assembly. The contract under test is that the call is bounded
    # and strictly inside the budget, so the caller never waits longer than the
    # deadline it was promised.
    assert 0.0 < captured["timeout"] <= 11.0
    assert captured["ndocs"] == 3
    assert trace["reranker"]["applied"] is True
    assert trace["reranker"]["source"] == "online_success"


def test_cache_miss_invokes_online(routes_read, mem_conn, monkeypatch):
    hits = _make_fake_hits(3)
    _install_stub_channels(routes_read, monkeypatch, hits)
    _install_chunk_text_table(mem_conn, hits)

    called = {"online": 0}

    def fake_online(query, docs, top_n=None, timeout=None):
        called["online"] += 1
        return [(0, 1.0)]

    _install_fake_rerank_module(monkeypatch, fake_online, None)

    trace = {}
    routes_read._hybrid_retrieve(
        mem_conn, "q", top_k=3, zones=[], subzones=None, candidate_k=10, trace=trace
    )
    assert called["online"] == 1


def test_rank1_gets_highest_synthetic_score(routes_read, mem_conn, monkeypatch):
    """Cache path converts rank-1 (best) to the highest synthetic score."""
    hits = _make_fake_hits(3)
    _install_stub_channels(routes_read, monkeypatch, hits)
    _install_chunk_text_table(mem_conn, hits)

    now = datetime.now(timezone.utc)
    # Insert in reverse rank order so the cache must re-sort.
    _seed_cache(
        mem_conn,
        "q",
        [(102, 3, _iso(now)), (101, 2, _iso(now)), (100, 1, _iso(now))],
    )

    _install_fake_rerank_module(monkeypatch, lambda *a, **k: None, None)

    trace = {}
    out = routes_read._hybrid_retrieve(
        mem_conn, "q", top_k=3, zones=[], subzones=None, candidate_k=10, trace=trace
    )
    scores = {h["id"]: h.get("online_rerank_score") for h in out}
    assert scores[100] is not None
    assert scores[100] > scores[101] > scores[102]


def test_fail_open_online_none_keeps_upstream_order(routes_read, mem_conn, monkeypatch):
    """When rerank() returns None (any failure), hits keep upstream order."""
    hits = _make_fake_hits(3)
    _install_stub_channels(routes_read, monkeypatch, hits)
    _install_chunk_text_table(mem_conn, hits)

    _install_fake_rerank_module(
        monkeypatch, lambda *a, **k: None, "ConnectionRefusedError: refused"
    )

    trace = {}
    out = routes_read._hybrid_retrieve(
        mem_conn, "q", top_k=3, zones=[], subzones=None, candidate_k=10, trace=trace
    )
    # fail-open: reranker.applied == False, original hit ids still present
    assert trace["reranker"]["applied"] is False
    assert trace["reranker"]["source"] == "online_error"
    assert {h["id"] for h in out} == {100, 101, 102}


# --- online_timeout vs online_error classification (DEFECT 1) ----------------


@pytest.mark.parametrize(
    "last_error,expected_source",
    [
        ("TimeoutError: timed out", "online_timeout"),
        ("TimeoutError", "online_timeout"),
        ("socket.timeout: timed out", "online_timeout"),
        ("circuit_open", "online_error"),
        ("http_500", "online_error"),
        ("http_503", "online_error"),
        ("results_not_list", "online_error"),
        ("ConnectionRefusedError: [Errno 111]", "online_error"),
        ("JSONDecodeError: Expecting value", "online_error"),
    ],
)
def test_trace_classifies_timeout_vs_error(
    routes_read, mem_conn, monkeypatch, last_error, expected_source
):
    hits = _make_fake_hits(2)
    _install_stub_channels(routes_read, monkeypatch, hits)
    _install_chunk_text_table(mem_conn, hits)

    _install_fake_rerank_module(monkeypatch, lambda *a, **k: None, last_error)

    trace = {}
    routes_read._hybrid_retrieve(
        mem_conn, "q", top_k=2, zones=[], subzones=None, candidate_k=10, trace=trace
    )
    assert trace["reranker"]["applied"] is False
    assert trace["reranker"]["source"] == expected_source
    # reason is preserved verbatim from _last_error
    assert trace["reranker"]["reason"] == last_error


def test_trace_classifies_empty_results_as_error(routes_read, mem_conn, monkeypatch):
    """_ranked == [] with no _last_error → online_error, reason=empty_results."""
    hits = _make_fake_hits(2)
    _install_stub_channels(routes_read, monkeypatch, hits)
    _install_chunk_text_table(mem_conn, hits)

    _install_fake_rerank_module(monkeypatch, lambda *a, **k: [], None)

    trace = {}
    routes_read._hybrid_retrieve(
        mem_conn, "q", top_k=2, zones=[], subzones=None, candidate_k=10, trace=trace
    )
    assert trace["reranker"]["applied"] is False
    assert trace["reranker"]["source"] == "online_error"
    assert trace["reranker"]["reason"] == "empty_results"
