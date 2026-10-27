"""WHY: quality-first retrieval must preserve rerank time inside one shared wall."""
import sqlite3
import pytest
from clm_lib import retrieval_deadline as wall, routes_read as rr, retrieval_post_budget as post


@pytest.mark.parametrize("stage", ["0", "1"])
def test_a3_default_wall_is_40_for_both_old_stage_flag_values(monkeypatch, stage):
    monkeypatch.setenv("CLM_STAGE_BUDGET", stage)
    monkeypatch.delenv("CLM_QUERY_DEADLINE_MS", raising=False)
    assert wall.budget_seconds() == 40.


def test_a3_old_client_default_cannot_abort_before_server_wall():
    from q_agent.retrieval import HTTPLegacyRetrieval
    assert HTTPLegacyRetrieval().timeout >= 48.  # 40s retrieval + up to 8s yield.


@pytest.mark.parametrize("spent_before_hybrid", [0., 8.])
def test_a3_every_channel_preserves_rerank_and_response_reserve(monkeypatch, spent_before_hybrid):
    clock = [0.]
    monkeypatch.setattr(wall, "budget_seconds", lambda: 40.)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", 40. - spent_before_hybrid)
    monkeypatch.setattr(rr.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(rr.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(rr, "_env_flag", lambda name, default=False: name == "CLM_SPARSE")
    for name in ("schema_hint_fast_path", "fts_query", "vector_query"):
        monkeypatch.setattr(rr, name, lambda *a: [], raising=False)
    monkeypatch.setattr(rr, "_semantic_hits", lambda *a: ([], None))
    monkeypatch.setattr(rr, "sparse_query", lambda *a: ([], None), raising=False)
    quotas = {}
    def bounded(conn, budget, stage, fn, *args, **kwargs):
        quotas[stage] = budget
        assert budget <= max(0., 18. - spent_before_hybrid - clock[0]) + 1e-8
        if stage.endswith(".hash_vector"):
            clock[0] = 7.
        return fn(*args), None
    monkeypatch.setattr(rr, "run_channel_bounded", bounded)
    monkeypatch.setattr(post, "exhausted", lambda start, trace, stage: stage == "raw.sparse.post")
    trace = {}
    with sqlite3.connect(":memory:") as conn:
        rr._hybrid_retrieve(conn, "fixture", 5, [], [], 50, trace)
    assert quotas["raw.fts"] == 4.
    assert quotas["raw.semantic"] == 11. - spent_before_hybrid
    assert quotas["raw.sparse"] == 11. - spent_before_hybrid
    assert trace["retrieval_budget"]["rerank_s"] == 20.
    assert trace["retrieval_budget"]["assembly_s"] == 2.

def test_a3_rerank_gets_20s_without_shrinking_pool(monkeypatch):
    from test_ws1_rerank_cache_read import (
        _load_routes_read, _make_fake_hits, _install_stub_channels,
        _install_chunk_text_table, _install_fake_rerank_module)
    routes = _load_routes_read()
    monkeypatch.setattr(wall, "budget_seconds", lambda: 40.)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", 40.)
    monkeypatch.setattr(routes.time, "monotonic", lambda: 0.)
    monkeypatch.setattr(routes.time, "perf_counter", lambda: 0.)
    hits = _make_fake_hits(30)
    _install_stub_channels(routes, monkeypatch, hits)
    seen = []
    def online(query, docs, top_n=None, timeout=None):
        seen.append((len(docs), timeout))
        return [(i, 1. - i / 100) for i in range(len(docs))]
    _install_fake_rerank_module(monkeypatch, online, None)
    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE rag_chunks(id PRIMARY KEY, deleted_at, chunk_text)")
        _install_chunk_text_table(conn, hits)
        monkeypatch.setattr(routes, "_read_rerank_cache", lambda *a: ({}, "cache_miss"))
        trace = {}
        routes._hybrid_retrieve(conn, "q", 5, [], None, 50, trace)
    assert seen == [(30, 20.)]
    assert trace["reranker"]["applied"]


@pytest.mark.parametrize("total", [2., 5., 12., 40., 120.])
def test_a3_explicit_override_never_creates_extra_budget(total):
    policy = wall.split_budget(total)
    assert policy["assembly_s"] >= 1.
    assert policy["retrieval_s"] > 0 and policy["rerank_s"] > 0
    assert sum(policy[k] for k in ("retrieval_s", "rerank_s", "assembly_s")) == pytest.approx(total)
    if total == 40.:
        assert policy == {"total_s": 40., "retrieval_s": 18., "rerank_s": 20., "assembly_s": 2.}


def test_a3_policy_checkpoint_cannot_spend_rerank_reserve(monkeypatch):
    monkeypatch.setattr(wall, "budget_seconds", lambda: 2.)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    monkeypatch.setattr(rr, "_env_flag", lambda *a: False)
    monkeypatch.setattr(rr, "schema_hint_fast_path", lambda *a: [], raising=False)
    monkeypatch.setattr(rr, "fts_query", lambda *a: [{"id": 7}], raising=False)
    monkeypatch.setattr(rr, "vector_query", lambda *a: [], raising=False)
    monkeypatch.setattr(post, "exhausted", lambda start, trace, stage: stage == "raw.hash_vector.post")
    def slow_scope(conn, *args):
        conn.execute("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n "
                     "WHERE x<100000000) SELECT sum(x) FROM n").fetchall()
        return [{"id": 7}]
    monkeypatch.setattr(rr, "filter_hits_by_zone", slow_scope, raising=False)
    trace = {}
    with sqlite3.connect(":memory:") as conn:
        assert rr._hybrid_retrieve(conn, "q", 5, ["private"], [], 10, trace) == []
    assert any(e["stage"] == "raw.fts.checkpoint" and e["action"].startswith("interrupted")
               for e in trace["deadline_events"])
    assert trace["stage_ms"]["raw.fts.checkpoint"] < 1500.


def test_a3_reused_worker_key_includes_deadline_policy_source():
    from pathlib import Path
    versions, _ = wall._worker_cache_key(rr.__file__, "handle_query")
    assert str(Path(wall.__file__).resolve()) in {row[0] for row in versions}
