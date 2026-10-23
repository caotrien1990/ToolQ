"""WHY: semantic partial work must leave postprocessing budget and remain visible to callers."""
import sqlite3
from types import SimpleNamespace

import numpy as np
import pytest

from clm_lib import routes_read as rr, retrieval_deadline as wall, retrieval_post_budget as post
from test_final_audit_semantic_stream import corpus, reject_cold


@pytest.mark.parametrize("stage_enabled,reserve", [(True, 5.), (False, 1.)])
def test_semantic_quota_reserves_postprocessing_and_reaches_search(monkeypatch, stage_enabled, reserve):
    from clm_lib import stage_budget
    monkeypatch.setattr(stage_budget, "stage_budget_enabled", lambda: stage_enabled)
    monkeypatch.setattr(stage_budget, "get_budget", lambda: SimpleNamespace(
        stage="S0", rerank_s=5., as_dict=lambda: {}))
    monkeypatch.setattr(wall, "budget_seconds", lambda: 15.)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", 15.)
    monkeypatch.setattr(rr.time, "monotonic", lambda: 0.)
    monkeypatch.setattr(rr.time, "perf_counter", lambda: 0.)
    monkeypatch.setattr(rr, "_env_flag", lambda *a: False)
    for name in ("schema_hint_fast_path", "fts_query", "vector_query"):
        monkeypatch.setattr(rr, name, lambda *a: [], raising=False)
    seen = []
    def semantic(conn, query, k, deadline=None, diagnostics=None):
        seen.append(deadline)
        if diagnostics is not None:
            diagnostics["embedding_ms"] = 20.
        return [], None
    monkeypatch.setattr(rr, "_semantic_hits", semantic)
    def bounded(conn, budget, stage, fn, *args, **kwargs):
        if stage.endswith(".semantic"):
            assert budget <= 15. - reserve
            return fn(*args), None
        return [], None
    monkeypatch.setattr(rr, "run_channel_bounded", bounded)
    monkeypatch.setattr(post, "exhausted", lambda start, trace, stage: stage == "raw.semantic.post")
    trace = {}
    with sqlite3.connect(":memory:") as conn:
        rr._hybrid_retrieve(conn, "q", 5, [], [], 50, trace)
    assert seen == [15. - reserve]
    assert trace["semantic_diagnostics"]["raw"]["embedding_ms"] == 20.


def test_semantic_search_receives_earlier_channel_deadline(monkeypatch):
    from clm_lib import embed
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", 15.)
    seen = {}
    def search(*args, **kwargs):
        seen.update(kwargs)
        return []
    monkeypatch.setattr(embed, "semantic_search", search)
    diagnostics = {}
    assert rr._semantic_hits(None, "q", 5, 9., diagnostics) == ([], None)
    assert seen["cold_deadline"] == 9.
    assert seen["diagnostics"] is diagnostics


@pytest.mark.parametrize("trace", [
    {"semantic_errors": [{"branch": "raw", "error": "semantic_partial: deadline; rows_scored=1024"}]},
    {"sparse_errors": [{"error": "backend unavailable"}]},
    {"deadline_events": [{"event": "budget_skipped_online_rerank"}]},
])
@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("reason", [None, "negated"])
def test_cooperative_partial_is_visible_without_changing_negation_policy(monkeypatch, trace, compact, reason):
    monkeypatch.setattr(rr, "clean_space", str, raising=False)
    response = {"ok": True, "result": "negation_review", "reason": reason,
                "hits": [], "retrieval_trace": trace}
    actual = rr._apply_ca_format({"format": "ca"} if compact else {}, response)
    assert actual["partial"] is True and actual["degraded"] is True
    assert actual["result"] == "negation_review" and actual["reason"] == (reason or "retrieval_partial")
    assert actual["hits"] == []


def test_empty_complete_search_is_not_mislabeled_degraded():
    response = {"ok": True, "result": "no", "hits": [], "retrieval_trace": {
        "semantic_errors": [], "sparse_errors": [], "deadline_events": []}}
    assert not rr._apply_ca_format({}, response).get("degraded")


def test_stream_diagnostics_separate_db_embedding_matrix_and_scoring(corpus, monkeypatch):
    import clm_semantic_embed as sem
    monkeypatch.setattr(sem, "_guard_cold_semantic_read", reject_cold)
    clock = [0.]
    monkeypatch.setattr(sem.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(sem.time, "monotonic", lambda: 0.)
    embed, cursor, build, multiply = sem.embed_text, sem._live_semantic_cursor, sem._build_sem_matrix, np.matmul
    def timed_embed(*args):
        clock[0] += 2.
        return embed(*args)
    class TimedCursor:
        def __init__(self):
            clock[0] += 3.
            self.cursor = cursor(corpus, "m")
        def fetchmany(self, count):
            clock[0] += 4.
            return self.cursor.fetchmany(count)
        def close(self):
            self.cursor.close()
    def timed_build(rows):
        clock[0] += 5.
        return build(rows)
    def timed_multiply(*args):
        clock[0] += 7.
        return multiply(*args)
    monkeypatch.setattr(sem, "embed_text", timed_embed)
    monkeypatch.setattr(sem, "_live_semantic_cursor", lambda *a: TimedCursor())
    monkeypatch.setattr(sem, "_build_sem_matrix", timed_build)
    monkeypatch.setattr(np, "matmul", timed_multiply)
    diagnostics = {}
    result = sem.semantic_search(corpus, "q", 5, model_version="m", cold_deadline=10.,
                                 diagnostics=diagnostics)
    assert result and result.partial_reason is None
    assert diagnostics["path"] == "stream"
    assert diagnostics["db_read_ms"] == 15000.
    assert diagnostics["embedding_ms"] == 2000.
    assert diagnostics["matrix_ms"] == 10000.
    assert diagnostics["score_ms"] == 14000.
    assert diagnostics["rows_read"] == diagnostics["rows_scored"] == 1029
    assert diagnostics["complete"] is True


def test_completed_partial_worker_reuses_cache_but_timeout_is_reaped(tmp_path, monkeypatch):
    # Partial retrieval is a valid completed protocol response, not a stuck worker.
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setenv("CLM_LIBRARIAN_DB", str(tmp_path / "librarian.db"))
    monkeypatch.setattr(wall, "budget_seconds", lambda: 2.)
    route = tmp_path / "partial_route.py"
    route.write_text(
        "import time\n"
        "calls = 0\n"
        "def handle_query(body):\n"
        "    global calls\n"
        "    calls += 1\n"
        "    if body.get('slow'): time.sleep(4)\n"
        "    return {'ok': True, 'partial': True, 'degraded': True, 'calls': calls}\n",
        encoding="utf-8",
    )
    wall.close_idle_workers()
    try:
        first = wall.execute_route(str(route), "handle_query", {}, 2., reuse_worker=True)
        second = wall.execute_route(str(route), "handle_query", {}, 2., reuse_worker=True)
        assert first["retrieval_trace"]["worker_retained"] is True
        assert second["calls"] == 2
        assert second["retrieval_trace"]["worker_pid"] == first["retrieval_trace"]["worker_pid"]
        timed_out = wall.execute_route(str(route), "handle_query", {"slow": True}, 2., reuse_worker=True)
        assert timed_out["retrieval_trace"]["worker_reaped"] is True
        assert timed_out["retrieval_trace"]["worker_retained"] is False
    finally:
        wall.close_idle_workers()


def test_materialized_diagnostics_do_not_claim_physical_reads(corpus):
    # Selection can return cached rows: its row count is not a disk-I/O counter.
    import clm_semantic_embed as sem
    diagnostics = {}
    hits = sem.semantic_search(corpus, "q", 5, model_version="m", diagnostics=diagnostics)
    assert hits
    assert diagnostics["rows_read"] is None
    assert diagnostics["rows_returned"] == diagnostics["rows_scored"] == 1029
    assert diagnostics["complete"] is True
