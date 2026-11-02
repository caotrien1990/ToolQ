"""Bounded retrieval must spend its budget on evidence, not admission bookkeeping."""
import sqlite3

import pytest


@pytest.mark.parametrize("outcome", ["skip", "interrupt", "partial"])
def test_sparse_deadline_outcomes_do_not_unpack_none(monkeypatch, outcome):
    """WHY: skipping an optional channel must not turn retrieval into a TypeError."""
    from clm_lib import routes_read as rr, retrieval_deadline as wall, retrieval_post_budget as post
    now = [0.0]
    original_exhausted = post.exhausted
    def cross_sparse_boundary(start, trace, stage):
        exhausted = original_exhausted(start, trace, stage)
        if stage == "raw.semantic.post" and outcome == "skip":
            now[0] = 17.75  # Time can cross the retrieval-slice threshold between checks.
        return exhausted
    monkeypatch.setattr(post, "exhausted", cross_sparse_boundary)
    monkeypatch.setenv("CLM_STAGE_BUDGET", "0")
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "1")
    monkeypatch.setattr(wall, "budget_seconds", lambda: 40.0)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    monkeypatch.setattr(rr.time, "perf_counter", lambda: now[0])
    for name in ("schema_hint_fast_path", "fts_query", "vector_query"):
        monkeypatch.setattr(rr, name, lambda *args: [], raising=False)
    monkeypatch.setattr(rr, "sparse_query", lambda *args: pytest.fail("unbounded sparse"), raising=False)
    calls = []
    def bounded(conn, budget, stage, fn, *args, **kwargs):
        calls.append(stage)
        if stage.endswith(".semantic"):
            now[0] = 17.0
            return ([], None), None
        if stage.endswith(".sparse"):
            return (None, "deadline_interrupted") if outcome == "interrupt" else (([], "partial_fixture"), None)
        return [], None
    monkeypatch.setattr(rr, "run_channel_bounded", bounded)
    trace = {}
    with sqlite3.connect(":memory:") as conn:
        assert rr._hybrid_retrieve(conn, "needle", 5, [], [], 10, trace) == []
    assert ("raw.sparse" in calls) == (outcome != "skip")
    expected = {"skip": "budget_skipped_sparse", "interrupt": "deadline_interrupted",
                "partial": "partial_fixture"}[outcome]
    assert trace["sparse_errors"] == [{"branch": "raw", "error": expected}]
    assert trace["channels"]["raw.sparse"] == 0


def test_cold_admission_stops_counting_once_rejection_is_proven(monkeypatch):
    """WHY: a guard must not scan the whole corpus just to reject its BLOB scan."""
    import clm_semantic_embed as sem
    monkeypatch.setattr(sem.time, "monotonic", lambda: 100.0)
    monkeypatch.setenv("CLM_SEM_COLD_READ_MIB_PER_SEC", "32")
    monkeypatch.setattr(sem, "DIM", 1024)
    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE vector_chunks_semantic(model_version, deleted_at TEXT)")
        conn.executemany("INSERT INTO vector_chunks_semantic VALUES(?,NULL)", [("m",)] * 5000)
        # A full COUNT needs >500 VM instructions. A rejection at 6.001s
        # needs only a handful of matching rows, regardless of corpus size.
        conn.set_progress_handler(lambda: 1, 500)
        with pytest.raises(TimeoutError, match="semantic_cold_budget"):
            sem._guard_cold_semantic_read(conn, "m", 106.001)


@pytest.mark.parametrize("rows", [0, 2])
def test_cold_admission_preserves_small_corpus_and_model_filter(monkeypatch, rows):
    """WHY: bounded counting must preserve admission for cheap exact retrieval."""
    import clm_semantic_embed as sem
    monkeypatch.setattr(sem.time, "monotonic", lambda: 100.0)
    monkeypatch.setenv("CLM_SEM_COLD_READ_MIB_PER_SEC", "32")
    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE vector_chunks_semantic(model_version, deleted_at TEXT)")
        conn.executemany("INSERT INTO vector_chunks_semantic VALUES(?,NULL)", [("other",)] * 20 + [("m",)] * rows)
        sem._guard_cold_semantic_read(conn, "m", 120.0)


@pytest.mark.parametrize("raw_cost,expanded", [(10.0, False), (2.0, True)])
def test_optional_expansion_admitted_only_when_observed_cost_fits(monkeypatch, raw_cost, expanded):
    """WHY: optional expansion must not kill a worker after raw evidence is ready."""
    from clm_lib import routes_read as rr, retrieval_deadline as wall
    import clm_query_expand
    now = [0.0]
    monkeypatch.setenv("CLM_STAGE_BUDGET", "0")
    monkeypatch.setenv("CLM_QUERY_EXPAND", "1")
    monkeypatch.setenv("CLM_SPARSE", "0")
    monkeypatch.setattr(wall, "budget_seconds", lambda: 40.0)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    monkeypatch.setattr(rr.time, "perf_counter", lambda: now[0])
    monkeypatch.setattr(clm_query_expand, "build_search_branches",
                        lambda q: [("raw", q, 1.0), ("domain_expansion", q + " extra", .25)])
    for name in ("schema_hint_fast_path", "fts_query", "vector_query"):
        monkeypatch.setattr(rr, name, lambda *args: [], raising=False)
    stages = []
    def bounded(conn, budget, stage, fn, *args, **kwargs):
        stages.append(stage)
        if stage == "raw.hash_vector":
            now[0] = raw_cost
        return (([], None), None) if stage.endswith(".semantic") else ([], None)
    monkeypatch.setattr(rr, "run_channel_bounded", bounded)
    trace = {}
    with sqlite3.connect(":memory:") as conn:
        assert rr._hybrid_retrieve(conn, "needle", 5, [], [], 10, trace) == []
    assert any(s.startswith("domain_expansion.") for s in stages) == expanded
    assert "raw.fts" in stages and "raw.hash_vector" in stages
    if not expanded:
        assert any(e.get("reason") == "branch_estimate_exceeds_budget"
                   for e in trace["deadline_events"])


def test_sparse_sql_has_response_reserve_inside_unchanged_wall(monkeypatch):
    """WHY: SQL enrichment must release before the parent kills the cache-owning worker."""
    from clm_lib import routes_read as rr, retrieval_deadline as wall
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    monkeypatch.setenv("CLM_SPARSE", "1")
    monkeypatch.setenv("CLM_STAGE_BUDGET", "0")
    monkeypatch.setattr(wall, "budget_seconds", lambda: 40.0)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    monkeypatch.setattr(rr.time, "perf_counter", lambda: 0.0)
    for name in ("schema_hint_fast_path", "fts_query", "vector_query", "sparse_query"):
        monkeypatch.setattr(rr, name, lambda *a: [], raising=False)
    seen = []
    def bounded(conn, budget, stage, fn, *args, **kwargs):
        if stage.endswith(".sparse"):
            seen.append(budget)
            return [], "deadline_skipped"
        return (([], None), None) if stage.endswith(".semantic") else ([], None)
    monkeypatch.setattr(rr, "run_channel_bounded", bounded)
    trace = {}
    with sqlite3.connect(":memory:") as conn:
        rr._hybrid_retrieve(conn, "needle", 5, [], [], 10, trace)
    assert seen == [18.0]
    assert trace["sparse_errors"] == [{"branch": "raw", "error": "deadline_skipped"}]
