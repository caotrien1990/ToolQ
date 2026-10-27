"""An expensive FTS query must leave time for independent retrieval evidence."""
import sqlite3

import pytest
from clm_lib import retrieval_deadline as wall
from clm_lib import retrieval_post_budget as post
from clm_lib import routes_read as routes


@pytest.fixture
def search(monkeypatch):
    conn = sqlite3.connect(":memory:")
    calls = []
    real_exhausted = post.exhausted
    monkeypatch.setattr(wall, "budget_seconds", lambda: 2.0)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    monkeypatch.setattr(routes, "_env_flag", lambda *args: False, raising=False)
    monkeypatch.setattr(routes, "schema_hint_fast_path", lambda *args: [], raising=False)
    monkeypatch.setattr(routes, "_checkpoint_fts", lambda *args, **kwargs: [])

    def vector(conn, *args):
        calls.append("vector")
        # A prior channel's interrupt must not poison this connection.
        assert conn.execute("SELECT 1").fetchone() == (1,)
        return [{"id": 72, "score": 1.0}]

    monkeypatch.setattr(routes, "vector_query", vector, raising=False)
    # End the isolated orchestration test after the channel under examination.
    monkeypatch.setattr(post, "exhausted", lambda start, trace, stage:
                        stage == "raw.hash_vector.post" or real_exhausted(start, trace, stage))
    yield conn, calls
    conn.close()


def slow_fts(conn, *args):
    conn.execute("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n "
                 "WHERE x<100000000) SELECT sum(x) FROM n").fetchall()
    return []


@pytest.mark.parametrize("zones", [[], ["Z1"]])
def test_fts_quota_leaves_later_channel_and_preserves_scope(search, monkeypatch, zones):
    conn, calls = search
    monkeypatch.setattr(routes, "fts_query", slow_fts, raising=False)
    trace = {}
    hits = routes._hybrid_retrieve(conn, "fixture", 5, zones, None, 20, trace)
    assert calls == ["vector"], trace
    # Unverified scoped candidates must never leak through partial fallback.
    assert hits == ([] if zones else [{"id": 72, "score": 1.0}])
    assert any(event.get("reason") == "channel_quota_exceeded"
               and event["stage"] == "raw.fts" for event in trace["deadline_events"])
    assert trace["stage_ms"]["raw.fts"] < trace["query_budget_ms"]


def test_fast_fts_keeps_evidence_and_runs_next_channel(search, monkeypatch):
    conn, calls = search
    monkeypatch.setattr(routes, "fts_query", lambda *args: [{"id": 71, "score": 2.0}], raising=False)
    trace = {}
    hits = routes._hybrid_retrieve(conn, "fixture", 5, [], None, 20, trace)
    assert [hit["id"] for hit in hits] == [71, 72]
    assert calls == ["vector"]
    assert not any(event.get("reason") == "channel_quota_exceeded"
                   for event in trace["deadline_events"])


def test_real_sqlite_error_is_not_a_quota_success(search, monkeypatch):
    conn, _ = search

    def broken(conn, *args):
        return conn.execute("SELECT * FROM nonexistent_table").fetchall()

    monkeypatch.setattr(routes, "fts_query", broken, raising=False)
    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        routes._hybrid_retrieve(conn, "fixture", 5, [], None, 20, {})


def test_exhausted_global_budget_still_stops_before_later_channels(search, monkeypatch):
    conn, calls = search
    # Isolate global-wall exhaustion, not the earlier quality-slice cutoff.
    monkeypatch.setattr(wall, "split_budget", lambda total: {
        "total_s": total, "retrieval_s": total, "rerank_s": 0., "assembly_s": 0.})
    monkeypatch.setattr(routes, "schema_hint_fast_path", slow_fts, raising=False)
    monkeypatch.setattr(routes, "fts_query", lambda *args: pytest.fail("global budget exhausted"),
                        raising=False)
    trace = {}
    assert routes._hybrid_retrieve(conn, "fixture", 5, [], None, 20, trace) == []
    assert calls == []
    assert trace["postprocess_budget_exhausted"]
