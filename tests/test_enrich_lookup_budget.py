"""WHY: optional enrichment must not scan unrelated points or hide its stalled stage."""
import sqlite3

import pytest

import clm_librarian_api as api
from clm_lib import retrieval_deadline as wall, routes_read as routes


@pytest.fixture
def points():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, point TEXT,
            verify_status TEXT, deleted_at TEXT);
        CREATE INDEX idx_distilled_points_deleted_at ON distilled_points(deleted_at);
        CREATE INDEX idx_distilled_points_raw_turn ON distilled_points(raw_turn_id);
    """)
    try:
        yield conn
    finally:
        conn.close()


def test_lookup_cost_is_independent_of_unrequested_live_points(points):
    points.executemany(
        "INSERT INTO distilled_points VALUES(?, ?, ?, ?, NULL)",
        ((i, i, "unrelated point", "unverified") for i in range(1, 20001)),
    )
    ticks = []
    # VM-work guard, not a machine-speed assertion: an indexed two-ID miss is
    # tiny, while scanning every live point exceeds 25,000 opcodes.
    points.set_progress_handler(lambda: ticks.append(1) or int(len(ticks) > 25), 1000)
    assert api._distilled_points_by_raw(points, [30001, 30002]) == {}


def test_lookup_preserves_latest_verified_non_deleted_per_raw(points):
    points.executemany(
        "INSERT INTO distilled_points VALUES(?, ?, ?, ?, ?)",
        [(1, 10, "older", "semantic_verified", None),
         (2, 10, "  latest   verified  ", "semantic_verified", None),
         (3, 10, "newer unverified", "unverified", None),
         (4, 10, "newest deleted", "semantic_verified", "deleted"),
         (5, 20, "other raw", "semantic_verified", None)],
    )
    assert api._distilled_points_by_raw(points, [10, 20, 10, 999]) == {
        10: "latest verified", 20: "other raw",
    }


def test_lookup_keeps_legacy_schema_fallback():
    with sqlite3.connect(":memory:") as conn:
        assert api._distilled_points_by_raw(conn, [1]) == {}
        conn.execute("CREATE TABLE distilled_points(raw_turn_id, point)")
        assert api._distilled_points_by_raw(conn, [1]) == {}
        assert api._distilled_points_by_raw(conn, []) == {}


@pytest.mark.parametrize("endpoint", ["handle_query", "handle_pre_search"])
@pytest.mark.parametrize("stalled_stage", ["enrich", "graph_presearch"])
def test_postprocess_checkpoint_identifies_work_and_preserves_final_hits(
    monkeypatch, endpoint, stalled_stage,
):
    class StopProbe(BaseException):
        pass

    checkpoints = []
    observed = []
    final_hits = [{"id": 7, "raw_turn_id": 1}]
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    monkeypatch.setattr(wall, "_CHECKPOINT",
                        lambda stage, trace, hits: checkpoints.append((stage, hits)))
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    for name, value in {
        "_parse_search_scope": lambda *a: (5, [], None),
        "require_text": lambda body, keys: body["q"],
        "QUERY_KEYS": ("q",),
        "connect_readonly": lambda: sqlite3.connect(":memory:"),
        "_scoped_candidate_limit": lambda *a: 10,
        "query_is_latest_responses": lambda q: False,
        "should_pre_search": lambda body: (True, body["q"], "test", [], {}),
        "negation_gate": lambda *a: {"flagged": False},
        "_schedule_retrieval_feedback": lambda *a: None,
    }.items():
        monkeypatch.setattr(routes, name, value, raising=False)

    def retrieve(*args):
        wall.checkpoint("raw.sparse", args[-1])
        return final_hits

    def stop():
        observed.append(checkpoints[-1])
        raise StopProbe()

    def enrich(conn, query, hits):
        if stalled_stage == "enrich":
            stop()
        return hits

    monkeypatch.setattr(routes, "_hybrid_retrieve", retrieve)
    monkeypatch.setattr(routes, "enrich_query_hits", enrich, raising=False)
    monkeypatch.setattr(routes, "graph_presearch", lambda *a: stop(), raising=False)
    with pytest.raises(StopProbe):
        getattr(routes, endpoint).__wrapped__({"q": "test", "top_k": 5})
    assert observed == [(stalled_stage, final_hits)], (
        "parent must report the real blocked stage and retain policy-filtered final hits"
    )
