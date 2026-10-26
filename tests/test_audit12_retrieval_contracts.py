"""WHY: health must describe observed retrieval, aliases agree, model scans stay selective."""
import threading
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
from clm_lib import routes_read as rr, retrieval_deadline as wall, schema

ROOT = Path(__file__).resolve().parents[1]


def _health_route(monkeypatch, tmp_path):
    db = tmp_path / "health.db"
    sqlite3.connect(db).close()
    monkeypatch.setattr(rr, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(rr, "DB_PATH", db, raising=False)
    monkeypatch.setattr(rr, "Path", Path, raising=False)
    monkeypatch.setattr(rr, "connect_readonly", lambda: sqlite3.connect(db), raising=False)
    monkeypatch.setattr(rr, "get_log_event_status", lambda: (0, None), raising=False)
    monkeypatch.setattr(rr, "semantic_capability", lambda: {"semantic_ready": True, "last_semantic_error": None})
    monkeypatch.setattr(rr, "_active_api_module", lambda: SimpleNamespace(__file__=__file__))
    for name, value in (("DEFAULT_PORT", 8082), ("RUNTIME_SOURCE_SHA256", "fixture")):
        monkeypatch.setattr(rr, name, value, raising=False)
    monkeypatch.setattr(rr, "source_sha256", lambda: "fixture", raising=False)


def test_health_detects_degraded_retrieval_without_running_a_query(monkeypatch, tmp_path):
    _health_route(monkeypatch, tmp_path)
    monkeypatch.setattr(wall, "execute_route", lambda *a, **k: {"ok": True, "partial": True, "degraded": True})
    monkeypatch.setattr(wall, "budget_seconds", lambda: 15.)
    monkeypatch.setattr(rr, "_hybrid_retrieve", lambda *a, **k: pytest.fail("health must not probe retrieval"))
    try:
        from clm_lib import retrieval_health as health
    except ImportError:
        health = None
    if health is not None:
        monkeypatch.setattr(health, "_RECENT", health.RetrievalHealth())
    def handle_query(body):
        raise AssertionError("parent only")
    for _ in range(20):
        wall.bounded_route(handle_query, __file__)({})
    result = rr.handle_health()
    assert result["ok"] is True  # Liveness remains available; no restart loop.
    assert result["status"] == "degraded"
    assert result["retrieval"]["samples"] == 20
    assert result["retrieval"]["degraded_rate"] == 1.


def test_health_window_is_bounded_expires_and_counts_latency_separately():
    from clm_lib.retrieval_health import RetrievalHealth
    clock = [0.]
    health = RetrievalHealth(clock=lambda: clock[0])
    assert health.snapshot()["status"] == "unknown"
    for _ in range(5):
        health.record({"ok": True}, elapsed_ms=14500, budget_s=15.)
    snap = health.snapshot()
    assert snap["status"] == "degraded" and snap["slow_rate"] == 1.
    assert snap["degraded_rate"] == 0.
    assert snap["p95_ms"] == 14500
    for _ in range(300):
        health.record({"ok": True}, elapsed_ms=10, budget_s=15.)
    assert health.snapshot()["samples"] == 128
    assert health.snapshot()["status"] == "healthy"
    clock[0] = 301.
    assert health.snapshot()["status"] == "unknown"
    assert health.snapshot()["samples"] == 0


def test_failed_requests_are_visible_and_one_sample_is_not_healthy():
    from clm_lib.retrieval_health import RetrievalHealth
    health = RetrievalHealth()
    health.record({"ok": False}, elapsed_ms=1, budget_s=15.)
    assert health.snapshot()["status"] == "unknown"
    for _ in range(4):
        health.record({"ok": False}, elapsed_ms=1, budget_s=15.)
    assert health.snapshot()["status"] == "degraded"
    assert health.snapshot()["failed_rate"] == 1.


def test_model_index_is_migrated_idempotently_and_used_by_sqlite():
    with sqlite3.connect(":memory:") as conn:
        schema.ensure_schema(conn)
        conn.execute("INSERT INTO vector_chunks_semantic(chunk_id,model_version,created_at) VALUES(1,'old','t')")
        conn.commit()
        schema.ensure_schema(conn)
        assert schema.SCHEMA_VERSION > 2026082301
        assert conn.execute("SELECT COUNT(*) FROM vector_chunks_semantic").fetchone()[0] == 1
        plan = " ".join(str(r[3]) for r in conn.execute(
            "EXPLAIN QUERY PLAN SELECT chunk_id FROM vector_chunks_semantic "
            "WHERE model_version=? AND deleted_at IS NULL", ("m",)))
        indexes = {row[1] for row in conn.execute("PRAGMA index_list(vector_chunks_semantic)")}
        assert "idx_vcs_live_model" in indexes, "the earlier model-index migration must remain idempotent"
        # A covering model/liveness index is a valid improvement over the old index.
        assert "SEARCH" in plan and any(name in plan for name in (
            "idx_vcs_live_model", "idx_semantic_snapshot_meta")), plan


@pytest.mark.parametrize("compact", [False, True])
def test_complete_reply_has_explicit_false_flags(monkeypatch, compact):
    monkeypatch.setattr(rr, "clean_space", str, raising=False)
    result = rr._apply_ca_format({"format": "ca"} if compact else {}, {
        "ok": True, "result": "negation_review", "hits": [], "retrieval_trace": {}})
    assert result["degraded"] is False and result["partial"] is False


@pytest.mark.parametrize("body,expected", [
    ({"prompt": "wrong", "q": "right"}, "right"),
    ({"prompt": "wrong", "query": "right"}, "right"),
    ({"q": "  ", "prompt": "right"}, "right"),
    ({"prompt_or_intent": "right"}, "right"),
])
def test_query_aliases_match_gate_and_presearch_negation(monkeypatch, body, expected):
    import clm_librarian_api as api
    monkeypatch.setattr(api, "local_librarian_gatekeeper",
                        lambda gate, query: {"available": True, "decision": "no", "query": query})
    assert api.should_pre_search(body)[1] == expected
    monkeypatch.setattr(rr, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(rr, "_parse_search_scope", lambda *a: (10, [], []))
    monkeypatch.setattr(rr, "should_pre_search", api.should_pre_search, raising=False)
    monkeypatch.setattr(rr, "clean_space", api.clean_space, raising=False)
    monkeypatch.setattr(rr, "evaluate_hit_gate", lambda *a: {}, raising=False)
    monkeypatch.setattr(rr, "log_event", lambda *a: None, raising=False)
    seen = []
    def negation(query, hits):
        seen.append(query)
        return {"flagged": False}
    monkeypatch.setattr(rr, "negation_gate", negation, raising=False)
    target = getattr(rr.handle_pre_search, "__wrapped__", rr.handle_pre_search)
    target(body)
    assert seen == [expected]
    assert api.require_text(body, ("q", "query", "prompt", "prompt_or_intent")) == expected


def test_feedback_uses_same_alias_as_presearch(monkeypatch):
    seen = []
    monkeypatch.setattr(wall, "execute_route", lambda *a, **k: {"ok": True, "hits": [{"id": 1}]})
    ns = {"_schedule_retrieval_feedback": lambda hits, query: seen.append(query)}
    exec("def handle_pre_search(body): pass", ns)
    wall.bounded_route(ns["handle_pre_search"], __file__)({"prompt_or_intent": "right"})
    assert seen == ["right"]


def test_writer_factory_has_foreign_keys_and_semantic_payload_is_not_dual():
    from clm_lib.store import _apply_writer_pragmas
    with _apply_writer_pragmas(sqlite3.connect(":memory:")) as conn:
        schema.ensure_schema(conn)
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        conn.execute("INSERT INTO vector_chunks_semantic(chunk_id,embedding,model_version,created_at)"
                     " VALUES(1,?,'m','t')", (b"fixture",))
        row = conn.execute("SELECT embedding, vector_blob FROM vector_chunks_semantic").fetchone()
        assert row[0] == b"fixture" and row[1] is None


def test_health_recording_is_thread_safe_without_retaining_query_content():
    from clm_lib.retrieval_health import RetrievalHealth
    health = RetrievalHealth()
    def sample():
        for _ in range(100):
            health.record({"ok": True, "query": "private"}, elapsed_ms=1, budget_s=15.)
            assert health.snapshot()["last_sample_age_s"] >= 0.
    threads = [threading.Thread(target=sample) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(3)
        assert not thread.is_alive()
    snapshot = health.snapshot()
    assert snapshot["samples"] == 128 and snapshot["status"] == "healthy"
    assert "private" not in repr(health._samples)


def test_degraded_health_keeps_unavailable_db_status(monkeypatch, tmp_path):
    from clm_lib import retrieval_health as health
    _health_route(monkeypatch, tmp_path)
    monkeypatch.setattr(health, "_RECENT", health.RetrievalHealth())
    for _ in range(5):
        health.record({"ok": True, "degraded": True}, elapsed_ms=1, budget_s=15)
    monkeypatch.setattr(rr, "DB_PATH", tmp_path / "missing.db", raising=False)
    result = rr.handle_health()
    assert result["ok"] is False and result["status"] == "unavailable"
    assert result["retrieval"]["status"] == "degraded"
