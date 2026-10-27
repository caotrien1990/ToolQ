"""WHY: deadline cancellation must not erase already measured semantic work."""
import json
import sqlite3
from textwrap import dedent

from clm_lib import retrieval_deadline as wall, retrieval_post_budget as post, routes_read as rr


def test_progress_is_bounded_and_completed_measurement_is_not_throttled(monkeypatch):
    clock, sent = [0.], []
    monkeypatch.setattr(wall.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(wall, "_CHECKPOINT", lambda stage, trace, hits:
                        sent.append(json.loads(json.dumps(trace))))
    trace = {}
    diag = wall.ProgressDiagnostics("raw.semantic", trace)
    trace["semantic_diagnostics"] = {"raw": diag}
    diag.update(path="stream", complete=False, rows_read=0)
    for i in range(1000):
        diag["rows_read"] = i
    assert len(sent) == 1, "WHY: IPC must not run once per vector/batch counter"
    clock[0] = .3
    diag["rows_read"] = 1000
    assert len(sent) == 2
    diag.update(rows_scored=1000, complete=True)
    assert len(sent) == 3 and sent[-1]["semantic_diagnostics"]["raw"]["complete"]


def test_real_hybrid_checkpoints_final_partial_without_a_next_channel(monkeypatch):
    sent = []
    monkeypatch.setattr(wall, "_CHECKPOINT", lambda stage, trace, hits:
                        sent.append((stage, json.loads(json.dumps(trace)))))
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    monkeypatch.setattr(wall, "budget_seconds", lambda: 15.)
    monkeypatch.setattr(rr, "_env_flag", lambda *args: False)
    for name in ("schema_hint_fast_path", "fts_query", "vector_query"):
        monkeypatch.setattr(rr, name, lambda *args: [], raising=False)
    def semantic(conn, query, k, deadline=None, diagnostics=None):
        assert diagnostics is not None
        diagnostics.update(path="stream", complete=False, rows_read=1024)
        diagnostics["db_read_ms"] = 25.
        return [], "semantic_partial"
    monkeypatch.setattr(rr, "_semantic_hits", semantic)
    monkeypatch.setattr(post, "exhausted", lambda start, trace, stage: stage == "raw.semantic.post")
    trace = {}
    with sqlite3.connect(":memory:") as conn:
        rr._hybrid_retrieve(conn, "q", 5, [], [], 20, trace)
    semantic_trace = [value for stage, value in sent if stage == "raw.semantic"][-1]
    assert semantic_trace["semantic_diagnostics"]["raw"]["db_read_ms"] == 25.
    assert semantic_trace["semantic_errors"][0]["error"] == "semantic_partial"
    assert "raw.semantic" in semantic_trace["stage_ms"]


def test_owned_worker_reap_retains_semantic_progress_from_real_route(tmp_path, monkeypatch):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setenv("CLM_LIBRARIAN_DB", str(tmp_path / "librarian.db"))
    monkeypatch.setenv("CLM_STAGE_BUDGET", "0")
    route = tmp_path / "progress_route.py"
    route.write_text(dedent("""
        import sqlite3
        import time
        from clm_lib import routes_read as rr, retrieval_deadline as wall
        # The hard-reap probe needs an admitted semantic call, independently
        # of production quality reserves (covered in A3 policy tests).
        wall.split_budget = lambda total: {
            "total_s":total, "retrieval_s":total, "rerank_s":0., "assembly_s":0.}
        rr._env_flag = lambda *args: False
        for name in ("schema_hint_fast_path", "fts_query", "vector_query"):
            setattr(rr, name, lambda *args: [])
        def semantic(conn, query, k, deadline=None, diagnostics=None):
            diagnostics.update(path="stream", rows_read=1024, complete=False, db_read_ms=125.)
            time.sleep(20)
            return [], None
        rr._semantic_hits = semantic
        def handle_query(body):
            with sqlite3.connect(":memory:") as conn:
                trace = {}
                rr._hybrid_retrieve(conn, "q", 5, [], [], 20, trace)
                return {"ok": True, "hits": [], "retrieval_trace": trace}
    """), encoding="utf-8")
    result = wall.execute_route(str(route), "handle_query", {}, 4.)
    trace = result["retrieval_trace"]
    assert trace["worker_reaped"] is True
    diag = trace["semantic_diagnostics"]["raw"]
    assert diag["rows_read"] == 1024 and diag["db_read_ms"] == 125.
    assert diag["complete"] is False
