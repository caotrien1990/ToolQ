"""Deadline fallback must retain evidence only after the normal zone/class policy."""
import ast
import sqlite3
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_lib import routes_read as rr, retrieval_deadline as wall  # noqa: E402


@pytest.fixture
def scope(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, retrieval_class TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER);
        INSERT INTO raw_turns VALUES(1,'Z1'),(2,'Z2'),(3,'Z1'),(4,'Z1');
        INSERT INTO distilled_points VALUES(1,'code'),(2,'documentation'),(3,'conversation'),(4,'legacy');
        INSERT INTO rag_chunks SELECT id,id FROM distilled_points;
    """)
    # Execute the actual scope filter without loading/initializing an API process.
    path = ROOT / "bin/clm_librarian_api.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "filter_hits_by_zone")
    ns = {"sqlite3": sqlite3, "Any": object, "_zone_index_available": lambda c: False}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), ns)
    monkeypatch.setattr(rr, "filter_hits_by_zone", ns["filter_hits_by_zone"], raising=False)
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")
    hits = [{"id": i, "raw_turn_id": i, "source": "fts", "score": 1.0} for i in (3, 2, 1, 4)]
    saved = []
    monkeypatch.setattr(wall, "_CHECKPOINT", lambda stage, trace, hits: saved.append(hits))
    yield conn, hits, saved
    conn.close()


@pytest.mark.parametrize("query,zones,compat,expected", [
    ("function handle_query", ["Z1"], "1", [1, 4]),
    ("function handle_query", ["Z1"], "0", [1]),
    ("ordinary question", ["Z1"], "0", [3, 1, 4]),
    ("function handle_query", ["Z2"], "1", [2]),
])
def test_checkpoint_uses_query_class_and_zone_policy(scope, monkeypatch, query, zones, compat, expected):
    conn, hits, saved = scope
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", compat)
    rr._checkpoint_fts(conn, hits, zones, [], 5, "raw.fts", {}, query=query)
    assert [h["id"] for h in saved[-1]] == expected


def test_checkpoint_filters_before_top_k(scope):
    conn, hits, saved = scope
    rr._checkpoint_fts(conn, hits, ["Z1"], [], 1, "raw.fts", {}, query="function handle_query")
    assert [h["id"] for h in saved[-1]] == [1]


def test_checkpoint_failed_policy_does_not_export_candidates(scope, monkeypatch):
    conn, hits, saved = scope
    def broken(*args, **kwargs): raise sqlite3.OperationalError("busy")
    monkeypatch.setattr(rr, "_filter_retrieval_classes", broken)
    rr._checkpoint_fts(conn, hits, [], [], 5, "raw.fts", {}, query="function handle_query")
    assert saved[-1] is None


@pytest.mark.parametrize("graceful", [False, True])
def test_actual_hybrid_keeps_filtered_fts_when_later_channel_exhausts_budget(tmp_path, monkeypatch, graceful):
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_LEGACY_COMPAT", "1")
    monkeypatch.setenv("CLM_QUERY_DEADLINE_MS", "2000")
    monkeypatch.setenv("CLM_STAGE_BUDGET", "0")
    monkeypatch.setenv("CLM_QUERY_EXPAND", "0")
    fixture = tmp_path / "filtered_deadline_fixture.py"
    source = r'''
import sqlite3,time
from clm_lib import routes_read as rr
from clm_lib import retrieval_deadline as deadline_policy
# Test only the process wall, not the separately tested quality allocation.
deadline_policy.split_budget = lambda total: {
 "total_s":total, "retrieval_s":total, "rerank_s":0., "assembly_s":0.}
from clm_lib.retrieval_deadline import checkpoint
def handle_pre_search(body):
    conn=sqlite3.connect(":memory:")
    conn.executescript("CREATE TABLE rag_chunks(id PRIMARY KEY,point_id); CREATE TABLE distilled_points(id PRIMARY KEY,retrieval_class); INSERT INTO rag_chunks VALUES(7,7),(8,8); INSERT INTO distilled_points VALUES(7,'code'),(8,'conversation');")
    rr.clean_space=lambda s:str(s)
    rr.filter_hits_by_zone=lambda c,h,z,s:h
    rr.schema_hint_fast_path=lambda *a:[]
    rr.fts_query=lambda *a:[{"id":8,"source":"fts","score":1.0},{"id":7,"source":"fts","score":1.0}]
    rr.vector_query=lambda *a:[]
    # WHY: hash-vector is always admitted; semantic may correctly skip below 6s.
    def vector(*a):
        if body["graceful"]:
            from clm_lib import retrieval_post_budget
            retrieval_post_budget.budget_left=lambda start:0.0
        else:
            time.sleep(4)
        return []
    rr.vector_query=vector
    rr._semantic_hits=lambda *a:([],None)
    try:
        trace={}
        hits=rr._hybrid_retrieve(conn,"function handle_query",2,[],[],10,trace)
        return {"ok":True,"hits":hits,"retrieval_trace":trace}
    finally:
        conn.close()
'''
    fixture.write_text(source, encoding="utf-8")
    start = time.monotonic()
    result = wall.execute_route(fixture, "handle_pre_search", {"graceful": graceful}, 2)
    assert time.monotonic() - start < 2.5
    assert [h["id"] for h in result["hits"]] == [7]
    assert result["retrieval_trace"]["worker_reaped"]
    if not graceful:
        assert result["reason"] == "deadline_exceeded"
