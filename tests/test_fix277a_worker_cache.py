"""Reuse real semantic matrices across owned retrieval workers without losing the wall."""
import time

import pytest
from clm_lib import retrieval_deadline as wall

from tests.helpers.matrix_snapshot import ROOT, db, mod  # noqa: F401


@pytest.fixture(autouse=True)
def no_worker_leaks():
    wall.close_idle_workers()
    yield
    wall.close_idle_workers()


def test_worker_reuses_matrix_refreshes_commits_and_reaps_timeout(tmp_path, db, mod):
    db_path, writer = db
    fixture = tmp_path / "worker_route.py"
    fixture.write_text(
        "DB=" + repr(str(db_path)) + "\nROOT=" + repr(str(ROOT)) + "\n" + r'''
import sys, time, sqlite3
from pathlib import Path
from contextlib import closing
sys.path.insert(0, str(Path(ROOT)/"bin"))
import clm_semantic_embed as sem
import numpy as np
sem.DIM=4
sem.embed_text=lambda *a: np.array([1,0,0,0],dtype=np.float32)
scans=builds=0
build=sem._build_sem_matrix
def counted(rows):
    global builds
    builds+=1
    return build(rows)
sem._build_sem_matrix=counted
def trace(sql):
    global scans
    if "SELECT vcs.chunk_id" in sql:
        scans+=1
def handle_query(body):
    if body.get("slow"):
        time.sleep(4)
    if body.get("expire"):
        sem._LIVE_ROWS_CACHE["ts"]-=121
    with closing(sqlite3.connect(DB)) as c:
        c.row_factory=sqlite3.Row
        c.set_trace_callback(trace)
        hits=sem.semantic_search(c,"query",top_k=10)
    return {"ok":True,"hits":hits,"scans":scans,"builds":builds}
handle_pre_search = handle_query
''', encoding="utf-8")
    def call(body):
        return wall.execute_route(fixture, "handle_query", body, 2, reuse_worker=True)
    first = call({})
    assert first["scans"] == first["builds"] == 1, first
    pid = first["retrieval_trace"]["worker_pid"]
    for body in ({}, {"expire": True}):
        result = wall.execute_route(fixture, "handle_pre_search", body, 2, reuse_worker=True)
        assert result["retrieval_trace"]["worker_pid"] == pid
        assert result["retrieval_trace"]["worker_retained"]
        assert result["builds"] == 1
    writer.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=1")
    writer.commit()
    result = call({})
    assert [h["id"] for h in result["hits"]] == [2]
    assert result["builds"] == 2
    start = time.monotonic()
    timeout = call({"slow": True})
    assert time.monotonic()-start <= 2.35
    assert timeout["retrieval_trace"]["worker_pid"] == pid
    assert timeout["retrieval_trace"]["worker_reaped"]
    assert not timeout["retrieval_trace"]["worker_retained"]
    assert not wall._IDLE_WORKERS
    retry = call({})
    assert retry["scans"] == retry["builds"] == 1
    assert [h["id"] for h in retry["hits"]] == [2]


def test_changed_source_discards_idle_worker(tmp_path):
    route = tmp_path / "route.py"
    route.write_text('def handle_query(body):\n return {"ok": True, "version": 1}\n')
    first = wall.execute_route(route, "handle_query", {}, 2, reuse_worker=True)
    assert first["version"] == 1
    route.write_text('def handle_query(body):\n return {"ok": True, "version": 222}\n')
    second = wall.execute_route(route, "handle_query", {}, 2, reuse_worker=True)
    assert second["version"] == 222
