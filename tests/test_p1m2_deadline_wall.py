"""P1-M2: process wall bounds uncooperative Python/SQLite/native work."""
import importlib.util
import json
import sys
import time
from pathlib import Path

import psutil
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_lib import retrieval_deadline as wall

FIXTURE = """
import time, sqlite3
from clm_lib.retrieval_deadline import checkpoint
def handle_query(body):
    trace = {"branches": [{"name":"raw"},{"name":"syn"}], "deadline_events":[]}
    hits = [{"id":7,"score":1.0,"source":"fts","snippet":"retained lexical evidence"}]
    checkpoint("raw.fts", trace, hits)
    checkpoint("raw.semantic", trace)
    if body.get("sqlite"):
        c=sqlite3.connect(body["sqlite"])
        c.execute("BEGIN EXCLUSIVE")
        c.execute("CREATE TABLE IF NOT EXISTS probe(x)")
    if body.get("crash"):
        raise ValueError("fixture failure")
    if body.get("cpu"):
        until=time.monotonic()+body["delay"]
        while time.monotonic()<until: pass
    else: time.sleep(body.get("delay",0))
    return {"ok":True,"result":"hit","hits":hits,"retrieval_trace":trace}
handle_pre_search = handle_query
"""


@pytest.fixture
def fixture(tmp_path):
    path = tmp_path / "deadline_fixture.py"
    path.write_text(FIXTURE)
    return path


@pytest.fixture(autouse=True)
def owned_workers(monkeypatch):
    """A numeric PID may still exist (or be reused) after our child exits.
    Retain the actual Popen handles so assertions can prove which child ended."""
    original = wall.subprocess.Popen
    children = []

    def spawn(*args, **kwargs):
        child = original(*args, **kwargs)
        children.append(child)
        return child

    monkeypatch.setattr(wall.subprocess, "Popen", spawn)
    # Model a PID that still resolves; this must not decide owned-child liveness.
    monkeypatch.setattr(psutil, "pid_exists", lambda _pid: True)
    yield children
    for child in children:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)


@pytest.mark.parametrize("delay,cpu", [(2.4, False), (4.0, False), (4.0, True)])
def test_2000ms_wall_preserves_fts_and_reaps_child(fixture, delay, cpu, owned_workers):
    start = time.monotonic()
    result = wall.execute_route(fixture, "handle_query", {"delay":delay,"cpu":cpu}, 2.0)
    elapsed = time.monotonic()-start
    print(json.dumps({"delay":delay,"cpu":cpu,"elapsed":elapsed,"events":result["events"]}))
    assert elapsed <= 2.35
    assert result["reason"] == "deadline_exceeded"
    assert result["hits"][0]["id"] == 7
    assert result["events"] and all(e.get("event") for e in result["events"])
    assert {e["event"] for e in result["events"]} >= {"budget_skipped_semantic","budget_skipped_sparse","budget_skipped_branch"}
    assert result["retrieval_trace"]["worker_reaped"]
    assert len(owned_workers) == 1
    child = owned_workers[0]
    assert child.pid == result["retrieval_trace"]["worker_pid"]
    assert child.poll() is not None


def test_success_and_crash_have_events_and_no_orphan(fixture, owned_workers):
    good = wall.execute_route(fixture, "handle_query", {}, 2)
    assert good["result"] == "hit" and good["events"] == []
    assert good["retrieval_trace"]["worker_reaped"]
    assert len(owned_workers) == 1
    assert owned_workers[0].pid == good["retrieval_trace"]["worker_pid"]
    assert owned_workers[0].poll() is not None
    bad = wall.execute_route(fixture, "handle_pre_search", {"crash":True}, 2)
    assert bad["ok"] is False and bad["error_name"] == "ValueError"
    assert bad["events"] == []
    assert len(owned_workers) == 2
    assert owned_workers[1].pid == bad["retrieval_trace"]["worker_pid"]
    assert owned_workers[1].poll() is not None


def test_timeout_releases_worker_sqlite_connection(fixture,tmp_path):
    import sqlite3
    db=tmp_path/"owned.db"
    result=wall.execute_route(fixture,"handle_query",{"delay":4,"sqlite":str(db)},2)
    assert result["reason"]=="deadline_exceeded"
    with sqlite3.connect(db, timeout=0.1) as c:
        c.execute("BEGIN EXCLUSIVE")
        c.rollback()
    assert result["retrieval_trace"]["worker_reaped"]


def test_capacity_is_bounded_and_has_no_worker(fixture):
    assert wall._SLOTS.acquire(False) and wall._SLOTS.acquire(False)
    try:
        start=time.monotonic()
        result=wall.execute_route(fixture,"handle_query",{},2)
        assert result["reason"]=="retrieval_capacity"
        assert time.monotonic()-start<0.1
        assert result["events"]
    finally:
        wall._SLOTS.release()
        wall._SLOTS.release()
