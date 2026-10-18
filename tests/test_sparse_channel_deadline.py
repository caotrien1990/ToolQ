"""WHY: optional sparse work must honor the channel wall without losing completed evidence."""
from contextvars import ContextVar
import json
import sqlite3
import threading
import time

import pytest

from clm_lib import sparse, routes_read as rr, retrieval_deadline as wall
from test_sparse_inverted_index import make_index, live_conn, Response


@pytest.fixture(autouse=True)
def isolated(monkeypatch, tmp_path):
    sparse._reset_for_tests()
    monkeypatch.setenv("CLM_SPARSE_INDEX", str(tmp_path / "sparse.db"))
    monkeypatch.setenv("CLM_SPARSE_INDEX_ALLOW", str(tmp_path))
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    # The fixture supplies the new seam on old code too, so RED tests behavior.
    channel = ContextVar("test_sparse_deadline", default=None)
    monkeypatch.setattr(wall, "_CHANNEL_DEADLINE", channel, raising=False)
    yield channel
    sparse._reset_for_tests()


def seed(tmp_path):
    make_index(tmp_path / "sparse.db", [(1, json.dumps({"a": 1}), "bge-m3", "1")])


def test_channel_scopes_earliest_deadline_and_restores_after_error(isolated, monkeypatch):
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", time.monotonic() + .8)
    isolated.set(time.monotonic() + .6)
    outer = isolated.get()
    seen = []
    def inner():
        seen.append(isolated.get())
        raise ValueError("sentinel")
    with sqlite3.connect(":memory:") as conn:
        with pytest.raises(ValueError, match="sentinel"):
            rr.run_channel_bounded(conn, .3, "raw.sparse", inner)
    assert seen[0] < outer, "WHY: a stage cannot inherit the larger request/outer budget"
    assert isolated.get() == outer, "WHY: a pooled worker must not leak a previous channel deadline"

def test_expired_sparse_never_opens_index_or_encoder(isolated, monkeypatch):
    isolated.set(time.monotonic() - 1)
    calls = []
    monkeypatch.setattr(sparse, "_get_index", lambda: (calls.append("index") or {"a": ((1, 1.),)}, None, {}))
    monkeypatch.setattr(sparse, "_encode", lambda q: (calls.append("encoder") or {}, None))
    assert sparse.sparse_query(None, "q", 3) == ([], "sparse_deadline_exceeded")
    assert calls == []


def test_index_wait_expires_without_stealing_builder(isolated, monkeypatch, tmp_path):
    seed(tmp_path)
    sparse.BUILDING = True
    released = threading.Event()
    def finish_builder():
        released.wait(.4)
        with sparse.CV:
            sparse.BUILDING = False
            sparse.CV.notify_all()
    thread = threading.Thread(target=finish_builder)
    thread.start()
    isolated.set(time.monotonic() + .04)
    start = time.monotonic()
    try:
        index, error, _ = sparse._get_index()
        assert error == "sparse_deadline_exceeded" and index is None
        assert time.monotonic() - start < .3
        assert sparse.BUILDING, "WHY: the waiting request does not own another request's build"
    finally:
        released.set()
        thread.join(1)


def test_cancelled_build_is_not_published_or_negative_cached(isolated, monkeypatch, tmp_path):
    seed(tmp_path)
    clock = [0.]
    monkeypatch.setattr(sparse.time, "monotonic", lambda: clock[0])
    isolated.set(1.)
    original = sparse._build
    def slow(path):
        value = original(path)
        clock[0] = 2.
        return value
    monkeypatch.setattr(sparse, "_build", slow)
    index, error, _ = sparse._get_index()
    assert index is None and error == "sparse_deadline_exceeded"
    assert not sparse.BUILDING and sparse.BAD_FP is None and sparse.INDEX is None
    isolated.set(None)
    monkeypatch.setattr(sparse, "_build", original)
    assert sparse._get_index()[1] is None, "WHY: budget cancellation is not a corrupt index"


def test_sparse_private_sql_connection_honors_deadline(isolated, tmp_path):
    seed(tmp_path)
    isolated.set(time.monotonic() + .03)
    conn = sparse._ro(tmp_path / "sparse.db")
    try:
        with pytest.raises(sqlite3.OperationalError, match="interrupted"):
            conn.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<2000000) SELECT sum(x) FROM n").fetchone()
    finally:
        conn.close()


def test_encoder_timeout_is_capped_by_channel_and_expiry_does_not_poison_breaker(isolated, monkeypatch):
    isolated.set(time.monotonic() + .08)
    timeouts = []
    def respond(*args, **kwargs):
        timeouts.append(kwargs["timeout"])
        return Response([{"a": 1.}])
    monkeypatch.setattr(sparse.request, "urlopen", respond)
    assert sparse._encode("q") == ({"a": 1.}, None)
    assert 0 < timeouts[0] <= .08 + 1e-6  # Float subtraction at a large monotonic epoch.
    isolated.set(time.monotonic() - 1)
    assert sparse._encode("q") == (None, "sparse_deadline_exceeded")
    assert len(timeouts) == 1 and sparse.CB_FAIL == 0 and not sparse.CB_PROBE


def test_build_expiry_skips_encoder_and_keeps_route_evidence(isolated, monkeypatch):
    clock = [0.]
    monkeypatch.setattr(sparse.time, "monotonic", lambda: clock[0])
    isolated.set(1.)
    def late_index():
        clock[0] = 2.
        return {"a": ((1, 1.),)}, None, {}
    monkeypatch.setattr(sparse, "_get_index", late_index)
    calls = []
    monkeypatch.setattr(sparse, "_encode", lambda q: (calls.append(q) or {}, None))
    assert sparse.sparse_query(None, "q", 3) == ([], "sparse_deadline_exceeded")
    assert calls == []


def test_sparse_completes_when_budget_allows_and_obeys_live_chain(isolated, monkeypatch, tmp_path):
    seed(tmp_path)
    isolated.set(time.monotonic() + 5.)
    monkeypatch.setattr(sparse.request, "urlopen", lambda *a, **k: Response([{"a": 1.}]))
    with live_conn([(1, None, None, None)]) as conn:
        hits, err = sparse.sparse_query(conn, "q", 1)
        assert err is None and [h["id"] for h in hits] == [1]
        conn.execute("UPDATE distilled_points SET qwen_verify_status='quarantine'")
        conn.commit()
        assert sparse.sparse_query(conn, "q", 1) == ([], None)


def test_build_loop_cancels_before_entire_corpus(isolated, monkeypatch, tmp_path):
    rows = [(i, json.dumps({"a": 1}), "bge-m3", str(i)) for i in range(20)]
    make_index(tmp_path / "sparse.db", rows)
    clock, calls = [0.], []
    isolated.set(1.)
    monkeypatch.setattr(sparse.time, "monotonic", lambda: clock[0])
    loads = sparse.json.loads
    def advance(raw):
        calls.append(True)
        result = loads(raw)
        clock[0] += .6
        return result
    monkeypatch.setattr(sparse.json, "loads", advance)
    assert sparse._get_index()[1] == "sparse_deadline_exceeded"
    assert 0 < len(calls) < len(rows), "WHY: abandoning a completed build is too late"
    assert sparse.INDEX is None and not sparse.BUILDING and sparse.BAD_FP is None


def test_parent_reports_interrupted_stage_and_cooperative_worker_survives(tmp_path, monkeypatch):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setenv("CLM_LIBRARIAN_DB", str(tmp_path / "librarian.db"))
    route = tmp_path / "sparse_deadline_route.py"
    route.write_text(
        "import sqlite3, time\n"
        "from clm_lib import sparse, routes_read, retrieval_deadline as wall\n"
        "def handle_query(body):\n"
        "    trace = {'stage_ms': {'raw.semantic': 10.}}\n"
        "    hits = [{'id': 1, 'source': 'fts'}]\n"
        "    wall.checkpoint('raw.sparse', trace, hits)\n"
        "    if body.get('blocked'):\n"
        "        time.sleep(4)\n"
        "        return {'ok': True}\n"
        "    def build():\n"
        "        finish = time.monotonic() + 1.5\n"
        "        while time.monotonic() < finish:\n"
        "            sparse._check_budget()\n"
        "            time.sleep(.005)\n"
        "        return {}, None, {}\n"
        "    sparse._get_index = build\n"
        "    with sqlite3.connect(':memory:') as conn:\n"
        "        value, _ = routes_read.run_channel_bounded(conn, .25, 'raw.sparse', sparse.sparse_query, conn, 'q', 3, trace)\n"
        "    return {'ok': True, 'partial': True, 'degraded': True, 'hits': hits, 'sparse_error': value[1], 'retrieval_trace': trace}\n",
        encoding="utf-8",
    )
    wall.close_idle_workers()
    try:
        result = wall.execute_route(str(route), "handle_query", {}, 2., reuse_worker=True)
        assert result["hits"] == [{"id": 1, "source": "fts"}]
        assert result["sparse_error"] == "sparse_deadline_exceeded"
        assert result["retrieval_trace"]["worker_retained"] is True
        assert not result["retrieval_trace"]["worker_reaped"]
        assert "interrupted_stage_timing" not in result["retrieval_trace"]
        stopped = wall.execute_route(str(route), "handle_query", {"blocked": True}, 2., reuse_worker=True)
        trace = stopped["retrieval_trace"]
        assert trace["worker_reaped"] and not trace["worker_retained"]
        assert trace["interrupted_stage"] == "raw.sparse"
        assert trace["interrupted_stage_timing"]["source"] == "parent_checkpoint_receipt"
        assert 1000 < trace["interrupted_stage_timing"]["elapsed_ms"] <= stopped["elapsed_ms"]
        assert trace["stage_ms"] == {"raw.semantic": 10.}, "WHY: estimated wait must not masquerade as completed CPU/stage timing"
    finally:
        wall.close_idle_workers()
