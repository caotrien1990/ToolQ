"""WHY: graph requests must share one wall, including admission and small SQL steps."""
import os
import sqlite3
import time
from types import SimpleNamespace

import pytest
from test_ui_graph_sampling import graph  # noqa: F401


def observe(graph, monkeypatch, tmp_path):
    from clm_lib import stage_records, retrieval_deadline
    records = []
    monkeypatch.setattr(stage_records, "emit_graph_record", lambda base, rec: records.append(rec))
    graph.__globals__.update(os=os, DB_PATH=str(tmp_path / "fixture.db"))
    return records, retrieval_deadline


def test_expired_graph_never_opens_db_and_records_timeout(graph, monkeypatch, tmp_path):
    records, wall = observe(graph, monkeypatch, tmp_path)
    monkeypatch.setattr(wall, "budget_seconds", lambda: 0.)
    graph.__globals__["connect_readonly"] = lambda: pytest.fail("expired call opened SQLite")
    result = graph({})
    assert result["result"] == "timeout"
    assert records[-1]["outcome"] == "timeout"
    assert records[-1]["error_name"] == "GRAPH_ADMISSION_TIMEOUT"


def test_small_statements_check_same_deadline_and_attribute_seed(graph, monkeypatch, tmp_path):
    records, wall = observe(graph, monkeypatch, tmp_path)
    monkeypatch.setattr(wall, "budget_seconds", lambda: .025)
    clock = [0.]
    graph.__globals__["time"] = SimpleNamespace(
        monotonic=lambda: clock[0], perf_counter=lambda: clock[0])
    opened = []
    class Stepped(sqlite3.Connection):
        def execute(self, sql, *args):
            # These tiny statements execute fewer VM instructions than one progress tick.
            if not sql.startswith("PRAGMA busy_timeout"):
                clock[0] += .01
            return super().execute(sql, *args)
    def connect():
        conn = sqlite3.connect(tmp_path / "fixture.db", factory=Stepped)
        opened.append(conn)
        return conn
    graph.__globals__["connect_readonly"] = connect
    result = graph({})
    assert result["result"] == "timeout"
    assert records[-1]["outcome"] == "timeout"
    assert records[-1]["stage_ms"]["seed"] > 0
    assert "finalize" not in records[-1]["stage_ms"]
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        opened[0].execute("SELECT 1")


def test_graph_progress_interrupts_single_expensive_statement(graph, monkeypatch, tmp_path):
    records, wall = observe(graph, monkeypatch, tmp_path)
    monkeypatch.setattr(wall, "budget_seconds", lambda: .04)
    class Expensive(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql.startswith("PRAGMA table_info"):
                super().execute(
                    "WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<10000000)"
                    " SELECT sum(x) FROM n").fetchone()
            return super().execute(sql, *args)
    graph.__globals__["connect_readonly"] = lambda: sqlite3.connect(
        tmp_path / "fixture.db", factory=Expensive)
    started = time.monotonic()
    result = graph({})
    assert result["result"] == "timeout"
    assert time.monotonic() - started < 2.
    assert records[-1]["outcome"] == "timeout"
    assert records[-1]["error_name"] == "GRAPH_BUILD_TIMEOUT"


def test_sql_error_is_not_timeout_and_admission_slot_is_reusable(graph, monkeypatch, tmp_path):
    records, wall = observe(graph, monkeypatch, tmp_path)
    monkeypatch.setattr(wall, "budget_seconds", lambda: 1.)
    connect = graph.__globals__["connect_readonly"]
    def broken():
        raise sqlite3.OperationalError("no such table: real_bug")
    graph.__globals__["connect_readonly"] = broken
    assert graph({})["error_name"] == "OperationalError"
    assert records[-1]["outcome"] == "error"
    graph.__globals__["connect_readonly"] = connect
    # More than the capacity; leaked slots make the third call fail.
    assert all(graph({"limit": 30})["ok"] for _ in range(3))


@pytest.mark.parametrize("release_early", [False, True])
def test_third_graph_waits_for_capacity_with_its_own_deadline(
        graph, monkeypatch, tmp_path, release_early):
    """WHY: slot 3 waits; it must neither fail-fast nor get a fresh wall after waiting."""
    import threading
    records, wall = observe(graph, monkeypatch, tmp_path)
    monkeypatch.setattr(wall, "budget_seconds",
                        lambda: 2. if threading.current_thread().name != "third" else .12)
    entered = threading.Barrier(3)
    release = threading.Event()
    third_done = threading.Event()
    results = {}
    original = graph.__globals__["connect_readonly"]
    def connect():
        if threading.current_thread().name != "third":
            entered.wait(timeout=2.)
            assert release.wait(2.)
        return original()
    graph.__globals__["connect_readonly"] = connect
    def run(name):
        results[name] = graph({"limit": 30})
        if name == "third":
            third_done.set()
    threads = [threading.Thread(target=run, args=(name,), name=name)
               for name in ("first", "second", "third")]
    try:
        threads[0].start()
        threads[1].start()
        entered.wait(timeout=2.)
        threads[2].start()
        assert not third_done.wait(.025), "capacity admission must wait, not reject immediately"
        if release_early:
            release.set()
        assert third_done.wait(2.)
        if release_early:
            assert results["third"]["ok"]
        else:
            assert results["third"]["result"] == "timeout"
            assert any(r["outcome"] == "timeout" and
                       r["error_name"] == "GRAPH_ADMISSION_TIMEOUT" for r in records)
    finally:
        release.set()
        for thread in threads:
            if thread.ident is not None:
                thread.join(3.)
    assert all(not thread.is_alive() for thread in threads)
    assert results["first"]["ok"] and results["second"]["ok"]


def test_late_sql_lock_wait_uses_remaining_wall_not_original_timeout():
    """WHY: SQLite busy waits do not invoke progress callbacks."""
    from clm_lib.graph_deadline import GraphDeadline
    clock = [0.]
    raw = sqlite3.connect(":memory:", timeout=5.)
    with GraphDeadline(1., clock=lambda: clock[0]).connection(lambda: raw) as conn:
        clock[0] = .2
        conn.execute("SELECT 1").fetchone()
        first = raw.execute("PRAGMA busy_timeout").fetchone()[0]
        clock[0] = .8
        conn.execute("SELECT 1").fetchone()
        second = raw.execute("PRAGMA busy_timeout").fetchone()[0]
        assert 799 <= first <= 801
        assert 199 <= second <= 201


def test_telemetry_failure_cannot_change_graph_result_or_leak_slot(graph, monkeypatch, tmp_path):
    from clm_lib import stage_records
    observe(graph, monkeypatch, tmp_path)
    def broken(*a):
        raise OSError("telemetry unavailable")
    monkeypatch.setattr(stage_records, "emit_graph_record", broken)
    for _ in range(3):
        assert graph({"query": "needle", "limit": 30})["ok"]
