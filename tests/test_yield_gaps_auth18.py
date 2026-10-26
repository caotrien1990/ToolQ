"""WHY: background jobs yield without holding SQL or replaying model work; 401 is terminal."""
import sqlite3
from email.message import Message
from pathlib import Path
from urllib.error import HTTPError

import pytest

from test_qnight_interactive_checkpoints import work  # noqa: F401
import clm_qtask_metadata as metadata
import clm_qtask_purge as purge
import clm_qtask_rerank as rerank
from clm_lib import interactive_hold as ih
from clm_lib import writer_admission as wa


@pytest.mark.parametrize("status", [401, 403])
def test_metadata_auth_failure_is_not_a_transient_retry(monkeypatch, status):
    calls, sleeps = [], []
    error = HTTPError("http://localhost/unused", status, "auth", Message(), None)

    def post(*args):
        calls.append(True)
        raise error

    monkeypatch.setattr(metadata, "_post_chat", post)
    monkeypatch.setattr(metadata.time, "sleep", sleeps.append)
    with pytest.raises(HTTPError) as caught:
        metadata._fetch_with_transient_retry("unused", "body", 120, 10)
    assert caught.value is error
    assert len(calls) == 1, "WHY: unchanged credentials cannot recover via transport retry"
    assert sleeps == []


@pytest.mark.parametrize("status", [429, 500, 503])
def test_metadata_transient_response_still_retries(monkeypatch, status):
    calls, sleeps = [], []

    def post(*args):
        calls.append(True)
        if len(calls) == 1:
            headers = Message()
            headers["Retry-After"] = "0"
            raise HTTPError("http://localhost/unused", status, "transient",
                            headers, None)
        return "ok"
    monkeypatch.setattr(metadata, "_post_chat", post)
    monkeypatch.setattr(metadata.time, "sleep", sleeps.append)
    assert metadata._fetch_with_transient_retry("unused", "body", 120, 5) == "ok"
    assert len(calls) == 2 and sleeps == [0]


def _ranks(work, monkeypatch, model=None):
    rerank.ensure_cache(work.conn)
    work.conn.execute("INSERT INTO rerank_cache VALUES ('c',99,1,'old')")
    work.conn.commit()
    monkeypatch.setattr(rerank, "candidates",
                        lambda *a: [(1, "one", "Z1", None), (2, "two", "Z1", None)])
    monkeypatch.setattr(rerank, "rank_qwen", model or (lambda *a: {1: 1, 2: 2}))
    return rerank.make_process_fn("unused", {"c": "query"}, 8, work.job)


def test_rerank_hold_before_model_waits_first(work, monkeypatch):
    calls = []

    def model(*args):
        assert not ih.active(work.gate), "WHY: new inference must yield to a live reader"
        calls.append(True)
        return {1: 1, 2: 2}

    process = _ranks(work, monkeypatch, model)
    work.publish()
    items, stats = process(work.conn, "c")
    assert len(calls) == len(items) == len(work.waits) == 1
    assert stats["ranked"] == 2


def test_rerank_hold_during_model_does_not_exhaust_retries(work, monkeypatch):
    calls = []

    def model(*args):
        calls.append(True)
        work.publish()
        return {1: 1, 2: 2}

    process = _ranks(work, monkeypatch, model)
    monkeypatch.setattr(rerank.time, "sleep", lambda _: None)
    items, stats = process(work.conn, "c")
    assert not stats.get("deferred"), "WHY: a reader is a park condition, not five failed writes"
    assert len(calls) == len(items) == len(work.waits) == 1
    assert work.conn.execute("SELECT count(*) FROM rerank_cache").fetchone()[0] == 2


@pytest.mark.parametrize("stop", ["paused", "stopped_by_cap"])
def test_rerank_park_preserves_old_cache_on_manual_pause_or_cap(work, monkeypatch, stop):
    def model(*args):
        work.publish()
        if stop == "paused":
            work.job.pause_signal.write_text("{}", encoding="utf-8")
        else:
            work.job.cap_reached = lambda: True
        return {1: 1, 2: 2}

    process = _ranks(work, monkeypatch, model)
    monkeypatch.setattr(rerank.time, "sleep", lambda _: None)
    items, stats = process(work.conn, "c")
    assert stats.get(stop) is True
    assert items == []
    assert [row[0] for row in work.conn.execute("SELECT chunk_id FROM rerank_cache")] == [99]
    assert not work.conn.in_transaction and not work.conn.admission_owned


@pytest.fixture
def purge_work(work):
    for column in ("point_type TEXT", "created_at TEXT", "assist_score REAL"):
        work.conn.execute("ALTER TABLE distilled_points ADD COLUMN " + column)
    work.conn.execute("CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, source_type TEXT)")
    work.conn.execute("UPDATE distilled_points SET point='No response requested'")
    work.conn.commit()
    return work


def test_purge_yields_between_rows_after_releasing_transaction(purge_work, monkeypatch):
    work = purge_work
    real_commit = wa.WriterConnection.commit
    published = []

    def commit(conn):
        result = real_commit(conn)
        if conn is work.conn and not published:
            published.append(True)
            work.publish()
        return result

    monkeypatch.setattr(wa.WriterConnection, "commit", commit)
    process = purge.make_process_fn({"c": [1, 2]}, "delete", "2026-01-01", work.job)
    items, stats = process(work.conn, "c")
    assert len(work.waits) == 1, "WHY: a long cluster cannot own one transaction across all rows"
    assert len(items) == stats["flagged"] == 2
    assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 2
    replay, _ = process(work.conn, "c")
    assert replay == [], "WHY: committed prefixes must remain replay-safe"


def test_purge_admission_race_parks_without_losing_candidate(purge_work, monkeypatch):
    work = purge_work
    real_execute = wa.WriterConnection.execute
    raced = []

    def execute(conn, sql, parameters=()):
        if conn is work.conn and sql.startswith("INSERT OR IGNORE INTO review_queue") and not raced:
            raced.append(True)
            work.publish()
        return real_execute(conn, sql, parameters)

    monkeypatch.setattr(wa.WriterConnection, "execute", execute)
    items, stats = purge.make_process_fn({"c": [1]}, "delete", "2026-01-01", work.job)(work.conn, "c")
    assert len(items) == len(work.waits) == 1
    assert not stats.get("deferred")
    assert not work.conn.in_transaction and not work.conn.admission_owned


@pytest.mark.parametrize("stop", ["paused", "stopped_by_cap"])
def test_purge_stop_does_not_mark_partial_cluster_complete(purge_work, stop):
    work = purge_work
    work.publish()
    if stop == "paused":
        work.job.pause_signal.write_text("{}", encoding="utf-8")
    else:
        work.job.cap_reached = lambda: True
    items, stats = purge.make_process_fn({"c": [1, 2]}, "delete", "2026-01-01", work.job)(work.conn, "c")
    assert items == [] and stats.get(stop) is True
    assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0
    assert not work.conn.admission_owned


def test_purge_report_mode_yields_without_writing(purge_work):
    work = purge_work
    work.publish()
    items, stats = purge.make_process_fn({"c": [1]}, "report", "2026-01-01", work.job)(work.conn, "c")
    assert len(items) == stats["flagged"] == len(work.waits) == 1
    assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0


def test_ingest_connection_already_honors_reader_lease(tmp_path):
    from clm_lib.store import _connect_db_path
    db = tmp_path / "ingest.db"
    with sqlite3.connect(db) as setup:
        setup.execute("CREATE TABLE sample(id INTEGER)")
    conn = _connect_db_path(db)
    gate = wa.gate_path(db)
    holder = ih.hold("pre_search", gate)
    try:
        with pytest.raises(wa.WriterBusy, match="INTERACTIVE_READER_ACTIVE"):
            conn.execute("INSERT INTO sample VALUES(1)")
        assert conn.execute("SELECT count(*) FROM sample").fetchone()[0] == 0
        assert not conn.admission_owned
    finally:
        ih.release(holder, gate)
        conn.close()


def test_qsleep_model_layer_already_uses_canonical_hold(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.syspath_prepend(str(root / "qsleep/controller"))
    monkeypatch.syspath_prepend(str(root / "qsleep/schema"))
    import loop_orchestrator as loop
    gate = tmp_path / "interactive_gate.json"
    monkeypatch.setattr(ih, "GATE_PATH", gate)
    monkeypatch.setattr(loop, "_log_event", lambda *a, **kw: None)
    monkeypatch.setenv("CLM_QNIGHT_INTERACTIVE_GRACE_S", "0")  # this test owns active holds only
    holder = ih.hold("ask", gate)
    calls = []

    def clear(*, path, **kwargs):
        assert path == gate
        calls.append(True)
        ih.release(holder, gate)
        return .1

    monkeypatch.setattr(ih, "wait_clear", clear)
    try:
        assert loop._yield_to_interactive(tmp_path, "qremer") == .1
        assert calls == [True]
    finally:
        ih.release(holder, gate)


@pytest.mark.parametrize("failure", ["busy", "fatal"])
def test_purge_publication_failure_rolls_back_and_bounds_retry(purge_work, monkeypatch, failure):
    work = purge_work
    calls = []
    real_execute = wa.WriterConnection.execute

    def execute(conn, sql, parameters=()):
        if conn is work.conn and sql.startswith("INSERT OR IGNORE INTO review_queue"):
            calls.append(True)
            if failure == "busy":
                raise wa.WriterBusy("WRITER_ADMISSION_BUSY")
            raise sqlite3.OperationalError("disk I/O error")
        return real_execute(conn, sql, parameters)

    monkeypatch.setattr(wa.WriterConnection, "execute", execute)
    monkeypatch.setattr(metadata.time, "sleep", lambda _: None)
    process = purge.make_process_fn({"c": [1]}, "delete", "2026-01-01", work.job)
    if failure == "busy":
        items, stats = process(work.conn, "c")
        assert items == [] and stats["deferred"] is True
        assert len(calls) == 5, "WHY: permanent admission failure must not livelock"
    else:
        with pytest.raises(sqlite3.OperationalError, match="disk I/O"):
            process(work.conn, "c")
        assert len(calls) == 1, "WHY: retry must not hide a storage fault"
    assert not work.conn.in_transaction and not work.conn.admission_owned
    assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0


def test_purge_pause_after_committed_prefix_is_replay_safe(purge_work, monkeypatch):
    work = purge_work
    real_commit = wa.WriterConnection.commit
    first = []

    def commit(conn):
        result = real_commit(conn)
        if conn is work.conn and not first:
            first.append(True)
            work.publish()
            work.job.cap_reached = lambda: True
        return result

    monkeypatch.setattr(wa.WriterConnection, "commit", commit)
    process = purge.make_process_fn({"c": [1, 2]}, "delete", "2026-01-01", work.job)
    items, stats = process(work.conn, "c")
    assert len(items) == 1 and stats["stopped_by_cap"] is True
    assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 1
    for holder in work.holders:
        ih.release(holder, work.gate)
    work.holders.clear()
    work.job.cap_reached = lambda: False
    replay, replay_stats = process(work.conn, "c")
    assert len(replay) == replay_stats["flagged"] == 1
    assert replay[0]["target_id"] == 2
    assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 2
