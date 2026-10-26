"""WHY: a client deadline must not leave an unbounded ingest mutating behind it."""
import sqlite3
import time

from clm_lib import review_ingest as ingest
from clm_lib import writer_admission as admission
from test_review_ingest_incremental import incremental, publish, item  # noqa: F401
from tests.helpers.filter_events import env, inspect  # noqa: F401
from test_room_0309_review_ingest import queue  # noqa: F401


def test_busy_writer_obeys_request_budget_and_releases_slot(tmp_path, monkeypatch):
    db = tmp_path / "fixture.db"
    queue_dir = tmp_path / "queue"
    queue_dir.mkdir()
    publish(queue_dir, "candidate.jsonl", item("one"))
    blocker = admission.connect_writer(db)
    blocker.execute("CREATE TABLE pin(x)")
    blocker.execute("BEGIN IMMEDIATE")
    monkeypatch.setattr(ingest, "_INGEST_BUDGET_S", .05, raising=False)
    start = time.monotonic()
    try:
        result = ingest.ingest_queue(str(queue_dir), str(tmp_path),
            lambda: admission.connect_writer(db, timeout=.5),
            lambda: sqlite3.connect(db), lambda c: None,
            lambda c: c.execute("BEGIN IMMEDIATE"))
    finally:
        blocker.rollback()
        blocker.close()
    assert result.get("deferred") and result.get("error_name") == "REVIEW_INGEST_DEADLINE", repr(list(result.items()))
    assert time.monotonic() - start < .4, "aggregate cap must reach the actual admission slot"
    with admission.connect_writer(db, timeout=.1) as probe:
        probe.execute("INSERT INTO pin VALUES(1)")


def test_timeout_rolls_back_current_batch_without_receipt(incremental, monkeypatch):
    mod, db, qdir = incremental
    publish(qdir, "candidate.jsonl", item("one"), item("two"))
    expired = [False]
    original = mod.connect
    def connect():
        conn = original()
        conn.set_trace_callback(lambda sql: expired.__setitem__(
            0, expired[0] or sql.startswith("INSERT INTO review_queue ")))
        return conn
    monkeypatch.setattr(mod, "connect", connect)
    real_check = getattr(ingest, "_check_budget", lambda: None)
    def check():
        if expired[0]:
            raise ingest.IngestDeadline("fixture deadline during batch")
        real_check()
    monkeypatch.setattr(ingest, "_check_budget", check, raising=False)
    result = mod.handle_review_ingest({})
    assert result.get("deferred") and result["ingested"] == 0, result
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0
        exists = conn.execute("SELECT 1 FROM sqlite_master WHERE name='review_ingest_files'").fetchone()
        assert not exists or conn.execute("SELECT count(*) FROM review_ingest_files").fetchone()[0] == 0


def test_timeout_preserves_committed_batches_and_retry_resumes(incremental, monkeypatch):
    mod, db, qdir = incremental
    for i in range(130):
        publish(qdir, f"{i:03}.jsonl", item(str(i)))
    expired = [False]
    land = ingest._land_batch
    def landed(*args, **kw):
        result = land(*args, **kw)
        expired[0] = True
        return result
    real_check = getattr(ingest, "_check_budget", lambda: None)
    def check():
        if expired[0]:
            raise ingest.IngestDeadline("fixture after durable batch")
        real_check()
    with monkeypatch.context() as scope:
        scope.setattr(ingest, "_land_batch", landed)
        scope.setattr(ingest, "_check_budget", check, raising=False)
        result = mod.handle_review_ingest({})
    assert result.get("deferred") and result["ingested"] == 64, result
    resumed = mod.handle_review_ingest({})
    assert resumed["ok"] and resumed["ingested"] == 66
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 130


def test_request_deadline_never_leaks_to_later_work(tmp_path):
    factory = getattr(admission, "writer_deadline", None)
    assert factory is not None, "the shared admission must honor an explicit aggregate deadline"
    conn = admission.connect_writer(tmp_path / "fixture.db")
    try:
        with factory(time.monotonic() - 1):
            try:
                conn.execute("CREATE TABLE too_late(x)")
            except TimeoutError:
                pass
            else:
                raise AssertionError("expired request performed DDL")
        conn.execute("CREATE TABLE fresh(x)")
        assert conn.execute("SELECT count(*) FROM fresh").fetchone()[0] == 0
    finally:
        conn.close()
