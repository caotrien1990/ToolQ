"""WHY: historical queue publications must not reacquire the writer or replay JSON."""
import builtins
import json
import os
import sqlite3

import pytest

from test_room_0309_review_ingest import queue, item  # noqa: F401
from tests.helpers.filter_events import env, inspect  # noqa: F401


@pytest.fixture
def incremental(queue, monkeypatch):
    mod, db, qdir = queue
    def ro():
        return sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)
    monkeypatch.setattr(mod, "connect_readonly", ro, raising=False)
    return mod, db, qdir


def publish(qdir, name, *records):
    path = qdir / name
    path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    return path


def test_replay_survives_new_handler_and_uses_no_writer_or_payload_reads(incremental, monkeypatch):
    mod, db, qdir = incremental
    publish(qdir, "a.jsonl", item("a"))
    assert mod.handle_review_ingest({})["ingested"] == 1
    def forbidden(*a, **k):
        pytest.fail("landed history must not acquire writer or parse file contents")
    monkeypatch.setattr(mod, "connect", forbidden)
    original = builtins.open
    def no_queue_read(path, *a, **k):
        if str(path).endswith(".jsonl"):
            forbidden()
        return original(path, *a, **k)
    monkeypatch.setattr(builtins, "open", no_queue_read)
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["skipped_dup"] == 1, result
    assert result["files_cached"] == 1 and result["files_read"] == 0
    assert result["db_transactions"] == 0


def test_new_publication_only_reads_new_file(incremental):
    mod, db, qdir = incremental
    for i in range(80):
        publish(qdir, f"{i}.jsonl", item(str(i)))
    first = mod.handle_review_ingest({})
    assert first["ok"] and first["ingested"] == 80
    assert first["db_transactions"] <= 2
    publish(qdir, "new.jsonl", item("new"))
    second = mod.handle_review_ingest({})
    assert second["ok"] and second["ingested"] == 1
    assert second["files_cached"] == 80 and second["files_read"] == 1
    assert second["records_parsed"] == 1


def test_changed_publication_is_not_hidden_by_receipt(incremental):
    mod, db, qdir = incremental
    p = publish(qdir, "a.jsonl", item("a"))
    assert mod.handle_review_ingest({})["ingested"] == 1
    with p.open("a", encoding="utf-8") as f:
        f.write(json.dumps(item("b")) + "\n")
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["ingested"] == 1 and result["skipped_dup"] == 1


def test_replaced_same_size_same_mtime_is_rechecked(incremental):
    mod, db, qdir = incremental
    p = publish(qdir, "a.jsonl", item("a"))
    assert mod.handle_review_ingest({})["ingested"] == 1
    old = p.stat()
    other = publish(qdir, "replacement.tmp", item("b"))
    os.utime(other, ns=(old.st_atime_ns, old.st_mtime_ns))
    os.replace(other, p)
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["ingested"] == 1


def test_receipt_cannot_survive_rolled_back_candidate(incremental):
    mod, db, qdir = incremental
    publish(qdir, "a.jsonl", item("a"))
    with sqlite3.connect(db) as c:
        c.execute("CREATE TRIGGER fail_queue BEFORE INSERT ON review_queue BEGIN SELECT RAISE(ABORT,'fail'); END")
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["ingested"] == 0
    with sqlite3.connect(db) as c:
        c.execute("DROP TRIGGER fail_queue")
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["ingested"] == 1, result


def test_changed_while_reading_is_retryable_not_acknowledged(incremental, monkeypatch):
    mod, db, qdir = incremental
    p = publish(qdir, "a.jsonl", item("a"))
    begin = mod._begin_immediate_with_retry
    def change(c):
        p.write_text(json.dumps(item("b")) + "\n", encoding="utf-8")
        begin(c)
    monkeypatch.setattr(mod, "_begin_immediate_with_retry", change)
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["ingested"] == 0, result
    assert inspect(db, "SELECT queue_id FROM review_queue") == []
    monkeypatch.setattr(mod, "_begin_immediate_with_retry", begin)
    assert mod.handle_review_ingest({})["ingested"] == 1


def test_bad_records_stay_visible_on_cached_file_and_repaired_file_replays(incremental):
    mod, db, qdir = incremental
    publish(qdir, "a.jsonl", item("a"), None)
    first = mod.handle_review_ingest({})
    second = mod.handle_review_ingest({})
    assert first["skipped_invalid"] == second["skipped_invalid"] == 1
    assert second["invalid_samples"] and second["files_read"] == 0
    publish(qdir, "a.jsonl", item("a"), item("b"))
    third = mod.handle_review_ingest({})
    assert third["ok"] and third["ingested"] == 1 and third["skipped_invalid"] == 0


def test_equal_json_with_different_key_order_keeps_duplicate_contract(incremental):
    mod, db, qdir = incremental
    publish(qdir, "a.jsonl", item("a", payload={"x": 1, "y": 2}))
    assert mod.handle_review_ingest({})["ingested"] == 1
    publish(qdir, "b.jsonl", item("a", payload={"y": 2, "x": 1}))
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["ingested"] == 0 and result["skipped_dup"] == 2


def test_file_identity_collision_remains_loud(incremental):
    mod, db, qdir = incremental
    publish(qdir, "a.jsonl", item("a"))
    assert mod.handle_review_ingest({})["ingested"] == 1
    publish(qdir, "b.jsonl", item("a", payload={"target_id": 99}))
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["ingested"] == 0
    assert "QUEUE_ID_CONFLICT" in result["errors"][0]["error"]


def test_landed_replay_survives_module_reload_and_real_writer_lock(incremental):
    """WHY: persistence must outlive API processes and not contend on landed work."""
    import importlib
    from clm_lib import review_ingest
    from clm_lib.writer_admission import connect_writer
    mod, db, qdir = incremental
    publish(qdir, "a.jsonl", item("a"))
    assert mod.handle_review_ingest({})["ingested"] == 1
    importlib.reload(review_ingest)
    writer = connect_writer(db, timeout=1.0, writer="review_test")
    try:
        writer.execute("BEGIN IMMEDIATE")
        result = mod.handle_review_ingest({})
        assert result["ok"] and result["files_cached"] == 1
        assert result["db_transactions"] == 0
    finally:
        writer.rollback()
        writer.close()


def test_concurrent_ingest_commits_one_receipt_with_one_candidate(incremental, monkeypatch):
    """WHY: two preflight requests may both observe the same missing receipt."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from clm_lib import review_ingest
    from clm_lib.writer_admission import connect_writer
    mod, db, qdir = incremental
    publish(qdir, "a.jsonl", item("a"))
    barrier = Barrier(2, timeout=15)
    read = review_ingest._read_publication
    def synchronized(*args):
        publication = read(*args)
        barrier.wait()
        return publication
    monkeypatch.setattr(review_ingest, "_read_publication", synchronized)
    monkeypatch.setattr(mod, "connect", lambda: connect_writer(db, timeout=5.0, writer="review_test"))
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(mod.handle_review_ingest, {}) for _ in range(2)]
        results = [f.result(timeout=20) for f in futures]
    assert all(r["ok"] for r in results), results
    assert sorted(r["ingested"] for r in results) == [0, 1]
    assert sum(r["skipped_dup"] for r in results) == 1
    assert inspect(db, "SELECT count(*) FROM review_queue") == [(1,)]
    assert inspect(db, "SELECT count(*) FROM review_ingest_files") == [(1,)]


def test_commit_failure_cannot_acknowledge_a_publication(incremental, monkeypatch):
    """WHY: writing receipt SQL is not proof of a successful durable commit."""
    mod, db, qdir = incremental
    publish(qdir, "a.jsonl", item("a"))
    original = mod.connect
    class FailCommit(sqlite3.Connection):
        def commit(self):
            raise sqlite3.OperationalError("commit failed")
    monkeypatch.setattr(mod, "connect", lambda: sqlite3.connect(db, factory=FailCommit))
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["ingested"] == 0
    assert inspect(db, "SELECT queue_id FROM review_queue") == []
    monkeypatch.setattr(mod, "connect", original)
    assert mod.handle_review_ingest({})["ingested"] == 1


def test_successful_batch_survives_later_failure_and_retry(incremental, monkeypatch):
    """WHY: first migration must resume committed batches without dropping later work."""
    from clm_lib import review_ingest
    mod, db, qdir = incremental
    paths = [publish(qdir, f"{i}.jsonl", item(str(i))) for i in range(3)]
    monkeypatch.setattr(review_ingest, "_BATCH_FILES", 1)
    monkeypatch.setattr(review_ingest.glob, "iglob", lambda _: iter(map(str, paths)))
    with sqlite3.connect(db) as c:
        c.execute("CREATE TRIGGER fail_second BEFORE INSERT ON review_queue "
                  "WHEN NEW.queue_id='1' BEGIN SELECT RAISE(ABORT,'second failed'); END")
    first = mod.handle_review_ingest({})
    assert not first["ok"] and first["ingested"] == 1
    assert inspect(db, "SELECT queue_id FROM review_queue") == [("0",)]
    with sqlite3.connect(db) as c:
        c.execute("DROP TRIGGER fail_second")
    retry = mod.handle_review_ingest({})
    assert retry["ok"] and retry["ingested"] == 2 and retry["files_cached"] == 1


def test_empty_and_invalid_only_history_never_reacquires_writer(incremental, monkeypatch):
    """WHY: files without valid candidates used to be rescanned on every pass."""
    mod, db, qdir = incremental
    publish(qdir, "empty.jsonl")
    publish(qdir, "invalid.jsonl", None)
    first = mod.handle_review_ingest({})
    assert first["ok"] and first["ingested"] == 0 and first["skipped_invalid"] == 1
    monkeypatch.setattr(mod, "connect", lambda: pytest.fail("unchanged invalid history"))
    replay = mod.handle_review_ingest({})
    assert replay["ok"] and replay["files_cached"] == 2 and replay["skipped_invalid"] == 1


def test_source_refs_is_required_not_silently_defaulted(incremental):
    """WHY: incremental parsing must preserve the candidate-queue.1 validation contract."""
    mod, db, qdir = incremental
    bad = item("missing_refs")
    bad.pop("source_refs")
    publish(qdir, "a.jsonl", bad, item("valid"))
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["skipped_invalid"] == 1 and result["ingested"] == 1
    assert inspect(db, "SELECT queue_id FROM review_queue") == [("valid",)]
