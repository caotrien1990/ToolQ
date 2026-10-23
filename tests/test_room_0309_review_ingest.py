# pyright: reportAttributeAccessIssue=false
"""Review ingest validates each record and never conceals failed persistence."""
from __future__ import annotations
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
import pytest
from test_room_0309_filter_events import env, inspect

@pytest.fixture
def queue(env):
    mod, db, ids, opened = env
    qdir = db.parent / "queue"
    qdir.mkdir()
    mod.HOME = db.parent
    mod._default_queue_dir = lambda: str(qdir)
    mod._ensure_review_table = lambda c: None
    mod.connect_readonly = lambda: sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)
    mod.datetime, mod.timezone = datetime, timezone
    return mod, db, qdir

def item(qid="good", **changes):
    return dict({"queue_id": qid, "queue_version": "candidate-queue.1", "cluster_id": "c",
                 "candidate_type": "metadata_enrich", "payload": {"target_id": 1},
                 "source_refs": []}, **changes)

@pytest.mark.parametrize("bad", [None, [], 42, "bad", {"queue_id": True},
    item(payload=None), item(source_refs={}), item(queue_version="old"),
    item(payload={"confidence": float("nan")}), item(candidate_type=[]), item(cluster_id=[])])
def test_malformed_record_does_not_hide_following_valid_record(queue, bad):
    mod, db, qdir = queue
    (qdir / "records.jsonl").write_text(json.dumps(bad) + "\n" + json.dumps(item("valid")) + "\n", encoding="utf-8")
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["ingested"] == 1 and result["skipped_invalid"] == 1, result
    assert inspect(db, "SELECT queue_id FROM review_queue") == [("valid",)]

def test_bom_and_bad_utf8_are_reported_per_record_without_losing_rest(queue):
    mod, db, qdir = queue
    raw = b"\xef\xbb\xbf" + json.dumps(item("first")).encode() + b"\n\xff\n" + json.dumps(item("last")).encode() + b"\n"
    (qdir / "records.jsonl").write_bytes(raw)
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["ingested"] == 2 and result["skipped_invalid"] == 1, result
    assert inspect(db, "SELECT queue_id FROM review_queue ORDER BY queue_id") == [("first",), ("last",)]

def test_database_failure_is_reported_and_rolls_back_whole_file(queue):
    mod, db, qdir = queue
    (qdir / "records.jsonl").write_text(json.dumps(item("first")) + "\n" + json.dumps(item("fail")) + "\n", encoding="utf-8")
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER reject_queue BEFORE INSERT ON review_queue WHEN NEW.queue_id='fail' BEGIN SELECT RAISE(ABORT,'fixture failure'); END")
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["ingested"] == 0 and result["error_count"] == 1, result
    assert inspect(db, "SELECT count(*) FROM review_queue") == [(0,)]

def test_invalid_requested_directory_does_not_fall_back_to_default(queue, tmp_path):
    mod, db, qdir = queue
    outside = tmp_path / "outside"
    outside.mkdir()
    mod.HOME = qdir
    (qdir / "records.jsonl").write_text(json.dumps(item()) + "\n", encoding="utf-8")
    result = mod.handle_review_ingest({"queue_dir": str(outside)})
    assert not result["ok"] and result["error_name"] == "INVALID_QUEUE_DIR", result
    assert inspect(db, "SELECT count(*) FROM review_queue") == [(0,)]

def test_queue_id_collision_is_loud_and_does_not_modify_prior_decision(queue):
    mod, db, qdir = queue
    file = qdir / "records.jsonl"
    file.write_text(json.dumps(item()) + "\n", encoding="utf-8")
    assert mod.handle_review_ingest({})["ingested"] == 1
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE review_queue SET status='applied'")
    file.write_text(json.dumps(item(payload={"target_id": 99})) + "\n", encoding="utf-8")
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["error_count"] == 1, result
    assert inspect(db, "SELECT status,payload_json FROM review_queue") == [("applied", '{"target_id": 1}')]

def test_true_duplicate_is_idempotent_and_closes_connection(queue):
    mod, db, qdir = queue
    (qdir / "records.jsonl").write_text(json.dumps(item()) + "\n", encoding="utf-8")
    assert mod.handle_review_ingest({})["ingested"] == 1
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["ingested"] == 0 and result["skipped_dup"] == 1, result

def test_oversized_line_is_bounded_and_not_partially_committed(queue):
    mod, db, qdir = queue
    (qdir / "records.jsonl").write_text(json.dumps(item("first")) + "\n" + " " * (4 * 1024 * 1024 + 1) + "\n", encoding="utf-8")
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["ingested"] == 0, result
    assert inspect(db, "SELECT count(*) FROM review_queue") == [(0,)]

def test_symlinked_queue_file_cannot_import_outside_home(queue, tmp_path):
    mod, db, qdir = queue
    mod.HOME = qdir
    outside = tmp_path / "external.jsonl"
    outside.write_text(json.dumps(item()) + "\n", encoding="utf-8")
    try:
        (qdir / "records.jsonl").symlink_to(outside)
    except OSError:
        pytest.skip("symlink creation unavailable")
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["ingested"] == 0, result
    assert inspect(db, "SELECT count(*) FROM review_queue") == [(0,)]
