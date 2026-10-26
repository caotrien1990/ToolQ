"""WHY: one poisoned queue record must not block unrelated work or disappear silently."""
import json
import sqlite3

from test_review_ingest_incremental import incremental, publish, item  # noqa: F401
from tests.helpers.filter_events import env, inspect  # noqa: F401
from test_room_0309_review_ingest import queue  # noqa: F401


def test_conflict_is_quarantined_while_later_batches_land(incremental):
    mod, db, qdir = incremental
    publish(qdir, "seed.jsonl", item("collision"))
    assert mod.handle_review_ingest({})["ok"]
    poison = publish(qdir, "poison.jsonl", item("collision", payload={"target_id": 99}),
                     item("good_same_file"))
    for i in range(70):
        publish(qdir, f"good_{i}.jsonl", item(f"good_{i}"))
    result = mod.handle_review_ingest({})
    assert not result["ok"] and result["ingested"] == 71, result
    assert result["error_count"] == 1
    assert "QUEUE_ID_CONFLICT" in result["errors"][0]["error"]
    with sqlite3.connect(db) as conn:
        row = conn.execute("SELECT incoming_record_json,existing_record_json "
                           "FROM review_ingest_quarantine").fetchone()
        assert row and json.loads(row[0])[0] == "collision"
        assert json.loads(json.loads(row[0])[3]) == {"target_id": 99}
        assert json.loads(row[0]) != json.loads(row[1])
    assert poison.exists(), "WHY: quarantine preserves original input; no destructive cleanup"


def test_quarantined_replay_needs_no_writer_and_still_reports_failure(incremental, monkeypatch):
    mod, db, qdir = incremental
    publish(qdir, "seed.jsonl", item("collision"))
    mod.handle_review_ingest({})
    publish(qdir, "poison.jsonl", item("collision", payload={"target_id": 99}))
    first = mod.handle_review_ingest({})
    assert not first["ok"]
    def forbidden():
        raise AssertionError("WHY: known quarantined history must not acquire writer")
    monkeypatch.setattr(mod, "connect", forbidden)
    replay = mod.handle_review_ingest({})
    assert replay["files_read"] == replay["db_transactions"] == 0
    assert replay["error_count"] == 1 and not replay["ok"]
    assert "QUEUE_ID_CONFLICT" in replay["errors"][0]["error"]


def test_quarantine_and_receipt_rollback_together(incremental):
    mod, db, qdir = incremental
    publish(qdir, "seed.jsonl", item("collision"))
    mod.handle_review_ingest({})
    publish(qdir, "poison.jsonl", item("collision", payload={"target_id": 99}))
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER refuse_receipt BEFORE INSERT ON review_ingest_files "
                     "BEGIN SELECT RAISE(ABORT,'fixture receipt failure'); END")
    result = mod.handle_review_ingest({})
    assert not result["ok"]
    with sqlite3.connect(db) as conn:
        exists = conn.execute("SELECT 1 FROM sqlite_master "
                              "WHERE name='review_ingest_quarantine'").fetchone()
        assert not exists or conn.execute("SELECT count(*) FROM review_ingest_quarantine").fetchone()[0] == 0
        conn.execute("DROP TRIGGER refuse_receipt")
    retry = mod.handle_review_ingest({})
    assert retry["error_count"] == 1
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM review_ingest_quarantine").fetchone()[0] == 1
