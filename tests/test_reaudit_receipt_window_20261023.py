"""WHY: removed/archive history cannot make receipt memory grow with every ingest."""
import os
import sqlite3

from clm_lib import review_ingest
from test_review_ingest_incremental import incremental, publish, item  # noqa: F401
from tests.helpers.filter_events import env, inspect  # noqa: F401
from test_room_0309_review_ingest import queue  # noqa: F401


def test_receipt_lookup_fetches_only_current_window(incremental):
    mod, db, qdir = incremental
    current = publish(qdir, "current.jsonl", item("current"))
    assert mod.handle_review_ingest({})["ok"]
    normalized = os.path.normcase(str(current))
    with sqlite3.connect(db) as conn:
        conn.executemany(
            "INSERT INTO review_ingest_files "
            "(queue_dir,file_path,fingerprint,receipt_version,record_count,invalid_count,"
            "invalid_samples_json,landed_at) VALUES(?,?,?,1,1,0,'[]','old')",
            [(os.path.normcase(str(qdir)), f"archived-{i}", "old") for i in range(5000)])
    selected = review_ingest._load_receipts(mod.connect_readonly,
                                            os.path.normcase(str(qdir)), [normalized])
    assert list(selected) == [normalized]
    assert selected[normalized][2] == 1


def test_ingest_bounds_each_receipt_window_without_losing_files(incremental, monkeypatch):
    mod, db, qdir = incremental
    for i in range(140):
        publish(qdir, f"{i}.jsonl", item(str(i)))
    assert mod.handle_review_ingest({})["ingested"] == 140
    original = review_ingest._load_receipts
    windows = []
    def measured(connect_readonly, directory, paths):
        windows.append(len(paths))
        return original(connect_readonly, directory, paths)
    monkeypatch.setattr(review_ingest, "_load_receipts", measured)
    result = mod.handle_review_ingest({})
    assert result["ok"] and result["files_cached"] == 140
    assert result["files_read"] == result["db_transactions"] == 0
    assert sum(windows) == 140 and max(windows) <= 64
