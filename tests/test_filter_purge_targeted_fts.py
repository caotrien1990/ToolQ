"""Purge updates only removed chunk FTS rows inside its atomic transaction."""
import json
import sqlite3
from contextlib import closing

import pytest

from tests.helpers.filter_events import TABLES, env, inspect  # noqa: F401


def forbid_rebuild(*args, **kwargs):
    raise AssertionError("purge must not rebuild the whole FTS index")


def deleted_fixture(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    assert deleted["ok"], deleted
    mod._rebuild_rag_fts = forbid_rebuild
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                     "VALUES(?,'stale-owned','s','','')", (ids[2],))
        raw = conn.execute("INSERT INTO raw_turns(writer,session_id,source_path,content_hash,created_at,zone) "
                           "VALUES('c','s','f','live','now','Z4')").lastrowid
        point = conn.execute("INSERT INTO distilled_points(raw_turn_id,subject,point,created_at) "
                             "VALUES(?,'live','live','now')", (raw,)).lastrowid
        chunk = conn.execute("INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
                             "VALUES(?,?,'c','s','live','survivor','now')", (point, raw)).lastrowid
        conn.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                     "VALUES(?,'survivor','live','','untouched')", (chunk,))
    return mod, db, ids, deleted["event_id"], chunk


@pytest.mark.parametrize("scope", ["event", "global"])
def test_purge_never_rebuilds_and_preserves_live_fts(env, scope):
    mod, db, ids, event, live_chunk = deleted_fixture(env)
    before = inspect(db, "SELECT * FROM rag_chunks_fts WHERE rowid=?", (live_chunk,))
    body = {"event_id": event, "confirm": "PURGE"} if scope == "event" else {"confirm": "PURGE_ALL"}
    result = mod.handle_filter_purge(body)
    assert result["ok"], result
    assert result["total"] == 6
    assert inspect(db, "SELECT rowid FROM rag_chunks_fts WHERE rowid=?", (ids[2],)) == []
    assert inspect(db, "SELECT * FROM rag_chunks_fts WHERE rowid=?", (live_chunk,)) == before
    assert inspect(db, "SELECT rowid FROM rag_chunks_fts WHERE rag_chunks_fts MATCH 'survivor'") == [(live_chunk,)]
    assert mod.handle_filter_undo({"event_id": event})["result"] == "already_purged"


def test_purge_fts_failure_rolls_back_all_lineage_and_event_marker(env):
    mod, db, ids, event, _ = deleted_fixture(env)
    original = mod.connect

    def denied():
        conn = original()
        conn.set_authorizer(lambda action, a, b, c, d:
                            sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_DELETE and a == "rag_chunks_fts"
                            else sqlite3.SQLITE_OK)
        return conn

    mod.connect = denied
    result = mod.handle_filter_purge({"event_id": event, "confirm": "PURGE"})
    assert not result["ok"], result
    for table in TABLES:
        assert inspect(db, f"SELECT count(*) FROM {table} WHERE id=1") == [(1,)]
    assert inspect(db, "SELECT rowid FROM rag_chunks_fts WHERE rowid=?", (ids[2],)) == [(ids[2],)]
    match = json.loads(inspect(db, "SELECT match_json FROM filter_events WHERE event_id=?", (event,))[0][0])
    assert "purged_at" not in match
    assert inspect(db, "SELECT count(*) FROM filter_events WHERE action='purge'") == [(0,)]


def test_non_owned_child_retains_parent_and_its_fts(env):
    mod, db, ids, event, _ = deleted_fixture(env)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("UPDATE vector_chunks SET deleted_by='different-event'")
    result = mod.handle_filter_purge({"event_id": event, "confirm": "PURGE"})
    assert result["ok"], result
    assert inspect(db, "SELECT id FROM rag_chunks WHERE id=?", (ids[2],)) == [(ids[2],)]
    assert inspect(db, "SELECT rowid FROM rag_chunks_fts WHERE rowid=?", (ids[2],)) == [(ids[2],)]


def test_zero_match_purge_does_no_fts_work(env):
    mod, db, _, _ = env
    mod._rebuild_rag_fts = forbid_rebuild
    before = inspect(db, "SELECT rowid,* FROM rag_chunks_fts")
    result = mod.handle_filter_purge({"confirm": "PURGE_ALL"})
    assert result["ok"] and result["total"] == 0, result
    assert inspect(db, "SELECT rowid,* FROM rag_chunks_fts") == before
