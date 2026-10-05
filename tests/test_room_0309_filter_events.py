"""Delete/undo lineage and event isolation, using TEMP SQLite only."""
from __future__ import annotations

import json
import sqlite3

import pytest
from clm_lib.schema import soft_delete_subtree

from tests.helpers.filter_events import TABLES, env, inspect  # noqa: F401


def test_undo_restores_all_vector_namespaces_fts_and_index_flag(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]], "actor": "owner"})
    assert deleted["ok"], deleted
    restored = mod.handle_filter_undo({"event_id": deleted["event_id"], "actor": "owner"})
    assert restored["ok"], restored
    for table in TABLES:
        assert inspect(db, f"SELECT deleted_at FROM {table}") == [(None,)], table
    assert inspect(db, "SELECT rowid FROM rag_chunks_fts WHERE rag_chunks_fts MATCH 'chunk'") == [(1,)]
    assert inspect(db, "SELECT rag_indexed FROM distilled_points") == [(1,)]
    assert inspect(db, "SELECT raw_turn_id FROM zone_index") == [(ids[0],)]


def test_delete_event_captures_only_its_actual_rows(env):
    mod, db, ids, _ = env
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE vector_chunks SET deleted_at='prior',deleted_by='other'")
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    assert deleted["ok"], deleted
    affected = json.loads(inspect(db, "SELECT affected_json FROM filter_events WHERE event_id=?", (deleted["event_id"],))[0][0])
    assert not affected.get("vector_chunks")
    assert affected.get("vector_chunks_v2") == [1]
    assert affected.get("vector_chunks_semantic") == [1]
    assert mod.handle_filter_undo({"event_id": deleted["event_id"]})["ok"]
    assert inspect(db, "SELECT deleted_at FROM vector_chunks") == [("prior",)]


def test_undo_never_revives_rows_deleted_by_later_event(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]], "actor": "first"})
    with sqlite3.connect(db) as conn:
        for table in TABLES:
            conn.execute(f"UPDATE {table} SET deleted_at='later',deleted_by='second',deleted_reason='later deletion'")
    restored = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert restored["ok"], restored
    for table in TABLES:
        assert inspect(db, f"SELECT deleted_at FROM {table}") == [("later",)], table
    assert restored["total"] == 0


def test_explicit_chunk_delete_cascades_vectors_without_deleting_parent(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"chunk_ids": [ids[2]]})
    assert deleted["ok"], deleted
    for table in TABLES[2:]:
        assert inspect(db, f"SELECT count(*) FROM {table} WHERE deleted_at IS NULL") == [(0,)], table
    assert inspect(db, "SELECT deleted_at FROM raw_turns") == [(None,)]
    assert inspect(db, "SELECT deleted_at FROM distilled_points") == [(None,)]


def test_filter_connections_close_on_no_match_and_error(env):
    mod, db, _, opened = env
    mod.resolve_filter_targets = lambda *a: ({}, [], "")
    assert mod.handle_filter_delete({})["ok"]
    assert not mod.handle_filter_undo({"event_id": "missing"})["ok"]
    for conn in opened:
        with pytest.raises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1")


def test_mixed_raw_and_point_cascade_covers_both_branches(env):
    _, db, ids, _ = env
    conn = sqlite3.connect(db)
    other_raw = conn.execute("INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) SELECT writer,session_id,project,source_path,1,2,2,'other','other','other','other','other',created_at,zone FROM raw_turns").lastrowid
    point = conn.execute("INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) VALUES(?,'s','other','now',1)", (other_raw,)).lastrowid
    chunk = conn.execute("INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) VALUES(?,?,'codex','s','s','other','now')", (point, other_raw)).lastrowid
    soft_delete_subtree(conn, raw_turn_ids=[ids[0]], point_ids=[point], actor="test", reason="union")
    assert conn.execute("SELECT deleted_at FROM rag_chunks WHERE id=?", (chunk,)).fetchone()[0]
    conn.close()


@pytest.mark.parametrize("parent, live_tables", [
    ("raw_turns", []),
    ("distilled_points", ["raw_turns"]),
    ("rag_chunks", ["raw_turns", "distilled_points"]),
])
def test_undo_does_not_revive_child_of_later_deleted_parent(env, parent, live_tables):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    assert deleted["ok"], deleted
    with sqlite3.connect(db) as conn:
        conn.execute(f"UPDATE {parent} SET deleted_at='later',deleted_by='later'")
    result = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert result["ok"], result
    for table in TABLES:
        live = inspect(db, f"SELECT count(*) FROM {table} WHERE deleted_at IS NULL")[0][0]
        assert live == int(table in live_tables), table


def test_same_second_same_actor_events_do_not_share_tombstones(env):
    mod, db, ids, _ = env
    mod.utc_now = lambda: "2026-09-07T01:02:03Z"
    first = mod.handle_filter_delete({"raw_turn_ids": [ids[0]], "actor": "same"})
    with sqlite3.connect(db) as conn:
        for table in TABLES:
            conn.execute(f"UPDATE {table} SET deleted_at=NULL,deleted_by=NULL,deleted_reason=NULL")
    second = mod.handle_filter_delete({"raw_turn_ids": [ids[0]], "actor": "same"})
    assert first["ok"] and second["ok"]
    undone = mod.handle_filter_undo({"event_id": first["event_id"]})
    assert undone["ok"] and undone["total"] == 0, undone
    assert inspect(db, "SELECT count(*) FROM raw_turns WHERE deleted_at IS NULL") == [(0,)]
    assert mod.handle_filter_undo({"event_id": second["event_id"]})["total"] == 6


def test_chunk_only_delete_resets_and_undo_restores_parent_index_flag(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"chunk_ids": [ids[2]]})
    assert deleted["ok"], deleted
    assert inspect(db, "SELECT rag_indexed FROM distilled_points") == [(0,)]
    assert mod.handle_filter_undo({"event_id": deleted["event_id"]})["ok"]
    assert inspect(db, "SELECT rag_indexed FROM distilled_points") == [(1,)]


def test_failed_undo_rolls_back_all_restoration(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE raw_turns SET zone='unknown-zone'")
    result = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert not result["ok"] and "unknown zone" in result["error"], result
    for table in TABLES:
        assert inspect(db, f"SELECT count(*) FROM {table} WHERE deleted_at IS NULL") == [(0,)]
    assert inspect(db, "SELECT undone_at FROM filter_events WHERE event_id=?", (deleted["event_id"],)) == [(None,)]
    assert inspect(db, "SELECT count(*) FROM rag_chunks_fts") == [(0,)]
