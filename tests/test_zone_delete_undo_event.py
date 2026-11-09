"""Zone deletion must retain an event capable of restoring data and its scope."""
import json
import sqlite3
from contextlib import closing

import pytest

from tests.helpers.filter_events import TABLES, env, inspect  # noqa: F401


def prepare(mod):
    mod.BUILTIN_ZONES = set()
    mod.invalidate_zone_cache = lambda: None
    mod._upsert_zone_index = lambda conn, rid, zone, subzone, stamp: conn.execute(
        "INSERT OR REPLACE INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,?,?)",
        (rid, zone, subzone, stamp))


def take_snapshot(db):
    with closing(sqlite3.connect(db)) as conn:
        return {table: conn.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                for table in (*TABLES, "zones", "zone_index", "watched_folders", "rag_chunks_fts")}


def test_zone_delete_event_roundtrip_restores_lineage_and_scope(env):
    mod, db, ids, _ = env
    prepare(mod)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("UPDATE zones SET description='custom',subzones_json='[\"sub\"]',rank=4,auto_update=1")
        conn.execute("UPDATE zone_index SET subzone='sub',ingested_at='original'")
        conn.execute("INSERT INTO zones(name,created_at) VALUES('Z5','other')")
        conn.execute("INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,'Z5','shared','old')", (ids[0],))
        conn.execute("INSERT INTO watched_folders VALUES('fixture-folder','fixture-db','Z4','sub',0,24,'old','scan')")
        # Match the source-derived FTS tags; the generic fixture omits empty JSON arrays.
        conn.execute("UPDATE rag_chunks_fts SET tags='[] []'")
    before = take_snapshot(db)
    deleted = mod.handle_zone_delete({"name": "Z4", "purge_data": True})
    assert deleted["ok"], deleted
    assert deleted.get("event_id"), deleted
    event = inspect(db, "SELECT match_json,affected_json FROM filter_events WHERE event_id=?",
                    (deleted["event_id"],))[0]
    match, affected = map(json.loads, event)
    for table in TABLES:
        assert affected[table] == [1]
        assert inspect(db, f"SELECT deleted_by FROM {table}") == [(match["delete_owner"],)]
    undo = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert undo["ok"] and undo["total"] == 6, undo
    assert take_snapshot(db) == before
    assert mod.handle_filter_undo({"event_id": deleted["event_id"]})["result"] == "already_undone"


def test_event_insert_failure_rolls_back_zone_data_and_references(env):
    mod, db, _, _ = env
    prepare(mod)
    before = take_snapshot(db)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("CREATE TRIGGER reject_zone_event BEFORE INSERT ON filter_events "
                     "BEGIN SELECT RAISE(ABORT,'event unavailable'); END")
    result = mod.handle_zone_delete({"name": "Z4", "purge_data": True})
    assert not result["ok"], result
    assert take_snapshot(db) == before


@pytest.mark.parametrize("conflict", ["zone", "watch", "owner", "secondary_zone"])
def test_undo_conflict_does_not_overwrite_new_state(env, conflict):
    mod, db, ids, _ = env
    prepare(mod)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("INSERT INTO watched_folders VALUES('fixture-folder','fixture-db','Z4',NULL,1,NULL,'old',NULL)")
        conn.execute("INSERT INTO zones(name,created_at) VALUES('Z5','other')")
        conn.execute("INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,'Z5',NULL,'old')", (ids[0],))
    deleted = mod.handle_zone_delete({"name": "Z4", "purge_data": True})
    assert deleted.get("event_id"), deleted
    with closing(sqlite3.connect(db)) as conn, conn:
        if conflict == "zone":
            conn.execute("INSERT INTO zones(name,created_at) VALUES('Z4','new-owner')")
        elif conflict == "watch":
            conn.execute("INSERT INTO watched_folders VALUES('fixture-folder','new-db','Z5',NULL,1,NULL,'new',NULL)")
        elif conflict == "owner":
            conn.execute("UPDATE raw_turns SET deleted_by='later-event'")
        else:
            conn.execute("DELETE FROM zones WHERE name='Z5'")
    before = take_snapshot(db)
    undo = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert not undo["ok"], undo
    assert take_snapshot(db) == before
    assert inspect(db, "SELECT undone_at FROM filter_events WHERE event_id=?",
                   (deleted["event_id"],)) == [(None,)]


@pytest.mark.parametrize("watch_only", [False, True])
def test_empty_zone_metadata_is_also_undoable(env, watch_only):
    mod, db, _, _ = env
    prepare(mod)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("INSERT INTO zones(name,description,created_at) VALUES('EMPTY','empty-zone','old')")
        if watch_only:
            conn.execute("INSERT INTO watched_folders VALUES('empty-folder','db','EMPTY',NULL,1,NULL,'old',NULL)")
    before = take_snapshot(db)
    deleted = mod.handle_zone_delete({"name": "EMPTY", "purge_data": watch_only})
    assert deleted.get("event_id"), deleted
    undo = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert undo["ok"], undo
    assert take_snapshot(db) == before


def test_multiple_batches_preserve_event_ownership_and_predeleted_children(env):
    mod, db, _, _ = env
    prepare(mod)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("UPDATE distilled_points SET deleted_at='old',deleted_by='earlier',deleted_reason='prior'")
        for n in range(505):
            conn.execute("INSERT INTO raw_turns(writer,session_id,source_path,content_hash,created_at,zone) "
                         "VALUES('c','s','f',?,'old','Z4')", (str(n),))
    result = mod.handle_zone_delete({"name": "Z4", "purge_data": True})
    assert result.get("event_id"), result
    assert result["purged_raw_turns"] == 506
    affected = json.loads(inspect(db, "SELECT affected_json FROM filter_events WHERE event_id=?",
                                 (result["event_id"],))[0][0])
    assert len(set(affected["raw_turns"])) == 506
    assert not affected.get("distilled_points")
    undo = mod.handle_filter_undo({"event_id": result["event_id"]})
    assert undo["ok"], undo
    assert inspect(db, "SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NULL") == [(506,)]
    assert inspect(db, "SELECT deleted_at,deleted_by FROM distilled_points") == [("old", "earlier")]


@pytest.mark.parametrize("target", ["zones", "watched_folders", "raw_turns", "filter_events"])
def test_undo_database_failure_is_atomic(env, target):
    mod, db, _, _ = env
    prepare(mod)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("INSERT INTO watched_folders VALUES('folder','db','Z4',NULL,1,NULL,'old',NULL)")
    deleted = mod.handle_zone_delete({"name": "Z4", "purge_data": True})
    assert deleted["ok"], deleted
    before = take_snapshot(db)
    with closing(sqlite3.connect(db)) as conn, conn:
        action = "UPDATE" if target == "raw_turns" else "INSERT"
        conn.execute(f"CREATE TRIGGER reject_undo BEFORE {action} ON {target} "
                     "BEGIN SELECT RAISE(ABORT,'undo denied'); END")
    result = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert not result["ok"], result
    assert take_snapshot(db) == before
    assert inspect(db, "SELECT undone_at FROM filter_events WHERE event_id=?",
                   (deleted["event_id"],)) == [(None,)]


def test_zone_undo_respects_low_sqlite_parameter_limit(env):
    mod, db, ids, _ = env
    prepare(mod)
    original = mod.connect

    def limited():
        conn = original()
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 64)
        return conn

    mod.connect = limited
    with closing(sqlite3.connect(db)) as conn, conn:
        for n in range(100):
            conn.execute("INSERT INTO zones(name,created_at) VALUES(?,'old')", (f"EXTRA{n}",))
            conn.execute("INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,NULL,'old')", (ids[0], f"EXTRA{n}"))
    deleted = mod.handle_zone_delete({"name": "Z4", "purge_data": True})
    assert deleted["ok"], deleted
    result = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert result["ok"], result
    assert inspect(db, "SELECT count(*) FROM zone_index WHERE deleted_at IS NULL") == [(101,)]
    assert inspect(db, "SELECT rowid FROM rag_chunks_fts WHERE rag_chunks_fts MATCH 'chunk'") == [(ids[2],)]
