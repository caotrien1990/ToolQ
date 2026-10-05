# pyright: reportPossiblyUnboundVariable=false
# The pre-commit hook type-checks a staged-tree snapshot that carries no venv,
# so pytest.fail is not seen as NoReturn and `result` reads as possibly unbound.
"""Zone deletion stays explicit, age-correct and atomic (TEMP SQLite only)."""
from __future__ import annotations
import sqlite3
import pytest
from tests.helpers.filter_events import TABLES, env, inspect  # noqa: F401

@pytest.mark.parametrize("field,value", [("purge", "false"), ("purge", 1), ("purge", []),
    ("older_than_hours", True), ("older_than_hours", -1), ("older_than_hours", "nan"),
    ("older_than_hours", "inf"), ("older_than_hours", "invalid")])
def test_clear_zone_rejects_ambiguous_options_before_touching_data(env, field, value):
    mod, db, ids, _ = env
    try:
        result = mod.handle_clear_zone({"zone": "Z4", field: value})
    except Exception as exc:
        pytest.fail(f"uncaught invalid input: {exc}")
    assert not result["ok"] and result["error_name"] == ("InvalidBoolean" if field == "purge" else "InvalidAge"), result
    assert inspect(db, "SELECT deleted_at FROM raw_turns") == [(None,)]

@pytest.mark.parametrize("age_sql,should_delete", [
    ("datetime('now','-30 minutes')", False),
    ("strftime('%Y-%m-%dT%H:%M:%SZ','now','-90 minutes')", True),
    ("strftime('%s','now') * 1000", False),
    ("(strftime('%s','now') - 7200) * 1000", True),
    ("strftime('%s','now')", False),
    ("strftime('%s','now') - 7200", True),
    ("'not a date'", False),
])
def test_clear_zone_age_compares_iso_and_legacy_epoch_consistently(env, age_sql, should_delete):
    mod, db, _, _ = env
    with sqlite3.connect(db) as conn:
        conn.execute(f"UPDATE raw_turns SET created_at={age_sql}")
    result = mod.handle_clear_zone({"zone": "Z4", "older_than_hours": 1})
    assert result["ok"] and result["cleared"] == int(should_delete), result
    assert bool(inspect(db, "SELECT deleted_at FROM raw_turns")[0][0]) == should_delete

def test_zone_hard_purge_commits_and_removes_all_lineage_and_tags(env):
    mod, db, ids, _ = env
    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("INSERT INTO memory_tags(point_id,raw_turn_id,tag,created_at) VALUES(?,?,'tag','now')", (ids[1], ids[0]))
    result = mod.handle_clear_zone({"zone": "Z4", "purge": True, "confirm": "PURGE_ZONE:Z4"})
    assert result["ok"] and result["cleared"] == 1 and result["purged"], result
    for table in (*TABLES, "memory_tags", "zone_index", "rag_chunks_fts"):
        assert inspect(db, f"SELECT count(*) FROM {table}") == [(0,)], table

@pytest.mark.parametrize("field", ["force", "purge_data"])
def test_zone_delete_does_not_treat_string_false_as_permission(env, field):
    mod, db, _, _ = env
    mod.BUILTIN_ZONES = {"Z4"}
    mod.invalidate_zone_cache = lambda: None
    result = mod.handle_zone_delete({"name": "Z4", field: "false"})
    assert not result["ok"] and result["error_name"] == "InvalidBoolean", result
    assert inspect(db, "SELECT name FROM zones") == [("Z4",)]
    assert inspect(db, "SELECT deleted_at FROM raw_turns") == [(None,)]

def test_zone_purge_does_not_exceed_sqlite_parameter_limit(env):
    mod, db, _, _ = env
    with sqlite3.connect(db) as conn:
        for n in range(100):
            conn.execute("INSERT INTO raw_turns(writer,session_id,source_path,content_hash,created_at,zone) VALUES('c','s','test',?,'now','Z4')", (str(n),))
    original = mod.connect
    def limited():
        conn = original()
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 64)
        return conn
    mod.connect = limited
    result = mod.handle_clear_zone({"zone": "Z4", "purge": True, "confirm": "PURGE_ZONE:Z4"})
    assert result["ok"] and result["cleared"] == 101, result
    assert inspect(db, "SELECT count(*) FROM raw_turns") == [(0,)]

def test_purge_database_error_rolls_back_every_tombstone(env):
    mod, db, _, _ = env
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER reject_root BEFORE DELETE ON raw_turns BEGIN SELECT RAISE(ABORT, 'fixture denial'); END")
    result = mod.handle_clear_zone({"zone": "Z4", "purge": True, "confirm": "PURGE_ZONE:Z4"})
    assert not result["ok"], result
    for table in TABLES:
        assert inspect(db, f"SELECT deleted_at FROM {table}") == [(None,)], table
    assert inspect(db, "SELECT count(*) FROM zone_index") == [(1,)]

def test_checkpoint_error_reports_committed_purge_without_retry_signal(env):
    mod, db, _, _ = env
    original = mod.connect
    class CheckpointFailure:
        def __init__(self):
            self.conn = original()
        def execute(self, sql, *args):
            if sql.startswith("PRAGMA wal_checkpoint"):
                raise sqlite3.OperationalError("fixture checkpoint unavailable")
            return self.conn.execute(sql, *args)
        def __getattr__(self, name):
            return getattr(self.conn, name)
    mod.connect = CheckpointFailure
    result = mod.handle_clear_zone({"zone": "Z4", "purge": True, "confirm": "PURGE_ZONE:Z4"})
    assert result["ok"] and result["purged"] and result["checkpoint_warning"], result
    assert inspect(db, "SELECT count(*) FROM raw_turns") == [(0,)]


@pytest.mark.parametrize("confirmation", [None, "", "WRONG", "PURGE", "PURGE_ZONE:Z3", True, [], {}])
def test_zone_purge_requires_matching_confirmation_before_connect(env, monkeypatch, confirmation):
    mod, db, _, _ = env
    def no_connect():
        pytest.fail("unconfirmed purge reached SQLite")
    monkeypatch.setattr(mod, "connect", no_connect)
    body = {"zone": "Z4", "purge": True}
    if confirmation is not None:
        body["confirm"] = confirmation
    result = mod.handle_clear_zone(body)
    assert result["ok"] is False
    assert result["error_name"] == "ConfirmationRequired"
    assert inspect(db, "SELECT deleted_at FROM raw_turns") == [(None,)]


def test_purge_confirmation_binds_to_normalized_zone(env):
    mod, db, _, _ = env
    result = mod.handle_clear_zone({"zone": "z4", "purge": True, "confirm": "PURGE_ZONE:Z4"})
    assert result["ok"] and result["purged"] and result["zone"] == "Z4"
    assert inspect(db, "SELECT count(*) FROM raw_turns") == [(0,)]
