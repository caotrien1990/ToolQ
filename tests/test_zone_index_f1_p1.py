"""F-1 (PA-3): COALESCE expression key for zone_index live rows.

Covers what tests/test_zone_index_upsert_p1.py does not:
- a DB already migrated by the original 1A schema (plain-column live
  unique index) is upgraded in place by migrate_commit_tree_schema:
  live duplicates under the COALESCE key (NULL duplicates from F-1,
  and '' colliding with NULL) are deduped with the 1A disposition
  (earliest ingested_at stays live, the rest are soft-deleted), the
  index is recreated in expression form, and the step is idempotent;
- a fresh DB gets the expression index directly;
- census (Critic fence for F-1): exactly 5 production upsert sites --
  api _upsert_zone_index x1 + watcher x4 -- use the expression arbiter
  verbatim, and no site keeps the plain-column arbiter;
- the watcher path with a NULL track: a second ingest / membership
  attach of the same NULL key adds no live row.
"""
import importlib.util
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import ensure_schema, migrate_commit_tree_schema

ARBITER = "ON CONFLICT(raw_turn_id, zone, COALESCE(subzone, '')) WHERE deleted_at IS NULL"
OLD_ARBITER = "ON CONFLICT(raw_turn_id, zone, subzone)"

_NEW_TABLE_SQL = (
    "CREATE TABLE zone_index(id INTEGER PRIMARY KEY, raw_turn_id INTEGER NOT NULL, "
    "zone TEXT NOT NULL, subzone TEXT, ingested_at TEXT NOT NULL, batch_id TEXT, "
    "retired_by_batch TEXT, deleted_at TEXT)"
)
_OLD_INDEX_SQL = (
    "CREATE UNIQUE INDEX idx_zone_index_live_unique "
    "ON zone_index(raw_turn_id, zone, subzone) WHERE deleted_at IS NULL"
)


def _load(name, filename):
    spec = importlib.util.spec_from_file_location(name, ROOT / "bin" / filename)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _index_sql(conn):
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_zone_index_live_unique'"
    ).fetchone()
    return row[0] if row else None


def _one_a_conn():
    """DB at the ORIGINAL 1A shape: new table, plain-column live index.

    The plain index cannot see NULL duplicates (SQLite treats NULLs as
    distinct), so the F-1 accumulation below inserts without error --
    this is exactly the state a worktree/sandbox DB migrated before
    PA-3 can be in.
    """
    conn = sqlite3.connect(":memory:")
    conn.execute(_NEW_TABLE_SQL)
    conn.execute(_OLD_INDEX_SQL)
    conn.executemany(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at, deleted_at) "
        "VALUES(?,?,?,?,?)",
        [
            (1, "Z1", None, "t1", None),
            (1, "Z1", None, "t2", None),        # F-1 duplicate NULL key
            (2, "Z1", None, "t1", None),
            (2, "Z1", "", "t2", None),          # '' == NULL under COALESCE
            (3, "Z1", "track-a", "t1", None),   # distinct key, untouched
            (1, "Z1", None, "t0", "gone"),      # already dead: not deduped
        ],
    )
    conn.commit()
    return conn


def test_upgrade_from_1a_plain_index_dedups_and_recreates_expression_index():
    conn = _one_a_conn()
    stats = migrate_commit_tree_schema(conn)
    assert stats["rebuilt"] is False
    assert stats["index_upgraded"] is True
    assert stats["index_duplicates_soft_deleted"] == 2
    sql = _index_sql(conn)
    assert sql is not None and "COALESCE" in sql and "deleted_at IS NULL" in sql
    # No physical row is dropped; exactly the later duplicates are dead.
    assert conn.execute("SELECT COUNT(*) FROM zone_index").fetchone()[0] == 6
    live = conn.execute(
        "SELECT raw_turn_id, subzone, ingested_at FROM zone_index "
        "WHERE deleted_at IS NULL ORDER BY raw_turn_id, id"
    ).fetchall()
    assert live == [(1, None, "t1"), (2, None, "t1"), (3, "track-a", "t1")]
    dead = conn.execute(
        "SELECT raw_turn_id, subzone, ingested_at FROM zone_index "
        "WHERE deleted_at IS NOT NULL AND deleted_at != 'gone' ORDER BY raw_turn_id, id"
    ).fetchall()
    assert dead == [(1, None, "t2"), (2, "", "t2")]
    # The pre-dead row keeps its original stamp.
    assert conn.execute(
        "SELECT deleted_at FROM zone_index WHERE raw_turn_id=1 AND ingested_at='t0'"
    ).fetchone() == ("gone",)
    # Idempotent: a second migrate changes nothing at all.
    snapshot = conn.execute("SELECT * FROM zone_index ORDER BY id").fetchall()
    stats2 = migrate_commit_tree_schema(conn)
    assert stats2["index_upgraded"] is False
    assert stats2["index_duplicates_soft_deleted"] == 0
    ensure_schema(conn)
    assert conn.execute("SELECT * FROM zone_index ORDER BY id").fetchall() == snapshot
    # And the upgraded DB now behaves under the production upsert.
    api = _load("f1_api_upgrade", "clm_librarian_api.py")
    api._upsert_zone_index(conn, 1, "Z1", None, "t3")
    rows = conn.execute(
        "SELECT subzone, ingested_at FROM zone_index "
        "WHERE raw_turn_id=1 AND deleted_at IS NULL"
    ).fetchall()
    assert rows == [(None, "t3")]


def test_fresh_schema_creates_expression_index_directly():
    conn = sqlite3.connect(":memory:")
    ensure_schema(conn)
    sql = _index_sql(conn)
    assert sql is not None and "COALESCE(subzone, '')" in sql


def test_census_five_upsert_sites_use_expression_arbiter():
    api_text = (ROOT / "bin" / "clm_librarian_api.py").read_text(encoding="utf-8")
    watcher_text = (ROOT / "bin" / "clm_folder_watcher.py").read_text(encoding="utf-8")
    assert api_text.count(ARBITER) == 1
    assert watcher_text.count(ARBITER) == 4
    assert OLD_ARBITER not in api_text
    assert OLD_ARBITER not in watcher_text


def test_watcher_null_track_second_attach_adds_no_live_row():
    api = _load("f1_api_watcher", "clm_librarian_api.py")
    watcher = _load("f1_watcher", "clm_folder_watcher.py")
    conn = sqlite3.connect(":memory:")
    api.ensure_schema(conn)
    path = str(ROOT / "fixture_f1.txt")
    content = "A verified memory about project quartz and reliable retrieval."
    assert watcher.ingest_file(conn, path, "Z1", None, "fixture", content=content) == 1
    assert watcher.ingest_file(conn, path, "Z1", None, "fixture", content=content) == 0
    rows = conn.execute(
        "SELECT zone, subzone FROM zone_index WHERE deleted_at IS NULL ORDER BY zone, subzone"
    ).fetchall()
    assert rows == [("Z1", None)]
    rid = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    # ensure_track_membership (watcher site in the census): first attach
    # of a new track fires the upsert, the second is a no-op.
    assert watcher.ensure_track_membership(conn, path, "Z1", "track-x", "t9") == 1
    assert watcher.ensure_track_membership(conn, path, "Z1", "track-x", "t10") == 0
    assert watcher.ensure_track_membership(conn, path, "Z1", None, "t11") == 0
    rows = conn.execute(
        "SELECT zone, subzone FROM zone_index WHERE raw_turn_id=? AND deleted_at IS NULL "
        "ORDER BY zone, subzone",
        (rid,),
    ).fetchall()
    assert rows == [("Z1", None), ("Z1", "track-x")]
