# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""P2-IN01: adding a zone must preserve every sibling membership (memory DB only)."""
import importlib.util
from pathlib import Path
import sqlite3
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))


def load_module(name, filename):
    spec = importlib.util.spec_from_file_location(name, ROOT / "bin" / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def env():
    api = load_module("p2in01_api", "clm_librarian_api.py")
    watcher = load_module("p2in01_watcher", "clm_folder_watcher.py")
    conn = sqlite3.connect(":memory:")
    api.ensure_schema(conn)
    yield api, watcher, conn
    conn.close()


def memberships(conn, rid):
    return conn.execute(
        "SELECT zone, subzone FROM zone_index WHERE raw_turn_id=? ORDER BY zone, subzone", (rid,)
    ).fetchall()


def test_api_preserves_siblings_and_updates_only_target(env):
    api, _, conn = env
    api._upsert_zone_index(conn, 1, "Z1", "first", "t1")
    api._upsert_zone_index(conn, 1, "Z2", "second", "t2")
    api._upsert_zone_index(conn, 1, "Z2", None, "t3")
    api._upsert_zone_index(conn, 2, "Z3", "other", "t4")
    assert memberships(conn, 1) == [("Z1", "first"), ("Z2", None), ("Z2", "second")]
    assert memberships(conn, 2) == [("Z3", "other")]
    assert conn.execute("SELECT ingested_at FROM zone_index WHERE raw_turn_id=1 AND zone='Z1'").fetchone() == ("t1",)
    assert conn.execute("SELECT ingested_at FROM zone_index WHERE raw_turn_id=1 AND zone='Z2' AND subzone='second'").fetchone() == ("t2",)
    assert conn.execute("SELECT ingested_at FROM zone_index WHERE raw_turn_id=1 AND zone='Z2' AND subzone IS NULL").fetchone() == ("t3",)
    hits = [{"id": 10, "raw_turn_id": 1}]
    for zone in ("Z1", "Z2"):
        assert api.filter_hits_by_zone(conn, hits, [zone]) == hits


def test_api_failed_upsert_does_not_remove_existing_memberships(env):
    api, _, conn = env
    api._upsert_zone_index(conn, 1, "Z1", "old", "t1")
    conn.execute("CREATE TRIGGER reject_zone BEFORE INSERT ON zone_index WHEN NEW.zone='Z2' BEGIN SELECT RAISE(ABORT, 'fixture'); END")
    with pytest.raises(sqlite3.IntegrityError):
        api._upsert_zone_index(conn, 1, "Z2", "new", "t2")
    assert memberships(conn, 1) == [("Z1", "old")]


@pytest.mark.parametrize("method", ["ingest_file", "replace_file_atomic"])
def test_watcher_duplicate_adds_zone_without_redistilling(env, method):
    api, watcher, conn = env
    path = str(ROOT / "fixture_p2in01.txt")
    content = "A verified memory about project quartz and reliable retrieval."
    assert watcher.ingest_file(conn, path, "Z1", "first", "fixture", content=content) == 1
    rid = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    # New zone identities are separate; seed a pre-existing shared membership
    # to verify an upsert/re-scan never wipes its sibling (P2-IN01).
    api._upsert_zone_index(conn, rid, "Z2", "second", "old")
    write = getattr(watcher, method)
    assert write(conn, path, "Z1", "updated", "fixture", content=content) == 0
    assert memberships(conn, rid) == [("Z1", "first"), ("Z1", "updated"), ("Z2", "second")]
    assert write(conn, path, "Z1", None, "fixture", content=content) == 0
    assert memberships(conn, rid) == [("Z1", None), ("Z1", "first"), ("Z1", "updated"), ("Z2", "second")]
    assert conn.execute("SELECT id FROM raw_turns").fetchall() == [(rid,)]


@pytest.mark.parametrize("method", ["ingest_file", "replace_file_atomic"])
def test_watcher_revive_preserves_sibling_membership(env, method):
    api, watcher, conn = env
    path = str(ROOT / "fixture_p2in01.txt")
    content = "A verified memory about project quartz and reliable retrieval."
    watcher.ingest_file(conn, path, "Z1", "first", "fixture", content=content)
    rid = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    # Legacy shared membership must survive a revive in its primary zone.
    api._upsert_zone_index(conn, rid, "Z2", "second", "old")
    conn.execute("UPDATE raw_turns SET deleted_at='old' WHERE id=?", (rid,))
    assert getattr(watcher, method)(conn, path, "Z1", "first", "fixture", content=content) == 1
    assert memberships(conn, rid) == [("Z1", "first"), ("Z2", "second")]
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (rid,)).fetchone() == (None,)
