from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import SCHEMA_VERSION, ensure_schema, migrate_commit_tree_schema

# Exact watcher upsert syntax in production today (bin/clm_folder_watcher.py
# lines 1028/1805/1848 and bin/clm_librarian_api.py _upsert_zone_index):
WATCHER_UPSERT = (
    "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?) "
    "ON CONFLICT(raw_turn_id, zone) DO UPDATE SET "
    "subzone=excluded.subzone, ingested_at=excluded.ingested_at"
)

ZONE_INDEX_COLUMNS = ["id", "raw_turn_id", "zone", "subzone", "ingested_at",
                      "batch_id", "retired_by_batch", "deleted_at"]


def _cols(conn: sqlite3.Connection, table: str) -> list[str]:
    return [str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})")]


def _live_count(conn: sqlite3.Connection, raw_id: int, zone: str, subzone: str) -> int:
    return conn.execute(
        "SELECT COUNT(*) FROM zone_index WHERE raw_turn_id=? AND zone=? AND subzone=? AND deleted_at IS NULL",
        (raw_id, zone, subzone),
    ).fetchone()[0]


def _legacy_conn() -> sqlite3.Connection:
    """DB at the OLD zone_index shape, plus rows the migration must preserve.

    Fixture note: the production old shape carries PRIMARY KEY(raw_turn_id,
    zone), which makes a duplicate (raw_turn_id, zone, subzone) group
    impossible to insert (and the Pha 0 census measured 0 such groups).
    This fixture therefore creates the old columns WITHOUT that PK solely
    so the migration dedup branch can be exercised; all other rows mirror
    production (normal row, orphan row pointing at a deleted raw_turn,
    NULL-subzone row).
    """
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE zone_index(raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, "
        "subzone TEXT, ingested_at TEXT NOT NULL)"
    )
    conn.executemany(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?)",
        [
            (1, "Z5", "code", "2026-01-01T00:00:00Z"),       # normal row
            (9999, "Z5", "code", "2026-01-02T00:00:00Z"),    # orphan: no raw_turns row 9999
            (2, "Z5", "code", "2026-01-03T00:00:00Z"),       # duplicate group, earliest -> stays live
            (2, "Z5", "code", "2026-01-04T00:00:00Z"),       # duplicate group, later -> soft-deleted
            (3, "Z2", None, "2026-01-05T00:00:00Z"),         # NULL subzone
        ],
    )
    conn.commit()
    return conn


def test_schema_version_bumped():
    assert SCHEMA_VERSION >= 2026110902  # Later migrations must retain the commit-tree schema.
    assert SCHEMA_VERSION > 2026101901


def test_fresh_create_has_final_shape():
    conn = sqlite3.connect(":memory:")
    ensure_schema(conn)
    assert _cols(conn, "zone_index") == ZONE_INDEX_COLUMNS
    pk_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(zone_index)") if r[5]]
    assert pk_cols == ["id"]
    # The 3 commit-tree tables exist with the plan/task columns.
    assert {"root", "pin_commit", "state", "created_at"} <= set(_cols(conn, "ingest_pins"))
    assert {"zone", "proposed_by", "approved_by", "pinned_at", "approved_at",
            "promoted_at", "prev_hash"} <= set(_cols(conn, "ingest_pins"))
    assert {"batch_id", "root", "pin_commit", "kind", "created_at",
            "parent_batch_id", "note"} <= set(_cols(conn, "ingest_pin_batches"))
    assert {"attached_count", "converted_count", "retired_count", "adopted_count",
            "quarantine_cleared_count"} <= set(_cols(conn, "ingest_pin_batches"))
    assert {"root", "pin_commit", "path_prefix", "kind", "created_at",
            "reason", "approved_by"} <= set(_cols(conn, "ingest_pin_exclusions"))
    # Partial unique index on live rows exists and is unique.
    idx = {str(r[1]): r for r in conn.execute("PRAGMA index_list(zone_index)")}
    assert "idx_zone_index_live_unique" in idx
    assert idx["idx_zone_index_live_unique"][2] == 1  # unique flag
    sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_zone_index_live_unique'"
    ).fetchone()[0]
    assert "deleted_at IS NULL" in sql
    # Secondary indexes equivalent to the pre-migration set, plus subzone.
    assert "idx_zone_index_raw" in idx
    assert "idx_zone_index_zone_subzone" in idx
    assert "idx_zone_index_subzone" in idx
    # schema_versions recorded the new version.
    versions = {int(r[0]) for r in conn.execute("SELECT version FROM schema_versions")}
    assert SCHEMA_VERSION in versions


def test_pin_tables_enforce_kind_and_state_domains():
    conn = sqlite3.connect(":memory:")
    ensure_schema(conn)
    now = "2026-11-09T00:00:00Z"
    for kind in ("shadow", "promote", "rollback", "retire"):
        conn.execute(
            "INSERT INTO ingest_pin_batches(batch_id, root, pin_commit, kind, created_at) VALUES(?,?,?,?,?)",
            (f"b-{kind}", "D:/repo", "abc", kind, now),
        )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO ingest_pin_batches(batch_id, root, kind, created_at) VALUES('b-x', 'D:/repo', 'bogus', ?)",
            (now,),
        )
    for kind in ("self-gen", "staging-artifact", "runtime-output", "other-approved"):
        conn.execute(
            "INSERT INTO ingest_pin_exclusions(root, pin_commit, path_prefix, kind, created_at) VALUES(?,?,?,?,?)",
            ("D:/repo", "abc", f"p-{kind}/", kind, now),
        )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO ingest_pin_exclusions(root, pin_commit, path_prefix, kind, created_at) "
            "VALUES('D:/repo', 'abc', 'x/', 'bogus', ?)",
            (now,),
        )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO ingest_pins(root, pin_commit, state, created_at) VALUES('D:/repo', 'abc', 'bogus', ?)",
            (now,),
        )


def test_pins_lifecycle_active_shadow_promote_retire():
    conn = sqlite3.connect(":memory:")
    ensure_schema(conn)
    now = "2026-11-09T00:00:00Z"
    conn.execute(
        "INSERT INTO ingest_pins(root, pin_commit, state, created_at, pinned_at) VALUES('D:/repo', 'aaa', 'active', ?, ?)",
        (now, now),
    )
    conn.execute(
        "INSERT INTO ingest_pins(root, pin_commit, state, created_at, pinned_at, prev_hash) "
        "VALUES('D:/repo', 'bbb', 'shadow', ?, ?, 'aaa')",
        (now, now),
    )
    conn.execute("UPDATE ingest_pins SET state='retired' WHERE root='D:/repo' AND pin_commit='aaa'")
    conn.execute(
        "UPDATE ingest_pins SET state='active', promoted_at=? WHERE root='D:/repo' AND pin_commit='bbb'",
        (now,),
    )
    states = dict(conn.execute("SELECT pin_commit, state FROM ingest_pins WHERE root='D:/repo'"))
    assert states == {"aaa": "retired", "bbb": "active"}


def test_upgrade_from_legacy_shape_preserves_all_rows_and_dedups():
    conn = _legacy_conn()
    stats = migrate_commit_tree_schema(conn)
    assert stats["rebuilt"] is True
    assert stats["rows_copied"] == 5
    assert stats["duplicates_soft_deleted"] == 1
    ensure_schema(conn)
    assert _cols(conn, "zone_index") == ZONE_INDEX_COLUMNS
    total = conn.execute("SELECT COUNT(*) FROM zone_index").fetchone()[0]
    assert total == 5  # nothing dropped, orphans included
    # Duplicate group: exactly one live row, and it is the earliest ingested.
    live = conn.execute(
        "SELECT ingested_at FROM zone_index WHERE raw_turn_id=2 AND zone='Z5' AND subzone='code' AND deleted_at IS NULL"
    ).fetchall()
    assert live == [("2026-01-03T00:00:00Z",)]
    dead = conn.execute(
        "SELECT ingested_at, deleted_at FROM zone_index WHERE raw_turn_id=2 AND zone='Z5' AND subzone='code' AND deleted_at IS NOT NULL"
    ).fetchall()
    assert len(dead) == 1 and dead[0][0] == "2026-01-04T00:00:00Z" and dead[0][1]
    # Orphan row survived, still live.
    assert _live_count(conn, 9999, "Z5", "code") == 1
    # Normal and NULL-subzone rows survived.
    assert _live_count(conn, 1, "Z5", "code") == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM zone_index WHERE raw_turn_id=3 AND zone='Z2' AND subzone IS NULL AND deleted_at IS NULL"
    ).fetchone()[0] == 1


def test_partial_unique_index_enforced_after_migration():
    conn = _legacy_conn()
    ensure_schema(conn)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(1, 'Z5', 'code', '2026-02-01T00:00:00Z')"
        )
    conn.rollback()
    # Same key but already soft-deleted: allowed (partial index skips it).
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at, deleted_at) "
        "VALUES(1, 'Z5', 'code', '2026-02-01T00:00:00Z', '2026-02-02T00:00:00Z')"
    )
    # Same raw+zone, different subzone (another track): allowed.
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(1, 'Z5', 'code+draft', '2026-02-01T00:00:00Z')"
    )
    assert _live_count(conn, 1, "Z5", "code+draft") == 1


def test_migration_is_idempotent():
    conn = _legacy_conn()
    ensure_schema(conn)
    snapshot = conn.execute(
        "SELECT id, raw_turn_id, zone, subzone, ingested_at, batch_id, retired_by_batch, deleted_at "
        "FROM zone_index ORDER BY id"
    ).fetchall()
    stats = migrate_commit_tree_schema(conn)
    assert stats["rebuilt"] is False
    ensure_schema(conn)
    again = conn.execute(
        "SELECT id, raw_turn_id, zone, subzone, ingested_at, batch_id, retired_by_batch, deleted_at "
        "FROM zone_index ORDER BY id"
    ).fetchall()
    assert again == snapshot


@pytest.mark.xfail(
    strict=True,
    reason=(
        "KNOWN WRITER INCOMPATIBILITY (Sprint 1A finding): the production watcher / "
        "_upsert_zone_index upsert targets ON CONFLICT(raw_turn_id, zone), but after the "
        "surrogate-PK rebuild there is no unique constraint on (raw_turn_id, zone) - the "
        "only live unique index is on (raw_turn_id, zone, subzone). SQLite raises "
        "OperationalError: ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE "
        "constraint. Watcher call sites catch OperationalError and silently skip the "
        "write; _upsert_zone_index does not catch it. Writers must be updated to the "
        "triple target in a follow-up sprint BEFORE this migration runs on production."
    ),
)
def test_watcher_current_upsert_syntax_smoke():
    conn = _legacy_conn()
    ensure_schema(conn)
    conn.execute(WATCHER_UPSERT, (1, "Z5", "code", "2026-02-01T00:00:00Z"))
    assert _live_count(conn, 1, "Z5", "code") == 1


def test_plan_compliant_upsert_syntax_smoke():
    conn = _legacy_conn()
    ensure_schema(conn)
    compliant = (
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?) "
        "ON CONFLICT(raw_turn_id, zone, COALESCE(subzone,'')) WHERE deleted_at IS NULL "
        "DO UPDATE SET ingested_at=excluded.ingested_at"
    )
    conn.execute(compliant, (1, "Z5", "code", "2026-02-01T00:00:00Z"))
    conn.execute(compliant, (1, "Z5", "code", "2026-02-03T00:00:00Z"))
    rows = conn.execute(
        "SELECT ingested_at FROM zone_index WHERE raw_turn_id=1 AND zone='Z5' AND subzone='code' AND deleted_at IS NULL"
    ).fetchall()
    assert rows == [("2026-02-03T00:00:00Z",)]


def test_capture_and_restore_write_shapes_smoke():
    conn = _legacy_conn()
    ensure_schema(conn)
    # Capture shape (bin/clm_librarian_capture.py): DELETE all rows for the
    # raw_turn, then a plain INSERT - must succeed on the migrated shape.
    conn.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (1,))
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?)",
        (1, "Z5", "code", "2026-02-01T00:00:00Z"),
    )
    assert _live_count(conn, 1, "Z5", "code") == 1
    # Restore shape (bin/clm_lib/routes_write.py): INSERT OR IGNORE of an
    # already-live triple is ignored, not duplicated and not an error.
    conn.execute(
        "INSERT OR IGNORE INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,?,?)",
        (1, "Z5", "code", "2026-02-02T00:00:00Z"),
    )
    assert _live_count(conn, 1, "Z5", "code") == 1
    # Test-helper shape: INSERT OR REPLACE of the same live triple replaces
    # it (the conflicting live row is deleted, the new row stays live).
    conn.execute(
        "INSERT OR REPLACE INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,?,?)",
        (1, "Z5", "code", "2026-02-04T00:00:00Z"),
    )
    rows = conn.execute(
        "SELECT ingested_at FROM zone_index WHERE raw_turn_id=1 AND zone='Z5' AND subzone='code' AND deleted_at IS NULL"
    ).fetchall()
    assert rows == [("2026-02-04T00:00:00Z",)]