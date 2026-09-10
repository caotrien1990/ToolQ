from __future__ import annotations

import importlib.util
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"


def load_watcher():
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_ttl_test", MODULE_PATH
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def ttl_db(tmp_path: Path):
    db_path = tmp_path / "ttl-contract.db"
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY,
            source_path TEXT,
            zone TEXT,
            source_type TEXT,
            created_at,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            -- FixQ-2624 (ISSUE-05/ISSUE-03): soft_delete_subtree resets
            -- rag_indexed in the same transaction to keep the invariant
            -- "rag_indexed=1 implies a live chunk". This fixture predates that
            -- column, so the production path raised "no such column".
            rag_indexed INTEGER DEFAULT 0,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            point_id INTEGER, -- canonical lineage column, also present on migrated databases
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE vector_chunks (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE vector_chunks_v2 (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE vector_chunks_semantic (
            id INTEGER PRIMARY KEY,
            chunk_id INTEGER,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE zone_index (
            raw_turn_id INTEGER,
            zone TEXT,
            subzone TEXT,
            ingested_at TEXT
        );
        CREATE TABLE rag_chunks_fts (content TEXT);
        """
    )
    try:
        yield conn
    finally:
        conn.close()


def test_apply_ttl_only_expires_file_rows_in_requested_zone_and_root(
    tmp_path: Path, ttl_db: sqlite3.Connection
):
    watcher = load_watcher()
    watched_root = tmp_path / "watched"
    sibling_root = tmp_path / "watched-sibling"
    watched_root.mkdir()
    sibling_root.mkdir()

    now = datetime.now(timezone.utc)
    expired_iso = (now - timedelta(hours=2)).isoformat()
    fresh_iso = (now - timedelta(minutes=5)).isoformat()
    expired_epoch_ms = int((time.time() - 2 * 3600) * 1000)
    fresh_epoch_ms = int((time.time() - 5 * 60) * 1000)

    rows = [
        (1, str(watched_root / "expired-iso.txt"), "Z1", "file", expired_iso),
        (2, str(watched_root / "expired-epoch.txt"), "Z1", "file", expired_epoch_ms),
        (3, str(watched_root / "fresh-iso.txt"), "Z1", "file", fresh_iso),
        (4, str(watched_root / "fresh-epoch.txt"), "Z1", "file", fresh_epoch_ms),
        (5, str(watched_root / "manual.txt"), "Z1", "manual_text", expired_iso),
        (6, str(sibling_root / "expired.txt"), "Z1", "file", expired_iso),
        (7, str(watched_root / "other-zone.txt"), "Z2", "file", expired_iso),
    ]
    ttl_db.executemany(
        "INSERT INTO raw_turns(id, source_path, zone, source_type, created_at) "
        "VALUES(?,?,?,?,?)",
        rows,
    )

    purged = watcher.apply_ttl(ttl_db, "Z1", str(watched_root), 1)

    assert purged == 2
    deleted_ids = {
        row["id"]
        for row in ttl_db.execute(
            "SELECT id FROM raw_turns WHERE deleted_at IS NOT NULL"
        )
    }
    assert deleted_ids == {1, 2}


def test_apply_ttl_cleans_only_expired_rows_lineage(
    tmp_path: Path, ttl_db: sqlite3.Connection
):
    watcher = load_watcher()
    watched_root = tmp_path / "watched"
    watched_root.mkdir()
    expired = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    fresh_epoch_ms = int((time.time() - 5 * 60) * 1000)

    ttl_db.executemany(
        "INSERT INTO raw_turns(id, source_path, zone, source_type, created_at) "
        "VALUES(?,?,?,?,?)",
        [
            (10, str(watched_root / "expired.txt"), "Z1", "file", expired),
            (20, str(watched_root / "fresh.txt"), "Z1", "file", fresh_epoch_ms),
        ],
    )
    for raw_id in (10, 20):
        ttl_db.execute(
            "INSERT INTO distilled_points(id, raw_turn_id) VALUES(?,?)",
            (raw_id, raw_id),
        )
        ttl_db.execute(
            "INSERT INTO rag_chunks(id, raw_turn_id) VALUES(?,?)", (raw_id, raw_id)
        )
        ttl_db.execute(
            "INSERT INTO vector_chunks(id, raw_turn_id) VALUES(?,?)",
            (raw_id, raw_id),
        )
        ttl_db.execute(
            "INSERT INTO vector_chunks_v2(id, raw_turn_id) VALUES(?,?)",
            (raw_id, raw_id),
        )
        ttl_db.execute(
            "INSERT INTO vector_chunks_semantic(id, chunk_id) VALUES(?,?)",
            (raw_id, raw_id),
        )
        ttl_db.execute(
            "INSERT INTO zone_index(raw_turn_id, zone, ingested_at) VALUES(?,?,?)",
            (raw_id, "Z1", expired),
        )
        ttl_db.execute(
            "INSERT INTO rag_chunks_fts(rowid, content) VALUES(?,?)",
            (raw_id, f"row {raw_id}"),
        )

    assert watcher.apply_ttl(ttl_db, "Z1", str(watched_root), 1) == 1

    raw = ttl_db.execute(
        "SELECT deleted_at, deleted_by, deleted_reason FROM raw_turns WHERE id=10"
    ).fetchone()
    assert raw["deleted_at"] is not None
    assert raw["deleted_by"] == "folder_watcher"
    # apply_ttl() only retires rows whose source file is gone (TTL is the retention
    # fallback for missing sources, not a timer on live files), and the reason string
    # says so. The assertion below still expected the older message.
    assert raw["deleted_reason"] == "folder_watcher: TTL 1h expired and source missing"

    for table in (
        "distilled_points",
        "rag_chunks",
        "vector_chunks",
        "vector_chunks_v2",
        "vector_chunks_semantic",
    ):
        expired_row = ttl_db.execute(
            f"SELECT deleted_at, deleted_by, deleted_reason FROM {table} WHERE id=10"
        ).fetchone()
        assert expired_row["deleted_at"] is not None, table
        assert expired_row["deleted_by"] == "folder_watcher", table
        assert expired_row["deleted_reason"] == "folder_watcher: TTL 1h expired and source missing", table
        assert ttl_db.execute(
            f"SELECT deleted_at FROM {table} WHERE id=20"
        ).fetchone()[0] is None, table

    assert ttl_db.execute(
        "SELECT COUNT(*) FROM zone_index WHERE raw_turn_id=10"
    ).fetchone()[0] == 0
    assert ttl_db.execute(
        "SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid=10"
    ).fetchone()[0] == 0
    assert ttl_db.execute(
        "SELECT COUNT(*) FROM zone_index WHERE raw_turn_id=20"
    ).fetchone()[0] == 1
    assert ttl_db.execute(
        "SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid=20"
    ).fetchone()[0] == 1
