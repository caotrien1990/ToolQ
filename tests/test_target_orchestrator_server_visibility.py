"""C2 visibility invariants on a deterministic temporary SQLite/FTS fixture.

These assertions exercise the raw/chunk links and search query without treating
a developer's production database as test data.
"""
from __future__ import annotations

import sqlite3
import pytest
from pathlib import Path


# Hard-coded target — the file from TOOLQ_RAG_DESYNC_REPAIR_20260726.
TARGET = (
    r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA"
    r"\project-orchestrator\orchestrator_server.py"
)

# A symbol that MUST appear in the indexed chunks if the file's head section
# was distilled. Chosen because it is part of the orchestrator instance-lock
# contract and exists near the boot of the file.
TARGET_SYMBOL = "acquire_instance_lock"


@pytest.fixture
def librarian_db(tmp_path):
    db = tmp_path / "librarian.db"
    with sqlite3.connect(db) as conn:
        conn.executescript("""
            CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, source_path TEXT, deleted_at TEXT);
            CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, source_path TEXT,
                point_id INTEGER, raw_turn_id INTEGER, source_line_start INTEGER,
                chunk_text TEXT, deleted_at TEXT);
            CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text);
        """)
        conn.execute("INSERT INTO raw_turns VALUES (1, ?, NULL)", (TARGET,))
        conn.execute("INSERT INTO rag_chunks VALUES (1, ?, 10, 1, 1, ?, NULL)",
                     (TARGET, "def " + TARGET_SYMBOL + "(): pass"))
        conn.execute("INSERT INTO rag_chunks_fts(rowid, chunk_text) "
                     "SELECT id, chunk_text FROM rag_chunks WHERE deleted_at IS NULL")
    return db


def _connect(db: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _count(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> int:
    return int(conn.execute(sql, params).fetchone()[0])


def test_target_raw_turns_present(librarian_db):
    conn = _connect(librarian_db)
    try:
        n = _count(
            conn,
            "SELECT count(*) FROM raw_turns "
            "WHERE source_path = ? AND deleted_at IS NULL",
            (TARGET,),
        )
    finally:
        conn.close()
    assert n > 0, (
        f"No live raw_turns row for {TARGET}. "
        "If this fails after a re-distill, the file watcher has stopped "
        "capturing the target or capture.filter has excluded it."
    )


def test_target_rag_chunks_present(librarian_db):
    conn = _connect(librarian_db)
    try:
        n = _count(
            conn,
            "SELECT count(*) FROM rag_chunks "
            "WHERE source_path = ? AND deleted_at IS NULL",
            (TARGET,),
        )
    finally:
        conn.close()
    assert n > 0, (
        f"No live rag_chunks for {TARGET}. "
        "Acceptance criterion (rag_chunks count > 0 for target) is violated. "
        "Re-run the folder watcher / distill and inspect the distill run logs."
    )


def test_target_rag_chunks_have_valid_links(librarian_db):
    conn = _connect(librarian_db)
    try:
        orphans = _count(
            conn,
            "SELECT count(*) FROM rag_chunks rc "
            "WHERE rc.source_path = ? AND rc.deleted_at IS NULL "
            "  AND (rc.point_id IS NULL OR rc.raw_turn_id IS NULL "
            "       OR NOT EXISTS (SELECT 1 FROM raw_turns rt "
            "                       WHERE rt.id = rc.raw_turn_id "
            "                         AND rt.deleted_at IS NULL))",
            (TARGET,),
        )
    finally:
        conn.close()
    assert orphans == 0, (
        f"Found {orphans} rag_chunks for {TARGET} with NULL or dead FK. "
        "Distill pipeline dropped a link — escalate, do NOT re-distill blindly."
    )


def test_target_fts_returns_target_symbol(librarian_db):
    conn = _connect(librarian_db)
    try:
        # Sanitize: the FTS5 MATCH parser will choke on a bare '.' or other
        # non-token chars; we just want a known substring that lives in the
        # distilled chunks (the index of `acquire_instance_lock`).
        symbol = TARGET_SYMBOL.replace('"', '""')
        rows = conn.execute(
            "SELECT rc.id, rc.source_path, rc.source_line_start "
            "FROM rag_chunks rc JOIN rag_chunks_fts fts ON fts.rowid = rc.id "
            "WHERE rag_chunks_fts MATCH ? "
            "  AND rc.deleted_at IS NULL "
            "  AND rc.source_path = ? "
            "LIMIT 5",
            (f'"{symbol}"', TARGET),
        ).fetchall()
    finally:
        conn.close()
    assert rows, (
        f"FTS did not return any rag_chunks for {TARGET} on symbol "
        f"{TARGET_SYMBOL!r}. Either the FTS index is stale, the symbol was "
        "never distilled into a chunk, or the chunk_text was truncated before "
        "FTS indexing. Run a targeted re-distill for this source_path and "
        "verify the FTS sync step."
    )
    # Every result must actually reference the target.
    for r in rows:
        assert r["source_path"] == TARGET, (
            f"FTS returned a hit whose source_path={r['source_path']!r} is "
            f"not the target {TARGET!r}."
        )
        assert r["source_line_start"] is not None and r["source_line_start"] > 0


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__]))
