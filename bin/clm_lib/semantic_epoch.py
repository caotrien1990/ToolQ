"""Atomic semantic provenance; query telemetry must not invalidate vector snapshots."""
from __future__ import annotations

import os
import sqlite3
from pathlib import Path

_TABLE = "semantic_snapshot_epoch"
_COLUMNS = {
    "raw_turns": ("id", "deleted_at"),
    "distilled_points": ("id", "deleted_at", "verify_status", "qwen_verify_status"),
    "rag_chunks": ("id", "point_id", "raw_turn_id", "deleted_at"),
    "vector_chunks_semantic": ("id", "chunk_id", "point_id", "embedding", "model_version", "deleted_at"),
}


def _referenced(table: str, row: str) -> str:
    if table == "raw_turns":
        return (f"EXISTS(SELECT 1 FROM rag_chunks rc JOIN vector_chunks_semantic v "
                f"ON v.chunk_id=rc.id WHERE rc.raw_turn_id={row}.id)")
    if table == "distilled_points":
        return f"EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE point_id={row}.id)"
    if table == "rag_chunks":
        return f"EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE chunk_id={row}.id)"
    return "1"


def _triggers() -> dict[str, str]:
    result = {}
    for table, columns in _COLUMNS.items():
        for event in ("INSERT", "UPDATE", "DELETE"):
            name = f"semantic_epoch_{table}_{event.lower()}"
            clause = event
            if event == "UPDATE":
                clause += " OF " + ", ".join(columns)
                changed = " OR ".join(f"OLD.{c} IS NOT NEW.{c}" for c in columns)
                condition = f"({changed}) AND ({_referenced(table, 'OLD')} OR {_referenced(table, 'NEW')})"
            else:
                condition = _referenced(table, "NEW" if event == "INSERT" else "OLD")
            result[name] = (f"CREATE TRIGGER {name} AFTER {clause} ON {table} "
                            f"WHEN {condition} BEGIN UPDATE {_TABLE} SET revision=revision+1 WHERE id=1; END")
    # REPLACE may silently delete a UNIQUE-key victim without DELETE triggers
    # (recursive_triggers defaults OFF, including raw SQLite writers). Observe
    # the victim BEFORE it disappears. IGNORE conflicts can conservatively
    # invalidate too; they can never preserve a stale semantic snapshot.
    for table, columns in (("raw_turns", ("content_hash",)),
                           ("distilled_points", ("raw_turn_id", "point"))):
        match = " AND ".join(f"victim.{c}=NEW.{c}" for c in columns)
        victim = (f"EXISTS(SELECT 1 FROM {table} victim WHERE {match} "
                  f"AND victim.id IS NOT NEW.id AND {_referenced(table, 'victim')})")
        for event in ("INSERT", "UPDATE"):
            name = f"semantic_epoch_{table}_conflict_{event.lower()}"
            clause = event if event == "INSERT" else "UPDATE OF " + ", ".join(columns)
            result[name] = (f"CREATE TRIGGER {name} BEFORE {clause} ON {table} "
                            f"WHEN {victim} BEGIN UPDATE {_TABLE} SET revision=revision+1 WHERE id=1; END")
    return result


TRIGGERS = _triggers()


def _contract_present(conn: sqlite3.Connection) -> bool:
    rows = dict(conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name LIKE 'semantic_epoch_%'"))
    return all(rows.get(name) == sql for name, sql in TRIGGERS.items())


def ensure_epoch(conn: sqlite3.Connection) -> None:
    """Called only by the existing schema migration writer, never by retrieval."""
    # Legacy/imported schemas may lack original TABLE_SQL columns. SQLite
    # accepts triggers with missing OLD/NEW fields, then breaks unrelated writes.
    # Leave those DBs on the existing uncached read path; do not invent a
    # migration or install an unverifiable epoch contract.
    for table, columns in _COLUMNS.items():
        required = set(columns)
        if table == "raw_turns":
            required.add("content_hash")
        elif table == "distilled_points":
            required.update(("raw_turn_id", "point"))
        present = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")}
        if not required <= present:
            return
    if _contract_present(conn):
        row = conn.execute(f"SELECT identity,revision FROM {_TABLE} WHERE id=1").fetchone()
        if row is not None:
            return
    conn.execute("SAVEPOINT semantic_epoch_install")
    try:
        conn.execute(f"CREATE TABLE IF NOT EXISTS {_TABLE} "
                     "(id INTEGER PRIMARY KEY CHECK(id=1), identity TEXT NOT NULL, revision INTEGER NOT NULL)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_semantic_rag_raw ON rag_chunks(raw_turn_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_semantic_point ON vector_chunks_semantic(point_id)")
        conn.execute(f"INSERT OR IGNORE INTO {_TABLE} VALUES(1,lower(hex(randomblob(16))),0)")
        for name, sql in TRIGGERS.items():
            existing = conn.execute("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?", (name,)).fetchone()
            if existing is not None and existing[0] != sql:
                raise RuntimeError(f"semantic epoch trigger drift: {name}")
            if existing is None:
                conn.execute(sql)
        # Repair/install invalidates every snapshot from before the contract existed.
        conn.execute(f"UPDATE {_TABLE} SET identity=lower(hex(randomblob(16))), revision=revision+1 WHERE id=1")
        conn.execute("RELEASE SAVEPOINT semantic_epoch_install")
    except BaseException:
        conn.execute("ROLLBACK TO SAVEPOINT semantic_epoch_install")
        conn.execute("RELEASE SAVEPOINT semantic_epoch_install")
        raise


def read_token(conn: sqlite3.Connection) -> tuple | None:
    """Cheap fail-closed proof; unchanged schema retains the trigger contract."""
    try:
        path = str(conn.execute("PRAGMA database_list").fetchone()[2])
        if not path:
            return None
        path = os.path.normcase(str(Path(path).resolve()))
        stat = os.stat(path)
        schema = int(conn.execute("PRAGMA schema_version").fetchone()[0])
        # Bounded sqlite_master rows; never trust an epoch whose
        # trigger was removed, even if another writer omitted migration entirely.
        if not _contract_present(conn):
            return None
        row = conn.execute(f"SELECT identity,revision FROM {_TABLE} WHERE id=1").fetchone()
        if row is None or not isinstance(row[0], str) or not isinstance(row[1], int):
            return None
        # These may be separate autocommit reads: reject DDL racing the
        # contract probe, even if the old epoch row itself was not changed.
        if int(conn.execute("PRAGMA schema_version").fetchone()[0]) != schema:
            return None
        return (path, stat.st_dev, stat.st_ino, getattr(stat, "st_birthtime_ns", None),
                schema, row[0], row[1])
    except (OSError, sqlite3.Error, TypeError, ValueError):
        return None
