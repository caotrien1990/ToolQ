from __future__ import annotations

import sqlite3
from pathlib import Path

from .config import DB_PATH


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=30.0)
    conn.row_factory = sqlite3.Row
    # F021: one standardized busy_timeout for every writer (was 5s API vs 10s
    # watcher vs 15s z2_ingest -> lock-contention churn on a single WAL).
    conn.execute("PRAGMA busy_timeout=30000")
    # DB is long-lived WAL; this pragma is a no-op except for the first creator.
    # Under a heavy concurrent writer (capture backlog after a reboot) even the
    # no-op check can raise SQLITE_BUSY past busy_timeout and crash startup /
    # every caller. Tolerate contention: a busy DB is already in WAL mode.
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.OperationalError as _exc:
        if "lock" not in str(_exc).casefold() and "busy" not in str(_exc).casefold():
            raise
    # F026: FKs are declared across the pipeline but SQLite defaults them OFF.
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def connect_readonly() -> sqlite3.Connection:
    """STT-33: connection for pure-read paths (no rule-bridge write side effect).

    Sets PRAGMA query_only so accidental writes fail loudly. Hot paths that must
    refresh the rule bridge still use connect(); use this for read-only helpers."""
    uri = DB_PATH.resolve().as_posix()
    conn = sqlite3.connect(f"file:{uri}?mode=ro", uri=True, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA query_only=ON")
    return conn


def _connect_db_path(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.OperationalError as _exc:
        if "lock" not in str(_exc).casefold() and "busy" not in str(_exc).casefold():
            raise
    conn.execute("PRAGMA foreign_keys=ON")
    return conn
