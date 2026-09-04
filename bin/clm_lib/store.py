from __future__ import annotations

import os
import sqlite3
from pathlib import Path

from .config import DB_PATH

# Fix-S 2026-08-21 (Anh: he thong khong duoc qua tai): PRAGMA synchronous KHONG
# duoc set o BAT KY file nao trong repo -> SQLite lay default = 2 (FULL). librarian.db
# ~2.96 GB nam tren D: la HDD (khong phai SSD), nen moi commit fsync xuong dia quay:
# writer giu write-lock LAU HON ca busy_timeout=30000 va tong backoff ~10.5s cua
# clm_qtask_metadata.py:310 -> "database is locked" du vong retry viet dung.
# NORMAL duoi WAL van an toan voi process crash / taskkill (WAL da fsync o
# checkpoint); chi mat commit cuoi khi MAT DIEN hoac OS crash. Doi lai la write-lock
# ngan hon nhieu lan. synchronous la PER-CONNECTION, khong luu trong file DB, nen
# phai set o TUNG writer - khong co cho nao set mot lan cho ca DB.
_SYNC_MODE = "NORMAL"

# Fix-IO 2026-08-28: cache_size = -512 means 512MB page cache (negative = KB units).
# librarian.db ~5.14 GB on HDD D: -> default 2MB cache causes repeated disk reads for
# cold/warm queries. 512MB keeps hot data in memory; safe even if DB shrinks (SQLite
# just ignores excess cache). synchronous=NORMAL under WAL is already set above.
_CACHE_SIZE = -512  # 512MB page cache


def _retrieve_busy_timeout_ms() -> int:
    """Interactive retrieve must not sit 30s under a P5 WAL lock (Ask 300s abort)."""
    try:
        return max(200, min(8000, int(str(os.environ.get("CLM_RETRIEVE_BUSY_MS") or "").strip() or 1500)))
    except (TypeError, ValueError):
        return 1500


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=30.0)
    conn.row_factory = sqlite3.Row
    # F021: one standardized busy_timeout for every writer (was 5s API vs 10s
    # watcher vs 15s z2_ingest -> lock-contention churn on a single WAL).
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute(f"PRAGMA synchronous={_SYNC_MODE}")  # Fix-S: HDD fsync -> lock hold
    conn.execute(f"PRAGMA cache_size={_CACHE_SIZE}")  # Fix-IO: 512MB page cache for HDD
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
    refresh the rule bridge still use connect(); use this for read-only helpers.

    2026-09-03 (HOLD-RETRIEVE): busy_timeout 30s sat outside CLM_QUERY_DEADLINE_MS
    and hung /pre_search 45s while P5 held the HDD WAL lock. Interactive reads
    fail open after CLM_RETRIEVE_BUSY_MS (default 1500). Writers keep 30s.
    """
    uri = DB_PATH.resolve().as_posix()
    busy_ms = _retrieve_busy_timeout_ms()
    conn = sqlite3.connect(f"file:{uri}?mode=ro", uri=True, timeout=busy_ms / 1000.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=%d" % busy_ms)
    conn.execute("PRAGMA query_only=ON")
    conn.execute(f"PRAGMA cache_size={_CACHE_SIZE}")  # Fix-IO: 512MB page cache for HDD
    return conn


def _connect_db_path(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute(f"PRAGMA synchronous={_SYNC_MODE}")  # Fix-S
    conn.execute(f"PRAGMA cache_size={_CACHE_SIZE}")  # Fix-IO: 512MB page cache for HDD
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.OperationalError as _exc:
        if "lock" not in str(_exc).casefold() and "busy" not in str(_exc).casefold():
            raise
    conn.execute("PRAGMA foreign_keys=ON")
    return conn
