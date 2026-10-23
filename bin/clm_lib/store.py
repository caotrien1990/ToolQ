from __future__ import annotations

import os
import sqlite3
from pathlib import Path

from .config import DB_PATH

# Fix-S 2026-08-21 (Anh: he thong khong duoc qua tai): PRAGMA synchronous KHONG
# duoc set o BAT KY file nao trong repo -> SQLite lay default = 2 (FULL). librarian.db
# ~2.96 GB nam tren D: la HDD (khong phai SSD), nen moi commit fsync xuong dia quay:
# Writer policy hien tai: timeout=60 / busy_timeout=60000. Lock co the vuot budget.
# Trong su co cu, writer vuot busy timeout va tong backoff ~10.5s cua
# clm_qtask_metadata.py:310 -> "database is locked" du vong retry viet dung.
# NORMAL duoi WAL van an toan voi process crash / taskkill (WAL da fsync o
# checkpoint); chi mat commit cuoi khi MAT DIEN hoac OS crash. Doi lai la write-lock
# ngan hon nhieu lan. synchronous la PER-CONNECTION, khong luu trong file DB, nen
# phai set o TUNG writer - khong co cho nao set mot lan cho ca DB.
_SYNC_MODE = "NORMAL"

# Fix-IO 2026-08-28 claimed cache_size=-512 = 512MB. Wrong unit: PRAGMA
# cache_size=-N is N KiB, so -512 = 512 KiB (smaller than SQLite default
# -2000 ≈ 2 MiB). 2026-09-05: raise to -8192 (8 MiB) — above default, still
# tiny vs ThreadingHTTPServer × N readers. Do NOT jump to 64/256 MiB + mmap.
_CACHE_SIZE = -8192  # 8 MiB page cache (negative = KiB)


class _AutoCloseReadonly(sqlite3.Connection):
    """Reader factory: ``with connect_readonly() as conn`` MUST close.

    sqlite3.Connection.__exit__ only commit/rollback. Writers keep the stock
    class so ``with conn:`` stays a transaction scope.
    """

    def __exit__(self, exc_type, exc, tb):  # type: ignore[override]
        try:
            return super().__exit__(exc_type, exc, tb)
        finally:
            self.close()


def _retrieve_busy_timeout_ms() -> int:
    """Interactive retrieve must not sit 30s under a P5 WAL lock (Ask 300s abort)."""
    try:
        return max(200, min(8000, int(str(os.environ.get("CLM_RETRIEVE_BUSY_MS") or "").strip() or 1500)))
    except (TypeError, ValueError):
        return 1500


def _apply_writer_pragmas(conn: sqlite3.Connection, *, busy_timeout_ms: int = 60000) -> sqlite3.Connection:
    """Apply writer pragmas without extending the caller's admission budget."""
    try:
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
        conn.execute(f"PRAGMA synchronous={_SYNC_MODE}")  # Fix-S: HDD fsync -> lock hold
        conn.execute(f"PRAGMA cache_size={_CACHE_SIZE}")
        # DB is long-lived WAL; this pragma is a no-op except for the first creator.
        # Under a heavy concurrent writer (capture backlog after a reboot) even the
        # no-op check can raise SQLITE_BUSY past busy_timeout and crash startup /
        # every caller. Tolerate contention: a busy DB is already in WAL mode.
        try:
            conn.execute("PRAGMA journal_mode=WAL")
        except sqlite3.OperationalError as _exc:
            if "lock" not in str(_exc).casefold() and "busy" not in str(_exc).casefold():
                raise
        conn.execute("PRAGMA foreign_keys=ON")
        return conn
    except BaseException:
        conn.close()
        raise


def connect(*, timeout: float = 60.0) -> sqlite3.Connection:
    from .writer_admission import connect_writer
    conn = connect_writer(str(DB_PATH), timeout=timeout, writer="api")
    return _apply_writer_pragmas(conn, busy_timeout_ms=int(timeout * 1000))


def connect_readonly() -> sqlite3.Connection:
    """STT-33: connection for pure-read paths (no rule-bridge write side effect).

    Sets PRAGMA query_only so accidental writes fail loudly. Hot paths that must
    refresh the rule bridge still use connect(); use this for read-only helpers.

    MUST be request-private; never cache or reuse across requests (P1-#12:
    Connection.interrupt() is per-connection and would abort a sibling query).

    Factory ``_AutoCloseReadonly`` so ``with connect_readonly() as conn`` closes
    (stock sqlite3.Connection.__exit__ does not). try/finally close and
    contextlib.closing remain correct (double-close is a no-op).

    2026-09-03 (HOLD-RETRIEVE): busy_timeout 30s sat outside CLM_QUERY_DEADLINE_MS
    and hung /pre_search 45s while P5 held the HDD WAL lock. Interactive reads
    fail open after CLM_RETRIEVE_BUSY_MS (default 1500). Writers use 60s.
    """
    uri = DB_PATH.resolve().as_uri() + "?mode=ro"
    busy_ms = _retrieve_busy_timeout_ms()
    conn = sqlite3.connect(
        uri, uri=True, timeout=busy_ms / 1000.0, factory=_AutoCloseReadonly,
    )
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=%d" % busy_ms)
        conn.execute("PRAGMA query_only=ON")
        conn.execute(f"PRAGMA cache_size={_CACHE_SIZE}")
        return conn
    except BaseException:
        conn.close()
        raise


def _connect_db_path(db_path: Path) -> sqlite3.Connection:
    from .writer_admission import connect_writer
    conn = connect_writer(str(db_path), timeout=60.0, writer="api.ingest")
    return _apply_writer_pragmas(conn)

