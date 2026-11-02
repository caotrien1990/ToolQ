"""One cooperative graph wall: queued admission, SQLite VM work and Python checkpoints."""
from contextlib import contextmanager
import sqlite3
import threading
import time

_SLOTS = threading.BoundedSemaphore(2)


class GraphTimeout(TimeoutError):
    def __init__(self, admitted: bool):
        self.error_name = "GRAPH_BUILD_TIMEOUT" if admitted else "GRAPH_ADMISSION_TIMEOUT"
        super().__init__(self.error_name)


class _Cursor:
    def __init__(self, cursor, budget):
        self._cursor = cursor
        self._budget = budget

    def fetchone(self):
        self._budget.check()
        row = self._cursor.fetchone()
        self._budget.check()
        return row

    def fetchall(self):
        self._budget.check()
        rows = self._cursor.fetchall()
        self._budget.check()
        return rows

    def __iter__(self):
        while True:
            row = self.fetchone()
            if row is None:
                return
            yield row


class _Connection:
    def __init__(self, conn, budget, busy_ms):
        self._conn = conn
        self._budget = budget
        self._busy_ms = busy_ms

    def execute(self, sql, parameters=()):
        import math
        self._budget.check()
        remaining_ms = max(0, math.ceil(
            (self._budget.deadline - self._budget._clock()) * 1000))
        self._conn.execute(f"PRAGMA busy_timeout={min(self._busy_ms, remaining_ms)}")
        self._budget.check()
        cursor = self._conn.execute(sql, parameters)
        self._budget.check()
        return _Cursor(cursor, self._budget)


class GraphDeadline:
    def __init__(self, seconds, *, clock=time.monotonic):
        self._clock = clock
        self.deadline = clock() + max(0., seconds)
        self._admitted = False

    def check(self):
        if self._clock() >= self.deadline:
            raise GraphTimeout(self._admitted)

    @contextmanager
    def connection(self, factory, *, on_admitted=None):
        self.check()
        # No mutex is held while waiting; queue time consumes this call's wall.
        if not _SLOTS.acquire(timeout=max(0., self.deadline - self._clock())):
            raise GraphTimeout(False)
        conn = None
        try:
            self.check()
            self._admitted = True
            if on_admitted is not None:
                on_admitted()
            conn = factory()
            self.check()
            conn.set_progress_handler(lambda: int(self._clock() >= self.deadline), 1000)
            # A busy handler suppresses progress callbacks. Clamp it before EACH statement.
            busy_ms = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
            self.check()
            yield _Connection(conn, self, busy_ms)
        except sqlite3.OperationalError as exc:
            # A real SQL error remains an error, even if it happens near the deadline.
            code = getattr(exc, "sqlite_errorcode", 0) & 0xff
            if self._clock() >= self.deadline and code in (
                sqlite3.SQLITE_INTERRUPT, sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED
            ):
                raise GraphTimeout(self._admitted) from exc
            raise
        finally:
            try:
                if conn is not None:
                    conn.close()
            finally:
                _SLOTS.release()
