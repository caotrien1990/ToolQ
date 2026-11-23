"""One process/thread-safe admission slot per SQLite database.

Order: OS admission -> atomic reader-hold snapshot -> SQLite transaction.
Readers publish their hold before acquiring the same OS slot and SQLite fence.
No registry lock is retained while waiting. Commit/rollback/close end ownership
after all write statements finish; scheduling locks are only launch hints.
"""
from __future__ import annotations

import errno
import logging
import math
import os
import sqlite3
import threading
import time
import uuid
import weakref
from pathlib import Path
from contextlib import contextmanager
from contextvars import ContextVar
from . import writer_telemetry
_WRITER_DEADLINE: ContextVar[float | None] = ContextVar("writer_deadline", default=None)


@contextmanager
def writer_deadline(deadline: float):
    """Cap nested admission waits by one request's monotonic deadline."""
    if not math.isfinite(deadline):
        raise ValueError("writer deadline must be finite")
    outer = _WRITER_DEADLINE.get()
    token = _WRITER_DEADLINE.set(deadline if outer is None else min(outer, deadline))
    try:
        yield
    finally:
        _WRITER_DEADLINE.reset(token)


def writer_budget_remaining() -> float | None:
    deadline = _WRITER_DEADLINE.get()
    return None if deadline is None else max(0.0, deadline - time.monotonic())


_LOG = logging.getLogger(__name__)
_THREADS: dict[str, threading.Lock] = {}
# Metrics can trigger GC of another connection on this same thread. Its
# finalizer also emits a release event; that must never deadlock the writer.
_THREADS_LOCK = threading.RLock()
_READ_ACTIONS = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION,
                 sqlite3.SQLITE_RECURSIVE}
_LOCAL_PRAGMAS = {
    "busy_timeout", "cache_size", "synchronous", "foreign_keys", "query_only",
    "temp_store", "mmap_size", "wal_autocheckpoint", "read_uncommitted",
    "recursive_triggers", "defer_foreign_keys",
}
_READ_PRAGMAS = {
    "table_info", "table_xinfo", "table_list", "index_info", "index_xinfo",
    "data_version", "index_list", "foreign_key_list", "database_list", "compile_options",
    "integrity_check", "quick_check", "foreign_key_check",
}


class WriterDeadline(TimeoutError):
    """The enclosing request deadline ended an admission wait."""


class WriterBusy(sqlite3.OperationalError):
    """Admission failed before mutation; callers must defer, not spawn a writer."""

    sqlite_errorcode = sqlite3.SQLITE_BUSY
    sqlite_errorname = "SQLITE_BUSY"


class FencingError(RuntimeError):
    """FW v15 §3.7: lease identity no longer names the lock at commit time.

    Deliberately NOT a sqlite3.DatabaseError: _run's retry loop must never
    replay a fenced commit. The rejected holder logs and exits.
    """

def _check_interactive_gate(path: Path, deadline: float) -> None:
    """Treat a Windows sharing conflict as admission contention, before any SQL."""
    from . import interactive_hold as gate
    while True:
        try:
            data = gate._read(path)
            break
        except OSError as exc:
            if getattr(exc, "winerror", None) != 32:
                raise  # ACL, corruption and other I/O failures stay loud.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WriterBusy("INTERACTIVE_GATE_BUSY") from exc
            time.sleep(min(.01, remaining))
            if time.monotonic() >= deadline:
                raise WriterBusy("INTERACTIVE_GATE_BUSY") from exc
    if time.time() < gate._expiry(data.get("until")):
        raise WriterBusy("INTERACTIVE_READER_ACTIVE")


class QNightApplyActive(WriterBusy):
    """Background distill/vector defer new transactions while QNight has priority."""


def _check_distill_apply_pause(database: Path | None, writer: str) -> None:
    if writer in ("distill", "vector") and database is not None:
        from .qnight_apply_pause import apply_active
        if apply_active(database.parent / "qsleep" / "ledger"):
            raise QNightApplyActive("QNIGHT_APPLY_ACTIVE")


def lock_path(database: Path | str) -> Path:
    path = Path(database).resolve()
    return path.with_name(path.name + ".writer.lock")


def gate_path(database: Path | str) -> Path:
    return Path(database).resolve().parent / "qsleep" / "ledger" / "interactive_gate.json"


class _Slot:
    def __init__(self, database: Path):
        self.path = lock_path(database)
        key = os.path.normcase(str(self.path))
        with _THREADS_LOCK:
            self.thread_lock = _THREADS.setdefault(key, threading.Lock())
        self.fd: int | None = None

    def acquire(self, deadline: float) -> None:
        if not self.thread_lock.acquire(timeout=max(0., deadline - time.monotonic())):
            raise WriterBusy("WRITER_ADMISSION_BUSY")
        try:
            self.fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
            if os.fstat(self.fd).st_size == 0:
                os.write(self.fd, b"0")
            while True:
                try:
                    os.lseek(self.fd, 0, os.SEEK_SET)
                    if os.name == "nt":
                        import msvcrt
                        msvcrt.locking(self.fd, msvcrt.LK_NBLCK, 1)
                    else:
                        import fcntl
                        fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                        raise
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise WriterBusy("WRITER_ADMISSION_BUSY") from exc
                    time.sleep(min(.01, remaining))
        except BaseException:
            if self.fd is not None:
                os.close(self.fd)
                self.fd = None
            self.thread_lock.release()
            raise

    def release(self) -> None:
        fd, self.fd = self.fd, None
        if fd is not None:
            try:
                if os.name == "nt":
                    import msvcrt
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
                self.thread_lock.release()


class WriterCursor(sqlite3.Cursor):
    _pending_write = False

    def _check_thread(self):
        conn = self.connection
        assert isinstance(conn, WriterConnection)
        conn._check_thread()

    def execute(self, sql, parameters=()):
        conn = self.connection
        assert isinstance(conn, WriterConnection)
        conn._run(lambda: sqlite3.Cursor.execute(self, sql, parameters), cursor=self)
        return self

    def executemany(self, sql, seq_of_parameters):
        conn = self.connection
        assert isinstance(conn, WriterConnection)
        # Claim before iteration; retrying an iterable could silently lose a prefix.
        conn._run(lambda: sqlite3.Cursor.executemany(self, sql, seq_of_parameters),
                  cursor=self, preclaim=True)
        return self

    def executescript(self, sql_script):
        conn = self.connection
        assert isinstance(conn, WriterConnection)
        # Never replay a script: preceding statements may already have committed.
        conn._run(lambda: sqlite3.Cursor.executescript(self, sql_script),
                  cursor=self, preclaim=True)
        return self

    def _finished(self):
        if self._pending_write:
            self._pending_write = False
            conn = self.connection
            assert isinstance(conn, WriterConnection)
            conn._pending.discard(id(self))
            conn._release_if_done("statement_done")

    def fetchone(self):
        self._check_thread()
        row = super().fetchone()
        if row is None:
            self._finished()
        return row

    def fetchmany(self, size=None):
        self._check_thread()
        rows = super().fetchmany() if size is None else super().fetchmany(size)
        if not rows:
            self._finished()
        return rows

    def fetchall(self):
        self._check_thread()
        rows = super().fetchall()
        self._finished()
        return rows

    def __next__(self):
        self._check_thread()
        try:
            return super().__next__()
        except StopIteration:
            self._finished()
            raise

    def close(self):
        self._check_thread()
        super().close()
        self._finished()

    def __del__(self):
        try:
            sqlite3.Cursor.close(self)
            self._finished()
        except Exception:
            pass


class WriterConnection(sqlite3.Connection):
    """Authorizer denies an unadmitted write at prepare, before any SQL steps.

    The outer call claims admission and retries ONLY that denied preparation.
    cached_statements=0 is mandatory: authorization must run for every execution.
    SQLITE_BUSY is never replayed here, nor is a partial executemany/script.
    """

    def _configure(self, database: Path | None, writer: str, timeout: float,
                   *, lock_name: str | None = None, lease_identity=None):
        self._creator_thread = threading.get_ident()
        self._database = database
        self._writer = writer
        self._timeout = timeout
        # FW v15 §3.7: lease identity captured at acquisition; checked in commit().
        self._lease_lock_name = lock_name
        self._lease_identity = tuple(lease_identity) if lease_identity is not None else None
        self._slot: _Slot | None = None
        self._claim = "transaction:" + uuid.uuid4().hex
        self._need_admission = False
        self._statement_write = False
        self._owned = False
        self._pending: set[int] = set()
        self._cursors: weakref.WeakSet[WriterCursor] = weakref.WeakSet()
        self._start = 0.
        self._wait_ms = 0.
        self._sqlite_ms = 0.
        self._closed = False
        self._trace: writer_telemetry.TransactionTrace | None = None
        sqlite3.Connection.set_authorizer(self, self._authorize)

    def _check_thread(self):
        if threading.get_ident() != self._creator_thread:
            raise sqlite3.ProgrammingError("writer connection belongs to its creating thread")

    @property
    def admission_owned(self) -> bool:
        return self._owned

    def set_authorizer(self, authorizer_callback):
        raise sqlite3.ProgrammingError("writer admission authorizer cannot be replaced")

    def _authorize(self, action, arg1, arg2, database, trigger):
        if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
            return sqlite3.SQLITE_DENY
        if action in _READ_ACTIONS:
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_TRANSACTION and arg1 != "BEGIN":
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_SAVEPOINT and arg1 != "BEGIN":
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_PRAGMA:
            name = (arg1 or "").lower()
            if name in _LOCAL_PRAGMAS or name in _READ_PRAGMAS:
                return sqlite3.SQLITE_OK
            if arg2 is None and name in {"user_version", "schema_version", "page_count", "freelist_count", "journal_mode"}:
                return sqlite3.SQLITE_OK
        self._statement_write = True
        if self._owned:
            return sqlite3.SQLITE_OK
        self._need_admission = True
        return sqlite3.SQLITE_DENY

    def _metric(self, event: str, **values):
        if self._trace is not None:
            self._trace.record(event, admission_wait_ms=round(self._wait_ms, 3),
                               sqlite_ms=round(self._sqlite_ms, 3), **values)

    def _acquire(self, deadline):
        if self._owned:
            return
        start = time.monotonic()
        slot = _Slot(self._database) if self._database is not None else None
        self._claim = "transaction:" + uuid.uuid4().hex
        self._sqlite_ms = 0.
        self._wait_ms = 0.
        self._trace = writer_telemetry.begin(self._database, self._writer, self._claim,
                                             start, deadline, self._timeout)
        acquired = None
        try:
            _check_distill_apply_pause(self._database, self._writer)
            if slot is not None:
                assert self._database is not None
                path = gate_path(self._database)
                # Gate-sharing waits consume this statement's admission budget.
                _check_interactive_gate(path, deadline)
                slot.acquire(deadline)
                acquired = time.monotonic()
                _check_distill_apply_pause(self._database, self._writer)
                _check_interactive_gate(path, deadline)
            self._slot = slot
            self._owned = True
            self._start = acquired if acquired is not None else time.monotonic()
            self._wait_ms = (self._start - start) * 1000
            self._metric("admitted", slot_acquired_mono=self._start)
        except BaseException as exc:
            if slot is not None and slot.fd is not None:
                slot.release()
            now = time.monotonic()
            self._wait_ms = (now - start) * 1000
            self._metric("deferred" if isinstance(exc, Exception) else "cancelled",
                         reason=writer_telemetry.reason_for(exc),
                         hold_ms=round((now - acquired) * 1000, 3) if acquired is not None else 0.)
            raise

    def _release(self, reason):
        if not self._owned:
            return
        # Physical exclusion ends before observation I/O. Charge through unlock,
        # including admission-event I/O and SQLite commit/finalization.
        if self._slot is not None:
            self._slot.release()
            self._slot = None
        released = time.monotonic()
        self._owned = False
        self._metric("released", now=released, outcome=reason,
                     hold_ms=round((released - self._start) * 1000, 3))

    def _release_if_done(self, reason):
        if not self._closed and not self.in_transaction and not self._pending:
            self._release(reason)

    def _run(self, operation, *, cursor=None, preclaim=False):
        self._check_thread()
        if self._closed:
            raise sqlite3.ProgrammingError("Cannot operate on a closed database.")
        self._need_admission = False
        self._statement_write = False
        deadline = time.monotonic() + self._timeout
        scoped_deadline = _WRITER_DEADLINE.get()
        if scoped_deadline is not None:
            deadline = min(deadline, scoped_deadline)
            if deadline <= time.monotonic():
                raise WriterDeadline("WRITER_REQUEST_DEADLINE")
        old_busy = sqlite3.Connection.execute(self, "PRAGMA busy_timeout").fetchone()[0]
        was_transaction = self.in_transaction
        changed_busy = False
        try:
            if scoped_deadline is not None:
                remaining_ms = max(0, int((deadline - time.monotonic()) * 1000))
                sqlite3.Connection.execute(self, "PRAGMA busy_timeout=%d" % min(old_busy, remaining_ms))
                changed_busy = True
            if preclaim:
                self._acquire(deadline)
                remaining_ms = max(0, int((deadline - time.monotonic()) * 1000))
                sqlite3.Connection.execute(self, "PRAGMA busy_timeout=%d" % min(old_busy, remaining_ms))
                changed_busy = True
            start = time.monotonic()
            try:
                result = operation()
            except sqlite3.DatabaseError:
                if not self._need_admission:
                    raise
                # SQLITE_AUTH came from our deny before the statement stepped.
                self._need_admission = False
                self._acquire(deadline)
                remaining_ms = max(0, int((deadline - time.monotonic()) * 1000))
                sqlite3.Connection.execute(self, "PRAGMA busy_timeout=%d" % min(old_busy, remaining_ms))
                changed_busy = True
                start = time.monotonic()
                result = operation()
            finally:
                if self._owned:
                    self._sqlite_ms += (time.monotonic() - start) * 1000
                    if self._trace is not None:
                        self._trace.progress()
            if cursor is not None:
                cursor._pending_write = bool(self._owned and self._statement_write and cursor.description is not None)
                if cursor._pending_write:
                    self._pending.add(id(cursor))
                else:
                    self._pending.discard(id(cursor))
            return result
        except BaseException as exc:
            # A failed implicit BEGIN/DML must not retain an empty transaction.
            # Existing transactions keep ownership until their caller rolls back.
            if not was_transaction and self.in_transaction:
                sqlite3.Connection.rollback(self)
            if (scoped_deadline is not None and deadline == scoped_deadline
                    and isinstance(exc, WriterBusy) and str(exc) == "WRITER_ADMISSION_BUSY"):
                # Lock.acquire timing can precede the next Windows monotonic tick.
                # The wait used the request deadline, so its timeout belongs to it.
                raise WriterDeadline("WRITER_REQUEST_DEADLINE") from exc
            raise
        finally:
            if changed_busy:
                sqlite3.Connection.execute(self, "PRAGMA busy_timeout=%d" % old_busy)
            self._release_if_done("statement_end")

    def cursor(self, factory=None):
        self._check_thread()
        factory = WriterCursor if factory is None else factory
        if not issubclass(factory, WriterCursor):
            raise sqlite3.ProgrammingError("cursor must preserve writer admission")
        cursor = sqlite3.Connection.cursor(self, factory)
        assert isinstance(cursor, WriterCursor)
        self._cursors.add(cursor)
        return cursor

    def execute(self, sql, parameters=()):
        return self.cursor().execute(sql, parameters)

    def executemany(self, sql, seq_of_parameters):
        return self.cursor().executemany(sql, seq_of_parameters)

    def executescript(self, sql_script):
        return self.cursor().executescript(sql_script)

    def commit(self):
        self._check_thread()
        # FW v15 §3.7 fencing: BEFORE _run (whose retry only covers
        # sqlite3.DatabaseError), verify the lock file still names our
        # capture-at-acquisition lease identity. Mismatch/missing/unreadable
        # -> rollback + FencingError; the rejected holder logs and exits.
        if self._lease_lock_name is not None:
            from clm_lib.runlock import _lock_path, _read_lock_identity
            ident = _read_lock_identity(_lock_path(self._lease_lock_name))
            if ident != self._lease_identity:
                try:
                    sqlite3.Connection.rollback(self)
                except sqlite3.Error:
                    pass
                raise FencingError(
                    f"WRITER_LEASE_FENCED writer={self._writer} "
                    f"lock={self._lease_lock_name} expected={self._lease_identity} found={ident}")
        try:
            return self._run(lambda: sqlite3.Connection.commit(self))
        finally:
            self._release_if_done("commit")

    def rollback(self):
        self._check_thread()
        try:
            return sqlite3.Connection.rollback(self)
        finally:
            # A live RETURNING cursor can still own SQLite's write statement
            # even after an autocommit rollback (which is a no-op).
            self._release_if_done("rollback")

    def __enter__(self):
        self._check_thread()
        return super().__enter__()

    def __exit__(self, *args):
        self._check_thread()
        try:
            if args[0] is not None:
                self.rollback()
            elif self.in_transaction:
                try:
                    self.commit()
                except BaseException:
                    self.rollback()
                    raise
            return False
        finally:
            self._release_if_done("rollback" if args[0] else "commit")

    def close(self):
        self._check_thread()
        self._close_handle()

    def _close_handle(self):
        if self._closed:
            return
        # close_v2 alone defers native unlock while RETURNING cursors remain.
        # Finalize every live cursor while admission is still ours.
        for cursor in list(self._cursors):
            sqlite3.Cursor.close(cursor)
        sqlite3.Connection.close(self)
        self._closed = True
        self._pending.clear()
        self._release("close")

    def __del__(self):
        try:
            # Python's cyclic GC can run on any thread. At finalization no
            # caller remains; close SQLite before releasing OS admission.
            self._close_handle()
        except Exception:
            pass

    def blobopen(self, table, column, row, /, *, readonly=False, name="main"):
        self._check_thread()
        if not readonly and (not self._owned or not self.in_transaction):
            raise sqlite3.ProgrammingError("writable blob requires admitted transaction")
        return super().blobopen(table, column, row, readonly=readonly, name=name)


def connect_writer(database, timeout=60., *, writer="writer", uri=False,
                   lock_name: str | None = None, lease_identity=None, **kwargs) -> WriterConnection:
    """Explicit factory for writer entrypoints; no global monkeypatch of sqlite3.

    FW v15 §3.7: lock_name opts the connection into commit-time lease fencing;
    lease_identity is the (pid, epoch) captured at lock acquisition. lock_name
    without lease_identity fails fast here -- never a silently unfenced writer.
    """
    if lock_name is not None and lease_identity is None:
        raise ValueError("connect_writer: lock_name requires lease_identity (FW §3.7)")
    timeout = float(timeout)
    if not math.isfinite(timeout) or timeout < 0:
        raise ValueError("writer timeout must be finite and nonnegative")
    if kwargs.pop("cached_statements", 0) != 0 or "factory" in kwargs:
        raise ValueError("writer admission requires uncached managed statements")
    if uri:
        from urllib.parse import parse_qs, unquote, urlsplit
        parsed = urlsplit(str(database))
        if parsed.scheme != "file" or parsed.netloc:
            raise ValueError("unsupported writer database URI")
        params = parse_qs(parsed.query)
        if params.get("mode") == ["ro"]:
            raise ValueError("readonly connection must use readonly factory")
        raw = unquote(parsed.path)
        if os.name == "nt" and len(raw) > 2 and raw[0] == "/" and raw[2] == ":":
            raw = raw[1:]
        resolved = Path(raw).resolve()
    else:
        resolved = None if str(database) == ":memory:" else Path(database).resolve()
    try:
        _check_distill_apply_pause(resolved, str(writer))
    except BaseException as exc:
        now = time.monotonic()
        trace = writer_telemetry.begin(resolved, str(writer), "transaction:" + uuid.uuid4().hex,
                                       now, now + timeout, timeout)
        if trace is not None:
            trace.record("deferred" if isinstance(exc, Exception) else "cancelled",
                         reason=writer_telemetry.reason_for(exc), attempt_stage="connection_precheck")
        raise
    if kwargs.pop("check_same_thread", True) is not True:
        raise ValueError("writer connections must be request/thread private")
    # Enforce public thread ownership in Python, allowing GC alone to close
    # the native handle from another thread without leaking the OS slot.
    conn = sqlite3.connect(database, timeout=timeout, uri=uri, factory=WriterConnection,
                           cached_statements=0, check_same_thread=False, **kwargs)
    try:
        conn._configure(resolved, str(writer), timeout,
                        lock_name=lock_name, lease_identity=lease_identity)
        return conn
    except BaseException:
        sqlite3.Connection.close(conn)
        raise
