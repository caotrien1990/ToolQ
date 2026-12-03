"""Reader leases with shared OS admission and a retained SQLite writer fence."""
from __future__ import annotations
import json
import logging
import math
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Optional

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
GATE_PATH = HOME / "qsleep" / "ledger" / "interactive_gate.json"
_LOCK = threading.Lock()
_LOCAL = threading.local()

# Readers in one API process share a writer fence. Membership stays thread-local
# so an unrelated writer thread cannot inherit the reader's admission.
_RESERVATIONS = {}
_RESERVATIONS_LOCK = threading.Lock()


def _acquire_reader_reservation(database, deadline):
    from clm_lib.writer_admission import _Slot, WriterBusy

    key = os.path.normcase(str(Path(database).resolve()))

    def join(entry):
        local = getattr(_LOCAL, "reservations", None)
        if local is None:
            local = _LOCAL.reservations = {}
        local[key] = local.get(key, 0) + 1
        entry[1] += 1
        return key, entry[0]

    slot = None
    conn = None
    published = False
    try:
        while True:
            if not _RESERVATIONS_LOCK.acquire(timeout=max(0., deadline - time.monotonic())):
                raise TimeoutError("reader_reservation_busy")
            try:
                entry = _RESERVATIONS.get(key)
                if entry is not None:
                    return join(entry)
            finally:
                _RESERVATIONS_LOCK.release()

            # Never wait for an OS/process slot while holding the registry mutex.
            # Short bounded attempts also notice a concurrent creator's published
            # reservation instead of waiting for its entire reader lifetime.
            if slot is None:
                slot = _Slot(Path(database))
            try:
                slot.acquire(min(deadline, time.monotonic() + .05))
                break
            except WriterBusy:
                if time.monotonic() >= deadline:
                    raise

        conn = sqlite3.connect(Path(database).resolve().as_uri() + "?mode=rw",
                               uri=True, timeout=0, check_same_thread=False)
        while True:
            try:
                conn.execute("BEGIN IMMEDIATE")
                break
            except sqlite3.OperationalError as exc:
                code = getattr(exc, "sqlite_errorcode", 0) or 0
                remaining = deadline - time.monotonic()
                if code & 0xff not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) or remaining <= 0:
                    raise
                # The same admission deadline covers an old/raw SQLite writer.
                time.sleep(min(.01, remaining))
        if not _RESERVATIONS_LOCK.acquire(timeout=max(0., deadline - time.monotonic())):
            raise TimeoutError("reader_reservation_busy")
        try:
            entry = _RESERVATIONS.get(key)
            if entry is None:
                entry = _RESERVATIONS[key] = [conn, 0, slot]
                published = True
            return join(entry)
        finally:
            _RESERVATIONS_LOCK.release()
    finally:
        # Own only unpublished candidates here. Includes second-lock timeout,
        # SQLite failure and a losing double-check; cleanup cannot close a peer.
        if not published:
            try:
                if conn is not None:
                    try:
                        conn.rollback()
                    finally:
                        conn.close()
            finally:
                if slot is not None:
                    slot.release()


def _release_reader_reservation(key):
    # Cleanup may be handed to another thread. Global ownership must not depend
    # on that thread having participated in acquisition.
    with _RESERVATIONS_LOCK:
        entry = _RESERVATIONS.get(key)
        if entry is None:
            return
        local = getattr(_LOCAL, "reservations", None)
        if local is not None and local.get(key):
            local[key] -= 1
            if local[key] == 0:
                local.pop(key)
        if entry[1] > 0:
            entry[1] -= 1
        if entry[1] == 0:
            try:
                try:
                    entry[0].rollback()
                finally:
                    entry[0].close()
            finally:
                try:
                    entry[2].release()
                finally:
                    _RESERVATIONS.pop(key, None)

def _ttl():
    try:
        return max(15, min(600, int(os.environ.get("CLM_INTERACTIVE_HOLD_TTL_SEC", "180"))))
    except ValueError:
        return 180


def _poll():
    try:
        v = float(os.environ.get("CLM_INTERACTIVE_HOLD_POLL_SEC", ".05"))
        return max(.01, min(1., v)) if math.isfinite(v) else .05
    except ValueError:
        return .05


def _yield_wait():
    try:
        v = float(os.environ.get("CLM_HOLD_YIELD_WAIT_SEC", "2"))
        return max(0., min(8., v)) if math.isfinite(v) else 2.
    except ValueError:
        return 2.


def _lock_path(path):
    return path.with_suffix(path.suffix + ".lock")


def _acquire_file_lock(path, deadline=None):
    lock = _lock_path(path)
    lock.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock), os.O_CREAT | os.O_RDWR)
    end = min(time.monotonic() + .5, deadline) if deadline is not None else time.monotonic() + .5
    try:
        if os.fstat(fd).st_size == 0:
            os.write(fd, b"0")
        while True:
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return fd
            except OSError:
                if time.monotonic() >= end:
                    raise TimeoutError("interactive_gate_lock_failed")
                time.sleep(min(.01, max(0., end - time.monotonic())))
    except BaseException:
        os.close(fd)
        raise


def _release_file_lock(fd):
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


@contextmanager
def _locked(path, deadline=None):
    remaining = .6 if deadline is None else min(.6, max(0., deadline - time.monotonic()))
    if not _LOCK.acquire(timeout=remaining):
        raise TimeoutError("interactive_gate_lock_failed")
    fd = None
    try:
        fd = _acquire_file_lock(path, deadline=deadline)
        yield
    finally:
        try:
            if fd is not None:
                _release_file_lock(fd)
        finally:
            _LOCK.release()


def _open_gate_reader(path):
    """Allow atomic lease replacement while this reader retains the old file."""
    if os.name != "nt":
        return path.open("rb")
    import ctypes
    from ctypes import wintypes
    import msvcrt

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    close = kernel.CloseHandle
    close.argtypes = [wintypes.HANDLE]
    close.restype = wintypes.BOOL
    # Python's ordinary open() omits FILE_SHARE_DELETE on Windows. Every gate
    # observer must permit replacement; reads stay on the already-open handle.
    handle = create(str(path), 0x80000000, 0x1 | 0x2 | 0x4, None, 3, 0x80, None)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    except BaseException:
        close(handle)
        raise
    try:
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def _read(path=GATE_PATH):
    try:
        with _open_gate_reader(path) as h:
            raw = h.read(1048577)
    except FileNotFoundError:
        return {}
    if len(raw) > 1048576:
        raise ValueError("interactive_gate_oversized")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("interactive_gate_invalid")
    return data


def _replace_gate_file(tmp, path):
    """Replace an existing Windows gate without requiring all readers to close."""
    if os.name != "nt":
        os.replace(tmp, path)
        return
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    replace = kernel.ReplaceFileW
    replace.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.LPCWSTR,
                        wintypes.DWORD, ctypes.c_void_p, ctypes.c_void_p]
    replace.restype = wintypes.BOOL
    if replace(str(path), str(tmp), None, 0, None, None):
        return
    error = ctypes.get_last_error()
    if error == 2:  # First publication has no destination to replace.
        os.replace(tmp, path)
        return
    raise ctypes.WinError(error)


def _write(payload, path=GATE_PATH):
    # Idempotent retirement on the next lease write, including legacy_unknown.
    # Old telemetry never participates in exclusion; preserve all lease fields.
    payload = {k: v for k, v in payload.items() if k not in ("writers", "writing", "yielded_at")}
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + "." + uuid.uuid4().hex + ".pending")
    with tmp.open("x", encoding="utf-8") as h:
        json.dump(payload, h, ensure_ascii=True, allow_nan=False)
        h.flush()
        os.fsync(h.fileno())
    _replace_gate_file(tmp, path)


def _gate_write(path, data, **updates):
    _write(dict(data, **updates), path)


def _expiry(value):
    try:
        v = float(value)
        return v if not isinstance(value, bool) and math.isfinite(v) else 0.
    except (ValueError, TypeError, OverflowError):
        return 0.


def _live_holder_expiries(data, now):
    hs, es = data.get("holders", []), data.get("holder_expires", {})
    if not isinstance(hs, list) or not isinstance(es, dict):
        return {}
    return {h: min(_expiry(data.get("until")), _expiry(es.get(h, data.get("until"))))
            for h in hs if isinstance(h, str) and h and
            min(_expiry(data.get("until")), _expiry(es.get(h, data.get("until")))) > now}


def active(path=GATE_PATH, now=None):
    try:
        return (time.time() if now is None else now) < _expiry(_read(path).get("until"))
    except Exception:
        # FW-L2: fail CLOSED, symmetric with writer_admission._check_interactive_gate
        # (a gate it cannot read must not admit a writer). Pre-fix this returned
        # False (OPEN): the monolith/embed proceeded while an interactive reader
        # might hold the gate. An unreadable gate is treated as HELD; the caller
        # yields/defers. Invalid-expiry values still read as 0 via _expiry (the
        # room_0309 pin: a corrupt expiry cannot hold writers forever) -- only a
        # READ failure fails closed.
        logging.getLogger(__name__).warning("interactive_gate_read_failed")
        return True


def recently_released(path=GATE_PATH, grace_s=180., now=None):
    """Best-effort grace hint after release/lapse; writer admission reads the gate strictly."""
    try:
        data = _read(path)
        now = time.time() if now is None else now
        until = _expiry(data.get("until"))
        if now < until:
            return False
        cleared = max(_expiry(data.get("released_at")), until)
        return cleared > 0 and 0 <= now - cleared < _expiry(grace_s)
    except Exception:
        return False


def background_grace_seconds():
    """One bounded grace policy for QNight and QSleep model checkpoints."""
    try:
        value = float(os.environ.get("CLM_QNIGHT_INTERACTIVE_GRACE_S", "60"))
        return value if 0 <= value <= 600 else 60.0
    except ValueError:
        return 60.0

def hold(reason="query", path=GATE_PATH):
    hid = uuid.uuid4().hex
    with _locked(path):
        data = _read(path)
        es = _live_holder_expiries(data, time.time())
        if not es:
            data["generation"] = int(data.get("generation", 0)) + 1
        es[hid] = time.time() + _ttl()
        data.update(holders=list(es), holder_expires=es, until=max(es.values()), reason=reason, ttl_sec=_ttl())
        data.pop("ts", None)  # No writer produces the legacy timestamp.
        _write(data, path)
    return hid


def refresh(holder_id, reason="", path=GATE_PATH):
    with _locked(path):
        data = _read(path)
        es = _live_holder_expiries(data, time.time())
        if holder_id not in es:
            return False
        es[holder_id] = time.time() + _ttl()
        data.update(holders=list(es), holder_expires=es, until=max(es.values()))
        _write(data, path)
        return True


def release(holder_id, path=GATE_PATH, deadline=None):
    with _locked(path, deadline=deadline):
        data = _read(path)
        if not holder_id or holder_id not in data.get("holders", []):
            return
        es = _live_holder_expiries(data, time.time())
        live = holder_id in es
        lapsed_at = min(_expiry(data.get("until")), time.time())
        es.pop(holder_id, None)
        data.update(holders=list(es), holder_expires=es, until=max(es.values(), default=0.))
        if not es:
            # WHEN the gate cleared, for P5's post-hold grace: now if this release
            # ended a live hold, else the lease lapse this write is about to zero.
            data["released_at"] = time.time() if live else max(_expiry(data.get("released_at")), lapsed_at)
        _write(data, path)


def wait_clear(path=GATE_PATH, *, max_wait, sleep_fn=time.sleep, grace_s=0.):
    """Wait for leases/grace; max_wait=0 explicitly requests an unbounded park."""
    if (isinstance(max_wait, bool) or not isinstance(max_wait, (int, float))
            or not math.isfinite(max_wait) or max_wait < 0):
        raise ValueError("max_wait must be finite and nonnegative; 0 explicitly parks")
    started = time.monotonic()
    blocked = False
    reason = "cleared"
    try:
        while True:
            # Check before another gate read: slow I/O and oversleep consume the
            # same budget, rather than earning another polling interval.
            waited = time.monotonic() - started
            if blocked and max_wait > 0 and waited >= max_wait:
                reason = "budget_exhausted"
                break
            if not (active(path) or recently_released(path, grace_s=grace_s)):
                break
            blocked = True
            waited = time.monotonic() - started
            if max_wait > 0 and waited >= max_wait:
                reason = "budget_exhausted"
                break
            step = min(_poll(), max_wait - waited) if max_wait > 0 else _poll()
            sleep_fn(step)
    except Exception:
        logging.getLogger(__name__).warning(
            "interactive_wait_failed waited_seconds=%s max_wait=%s",
            time.monotonic() - started, max_wait, exc_info=True)
        raise
    waited = time.monotonic() - started if blocked else 0.0
    if blocked:
        logging.getLogger(__name__).info(
            "interactive_wait reason=%s waited_seconds=%s max_wait=%s", reason, waited, max_wait)
    return waited

def after_reader_release(callback):
    """Dispatch nonblocking follow-up work after the calling reader's outer hold."""
    stack = getattr(_LOCAL, "hold_stack", None)
    if stack:
        stack[-1]._release_callbacks.append(callback)
    else:
        callback()


def current_hold_stack():
    """R4c additive: the calling thread's live hold stack (or None).

    Lets a worker pool propagate the parent reader lifecycle into its
    threads (ask_planner parallel legs) without changing InteractiveHold
    or after_reader_release semantics for any existing consumer."""
    return getattr(_LOCAL, "hold_stack", None)


def bind_hold_stack(stack):
    """R4c additive: adopt a parent hold stack on the calling thread.

    Returns the previous value so the caller can restore it. The stack is
    the SAME list object the parent holds, so after_reader_release from
    this thread appends to the parent hold and runs at parent release.
    Callers must restore/clear in finally (executor threads are reused)."""
    previous = getattr(_LOCAL, "hold_stack", None)
    _LOCAL.hold_stack = stack
    return previous


class InteractiveHold:
    def __init__(self, reason="query", path: Optional[Path]=None, db_path=None):
        self.reason = reason
        self.db_path = db_path
        self._reservation = None
        self._reservation_key = None
        self._lease_error = ""
        self.path = path or GATE_PATH
        self.holder_id = ""
        self._stop = threading.Event()
        self._thread = None
        self.outcome: dict[str, Any] = {}
        self._hold_stack = None
        self._release_callbacks = []

    def __enter__(self):
        stack = getattr(_LOCAL, "hold_stack", None)
        if stack is None:
            stack = _LOCAL.hold_stack = []
        self._hold_stack = stack
        stack.append(self)
        try:
            self.holder_id = hold(self.reason, self.path)
        except Exception as exc:
            self.outcome = {"status": "degraded", "safe": False, "fail_open": False,
                            "reason": "interactive_gate_unavailable", "error_name": type(exc).__name__}
            return self
        self._thread = threading.Thread(target=self._beat, daemon=True)
        self._thread.start()
        return self

    def wait_for_writer_yield(self, max_wait=None):
        if self.outcome:
            return self.outcome
        started = time.monotonic()
        timings = dict(reservation_wait_seconds=0., reservation_budget_seconds=0.)
        try:
            budget = _yield_wait() if max_wait is None else max_wait
            if (isinstance(budget, bool) or not isinstance(budget, (int, float))
                    or not math.isfinite(budget) or budget < 0):
                raise ValueError("yield_wait_budget_invalid")
            # One deadline covers lease validation and the OS/SQLite fence.
            # There is no registry acknowledgement or second gate-mutex phase.
            # Atomic gate replacement permits a lock-free holder snapshot.
            admission_deadline = started + budget
            timings["reservation_budget_seconds"] = float(budget)
            if (self._lease_error or
                    self.holder_id not in _live_holder_expiries(_read(self.path), time.time())):
                result = {"status": "degraded", "safe": False, "reason": "interactive_hold_lost"}
            elif self.db_path is None:
                result = {"status": "degraded", "safe": False, "reason": "writer_db_proof_unavailable"}
            else:
                reservation_started = time.monotonic()
                try:
                    self._reservation_key, self._reservation = _acquire_reader_reservation(
                        self.db_path, admission_deadline)
                    # Waiting must not admit a holder whose lease expired meanwhile.
                    if (self._lease_error or
                            self.holder_id not in _live_holder_expiries(_read(self.path), time.time())):
                        _release_reader_reservation(self._reservation_key)
                        self._reservation_key = None
                        self._reservation = None
                        result = {"status": "degraded", "safe": False, "reason": "interactive_hold_lost"}
                    else:
                        result = {"status": "fenced", "safe": True,
                                  "reason": "writer_reservation_acquired",
                                  "proof_scope": "writer_slot_and_sqlite_reservation"}
                except sqlite3.Error as exc:
                    from clm_lib.writer_admission import WriterBusy
                    code = getattr(exc, "sqlite_errorcode", None)
                    if isinstance(exc, WriterBusy):
                        reason = "writer_slot_busy"
                    elif (code or 0) & 0xff in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                        reason = "sqlite_writer_busy"
                    else:
                        reason = "sqlite_reservation_failed"
                    result = {"status": "degraded", "safe": False, "reason": reason,
                              "error_name": type(exc).__name__, "sqlite_errorcode": code,
                              "sqlite_errorname": getattr(exc, "sqlite_errorname", None)}
                    logging.getLogger(__name__).warning(
                        "reader_reservation_failed reason=%s error_name=%s sqlite_errorcode=%s sqlite_errorname=%s",
                        reason, result["error_name"], code, result["sqlite_errorname"])
                finally:
                    timings["reservation_wait_seconds"] = max(
                        0., time.monotonic() - reservation_started)
            self.outcome = result
        except Exception as exc:
            self.outcome = {"status": "degraded", "safe": False, "fail_open": False,
                            "reason": "interactive_gate_unavailable", "error_name": type(exc).__name__}
        finally:
            if not self.outcome.get("safe") and self._reservation_key is not None:
                try:
                    _release_reader_reservation(self._reservation_key)
                finally:
                    self._reservation_key = None
                    self._reservation = None
        self.outcome.update(timings, waited_seconds=max(0., time.monotonic() - started))
        return self.outcome

    def _beat(self):
        while not self._stop.wait(max(1., min(30., _ttl()/3))):
            try:
                if not refresh(self.holder_id, self.reason, self.path):
                    self._lease_error = "interactive_hold_lost"
                    break
            except Exception:
                self._lease_error = "interactive_hold_refresh_failed"

    def check_lease(self):
        try:
            with _locked(self.path):
                present = self.holder_id in _live_holder_expiries(_read(self.path), time.time())
            if not present or self._lease_error:
                return {"status": "degraded", "safe": False,
                        "reason": self._lease_error or "interactive_hold_lost"}
            return {"status": "held", "safe": True}
        except Exception:
            return {"status": "degraded", "safe": False, "reason": "interactive_hold_check_failed"}

    def __exit__(self, *args):
        try:
            self._close()
        finally:
            stack = self._hold_stack
            if stack is not None and self in stack:
                stack.remove(self)
            callbacks, self._release_callbacks = self._release_callbacks, []
            if stack:
                stack[-1]._release_callbacks.extend(callbacks)
            else:
                for callback in callbacks:
                    try:
                        callback()
                    except Exception:
                        logging.getLogger(__name__).warning("reader_release_callback_failed")

    def _close(self):
        try:
            if self._reservation_key is not None:
                _release_reader_reservation(self._reservation_key)
        finally:
            self._reservation = None
            self._reservation_key = None
            self._stop.set()
            try:
                if self._thread:
                    self._thread.join(1)
            finally:
                # A parked writer can briefly own the gate lock during exit.
                # Retry only transient lock contention, within a bounded wall.
                release_deadline = time.monotonic() + 2.0
                while True:
                    try:
                        release(self.holder_id, self.path, deadline=release_deadline)
                        break
                    except TimeoutError:
                        if time.monotonic() >= release_deadline:
                            logging.getLogger(__name__).warning("interactive_hold_release_failed")
                            break
                        time.sleep(min(_poll(), max(0., release_deadline - time.monotonic())))
                    except Exception:
                        logging.getLogger(__name__).warning("interactive_hold_release_failed")
                        break


def reader_reservation_active(database):
    key = os.path.normcase(str(Path(database).resolve()))
    return key in getattr(_LOCAL, "reservations", {})
