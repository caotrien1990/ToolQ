"""Isolated reader/writer handshake. Proof covers registered writers only."""
from __future__ import annotations
import json
import logging
import math
import os
import sqlite3
try:
    import psutil  # writer registry only: the reader half (active/wait_clear) needs none
except ImportError:  # PATH python has none, and QSleep.bat / QnightResidentRunner may launch it
    psutil = None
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


def _read(path=GATE_PATH):
    if not path.exists():
        return {}
    with path.open("rb") as h:
        raw = h.read(1048577)
    if len(raw) > 1048576:
        raise ValueError("interactive_gate_oversized")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("interactive_gate_invalid")
    return data


def _write(payload, path=GATE_PATH):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + "." + uuid.uuid4().hex + ".pending")
    with tmp.open("x", encoding="utf-8") as h:
        json.dump(payload, h, ensure_ascii=True, allow_nan=False)
        h.flush()
        os.fsync(h.fileno())
    os.replace(tmp, path)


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


def _birth():
    # A writer claim is proven alive by pid + birth time. Without psutil it cannot be,
    # so a claim is refused loudly (callers treat any raise as "do not write").
    if psutil is None:
        raise RuntimeError("interactive_gate_writer_needs_psutil")
    return psutil.Process().create_time()


def _writers(data):
    ws = data.get("writers", {})
    if not isinstance(ws, dict) or any(not isinstance(w, dict) for w in ws.values()):
        raise ValueError("writer_registry_invalid")
    if data.get("writing") is True and not ws:
        return {"legacy_unknown": {"state": "busy"}}
    alive = {}
    for key, claim in ws.items():
        pid, created = claim.get("pid"), claim.get("created")
        # No psutil: a claim's death is unprovable, so it stays (fail closed).
        if type(pid) is not int or not isinstance(created, (int, float)) or psutil is None:
            alive[key] = claim
            continue
        try:
            if abs(psutil.Process(pid).create_time() - created) < .001:
                alive[key] = claim
        except psutil.NoSuchProcess:
            pass
        except (psutil.AccessDenied, OSError):
            alive[key] = claim
    return alive


def _save(data, ws, path):
    data["writers"] = ws
    data["writing"] = any(w.get("state") != "idle" for w in ws.values())
    _write(data, path)


def active(path=GATE_PATH, now=None):
    try:
        return (time.time() if now is None else now) < _expiry(_read(path).get("until"))
    except Exception:
        logging.getLogger(__name__).warning("interactive_gate_read_failed")
        return False


def recently_released(path=GATE_PATH, grace_s=180., now=None):
    """True within grace_s after the gate last cleared (release or lease lapse). Fails closed."""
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


def hold(reason="query", path=GATE_PATH):
    hid = uuid.uuid4().hex
    with _locked(path):
        data = _read(path)
        ws = _writers(data)
        es = _live_holder_expiries(data, time.time())
        if not es:
            data["generation"] = int(data.get("generation", 0)) + 1
            data["yielded_at"] = 0.
        es[hid] = time.time() + _ttl()
        data.update(holders=list(es), holder_expires=es, until=max(es.values()), reason=reason, ttl_sec=_ttl())
        data.pop("ts", None)  # legacy key: no writer produces it, so no reader may trust it
        _save(data, ws, path)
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


def _writer_id(path):
    if not hasattr(_LOCAL, "ids"):
        _LOCAL.ids = {}
    key = str(path.resolve())
    if key not in _LOCAL.ids:
        _LOCAL.ids[key] = f"{os.getpid()}:{uuid.uuid4().hex}"
    return _LOCAL.ids[key]


def mark_writer_busy(path=GATE_PATH):
    """False means caller MUST NOT start a transaction; never ignore this result."""
    with _locked(path):
        data = _read(path)
        if time.time() < _expiry(data.get("until")):
            return False
        ws = _writers(data)
        ws[_writer_id(path)] = {"state": "busy", "pid": os.getpid(), "created": _birth(), "since": time.time()}
        data["yielded_at"] = 0.
        _save(data, ws, path)
        return True


def mark_writer_idle(path=GATE_PATH):
    """Owning writer calls ONLY after successful commit/rollback or no transaction."""
    with _locked(path):
        data = _read(path)
        ws = _writers(data)
        ws[_writer_id(path)] = {"state": "idle", "pid": os.getpid(), "created": _birth(), "yielded_at": time.time()}
        data["yielded_at"] = time.time() if all(w.get("state") == "idle" for w in ws.values()) else 0.
        _save(data, ws, path)


def clear_writer_idle(path=GATE_PATH):
    with _locked(path):
        data = _read(path)
        ws = _writers(data)
        key = _writer_id(path)
        if ws.get(key, {}).get("state") == "idle":
            ws.pop(key)
        # The stamp is a proof made by the parked claims. With none left to honour
        # it, keeping the stamp would advertise a yield that no writer still gives.
        if not ws or any(w.get("state") != "idle" for w in ws.values()):
            data["yielded_at"] = 0.
        _save(data, ws, path)


def writer_idle(path=GATE_PATH, now=None):
    with _locked(path):
        return all(w.get("state") == "idle" for w in _writers(_read(path)).values())


def wait_clear(path=GATE_PATH, max_wait=0., sleep_fn=time.sleep):
    waited = 0.
    while active(path):
        if max_wait > 0 and waited >= max_wait:
            break
        step = _poll()
        sleep_fn(step)
        waited += step
    return waited


def wait_writer_outcome(path=GATE_PATH, max_wait=None, sleep_fn=time.sleep):
    limit = _yield_wait() if max_wait is None else max_wait
    if isinstance(limit, bool) or not isinstance(limit, (int, float)) or not math.isfinite(limit) or limit < 0:
        raise ValueError("yield_wait_budget_invalid")
    start = time.perf_counter()
    while True:
        with _locked(path):
            data = _read(path)
            ws = _writers(data)
            if not any(w.get("state") != "idle" for w in ws.values()):
                return {"status": "yielded" if ws else "no_writer", "safe": True,
                        "reason": "writers_parked" if ws else "no_registered_writer",
                        "waited_seconds": time.perf_counter()-start, "proof_scope": "registered_writers",
                        "yielded_at": data.get("yielded_at", 0)}
        if time.perf_counter()-start >= limit:
            return {"status": "degraded", "safe": False, "reason": "yield_wait_exhausted",
                    "waited_seconds": time.perf_counter()-start}
        sleep_fn(min(_poll(), max(0., limit-(time.perf_counter()-start))))


def wait_writer_idle(path=GATE_PATH, max_wait=None, sleep_fn=time.sleep):
    """Legacy float return; HTTP must use the structured outcome through its hold."""
    return float(wait_writer_outcome(path, max_wait, sleep_fn)["waited_seconds"])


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

    def __enter__(self):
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
        try:
            # A migrated boolean has no owner that can ever acknowledge a yield.
            # It may be recovered only by the retained database reservation below.
            def needs_legacy_fence(writers):
                return writers.get("legacy_unknown") == {"state": "busy"} and all(
                    key == "legacy_unknown" or claim.get("state") == "idle"
                    for key, claim in writers.items()
                )

            with _locked(self.path):
                legacy_only = needs_legacy_fence(_writers(_read(self.path)))
            wait_budget = max_wait
            valid_budget = (
                max_wait is None or
                (not isinstance(max_wait, bool) and isinstance(max_wait, (int, float))
                 and math.isfinite(max_wait) and max_wait >= 0)
            )
            if legacy_only and valid_budget:
                wait_budget = 0.0
            result = wait_writer_outcome(self.path, wait_budget)
            with _locked(self.path):
                data = _read(self.path)
                legacy_fence = (
                    result.get("reason") == "yield_wait_exhausted"
                    and needs_legacy_fence(_writers(data))
                )
                if self.holder_id not in _live_holder_expiries(data, time.time()):
                    result = {"status": "degraded", "safe": False, "reason": "interactive_hold_lost"}
                    legacy_fence = False
            if result.get("safe") or legacy_fence:
                if self.db_path is None:
                    result = {"status": "degraded", "safe": False, "reason": "writer_db_proof_unavailable"}
                else:
                    try:
                        # A retained SQLite writer reservation fences even unregistered writers.
                        # No rows/schema are read or written. mode=rw never creates a DB.
                        key = str(Path(self.db_path).resolve())
                        reservations = getattr(_LOCAL, "reservations", None)
                        if reservations is None:
                            reservations = _LOCAL.reservations = {}
                        if key in reservations:
                            reservations[key][1] += 1
                            self._reservation = reservations[key][0]
                        else:
                            self._reservation = sqlite3.connect(Path(self.db_path).resolve().as_uri() + "?mode=rw",
                                                                uri=True, timeout=0)
                            self._reservation.execute("BEGIN IMMEDIATE")
                            reservations[key] = [self._reservation, 1]
                        self._reservation_key = key
                        if legacy_fence:
                            # Retire only the ownerless migration sentinel while BOTH
                            # the hold and the SQLite write reservation are still ours.
                            with _locked(self.path):
                                current = _read(self.path)
                                writers = _writers(current)
                                if self.holder_id not in _live_holder_expiries(current, time.time()):
                                    raise RuntimeError("interactive_hold_lost")
                                if not needs_legacy_fence(writers):
                                    raise RuntimeError("writer_claim_changed")
                                _save(current, {k: v for k, v in writers.items()
                                                if k != "legacy_unknown"}, self.path)
                            result.update(status="fenced", safe=True, reason="legacy_writer_claim_fenced",
                                          proof_scope="sqlite_reservation_for_legacy_claim")
                        else:
                            result["proof_scope"] = "registered_claims_and_sqlite_reservation"
                    except sqlite3.Error:
                        if self._reservation:
                            self._reservation.close()
                            self._reservation = None
                        result = {"status": "degraded", "safe": False, "reason": "unregistered_writer_or_db_busy"}
            self.outcome = result
        except Exception as exc:
            self.outcome = {"status": "degraded", "safe": False, "fail_open": False,
                            "reason": "interactive_gate_unavailable", "error_name": type(exc).__name__}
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
            if self._reservation_key is not None:
                reservations = getattr(_LOCAL, "reservations", {})
                entry = reservations.get(self._reservation_key)
                if entry:
                    entry[1] -= 1
                    if entry[1] == 0:
                        try:
                            try:
                                entry[0].rollback()
                            finally:
                                entry[0].close()
                        finally:
                            reservations.pop(self._reservation_key, None)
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
    key = str(Path(database).resolve())
    return key in getattr(_LOCAL, "reservations", {})
