"""Bounded QNight apply priority hint; SQLite/OS admission remains authoritative."""
from __future__ import annotations

from contextlib import contextmanager
import json
import logging
import math
import os
from pathlib import Path
import time
import threading
import uuid

_LOG = logging.getLogger(__name__)
TTL_SEC = 1800
FLAG_NAME = "qnight_apply_active"


class _PriorityScope:
    def __init__(self, token: str) -> None:
        self.token = token
        self.references = 1


_SCOPES_LOCK = threading.Lock()
_SCOPES: dict[tuple[int, str], _PriorityScope] = {}


def _read(ledger: Path) -> dict:
    try:
        with (Path(ledger) / FLAG_NAME).open("r", encoding="utf-8") as stream:
            text = stream.read(4097)
        if len(text) > 4096:
            raise ValueError("oversized pause signal")
        value = json.loads(text)
        return value if isinstance(value, dict) else {}
    except FileNotFoundError:
        return {}
    except (OSError, ValueError, RecursionError) as exc:
        # This is a scheduling hint, never a replacement for writer exclusion.
        _LOG.warning("qnight_apply_signal_unreadable: %s", type(exc).__name__)
        return {}


def apply_active(ledger: Path, *, now: float | None = None) -> bool:
    value = _read(ledger)
    pid, started, ttl = (value.get(key) for key in ("pid", "started_at", "ttl_sec"))
    if type(pid) is not int or pid <= 0:
        return False
    if (not isinstance(started, (int, float)) or isinstance(started, bool)
            or not isinstance(ttl, (int, float)) or isinstance(ttl, bool)):
        return False
    try:
        started, ttl = float(started), float(ttl)
    except (OverflowError, ValueError):
        return False
    if not all(math.isfinite(v) and v > 0 for v in (started, ttl)):
        return False
    age = (time.time() if now is None else now) - started
    if not 0 <= age < min(ttl, TTL_SEC):
        return False
    # A reused PID is not the publisher. Unknown identity remains conservative
    # only until the bounded TTL; SQLite/OS admission still provides exclusion.
    from .runlock import owner_state
    return owner_state(pid, written_at=started) is not False


@contextmanager
def pause_distill(ledger: Path):
    """Share same-process phase/apply ownership until the last scope exits.

    QNight's singleton serializes processes. A refcount also covers nested and
    overlapping scopes inside that process; an inner apply cannot erase phase
    priority. Unique temporary files keep publication atomic and TTL bounds
    abandoned signals. Never remove a replacement publisher's token.
    """
    ledger = Path(ledger)
    ledger.mkdir(parents=True, exist_ok=True)
    target = ledger / FLAG_NAME
    key = (os.getpid(), os.path.normcase(os.path.abspath(target)))
    with _SCOPES_LOCK:
        scope = _SCOPES.get(key)
        if scope is not None and _read(ledger).get("token") != scope.token:
            scope = None
        token = scope.token if scope is not None else uuid.uuid4().hex
        temporary = target.with_name(target.name + "." + token + ".tmp")
        # Each explicit phase/apply entry renews the bounded hint, even when
        # nested inside a phase older than TTL. It does not renew unattended.
        payload = dict(pid=os.getpid(), started_at=time.time(), ttl_sec=TTL_SEC, token=token)
        created = False
        try:
            with temporary.open("x", encoding="utf-8", newline="\n") as stream:
                created = True
                json.dump(payload, stream)
            os.replace(temporary, target)
        finally:
            try:
                if created:
                    temporary.unlink(missing_ok=True)
            except OSError as exc:
                _LOG.warning("qnight_apply_signal_cleanup_failed: %s", type(exc).__name__)
        if scope is None:
            scope = _PriorityScope(token)
            _SCOPES[key] = scope
        else:
            scope.references += 1
    try:
        yield
    finally:
        with _SCOPES_LOCK:
            scope.references -= 1
            if scope.references == 0:
                if _SCOPES.get(key) is scope:
                    _SCOPES.pop(key)
                try:
                    if _read(ledger).get("token") == scope.token:
                        target.unlink(missing_ok=True)
                except OSError as exc:
                    # Do not mask the apply outcome; TTL remains the cleanup bound.
                    _LOG.warning("qnight_apply_signal_cleanup_failed: %s", type(exc).__name__)
