"""Bounded QNight apply priority hint; SQLite/OS admission remains authoritative."""
from __future__ import annotations

from contextlib import contextmanager
import json
import logging
import math
import os
from pathlib import Path
import time
import uuid

_LOG = logging.getLogger(__name__)
TTL_SEC = 1800
FLAG_NAME = "qnight_apply_active"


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
    # Bound both future clock skew and a corrupt/overlong TTL. PID is provenance,
    # not a bare-PID liveness check; a crashed owner cannot suppress distill forever.
    return 0 <= age < min(ttl, TTL_SEC)


@contextmanager
def pause_distill(ledger: Path):
    """Publish before POST; remove only our token, including on request failure.

    QNight's singleton serializes publishers. Unique temporary files prevent a
    partial JSON read; TTL bounds the signal if the process dies before finally.
    """
    ledger = Path(ledger)
    ledger.mkdir(parents=True, exist_ok=True)
    token = uuid.uuid4().hex
    target = ledger / FLAG_NAME
    temporary = target.with_name(target.name + "." + token + ".tmp")
    payload = dict(pid=os.getpid(), started_at=time.time(), ttl_sec=TTL_SEC, token=token)
    published = False
    try:
        with temporary.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(payload, stream)
        os.replace(temporary, target)
        published = True
        yield
    finally:
        try:
            temporary.unlink(missing_ok=True)
            if published and _read(ledger).get("token") == token:
                target.unlink(missing_ok=True)
        except OSError as exc:
            # Do not mask the apply outcome; the fixed TTL is the cleanup bound.
            _LOG.warning("qnight_apply_signal_cleanup_failed: %s", type(exc).__name__)
