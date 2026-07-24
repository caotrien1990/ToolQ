"""Durable JSON state helpers shared by QNight and QSleep controllers."""

from __future__ import annotations

import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

SCHEMA_VERSION = 1
TERMINAL_STATUSES = {"completed", "failed", "paused", "stopped"}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def new_run_id(prefix: str) -> str:
    return "%s-%s-%s" % (prefix, time.strftime("%Y%m%dT%H%M%S"), uuid.uuid4().hex[:8])


def atomic_write_json(path: Path | str, data: Dict[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(".%s.%s.%s.tmp" % (target.name, os.getpid(), uuid.uuid4().hex))
    try:
        with open(tmp, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def read_json(path: Path | str) -> Optional[Dict[str, Any]]:
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else None
    except (OSError, json.JSONDecodeError, UnicodeError):
        return None


def state_envelope(run_id: str, phase: str, status: str, **fields: Any) -> Dict[str, Any]:
    now = utc_now()
    state: Dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "phase": phase,
        "status": status,
        "heartbeat_at": now,
        "updated_at": now,
    }
    state.update(fields)
    if status == "running":
        state.setdefault("started_at", now)
        state.setdefault("terminal_reason", None)
    elif status in TERMINAL_STATUSES:
        state.setdefault("finished_at", now)
        state.setdefault("terminal_reason", status)
    return state


def heartbeat_is_stale(state: Dict[str, Any], stale_seconds: int, now: Optional[float] = None) -> bool:
    if state.get("status") != "running" and not state.get("running"):
        return False
    stamp = state.get("heartbeat_at") or state.get("updated_at") or state.get("set_at")
    if isinstance(stamp, (int, float)):
        ts = float(stamp)
    elif isinstance(stamp, str):
        try:
            ts = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return True
    else:
        return True
    return (now if now is not None else time.time()) - ts > stale_seconds
