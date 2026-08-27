"""Durable JSON state helpers shared by QNight and QSleep controllers."""

from __future__ import annotations

import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Optional

SCHEMA_VERSION = 1
STALE_ABANDONED = "stale_abandoned"
TERMINAL_STATUSES = {"completed", "failed", "paused", "stopped", STALE_ABANDONED}
DEFAULT_STALE_SECONDS = 30 * 60
PidAliveFn = Callable[[int], bool]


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
    cw = state.get("current_worker")
    if isinstance(cw, dict) and cw.get("heartbeat_at"):
        stamp = cw.get("heartbeat_at") or stamp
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


def worker_pid(state: Dict[str, Any]) -> Optional[int]:
    cw = state.get("current_worker")
    raw = None
    if isinstance(cw, dict) and cw.get("pid") is not None:
        raw = cw.get("pid")
    elif state.get("pid") is not None:
        raw = state.get("pid")
    if raw is None:
        return None
    try:
        pid = int(raw)
    except (TypeError, ValueError):
        return None
    return pid if pid > 0 else None


def _default_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        from clm_lib.runlock import _pid_alive as _rl_pid_alive
        return bool(_rl_pid_alive(pid))
    except Exception:
        pass
    if os.name == "nt":
        try:
            import subprocess
            result = subprocess.run(
                ["tasklist", "/FI", "PID eq %d" % pid, "/FO", "CSV", "/NH"],
                capture_output=True, text=True, timeout=10,
            )
            return '"%d"' % pid in (result.stdout or "")
        except Exception:
            return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except (OSError, PermissionError):
        return True


def apply_derived(
    state: Optional[Dict[str, Any]],
    pid_alive_fn: Optional[PidAliveFn] = None,
    stale_seconds: Optional[int] = None,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    """Overlay derived running/status. NEVER returns the persisted running field as truth."""
    if not isinstance(state, dict):
        return {"running": False, "status": "stopped", "derive_reason": "missing"}
    out = dict(state)
    persisted_status = str(state.get("status") or "")
    claimed = persisted_status == "running" or bool(state.get("running"))
    if not claimed:
        out["running"] = False
        if persisted_status:
            out["status"] = persisted_status
        out.setdefault("derive_reason", "not_claimed")
        return out
    threshold = DEFAULT_STALE_SECONDS if stale_seconds is None else int(stale_seconds)
    alive_fn = pid_alive_fn or _default_pid_alive
    pid = worker_pid(state)
    if pid is not None:
        try:
            alive = bool(alive_fn(pid))
        except Exception:
            alive = True
        if not alive:
            out["running"] = False
            out["status"] = STALE_ABANDONED
            out["derive_reason"] = "dead_pid"
            return out
    if heartbeat_is_stale(state, threshold, now=now):
        out["running"] = False
        out["status"] = STALE_ABANDONED
        out["derive_reason"] = "stale_heartbeat"
        return out
    out["running"] = True
    out["status"] = "running"
    out["derive_reason"] = "live"
    return out


def qnight_is_running(
    state: Optional[Dict[str, Any]],
    pid_alive_fn: Optional[PidAliveFn] = None,
    stale_seconds: Optional[int] = None,
    now: Optional[float] = None,
) -> bool:
    return bool(apply_derived(
        state, pid_alive_fn=pid_alive_fn, stale_seconds=stale_seconds, now=now,
    ).get("running"))


def read_qnight_derived(
    path: Path | str,
    pid_alive_fn: Optional[PidAliveFn] = None,
    stale_seconds: Optional[int] = None,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    return apply_derived(
        read_json(path), pid_alive_fn=pid_alive_fn, stale_seconds=stale_seconds, now=now,
    )
