"""F022 fix (2026-07-11): singleton/overlap guard for scheduled runners.

The three scheduled tasks (capture 5min, distill+vector 10min, folder watch
10min) spawned overlapping processes when a prior run outlived its interval,
amplifying librarian.db lock contention (F021). Each runner now takes a
per-name lockfile before doing any work and exits early when a live instance
holds it.

Lock protocol: <TEMP>/q_runlock_<name>.lock containing "<pid>|<epoch>".
A lock is stale (and silently reclaimed) when its mtime is older than
STALE_AFTER_S — covers SIGKILL/crash where atexit never ran.
"""
from __future__ import annotations

import atexit
import os
import subprocess
import sys
import time

STALE_AFTER_S = 30 * 60  # matches the qnight .running orphan TTL

# Anchored under the ToolQ root (bin/clm_lib/ -> ToolQ/locks/), NOT %TEMP%:
# scheduled tasks run under different accounts/elevation whose TEMP dirs
# differ, which would give each spawner its own invisible lockfile.
_LOCK_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))), "locks")


def _lock_path(name: str) -> str:
    try:
        os.makedirs(_LOCK_DIR, exist_ok=True)
    except OSError:
        pass
    return os.path.join(_LOCK_DIR, f"q_runlock_{name}.lock")


def _audit(name: str, action: str) -> None:
    """One line per lock decision — evidence trail for overlap debugging."""
    try:
        with open(os.path.join(_LOCK_DIR, "runlock_audit.log"), "a", encoding="utf-8") as fh:
            fh.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} pid={os.getpid()} "
                     f"exe={sys.executable} name={name} {action}\n")
    except OSError:
        pass


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        try:
            result = subprocess.run(
                ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                capture_output=True, text=True, timeout=10,
            )
            for line in (result.stdout or "").splitlines():
                if not line.startswith('"'):
                    continue
                fields = [field.strip('"') for field in line.split('","')]
                if len(fields) >= 2 and fields[1] == str(pid):
                    return fields[0].lower() in {"python.exe", "pythonw.exe"}
            return False
        except Exception:
            return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except (OSError, PermissionError):
        return True


def acquire_singleton_lock(name: str, stale_after_s: int = STALE_AFTER_S) -> str | None:
    """Try to take the named lock. Returns the lock path on success (released
    automatically at interpreter exit), or None when a fresh lock is already
    held by another live run."""
    path = _lock_path(name)
    try:
        if os.path.exists(path):
            age = time.time() - os.path.getmtime(path)
            try:
                with open(path, encoding="utf-8") as fh:
                    lock_pid = int(fh.read().split("|", 1)[0])
            except (OSError, ValueError):
                lock_pid = 0
            if _pid_alive(lock_pid):
                _audit(name, f"SKIP live-lock pid={lock_pid} age={int(age)}s")
                return None
            if age < stale_after_s:
                _audit(name, f"RECLAIM dead-lock pid={lock_pid} age={int(age)}s")
            os.unlink(path)
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        with os.fdopen(fd, "w") as fh:
            fh.write(f"{os.getpid()}|{int(time.time())}")
    except FileExistsError:
        _audit(name, "SKIP lost-race")
        return None  # lost the race to another instance
    except OSError as exc:
        # lock bookkeeping must never block the actual work — fail open here;
        # the DB busy_timeout still guards correctness.
        _audit(name, f"FAIL-OPEN {type(exc).__name__}: {exc}")
        return path

    def _release() -> None:
        try:
            os.unlink(path)
        except OSError:
            pass

    atexit.register(_release)
    _audit(name, "ACQUIRED")
    return path
