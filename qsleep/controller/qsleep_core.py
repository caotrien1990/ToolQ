"""QSleep Phase 3 — gate decision: RAM, idle, model alive, lock.

CPU-ONLY.  No VRAM, no nvidia-smi.
Imports lease_manager from same directory.
"""

from __future__ import annotations

import ctypes
import json
import os
import socket
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from lease_manager import LeaseManager  # noqa: F401 — re-export for callers


# ── Platform helpers ───────────────────────────────────────────────────

def _get_ram_free_gb_psutil() -> Optional[float]:
    """Return available RAM in GB via psutil, or None if not installed."""
    try:
        import psutil
        return psutil.virtual_memory().available / (1024 ** 3)
    except ImportError:
        return None


def _get_ram_free_gb_ctypes() -> float:
    """Return available RAM in GB via ctypes GlobalMemoryStatusEx (Windows).

    Fallback when psutil is unavailable on Windows.
    """
    class MEMORYSTATUSEX(ctypes.Structure):
        _fields_ = [
            ("dwLength", ctypes.c_ulong),
            ("dwMemoryLoad", ctypes.c_ulong),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]

    mem = MEMORYSTATUSEX()
    mem.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(mem)):
        return 0.0
    return mem.ullAvailPhys / (1024 ** 3)


def get_ram_free_gb() -> float:
    """Get available RAM in GB.  Try psutil first, fallback ctypes."""
    val = _get_ram_free_gb_psutil()
    if val is not None:
        return val
    return _get_ram_free_gb_ctypes()


def get_idle_seconds() -> float:
    """Return user idle time in seconds via GetLastInputInfo (Windows)."""
    class LASTINPUTINFO(ctypes.Structure):
        _fields_ = [("cbSize", ctypes.c_uint), ("dwTime", ctypes.c_ulong)]

    lii = LASTINPUTINFO()
    lii.cbSize = ctypes.sizeof(LASTINPUTINFO)
    if not ctypes.windll.user32.GetLastInputInfo(ctypes.byref(lii)):
        return 0.0
    tick_now = ctypes.windll.kernel32.GetTickCount()
    return (tick_now - lii.dwTime) / 1000.0


# ── Gate checks ────────────────────────────────────────────────────────

MIN_RAM_FREE_GB = 7.0  # GPU era: model o VRAM; RAM chi can cho KV (--no-kv-offload ~6GB) + overhead
MIN_IDLE_SECONDS = 300
MODEL_HEALTH_URL = "http://127.0.0.1:8188/v1/models"


def check_ram(min_gb: float = MIN_RAM_FREE_GB) -> Tuple[bool, str]:
    """Check that free RAM >= *min_gb* GB.

    CPU-only; uses psutil or ctypes GlobalMemoryStatusEx.
    GPU swap: add VRAM check here.
    """
    free_gb = get_ram_free_gb()
    if free_gb < min_gb:
        return (False, f"RAM insufficient: {free_gb:.1f} GB free < {min_gb} GB")
    return (True, f"RAM OK: {free_gb:.1f} GB free")


def check_idle(min_seconds: float = MIN_IDLE_SECONDS) -> Tuple[bool, str]:
    """Check that user has been idle for >= *min_seconds* seconds.

    Uses ctypes GetLastInputInfo (Windows).  On non-Windows, returns
    (True, "unchecked").

    Manual entrypoint (QSleep.bat) dat QSLEEP_FORCE=1 de bypass idle —
    cac gate khac (RAM/VRAM/model/lock) van ap dung.
    """
    if os.environ.get("QSLEEP_FORCE") == "1":
        return (True, "idle bypassed (QSLEEP_FORCE=1, manual run)")
    if os.name != "nt":
        return (True, "idle check skipped (non-Windows)")
    idle = get_idle_seconds()
    if idle < min_seconds:
        return (False, f"User not idle: {idle:.0f}s < {min_seconds}s")
    return (True, f"User idle: {idle:.0f}s >= {min_seconds}s")


def check_model_alive(url: str = MODEL_HEALTH_URL) -> Tuple[bool, str]:
    """Check that the Q backend model responds at *url*."""
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=5) as resp:
            if resp.status == 200:
                return (True, f"Model alive at {url} (HTTP 200)")
            return (False, f"Model at {url} returned HTTP {resp.status}")
    except (urllib.error.URLError, urllib.error.HTTPError,
            socket.timeout) as exc:
        return (False, f"Model unreachable at {url}: {exc}")


def check_lock(ledger_dir: str) -> Tuple[bool, str]:
    """Check that no other QSleep instance holds the lock.

    Lock file: <ledger_dir>/qsleep.lock containing JSON with 'pid'.
    If lock exists and the PID is still alive, gate blocks.
    Stale lock (PID dead) is removed silently.
    """
    lock_path = Path(ledger_dir) / "qsleep.lock"
    if not lock_path.exists():
        return (True, "No lock file present")

    try:
        with open(lock_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        pid = int(data.get("pid", -1))
    except (json.JSONDecodeError, OSError, ValueError):
        lock_path.unlink(missing_ok=True)
        return (True, "Removed corrupt lock file")

    # Check if PID is alive (Windows-safe). os.kill(pid, 0) can raise WinError 87
    # for some PIDs on Windows and crash this gate, leaving qsleep.lock stuck
    # (Anh 13-07 root-cause #3). Use a tasklist existence check instead.
    alive = True
    try:
        import subprocess
        out = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            capture_output=True, text=True, timeout=10)
        alive = ('"%d"' % pid) in (out.stdout or "")
    except Exception:
        alive = True  # tasklist failed -> assume alive, never delete a live lock
    if alive:
        return (False, f"Another QSleep instance running (PID {pid})")
    # PID dead -> clean up stale lock
    lock_path.unlink(missing_ok=True)
    return (True, f"Removed stale lock (PID {pid} dead)")


def write_lock(ledger_dir: str) -> None:
    """Write current PID into qsleep.lock."""
    lock_path = Path(ledger_dir) / "qsleep.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "w", encoding="utf-8") as f:
        json.dump({"pid": os.getpid(), "written_at": time.time()}, f)


def remove_lock(ledger_dir: str) -> None:
    """Remove qsleep.lock."""
    (Path(ledger_dir) / "qsleep.lock").unlink(missing_ok=True)


# ── VRAM gate (GPU era) ────────────────────────────────────────────────

def check_vram(min_free_gb: float = 0.3) -> Tuple[bool, str]:
    """Check GPU co >= min_free_gb VRAM free (GPU era).

    Lenient: model QSleep chiem phan lon VRAM nen nguong nho (chi chan OOM that su).
    Skip GRACEFUL (pass) neu nvidia-smi khong co (CPU fallback) - khong chan.
    """
    import subprocess
    try:
        out = subprocess.run(
            ["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=10,
        )
        if out.returncode != 0 or not out.stdout.strip():
            return True, "vram skipped (nvidia-smi unavailable)"
        free_gb = int(out.stdout.strip().splitlines()[0].strip()) / 1024.0
        if free_gb >= min_free_gb:
            return True, f"vram free {free_gb:.1f}GB ok"
        return False, f"vram free {free_gb:.1f}GB < {min_free_gb}GB"
    except Exception as exc:  # noqa: BLE001
        return True, f"vram skipped ({exc})"


# ── Aggregated gate ────────────────────────────────────────────────────

def gate_all(ledger_dir: str) -> Dict[str, Any]:
    """Run all gate checks and return aggregated result.

    Returns
    -------
    Dict with keys 'gate' and, if blocked, 'reason'.
    """
    checks: Dict[str, Tuple[bool, str]] = {
        "ram": check_ram(),
        "vram": check_vram(),
        "idle": check_idle(),
        "model_alive": check_model_alive(),
        "lock": check_lock(ledger_dir),
    }

    details = {k: v[1] for k, v in checks.items()}
    failed = {k: v[1] for k, v in checks.items() if not v[0]}

    if failed:
        reasons = "; ".join(f"{k}: {v}" for k, v in failed.items())
        return {"gate": "blocked", "reason": reasons, "details": details}

    return {"gate": "ok", "details": details}
