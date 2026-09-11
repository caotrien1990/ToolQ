"""QSleep Phase 3 — gate decision: RAM, idle, model alive, lock.

CPU-ONLY.  No VRAM, no nvidia-smi.
Imports lease_manager from same directory.
"""

from __future__ import annotations

import ctypes
import http.client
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
MODEL_HEALTH_URL = "http://127.0.0.1:8088/v1/models"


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


def check_model_alive(url: str = MODEL_HEALTH_URL, timeout: float = 5) -> Tuple[bool, str]:
    """Check that the Q backend model responds at *url*. Status-only; no body read."""
    try:
        from _http_deadline import urlopen_deadline
        req = urllib.request.Request(url, method="GET")
        deadline = time.monotonic() + float(timeout)
        with urlopen_deadline(req, deadline) as resp:
            if resp.status == 200:
                return (True, f"Model alive at {url} (HTTP 200)")
            return (False, f"Model at {url} returned HTTP {resp.status}")
    except (urllib.error.URLError, urllib.error.HTTPError,
            socket.timeout, TimeoutError, OSError, ValueError, http.client.HTTPException) as exc:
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
    """Create qsleep.lock exclusively with this PID. Raises if already present."""
    lock_path = Path(ledger_dir) / "qsleep.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({"pid": os.getpid(), "written_at": time.time()}).encode("utf-8")
    fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    try:
        os.write(fd, payload)
    finally:
        os.close(fd)


def remove_lock(ledger_dir: str, owner_pid: int | None = None) -> bool:
    """Remove qsleep.lock only when it belongs to owner_pid (default: this PID)."""
    lock_path = Path(ledger_dir) / "qsleep.lock"
    if not lock_path.exists():
        return False
    expected = int(os.getpid() if owner_pid is None else owner_pid)
    try:
        data = json.loads(lock_path.read_text(encoding="utf-8"))
        pid = int(data.get("pid", -1))
    except (json.JSONDecodeError, OSError, ValueError):
        return False
    if pid != expected:
        return False
    try:
        lock_path.unlink()
    except OSError:
        return False
    return True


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


# ── Citation + selection helpers (N31-safe; no DB delete) ──────────────

_SELF_LOG_MARKERS = (
    "\\qsleep\\ledger\\",
    "/qsleep/ledger/",
    "\\qsleep\\runs\\",
    "/qsleep/runs/",
    "\\qsleep\\queue\\",
    "/qsleep/queue/",
    "\\toolq\\logs\\",
    "/toolq/logs/",
    "\\21. toolq\\logs\\",
    "/21. toolq/logs/",
    "\\qsleep\\locks\\",
    "/qsleep/locks/",
    "\\qsleep\\backups\\",
    "/qsleep/backups/",
    "\\21. toolq\\backups\\",
    "/21. toolq/backups/",
    "\\21. toolq\\locks\\",
    "/21. toolq/locks/",
)
_SELF_LOG_SUFFIXES = (".tmp.log",)
_SELF_LOG_BASENAMES = {"runlock_audit.log", "qsleep.log"}


def is_self_log_source_path(path: Any) -> bool:
    """True for ToolQ self-log / ledger / lock / tmp.log paths.

    Selection-only: does not delete raw_turns. Matches watcher skip dirs
    plus locks/ and *.tmp.log leftover that watcher still ingested.
    """
    text = str(path or "").strip().lower().replace("/", "\\")
    if not text:
        return False
    slash = text.replace("\\", "/")
    base = slash.rsplit("/", 1)[-1]
    if base in _SELF_LOG_BASENAMES:
        return True
    if any(slash.endswith(sfx) or text.endswith(sfx.replace("/", "\\")) for sfx in _SELF_LOG_SUFFIXES):
        return True
    return any(m.replace("/", "\\") in text for m in _SELF_LOG_MARKERS)


def _catalog_raw_ids(machine_report: dict) -> set[str]:
    ids: set[str] = set()
    for sid in machine_report.get("raw_ids") or []:
        try:
            ids.add(str(int(sid)))
        except (TypeError, ValueError):
            continue
    objects = machine_report.get("objects") or {}
    rows = objects.get("raw_turns") if isinstance(objects, dict) else None
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, dict):
                continue
            rid = row.get("id")
            if rid is None:
                rid = row.get("raw_turn_id")
            try:
                ids.add(str(int(rid or 0)))
            except (TypeError, ValueError):
                continue
    return ids


def _typed_raw_ref(value: Any, raw_ids: set[str]) -> Any:
    """Coerce a bare int/digit to raw:<id> only when that id is in catalog raw."""
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, dict):
        return value
    if isinstance(value, float) and not value.is_integer():
        return value
    if isinstance(value, (int, float)):
        sid = str(int(value))
        return f"raw:{sid}" if sid in raw_ids else value
    text = str(value).strip()
    if not text:
        return value
    if text.startswith("{") or ":" in text:
        return value
    if text.isdigit() or (text.startswith("-") and text[1:].isdigit()):
        sid = str(int(text))
        return f"raw:{sid}" if sid in raw_ids else value
    return value


def coerce_untyped_source_ids(candidate: dict, machine_report: dict) -> dict:
    """Rewrite untyped numeric source_ids to raw:<id> when catalog-scoped.

    Does not guess colliding point/chunk ids. Leaves already-typed refs and
    out-of-catalog numbers untouched so N31 still fail-closes them.
    """
    raw_ids = _catalog_raw_ids(machine_report)
    findings = candidate.get("findings")
    if not isinstance(findings, list) or not raw_ids:
        return candidate
    for finding in findings:
        if not isinstance(finding, dict):
            continue
        src = finding.get("source_ids")
        if src is None:
            src = finding.get("source_refs")
        if isinstance(src, list):
            finding["source_ids"] = [_typed_raw_ref(v, raw_ids) for v in src]
        elif src is not None:
            finding["source_ids"] = [_typed_raw_ref(src, raw_ids)]
    return candidate


def self_log_raw_ids_from_report(machine_report: dict) -> list[str]:
    """Return raw ids whose source_ref/source_path is a ToolQ self-log."""
    hit: list[str] = []
    objects = machine_report.get("objects") or {}
    rows = objects.get("raw_turns") if isinstance(objects, dict) else None
    if not isinstance(rows, list):
        return hit
    for row in rows:
        if not isinstance(row, dict):
            continue
        path = row.get("source_ref") or row.get("source_path") or ""
        if not is_self_log_source_path(path):
            continue
        rid = row.get("id")
        if rid is None:
            rid = row.get("raw_turn_id")
        try:
            hit.append(str(int(rid or 0)))
        except (TypeError, ValueError):
            continue
    return hit
