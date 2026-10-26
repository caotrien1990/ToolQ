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
import sys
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


# A PID can be reused; a process-local claim token cannot survive a restart.
# process_identity lives in qsleep/ledger, which has no __init__.py, so the
# repo root must be importable for the implicit namespace package to resolve.
_REPO_ROOT = str(Path(__file__).resolve().parents[2])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)
from qsleep.ledger.process_identity import (  # noqa: E402  (needs the path)
    process_create_time,
)

_LOCK_CLAIMS = {}


def _unlink_unchanged(path: Path, raw: bytes) -> bool:
    """Refuse a replacement observed since the ownership check."""
    try:
        if path.read_bytes() != raw:
            return False
        path.unlink()
        return True
    except OSError:
        return False


def check_lock(ledger_dir: str) -> Tuple[bool, str]:
    """Reclaim only a proven stale owner; incomplete/unknown locks block.

    NEVER probe with os.kill(pid, 0) here: on Windows it can raise WinError 87
    for some PIDs and crash this gate, leaving qsleep.lock stuck forever (Anh
    13-07 root-cause #3). process_create_time is the identity probe; tasklist
    is only the last resort, and a probe that fails keeps the lock.
    """
    import math
    import subprocess
    lock_path = Path(ledger_dir) / "qsleep.lock"
    try:
        raw = lock_path.read_bytes()
    except FileNotFoundError:
        return (True, "No lock file present")
    except OSError:
        return (False, "Lock unreadable; ownership unknown")
    try:
        data = json.loads(raw)
        pid = data["pid"]
        if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
            raise ValueError("invalid PID")
        expected = data.get("create_time")
        written = data.get("written_at")
        stamp = float(expected if expected is not None else written)
        if not math.isfinite(stamp) or stamp <= 0:
            raise ValueError("invalid identity timestamp")
    except (ValueError, TypeError, KeyError):
        return (False, "Lock incomplete or invalid; ownership unknown")

    current = process_create_time(pid)
    reused = (current is not None and
              (abs(current - stamp) > 0.001 if expected is not None
               else current > stamp + 0.001))
    if not reused:
        if current is not None:
            return (False, f"Another QSleep instance running (PID {pid})")
        try:
            out = subprocess.run(
                ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                capture_output=True, text=True, timeout=10)
            # Failed/empty probes are unknown, never evidence of a dead owner.
            if out.returncode != 0 or not (out.stdout or "").strip():
                return (False, "PID probe unknown; lock retained")
            if ('"%d"' % pid) in out.stdout:
                return (False, f"Another QSleep instance running (PID {pid})")
        except Exception:
            return (False, "PID probe unknown; lock retained")
    if not _unlink_unchanged(lock_path, raw):
        return (False, "Lock changed or could not be removed")
    return (True, f"Removed stale lock (PID {pid} dead or reused)")


def write_lock(ledger_dir: str) -> None:
    """Publish a complete identity atomically without replacing another owner."""
    import logging
    import uuid
    lock_path = (Path(ledger_dir) / "qsleep.lock").resolve()
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    token = uuid.uuid4().hex
    pid = os.getpid()
    payload = json.dumps({"pid": pid, "create_time": process_create_time(pid),
                          "owner_token": token, "written_at": time.time()})
    temporary = lock_path.with_name(lock_path.name + "." + token + ".tmp")
    created = False
    try:
        # O_EXCL on the public path exposes an empty lock before its PID is
        # written. A crash in that window strands every fail-closed reader.
        with temporary.open("x", encoding="utf-8") as stream:
            created = True
            if stream.write(payload) != len(payload):
                raise OSError("incomplete qsleep lock identity")
            stream.flush()
            os.fsync(stream.fileno())
        # Same-volume hard-link publication is atomic and fails if the target
        # exists. No replace fallback: unsupported filesystems fail closed.
        os.link(temporary, lock_path)
        _LOCK_CLAIMS[str(lock_path)] = (pid, token)
    finally:
        try:
            if created:
                temporary.unlink(missing_ok=True)
        except OSError as exc:
            logging.getLogger(__name__).warning(
                "qsleep_lock_temp_cleanup_failed: %s", type(exc).__name__)


def remove_lock(ledger_dir: str, owner_pid: int | None = None) -> bool:
    """Release only a claim made by this process, not just a matching PID."""
    lock_path = (Path(ledger_dir) / "qsleep.lock").resolve()
    claim = _LOCK_CLAIMS.get(str(lock_path))
    expected = os.getpid() if owner_pid is None else owner_pid
    if claim is None or claim[0] != os.getpid() or expected != claim[0]:
        return False
    try:
        raw = lock_path.read_bytes()
        data = json.loads(raw)
        if data.get("pid") != claim[0] or data.get("owner_token") != claim[1]:
            return False
    except (ValueError, OSError, AttributeError):
        return False
    if not _unlink_unchanged(lock_path, raw):
        return False
    _LOCK_CLAIMS.pop(str(lock_path), None)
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
