"""Bounded HDD pressure admission for ToolQ writers.

This module never opens librarian.db and never kills a process. It samples the
physical disk that owns the configured drive and emits a durable decision.
"""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import time
import uuid
from typing import Any, Callable

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
LEDGER = HOME / "qsleep" / "ledger"
STATUS_PATH = LEDGER / "disk_pressure_status.json"
DEFERRED_PATH = LEDGER / "disk_pressure_deferred.jsonl"
REASON = "DISK_PRESSURE_DEFERRED"
# Separate reason for "the gate never got a sample". It keeps the DISK_PRESSURE
# prefix on purpose: clm_qnight_runner.py classifies a deferral with
# _defer_reason.startswith("DISK_PRESSURE"), so an unmeasured defer still exits
# 75 (incomplete) instead of being mistaken for a completed phase -- while the
# ledger now says outright that no measurement backed the decision.
UNMEASURED_REASON = "DISK_PRESSURE_UNMEASURED"


def _number(name: str, default: float, lo: float, hi: float) -> float:
    try:
        value = float(os.environ.get(name, default))
        return min(hi, max(lo, value)) if math.isfinite(value) else default
    except (TypeError, ValueError):
        return default


def _integer(name: str, default: int, lo: int, hi: int) -> int:
    try:
        return min(hi, max(lo, int(os.environ.get(name, default))))
    except (TypeError, ValueError):
        return default


def _defaults() -> dict[str, Any]:
    return {
        "samples": _integer("CLM_DISK_PRESSURE_SAMPLES", 3, 2, 8),
        "interval_s": _number("CLM_DISK_PRESSURE_INTERVAL_SEC", 1.0, 0.1, 5.0),
        "queue_threshold": _number("CLM_DISK_QUEUE_THRESHOLD", 2.0, 0.25, 32.0),
        "latency_ms_threshold": _number("CLM_DISK_LATENCY_MS_THRESHOLD", 25.0, 1.0, 5000.0),
        "busy_pct_threshold": _number("CLM_DISK_BUSY_PCT_THRESHOLD", 90.0, 1.0, 1000.0),
        "recovery_s": _number("CLM_DISK_PRESSURE_RECOVERY_SEC", 120.0, 0.0, 3600.0),
        "boot_stagger_s": _number("CLM_BOOT_WRITER_STAGGER_SEC", 180.0, 0.0, 3600.0),
        "fail_closed": str(os.environ.get("CLM_DISK_PRESSURE_FAIL_CLOSED", "1")).strip().lower() not in {"0", "false", "off"},
    }


def _drive_number(path: Path) -> int | None:
    if os.name != "nt":
        return None
    try:
        import ctypes
        from ctypes import wintypes
        root = str(path.resolve().anchor or path.anchor)
        if not root:
            return None
        k32 = ctypes.windll.kernel32
        # restype/argtypes MUST be declared: without them CreateFileW's HANDLE is
        # truncated to c_int (the same 24.8-day truncation _boot_uptime_s documents
        # for GetTickCount64), and on 64-bit a truncated handle either fails the
        # INVALID_HANDLE_VALUE check or, worse, passes it with a garbage value that
        # DeviceIoControl then feeds the kernel. Declaring them is free and turns a
        # silent truncation into a typed call.
        k32.GetVolumeNameForVolumeMountPointW.restype = wintypes.BOOL
        k32.GetVolumeNameForVolumeMountPointW.argtypes = [wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD]
        k32.CreateFileW.restype = wintypes.HANDLE
        k32.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                                    wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
        k32.DeviceIoControl.restype = wintypes.BOOL
        k32.DeviceIoControl.argtypes = [wintypes.HANDLE, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD,
                                        wintypes.LPVOID, wintypes.DWORD, wintypes.LPVOID, wintypes.LPVOID]
        k32.CloseHandle.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        volume = ctypes.create_unicode_buffer(1024)
        if not k32.GetVolumeNameForVolumeMountPointW(root, volume, len(volume)):
            return None
        handle = k32.CreateFileW(
            volume.value.rstrip("\\"), 0, 3, None, 3, 0, None)
        if handle == wintypes.HANDLE(-1).value:
            return None
        try:
            STORAGE_DEVICE_NUMBER = 0x002D1080
            output = (wintypes.DWORD * 3)()
            returned = wintypes.DWORD()
            if not k32.DeviceIoControl(
                    handle, STORAGE_DEVICE_NUMBER, None, 0, ctypes.byref(output),
                    ctypes.sizeof(output), ctypes.byref(returned), None):
                return None
            return int(output[1])
        finally:
            k32.CloseHandle(handle)
    except Exception:
        return None


class DiskPressureDependencyError(RuntimeError):
    """psutil is absent from THIS interpreter -- a deployment fault.

    Deliberately distinct from physical_disk_counter_unavailable (psutil is
    present, the drive simply has no per-disk row) so the two cannot be read as
    one. Both land in `error`, but only this one means the process is running on
    the wrong python: the 7-day defer storm was produced by
    `(Get-Command python).Source` in the *_runner.ps1 files resolving to a 3.14
    PATH shim with no psutil, while the pinned uv 3.11 had psutil 7.2.2 all
    along -- so installing psutil again would have changed nothing.
    """


def _psutil():
    try:
        import psutil
    except ImportError as exc:
        raise DiskPressureDependencyError("psutil_unavailable:%s" % exc) from exc
    return psutil


def _counter(disk_number: int) -> dict[str, float]:
    row = _psutil().disk_io_counters(perdisk=True).get("PhysicalDrive%d" % disk_number)
    if row is None:
        raise RuntimeError("physical_disk_counter_unavailable")
    return {key: float(getattr(row, key)) for key in (
        "read_count", "write_count", "read_bytes", "write_bytes", "read_time", "write_time")}


def _sample_once(disk_number: int, interval_s: float,
                 counter_fn: Callable[[int], dict[str, float]] = _counter,
                 sleep_fn: Callable[[float], None] = time.sleep) -> dict[str, float | None]:
    before = counter_fn(disk_number)
    tick = time.monotonic()
    sleep_fn(interval_s)
    elapsed = max(0.001, time.monotonic() - tick)
    after = counter_fn(disk_number)
    reads = max(0.0, after["read_count"] - before["read_count"])
    writes = max(0.0, after["write_count"] - before["write_count"])
    read_ms = max(0.0, after["read_time"] - before["read_time"])
    write_ms = max(0.0, after["write_time"] - before["write_time"])
    ops = reads + writes
    busy_ms = read_ms + write_ms
    return {
        "elapsed_s": elapsed,
        "read_ops": reads,
        "write_ops": writes,
        "read_bytes": max(0.0, after["read_bytes"] - before["read_bytes"]),
        "write_bytes": max(0.0, after["write_bytes"] - before["write_bytes"]),
        "avg_read_ms": read_ms / reads if reads else None,
        "avg_write_ms": write_ms / writes if writes else None,
        "avg_latency_ms": busy_ms / ops if ops else 0.0,
        "queue_estimate": busy_ms / (1000.0 * elapsed),
        "busy_pct": busy_ms / (10.0 * elapsed),
    }


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(".%s.%s.tmp" % (path.name, uuid.uuid4().hex))
    temporary.write_text(json.dumps(payload, ensure_ascii=True, allow_nan=False, indent=2), encoding="utf-8")
    try:
        os.replace(temporary, path)
    except OSError:
        # A failed replace must not leak the temp file into the ledger dir: an
        # operator (or a size audit) reading ".disk_pressure_status.json.*.tmp"
        # cannot tell a stale temp from a pending decision. Best-effort unlink,
        # then re-raise so the caller's fail-closed branch still fires.
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _previous(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError, UnicodeError):
        return {}


def disk_pressure_decision(job: str, db_path: str | Path | None = None, *,
                           now: float | None = None,
                           disk_number: int | None = None,
                           sample_fn: Callable[[int, float], dict[str, Any]] | None = None,
                           status_path: Path = STATUS_PATH,
                           evidence_path: Path = DEFERRED_PATH) -> dict[str, Any]:
    cfg = _defaults()
    now = time.time() if now is None else float(now)
    database = Path(db_path or (HOME / "librarian.db"))
    disk_number = _drive_number(database) if disk_number is None else disk_number
    samples: list[dict[str, Any]] = []
    error = ""
    if disk_number is None:
        error = "disk_identity_unavailable"
    else:
        fn = sample_fn or _sample_once
        try:
            samples = [fn(disk_number, float(cfg["interval_s"])) for _ in range(int(cfg["samples"]))]
        except Exception as exc:
            from clm_lib.error_format import err_type_and_tail
            error = err_type_and_tail(exc, 120)
    hits = []
    for sample in samples:
        latency = max(float(sample.get("avg_read_ms") or 0.0),
                      float(sample.get("avg_write_ms") or 0.0),
                      float(sample.get("avg_latency_ms") or 0.0))
        hit = (float(sample.get("queue_estimate") or 0.0) >= float(cfg["queue_threshold"])
               or latency >= float(cfg["latency_ms_threshold"])
               or float(sample.get("busy_pct") or 0.0) >= float(cfg["busy_pct_threshold"]))
        hits.append(hit)
    measured = bool(samples)
    pressure = measured and sum(hits) >= max(2, len(samples) - 1)
    # A missing dependency or an unidentifiable disk is a CONFIGURATION fault,
    # not a disk measurement. Fail-closed still blocks the writer -- that
    # protection is deliberate -- but the decision must SAY it never measured
    # anything, and it must not be laundered into the shared recovery clock
    # below. Measured: a psutil-less capture stamped last_pressure_at every ~5
    # minutes for 7.008 days (3992 of 4015 ledger rows), which forced
    # recovering=True on `metadata`, whose own 3 samples were clean by three
    # orders of magnitude (busy_pct 0.1 vs threshold 90.0). One status file,
    # four jobs: an unmeasured job must never move another job's clock.
    unmeasured = bool(error) and not measured
    if unmeasured and cfg["fail_closed"]:
        pressure = True
    previous = _previous(status_path)
    last_pressure_at = float(previous.get("last_pressure_at") or 0.0)
    if pressure and measured:
        last_pressure_at = now
    recovering = (not pressure and last_pressure_at > 0.0 and
                  now - last_pressure_at < float(cfg["recovery_s"]))
    defer = pressure or recovering
    if not defer:
        reason = "DISK_PRESSURE_CLEAR"
    elif unmeasured:
        reason = UNMEASURED_REASON
    else:
        reason = REASON
    status = {
        "schema_version": 1, "observed_at": now, "job": str(job),
        "database": str(database), "disk_number": disk_number,
        "pressure": pressure, "recovering": recovering,
        "measured": measured, "unmeasured": unmeasured,
        "defer": defer, "reason": reason,
        "error": error or None, "samples": samples, "thresholds": cfg,
        "last_pressure_at": last_pressure_at,
    }
    try:
        _atomic_json(status_path, status)
        if defer:
            with evidence_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(status, ensure_ascii=True, allow_nan=False) + "\n")
    except OSError:
        if cfg["fail_closed"]:
            status.update(defer=True, pressure=True, reason=REASON,
                          error=(status.get("error") or "") + ";evidence_write_failed")
    return status


def _boot_uptime_s(now: float, boot_time_fn: Callable[[], float] | None = None) -> float | None:
    """Seconds since boot, measured WITHOUT importing psutil on Windows.

    WHY the ctypes path exists: this function used to `import psutil` and
    swallow the ImportError, so the one absent module that forces pressure=True
    in disk_pressure_decision (fail-CLOSED) silently DISABLED this gate
    (fail-OPEN) -- two opposite directions out of a single missing dependency,
    measured as 0 BOOT_WRITER_STAGGER_DEFERRED rows in a 4012-row ledger.
    GetTickCount64 removes the dependency instead of picking a direction:
    ctypes ships with CPython, so no venv choice can disable this gate.
    restype MUST be set -- the default c_int truncates the ULONGLONG and turns
    negative once uptime passes 24.8 days, which would silently re-open it.
    An injected boot_time_fn still wins, so tests keep driving this directly.
    """
    if boot_time_fn is not None:
        try:
            return max(0.0, now - float(boot_time_fn()))
        except Exception:
            return None
    if os.name == "nt":
        try:
            import ctypes
            ticks = ctypes.windll.kernel32.GetTickCount64
            ticks.restype = ctypes.c_ulonglong
            return max(0.0, float(ticks()) / 1000.0)
        except Exception:
            pass
    try:
        return max(0.0, now - float(_psutil().boot_time()))
    except Exception:
        return None


def _record_decision(status: dict[str, Any], status_path: Path,
                     evidence_path: Path) -> dict[str, Any]:
    fail_closed = bool(status.get("thresholds", {}).get("fail_closed", True))
    try:
        _atomic_json(status_path, status)
        if status.get("defer"):
            evidence_path.parent.mkdir(parents=True, exist_ok=True)
            with evidence_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(status, ensure_ascii=True, allow_nan=False) + "\n")
    except OSError:
        if fail_closed:
            status.update(defer=True, pressure=True, reason=REASON,
                          error=(status.get("error") or "") + ";evidence_write_failed")
    return status


def writer_admission_decision(job: str, db_path: str | Path | None = None, *,
                              now: float | None = None,
                              boot_time_fn: Callable[[], float] | None = None,
                              disk_number: int | None = None,
                              sample_fn: Callable[[int, float], dict[str, Any]] | None = None,
                              status_path: Path = STATUS_PATH,
                              evidence_path: Path = DEFERRED_PATH) -> dict[str, Any]:
    """Return one durable writer-admission decision.

    Writers are staggered after boot before disk counters are sampled. Once the
    stagger window passes, the normal multi-sample pressure/recovery gate owns
    admission. Unknown boot time does not block forever; disk pressure remains
    fail-closed when configured.
    """
    cfg = _defaults()
    now = time.time() if now is None else float(now)
    slots = {"capture": 0, "distill": 1, "vector": 2, "metadata": 3}
    uptime = _boot_uptime_s(now, boot_time_fn)
    stagger_until = float(cfg["boot_stagger_s"]) + 60.0 * slots.get(str(job), 0)
    if uptime is not None and uptime < stagger_until:
        database = Path(db_path or (HOME / "librarian.db"))
        return _record_decision({
            "schema_version": 1, "observed_at": now, "job": str(job),
            "database": str(database), "disk_number": disk_number,
            "pressure": False, "recovering": False, "defer": True,
            "reason": "BOOT_WRITER_STAGGER_DEFERRED", "error": None,
            "samples": [], "thresholds": cfg, "boot_uptime_s": uptime,
            "stagger_until_s": stagger_until,
        }, status_path, evidence_path)
    return disk_pressure_decision(
        job, db_path, now=now, disk_number=disk_number, sample_fn=sample_fn,
        status_path=status_path, evidence_path=evidence_path)


def admission_reason(job: str, db_path: str | Path | None = None, **kwargs) -> str | None:
    result = writer_admission_decision(job, db_path, **kwargs)
    return str(result["reason"]) if result.get("defer") else None
