"""Best-effort process birth time; unknown never proves ownership."""
import ctypes
import math
import os


def process_create_time(pid):
    """Return Unix birth time, or None when identity cannot be inspected."""
    try:
        if isinstance(pid, bool) or int(pid) <= 0:
            return None
        pid = int(pid)
        if os.name != "nt":
            import psutil
            value = psutil.Process(pid).create_time()
        else:
            from ctypes import wintypes
            kernel = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            kernel.OpenProcess.restype = wintypes.HANDLE
            kernel.CloseHandle.argtypes = [wintypes.HANDLE]
            kernel.CloseHandle.restype = wintypes.BOOL
            kernel.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
            kernel.GetProcessTimes.restype = wintypes.BOOL
            handle = kernel.OpenProcess(0x1000, False, pid)
            if not handle:
                return None
            try:
                created, exited, system, user = (wintypes.FILETIME() for _ in range(4))
                if not kernel.GetProcessTimes(handle, ctypes.byref(created),
                                              ctypes.byref(exited), ctypes.byref(system),
                                              ctypes.byref(user)):
                    return None
                ticks = (created.dwHighDateTime << 32) | created.dwLowDateTime
                value = ticks / 10_000_000 - 11_644_473_600
            finally:
                kernel.CloseHandle(handle)
        return value if math.isfinite(value) and value > 0 else None
    except Exception:
        # Missing optional psutil, access denied, PID exit, or unsupported platform.
        return None
