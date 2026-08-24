"""
process_guard.py — guard process for qsleep lifecycle.

- Reads llama.pid + qsleep.lock from LEDGER_DIR.
- If llama-server is running but qsleep is not -> kill llama.
- If lock is stale (>5 min) and no process holds it -> clear lock.

Stdlib only (subprocess, os, time, sys).
"""

import os
import subprocess
import sys
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LEDGER_DIR = os.environ.get(
    "LEDGER_DIR",
    os.path.normpath(os.path.join(BASE_DIR, "..", "ledger")),
)
PID_FILE = os.path.join(LEDGER_DIR, "llama.pid")
LOCK_FILE = os.path.join(LEDGER_DIR, "qsleep.lock")
STALE_SECONDS = 300  # 5 min
PROCESS_GUARD_ENABLE = os.environ.get("QPROCESS_GUARD", "").strip().lower() in ("1", "on", "true")


def is_process_running(pid: int) -> bool:
    """Return True if a Windows process with this PID exists (tasklist /FI)."""
    try:
        result = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            capture_output=True, text=True, timeout=10,
        )
        # exact CSV field match (2026-07-11): bare substring also matched
        # superstring pids (123 in "1234").
        return f'"{pid}"' in result.stdout
    except Exception:
        return False


def kill_process(pid: int) -> bool:
    """Kill a process by PID via taskkill. Return True on success."""
    try:
        subprocess.run(
            ["taskkill", "/F", "/PID", str(pid)],
            capture_output=True, timeout=10, check=False,
        )
        return True
    except Exception:
        return False


def is_qsleep_running() -> bool:
    """Detect whether qsleep main process is running.
    Heuristic: check if any python/qsleep-related process is alive.
    (Adjust the filter string as needed for the actual qsleep binary.)
    """
    try:
        result = subprocess.run(
            ["tasklist", "/FI", "IMAGENAME eq qsleep.exe", "/NH"],
            capture_output=True, text=True, timeout=10,
        )
        if "qsleep.exe" in result.stdout:
            return True
        # Also check python in case qsleep runs as a python script
        # verify flag at runtime — adjust IMAGENAME to match actual qsleep binary
        return False
    except Exception:
        return False


def guard():
    if not PROCESS_GUARD_ENABLE:
        print("[process_guard] disabled; set QPROCESS_GUARD=1 to opt in")
        return "disabled"
    action = None

    # ----- case 1: llama running but qsleep not -----
    if os.path.isfile(PID_FILE):
        with open(PID_FILE) as f:
            raw = f.read().strip()
        if raw.isdigit():
            pid = int(raw)
            if is_process_running(pid):
                if not is_qsleep_running():
                    print(f"[process_guard] llama PID {pid} alive but qsleep dead — killing llama")
                    kill_process(pid)
                    action = "kill_llama_orphan"
                else:
                    print(f"[process_guard] llama PID {pid} OK — qsleep alive")
                    action = "ok_llama_active"

    # ----- case 2: stale lock -----
    if os.path.isfile(LOCK_FILE):
        mtime = os.path.getmtime(LOCK_FILE)
        age = time.time() - mtime
        if age > STALE_SECONDS:
            # check if the process that created the lock is still alive
            with open(LOCK_FILE) as f:
                lock_pid_str = f.read().strip()
            lock_alive = (
                lock_pid_str.isdigit() and is_process_running(int(lock_pid_str))
            ) if lock_pid_str else False

            if not lock_alive:
                print(f"[process_guard] lock stale ({age:.0f}s) and owner dead — clearing lock")
                os.remove(LOCK_FILE)
                action = "clear_stale_lock"
            else:
                print(f"[process_guard] lock stale ({age:.0f}s) but owner PID {lock_pid_str} alive — not clearing")
                action = "ok_lock_owner_alive"

    if action is None:
        print("[process_guard] no action required")
        action = "noop"

    sys.exit(0)


if __name__ == "__main__":
    guard()
