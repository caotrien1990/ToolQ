#!/usr/bin/env python3
"""Run an explicit low-mode QSleep session while the QNight resident yields.

Run: python clm_qsleep_session.py [--mode low] [--qsleep-max N]
A session owns a short shared pause while the current QNight pass drains,
then releases it before QSleep; its separate gate keeps the resident parked.
Existing or newly replaced user pauses are never cleared.
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bin"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import clm_qnight_runner as runner  # noqa: E402
import mode_manager as mm  # noqa: E402

from qsleep.ledger.session_pause import claim, pause_active, pid_exists, release  # noqa: E402

LED = HOME / "qsleep" / "ledger"
PAUSE = LED / "qnight_pause.json"
SESSION_PAUSE = LED / "qnight_session_pause.json"
RUNNING_FLAGS = ("metadata.running", "dedup.running", "rerank.running", "purge.running")


def _qnight_busy() -> bool:
    """Wait for an already-started pass without treating dead PID files as live."""
    for name in RUNNING_FLAGS:
        flag = LED / name
        if not flag.exists():
            continue
        try:
            pid = int(json.loads(flag.read_text(encoding="utf-8")).get("pid") or 0)
        except (OSError, ValueError, TypeError):
            pid = 0
        if pid <= 0 or pid_exists(pid):
            return True
    state = LED / "qnight_state.json"
    try:
        data = json.loads(state.read_text(encoding="utf-8"))
    except FileNotFoundError:
        data = {}
    except (OSError, ValueError, TypeError):
        return True
    if data.get("running"):
        worker = data.get("current_worker") or {}
        pid = int(worker.get("pid") or data.get("pid") or 0)
        if pid <= 0 or pid_exists(pid):
            return True
    return mm.job_running_snapshot()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="low", choices=["low"])
    ap.add_argument("--qsleep-max", type=int, default=8)
    args = ap.parse_args()
    # A claim left by a hard-killed session is reclaimed; a user pause still refuses.
    if pause_active(PAUSE):
        raise RuntimeError("user QNight pause is active; QSleep session refused")
    owner = claim(SESSION_PAUSE)
    pause_owner = None
    try:
        # The shared pause stops an already-running QNight pass. Keep the
        # resident parked with SESSION_PAUSE after releasing this gate, so
        # run_qsleep_loop and apply_all can run without self-pausing.
        pause_owner = claim(PAUSE)
        for _ in range(60):
            if not _qnight_busy():
                break
            time.sleep(3)
        else:
            raise TimeoutError("QNight did not release its active writer within 180s")
        if not release(PAUSE, pause_owner):
            raise RuntimeError("QNight pause ownership changed; QSleep session refused")
        pause_owner = None
        if pause_active(PAUSE):
            raise RuntimeError("user QNight pause became active; QSleep session refused")
        mode = mm.set_mode(args.mode, "qsleep_session", wait_health=45)
        if not mode.get("ok"):
            raise RuntimeError(f"low mode unavailable: {mode.get('error_name') or mode.get('error')}")
        print(json.dumps({"set_mode": mode}, ensure_ascii=False))
        if pause_active(PAUSE):
            raise RuntimeError("user QNight pause became active; QSleep session refused")
        result = runner.run_qsleep_loop(args.qsleep_max)
        print(json.dumps({"qsleep": result}, ensure_ascii=False))
        return 75 if result.get("paused") else 0 if result.get("ok") else 1
    finally:
        if pause_owner is not None:
            release(PAUSE, pause_owner)
        released = release(SESSION_PAUSE, owner)
        print(json.dumps({"qnight_resident_unpaused": released}))


if __name__ == "__main__":
    raise SystemExit(main())
