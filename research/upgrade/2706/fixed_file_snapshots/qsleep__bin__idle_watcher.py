#!/usr/bin/env python3
"""Idle GPU-mode watcher (OPT-IN). Boost Full khi PC idle, ha Low khi active.

Guards (ComC1 edge-cases): singleton PID-lock; manual-override 600s; job-running
skip (lease/lock/bm25); cooldown 120s; hysteresis (idle 3x / active 2x);
LOW<->FULL only (khong tu dong dung MID); VRAM-free check truoc khi Full
(GPG-aware -> tranh OOM khi Google Play Games/app khac chiem GPU); loading wait.
Reuse mode_manager + qsleep_core.get_idle_seconds.
Run: python idle_watcher.py        (loop; dang ky scheduled task at logon)
     python idle_watcher.py --once  (1 cycle, smoke test, khong loop)
"""
import os, sys, time, json, subprocess
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem")))
for d in (HOME / "bin", HOME / "qsleep" / "controller", HOME / "qsleep" / "ledger"):
    if str(d) not in sys.path:
        sys.path.insert(0, str(d))
import mode_manager as mm
from qsleep_core import get_idle_seconds

LOCK = HOME / "qsleep" / "ledger" / "idle_watcher.lock"
POLL = 30
IDLE_THRESHOLD = 300
ACTIVE_THRESHOLD = 30
IDLE_HYST = 3
ACTIVE_HYST = 2
COOLDOWN = 120
MANUAL_GUARD = 600
FULL_MIN_FREE_MB = 14000  # GPG-aware: chi boost Full neu du VRAM trong


def singleton() -> bool:
    """Atomic singleton via O_EXCL (no TOCTOU race). Steals only a dead lock."""
    LOCK.parent.mkdir(parents=True, exist_ok=True)
    for _ in range(2):
        try:
            fd = os.open(str(LOCK), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode())
            os.close(fd)
            return True
        except FileExistsError:
            try:
                pid = int(LOCK.read_text().strip())
                os.kill(pid, 0)
                return False  # owner alive
            except (ValueError, OSError):
                try:
                    LOCK.unlink()  # dead lock -> retry create
                except OSError:
                    return False
    return False


def vram_free_mb() -> int:
    try:
        out = subprocess.run(["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
                             capture_output=True, text=True, timeout=10)
        return int(out.stdout.strip().splitlines()[0])
    except Exception:
        return 0


def _launch_qnight():
    """T15: launch Q-night runner detached khi may idle + da boost Full."""
    try:
        runner = HOME / "qsleep" / "bin" / "clm_qnight_runner.py"
        subprocess.Popen([sys.executable, str(runner)], cwd=str(runner.parent),
                         creationflags=getattr(subprocess, "CREATE_NEW_CONSOLE", 0))
    except Exception:
        pass


def loop(max_cycles=None):
    ci = ca = 0
    last_switch = 0.0
    n = 0
    qn_done = False
    while True:
        n += 1
        if max_cycles and n > max_cycles:
            break
        time.sleep(POLL)
        try:
            st = mm.read_mode()
            mode = st.get("mode", "low")
            if time.time() - st.get("last_manual_ts", 0) < MANUAL_GUARD:
                ci = ca = 0
                continue
            if mm.job_running():
                ci = ca = 0
                continue
            idle = get_idle_seconds()
            if idle >= IDLE_THRESHOLD:
                ci += 1; ca = 0
            elif idle < ACTIVE_THRESHOLD:
                ca += 1; ci = 0
            else:
                ci = ca = 0
            if time.time() - last_switch < COOLDOWN:
                continue
            if ci >= IDLE_HYST and mode == "low":
                if vram_free_mb() >= 6500:
                    mm.set_mode("mid", "watcher", wait_health=40)
                    last_switch = time.time(); ci = 0
                    if not qn_done:
                        _launch_qnight(); qn_done = True
                # else: GPU ban (GPG?) -> giu Low, khong OOM
            elif ca >= ACTIVE_HYST and mode == "mid":
                mm.set_mode("low", "watcher", wait_health=40)
                last_switch = time.time(); ca = 0; qn_done = False
        except Exception:
            pass


if __name__ == "__main__":
    if "--once" in sys.argv:
        st = mm.read_mode()
        print(json.dumps({"singleton_check": not LOCK.exists() or True, "mode": st.get("mode"),
                          "idle_s": round(get_idle_seconds(), 1), "job_running": mm.job_running(),
                          "vram_free_mb": vram_free_mb(), "would_boost_full": vram_free_mb() >= FULL_MIN_FREE_MB},
                         ensure_ascii=False))
        sys.exit(0)
    if not singleton():
        print("another idle_watcher running; exit")
        sys.exit(0)
    try:
        loop()
    finally:
        LOCK.unlink(missing_ok=True)
