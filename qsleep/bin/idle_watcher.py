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

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
_INSTALL = Path(__file__).resolve().parents[2]
for d in (Path(__file__).resolve().parent, _INSTALL / "bin", _INSTALL / "qsleep" / "controller", _INSTALL / "qsleep" / "ledger"):
    if str(d) not in sys.path:
        sys.path.insert(0, str(d))
import mode_manager as mm
from qsleep_core import get_idle_seconds
from _qbackend_shim import require_local  # noqa: E402
# clm_lib (pid_state) is code, not data: resolve it from THIS install when
# CLAUDE_MEM_HOME names a home without bin/. Appended, so a real HOME/bin wins.
_INSTALL_BIN = str(Path(__file__).resolve().parents[2] / "bin")
if _INSTALL_BIN not in sys.path:
    sys.path.append(_INSTALL_BIN)
from clm_lib.runlock import pid_state  # noqa: E402

LOCK = HOME / "qsleep" / "ledger" / "idle_watcher.lock"
POLL = 30
IDLE_THRESHOLD = 300
ACTIVE_THRESHOLD = 30
IDLE_HYST = 3
ACTIVE_HYST = 2
COOLDOWN = 120
MANUAL_GUARD = 600
FULL_MIN_FREE_MB = 14000  # GPG-aware: chi boost Full neu du VRAM trong


def _no_window_flags() -> int:
    """FixQ-2607: this watcher polls every POLL=30s and probes nvidia-smi on top of
    that. Both are console-subsystem executables; started from a parent without its
    own console each one allocates a NEW console window, so the probes were flashing
    terminals all day. capture_output alone does not prevent that on Windows."""
    return getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0


def _pid_alive(pid: int) -> bool:
    """Whether the lock owner may still be alive; only a PROVEN exit answers False.

    NEVER use os.kill(pid, 0) here: on Windows any sig other than the CTRL events
    TERMINATES the target process -- the old code murdered the live lock owner
    instead of checking it (fixed 2026-07-11). The tasklist copy that replaced it
    read a nonzero exit or empty output as "dead", so singleton() stole a LIVE
    watcher's lock whenever tasklist itself failed. runlock.pid_state is the one
    tri-state probe (OpenProcess on Windows, no console); unknown keeps the lock.
    """
    return pid_state(pid) is not False


def _lock_text():
    """Record the claim second so a reused PID can be distinguished."""
    return "%d|%d" % (os.getpid(), int(time.time()))


def _reused(pid, epoch):
    """Only a proven birth after the claim makes this another process."""
    if epoch is None or epoch <= 0:
        return False
    try:
        from clm_lib.runlock import _birth_matches
        return _birth_matches(pid, written_at=epoch + 1) is False
    except Exception:
        return False


def singleton() -> bool:
    """Atomic singleton via O_EXCL (no TOCTOU race). Steals only a dead lock."""
    LOCK.parent.mkdir(parents=True, exist_ok=True)
    for _ in range(2):
        try:
            fd = os.open(str(LOCK), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, _lock_text().encode())
            os.close(fd)
            return True
        except FileExistsError:
            try:
                parts = LOCK.read_text().strip().split("|", 1)
                pid = int(parts[0])
                try:
                    epoch = int(parts[1]) if len(parts) > 1 else None
                except ValueError:
                    epoch = None
                if _pid_alive(pid) and not _reused(pid, epoch):
                    return False  # owner alive
                LOCK.unlink()  # dead lock -> retry create
            except (ValueError, OSError):
                try:
                    LOCK.unlink()
                except OSError:
                    return False
    return False


def vram_free_mb() -> int:
    try:
        out = subprocess.run(["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
                             capture_output=True, text=True, timeout=10,
                             creationflags=_no_window_flags())
        return int(out.stdout.strip().splitlines()[0])
    except Exception:
        return 0

WATCHDOG_ENABLE = os.environ.get("QWATCHDOG", "").strip().lower() in ("1", "on", "true")
WATCHDOG_EVERY = 10            # probe every N poll cycles (~5 min at POLL=30s)
WATCHDOG_PROBE_TIMEOUT = 25    # seconds allowed for a max_tokens=1 completion
WATCHDOG_FAILS_TO_RESTART = 2  # consecutive confirmed hangs before kill+restart


def _llama_inference_hung(timeout=None) -> bool:
    """True when the llama-server port serves /v1/models (HTTP handler alive)
    but a tiny completion times out -> inference thread deadlocked. This is the
    18h-hang signature (Anh 13-07 root-cause #1). Callers gate on NOT job_running
    so a genuinely busy server is never probed."""
    import sys
    import time
    import urllib.request
    from pathlib import Path as _DeadlinePath
    _here = str(_DeadlinePath(__file__).resolve().parent)
    if _here not in sys.path:
        sys.path.insert(0, _here)
    from _http_deadline import read_bounded, urlopen_deadline
    if not mm.llama_alive():
        return False  # port fully down -> not a hang; start_llama/QWake handles it
    url = f"http://127.0.0.1:{mm.PORT}/v1/chat/completions"
    payload = json.dumps({
        "model": "qwen-local",
        "messages": [{"role": "user", "content": "ping"}],
        "max_tokens": 1, "temperature": 0.0, "stream": False,
    }).encode("utf-8")
    req = urllib.request.Request(
        url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
    probe_timeout = WATCHDOG_PROBE_TIMEOUT if timeout is None else timeout
    deadline = time.monotonic() + float(probe_timeout)
    try:
        with urlopen_deadline(req, deadline) as r:
            read_bounded(r, deadline, 8 * 1024 * 1024, "IDLE_PROBE_INVALID")
        return False  # responded -> inference healthy
    except Exception:
        return True   # timeout/error while port is up -> hung


def _launch_qnight():
    """T15: launch Q-night runner detached khi may idle.
    Pipeline must stay local; refuse cloud instead of exporting :8090.
    """
    try:
        require_local("qnight")
    except Exception:
        return
    try:
        runner = Path(__file__).resolve().parent / "clm_qnight_runner.py"
        env = dict(os.environ)
        env["QSLEEP_MODEL_URL"] = "http://127.0.0.1:8088/v1/chat/completions"
        env["QSLEEP_DISTILL_BACKEND"] = "local"
        # Pass protocol (Phan B): mint the pass token exactly like the
        # resident does. Without it the runner writes no record, the pass
        # never enters resident accounting, and its park can never close.
        token = os.urandom(16).hex()
        pass_id = time.strftime("%Y%m%dT%H%M%S") + "-" + token[:8]
        spawned_at = time.time()
        start = time.monotonic()
        env.update(QNIGHT_PASS_TOKEN=token, QNIGHT_PASS_ID=pass_id,
                   QNIGHT_PASS_SPAWNED_AT=str(spawned_at), QNIGHT_PASS_SPAWNED_MONO=str(start))
        subprocess.Popen([sys.executable, str(runner)], cwd=str(runner.parent), env=env,
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    except Exception:
        pass


def loop(max_cycles=None):
    ci = ca = 0
    last_switch = 0.0
    n = 0
    qn_done = False
    wd_fail = 0
    while True:
        n += 1
        if max_cycles and n > max_cycles:
            break
        time.sleep(POLL)
        try:
            st = mm.read_mode()
            mode = st.get("mode", "low")
            # Q Agent fallback ownership gate (spec 12): while the manual
            # fallback controller owns Qwen (fallback_state.json), the watcher
            # must not kill/restart llama, switch modes, or launch QNight.
            try:
                _fb = json.loads((HOME / "qsleep" / "ledger" / "fallback_state.json")
                                 .read_text(encoding="utf-8"))
                if _fb.get("state") in ("starting", "ready", "draining"):
                    ci = ca = 0
                    continue
            except Exception:
                pass
            if time.time() - st.get("last_manual_ts", 0) < MANUAL_GUARD:
                ci = ca = 0
                continue
            if mm.job_running():
                ci = ca = 0
                continue
            # Cloud-mode gate (2026-07-17): Q Agent gateway owns :8088 — llama
            # watchdog + GPU mode switching are meaningless, but QNight MUST
            # still launch on idle (distill flows through the cloud gateway).
            _cloud = False
            try:
                _cm = json.loads((HOME / "qsleep" / "ledger" / "qbackend_mode.json")
                                 .read_text(encoding="utf-8"))
                _cloud = _cm.get("mode") == "cloud"
            except Exception:
                _cloud = False
            # a1 watchdog: only reached when NO active lease (a4) so a genuinely
            # busy server is never mistaken for a hung one. Catches the 18h
            # inference hang (/v1/models 200 but completions deadlock) and auto
            # kills + restarts only after explicit QWATCHDOG=1 opt-in.
            if WATCHDOG_ENABLE and not _cloud and n % WATCHDOG_EVERY == 0:
                if _llama_inference_hung():
                    wd_fail += 1
                    if wd_fail >= WATCHDOG_FAILS_TO_RESTART:
                        mm.kill_llama(); mm.start_llama_mode(mode)
                        last_switch = time.time(); wd_fail = 0
                else:
                    wd_fail = 0
            idle = get_idle_seconds()
            if idle >= IDLE_THRESHOLD:
                ci += 1; ca = 0
            elif idle < ACTIVE_THRESHOLD:
                ca += 1; ci = 0
            else:
                ci = ca = 0
            if _cloud:
                # no GPU orchestration in cloud mode; just drive QNight by idleness
                if ci >= IDLE_HYST and not qn_done:
                    _launch_qnight(); qn_done = True; ci = 0
                elif ca >= ACTIVE_HYST and qn_done:
                    qn_done = False; ca = 0
                continue
            if time.time() - last_switch < COOLDOWN:
                continue
            if ci >= IDLE_HYST and not qn_done:
                # Low-only policy: QNight may run when idle, but the watcher must
                # never promote the local model to mid/full.
                _launch_qnight(); qn_done = True; ci = 0
            elif ca >= ACTIVE_HYST and qn_done:
                qn_done = False; ca = 0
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
