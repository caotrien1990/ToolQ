#!/usr/bin/env python3
"""GPU mode manager for the local Qwen llama-server (low only - xem Fix-ZR ben duoi).

Shared by /ops_set_mode (UI) and idle_watcher.py. One llama-server, one VRAM
footprint. Modes map to start_llama.bat env knobs (P4a):
  low  -> CPU_MOE=1        (--cpu-moe, all experts CPU; minimal VRAM, coexist w/ other GPU apps)
Fix-ZR 2026-08-22: docstring nay TRUOC DAY con ghi hai mode khong con ton tai:
  mid  -> N_CPU_MOE=40  va  full -> N_CPU_MOE=10
Ca hai da bi BO CO CHU Y, khong phai thieu sot: MODES chi con {"low": ...},
set_mode() tra MODE_LOCKED_LOW_ONLY cho moi mode != "low", va UI cung hien
"Mid/Full da khoa; ToolQ chi cho phep Low". Docstring la ben sai, nen sua
docstring - KHONG them mid/full tro lai: full (-Ngl 40 / n-cpu-moe 10) ngon
~15.94 GB VRAM, tuc pha thang tran VRAM 2-4 GB cua ToolQ.
Muon mo lai mid/full thi phai nang tran truoc, va phai sua o 3 cho: MODES,
set_mode(), va nhanh N_CPU_MOE trong start_llama.bat (dong 54).
Safety: never switch while a QSleep/BM25 job holds a lease/lock; atomic state
write with fallback=low; verified taskkill.
"""
from __future__ import annotations
import json, os, subprocess, time, urllib.request
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem")))
STATE = HOME / "qsleep" / "ledger" / "mode_state.json"
START_BAT = HOME / "qsleep" / "bin" / "start_llama.bat"
LEDGER = HOME / "qsleep" / "ledger"
PORT = 8088
MODES = {"low": {"CPU_MOE": "1"}}


def read_mode() -> dict:
    try:
        d = json.loads(STATE.read_text(encoding="utf-8"))
        if d.get("mode") in MODES:
            return d
    except Exception:
        pass
    return {"mode": "low", "source": "default", "ts": 0, "last_manual_ts": 0}


def write_mode(mode: str, source: str) -> dict:
    STATE.parent.mkdir(parents=True, exist_ok=True)
    old = read_mode()
    d = {"mode": mode, "source": source, "ts": time.time(),
         "last_manual_ts": time.time() if source == "manual" else old.get("last_manual_ts", 0)}
    tmp = STATE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(d), encoding="utf-8")
    os.replace(tmp, STATE)  # atomic
    return d


def _no_window_flags() -> int:
    """FixQ-2607: netstat/tasklist/taskkill are console binaries. Spawned from a parent
    that has no console of its own (the pythonw services) each call pops a terminal."""
    return getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0


def _proc_name(pid: int | None) -> str:
    """Image name of a pid, or '' when it cannot be determined."""
    if not pid:
        return ""
    try:
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                             capture_output=True, text=True, timeout=10,
                             creationflags=_no_window_flags())
        rows = [r.strip() for r in (out.stdout or "").splitlines() if r.strip()]
        if not rows or not rows[0].startswith('"'):
            return ""
        return rows[0].split('","')[0].strip('"')
    except Exception:
        return ""


def llama_alive() -> bool:
    """True only when :8088 is served by an actual llama-server process.

    Cloud-only (2026-07-24): the Q Agent gateway now owns :8088 and answers /v1/models
    itself, so the old HTTP-only probe reported "llama alive" while no Qwen existed at
    all. Two callers depend on this being honest: set_mode() short-circuits on it, and
    kill_llama() uses the same port to pick its target.
    """
    pid = _llama_pid_on_port(PORT)
    if pid is None or "llama-server" not in _proc_name(pid).lower():
        return False
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{PORT}/v1/models", timeout=3)
        return True
    except Exception:
        return False


def _llama_running_low() -> bool:
    """True when the llama-server on PORT was launched with --cpu-moe.

    Bug A fix (2026-08-13): set_mode('low') used to short-circuit on llama_alive()
    alone, so an instance started WITHOUT --cpu-moe (a leftover full-VRAM launch)
    reported "unchanged" and kept burning VRAM. Verify the actual launch flag.
    """
    pid = _llama_pid_on_port(PORT)
    if pid is None:
        return False
    try:
        out = subprocess.run(
            ["powershell", "-NoProfile", "-Command",
             "(Get-CimInstance Win32_Process -Filter 'ProcessId={}').CommandLine".format(pid)],
            capture_output=True, text=True, timeout=10,
            creationflags=_no_window_flags())
        cmd = (out.stdout or "") + (out.stderr or "")
        return "--cpu-moe" in cmd
    except Exception:
        return False


def _llama_pid_on_port(port: int = PORT) -> int | None:
    """Find the PID listening on the Qwen port (8088).

    Targeted kill by PID avoids killing the bge-m3 embedding server on 8089,
    which shares the same process name 'llama-server.exe'.
    """
    try:
        out = subprocess.run(["netstat", "-ano", "-p", "TCP"],
                             capture_output=True, text=True, timeout=10,
                             creationflags=_no_window_flags())
        for line in (out.stdout or "").splitlines():
            if f":{port} " in line and "LISTENING" in line.upper():
                parts = line.split()
                if parts:
                    try:
                        return int(parts[-1])
                    except ValueError:
                        continue
    except Exception:
        pass
    return None


def _llama_proc_alive(pid: int | None = None) -> bool:
    if pid:
        try:
            out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                                 capture_output=True, text=True, timeout=10,
                                 creationflags=_no_window_flags())
            # H2 fix (2026-07-12 stress-test): exact CSV-quoted PID match, mirroring
            # resident.py — avoids a superstring false-positive (pid 123 matching a
            # "1,234 K" memory column) even though /FI already scopes the query.
            return f'"{pid}"' in (out.stdout or "")
        except Exception:
            return False
    # legacy fallback: any llama-server.exe (broad; only used when pid unknown)
    out = subprocess.run(["tasklist", "/FI", "IMAGENAME eq llama-server.exe", "/FO", "CSV", "/NH"],
                         capture_output=True, text=True, creationflags=_no_window_flags())
    return "llama-server.exe" in (out.stdout or "")


def kill_llama(timeout: float = 8.0) -> bool:
    # Kill by PID on the Qwen port only; never touch bge-m3 (8089).
    pid = _llama_pid_on_port(PORT)
    if pid is None:
        # Nothing listening on 8088 -> nothing to kill. Do NOT broad-kill by image name.
        return True
    owner = _proc_name(pid).lower()
    if owner and "llama-server" not in owner:
        # Cloud-only guard: :8088 now belongs to the Q Agent gateway (pythonw), which
        # also serves :8090 and :8092. Killing it would take the entire cloud path down
        # in order to "restart" a local model that is not even running.
        return True
    subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)], capture_output=True, timeout=10,
                   creationflags=_no_window_flags())
    t0 = time.time()
    while time.time() - t0 < timeout:
        if not _llama_proc_alive(pid):
            return True
        time.sleep(1)
    return not _llama_proc_alive(pid)


def job_running() -> bool:
    """True if a QSleep/BM25 job holds the lock or an active lease (don't switch)."""
    qlock = LEDGER / "qsleep.lock"
    if qlock.exists():
        # a4-followup (2026-08-17): only a lock whose holder PID is ALIVE counts.
        # A qsleep pass killed mid-flight (e.g. the 6h kick_timeout) leaves the
        # lock behind; treating a dead-holder lock as "running" made every later
        # qnight pass skip p2_dedup with job_running:qsleep and fail forever.
        # Self-heal: reclaim the stale lock so the pipeline recovers, same shape
        # as clm_qnight_resident.qsleep_active().
        try:
            _pid = int(json.loads(qlock.read_text(encoding="utf-8")).get("pid") or 0)
        except (OSError, ValueError, json.JSONDecodeError, UnicodeError):
            _pid = 0
        if _pid > 0 and _proc_name(_pid):
            return True
        try:
            qlock.unlink(missing_ok=True)
        except OSError:
            pass
    leases = LEDGER / "cluster_leases"
    if leases.is_dir():
        now = time.time()
        for f in leases.iterdir():
            if f.suffix != ".lease":
                continue
            # a4 fix (Anh 13-07 root-cause #4): only a NON-expired lease counts as a
            # running job. A lease whose ttl elapsed (leased_at+ttl < now) is a
            # crashed/hung remnant; ignoring it lets set_mode / idle_watcher recover
            # instead of dead-locking forever on one stuck .lease file.
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
                leased_at = float(data.get("leased_at", 0.0))
                ttl = float(data.get("ttl", 600))
            except Exception:
                continue  # corrupt/unreadable -> treat as stale, do not block
            if (now - leased_at) < ttl:
                return True
    # Fix-ZS 2026-08-22 (root cause, khong chi don rac): truoc day dong nay chi la
    #     if (LEDGER / "bm25.running").exists(): return True
    # tuc mot pid CHET van chan mai mai. Do that: bm25.running giu pid 6304 da chet,
    # va job_running() tra True lien tuc -> set_mode() tra JOB_RUNNING, qnight khong
    # the resume, ca hai deadlock. qsleep.lock ngay tren da co self-heal theo pid tu
    # a4-followup; bm25.running bi bo sot. Ap cung mot khuon: pid con song thi chan,
    # pid chet thi thu hoi (unlink) de pipeline tu hoi phuc.
    # KHONG dung mtime/TTL: mot lan quet bm25 that co the chay rat lau, nen tuoi file
    # khong noi len dieu gi - chi PID moi la chu so huu dang tin cay.
    bm25 = LEDGER / "bm25.running"
    if bm25.exists():
        try:
            _bpid = int(json.loads(bm25.read_text(encoding="utf-8")).get("pid") or 0)
        except (OSError, ValueError, json.JSONDecodeError, UnicodeError):
            _bpid = 0
        if _bpid > 0 and _proc_name(_bpid):
            return True
        try:
            bm25.unlink(missing_ok=True)
        except OSError:
            pass
    return False


def start_llama_mode(mode: str) -> None:
    """Launch the local Qwen. HARD no-op on a cloud-only install.

    A1: local Qwen is out of the pipeline entirely - generation runs on the LTNAI
    gateway - so any surviving launch path just burns VRAM that BGE-M3 (:8089) needs.
    Two callers could still reach here:
      * clm_wedge_watchdog.py asks for mode "mid", which no longer exists in MODES, so
        MODES.get("mid", {}) returned {} and the server was launched with NO CPU_MOE at
        all - i.e. FULL GPU offload, the largest possible footprint;
      * idle_watcher.py restarts a "hung" llama when its cloud gate is bypassed.
    This is the single Python choke point, so guarding here covers every caller.
    Removing qsleep/ledger/qbackend_cloud.flag re-enables local mode for a real
    local build.
    """
    if _cloud_only():
        try:
            with open(LEDGER / "qnight_resident.log", "a", encoding="utf-8") as fh:
                fh.write("[%s] start_llama_mode(%s) suppressed: cloud-only build, "
                         "VRAM reserved for BGE-M3%s" % (time.strftime("%H:%M:%S"), mode, chr(10)))
        except Exception:
            pass
        return
    env = dict(os.environ)
    for k in ("CPU_MOE", "N_CPU_MOE"):
        env.pop(k, None)
    for k, v in MODES.get(mode, {}).items():
        env[k] = v
    subprocess.Popen(["cmd", "/c", str(START_BAT)], cwd=str(START_BAT.parent), env=env,
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     creationflags=(getattr(subprocess, "CREATE_NO_WINDOW", 0) |
                                    getattr(subprocess, "DETACHED_PROCESS", 0)))


FULL_MIN_FREE_MB = 15000


def _vram_free_mb() -> int:
    try:
        out = subprocess.run(["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
                             capture_output=True, text=True, timeout=10)
        return int(out.stdout.strip().splitlines()[0])
    except Exception:
        return -1


def _cloud_only() -> bool:
    """True when this install runs generation on the cloud gateway and has no Qwen."""
    try:
        return (LEDGER / "qbackend_cloud.flag").exists()
    except Exception:
        return False


def set_mode(mode: str, source: str = "manual", wait_health: float = 60.0) -> dict:
    if mode != "low":
        return {"ok": False, "error_name": "MODE_LOCKED_LOW_ONLY",
                "error": "ToolQ is locked to low mode; mid/full are disabled"}
    if job_running():
        return {"ok": False, "error_name": "JOB_RUNNING", "error": "QSleep/BM25 dang chay; khong doi mode"}
    # Q3-2: on a cloud-only install there is no local Qwen to run. The old path called
    # kill_llama(), launched start_llama.bat against a port the q_agent gateway already
    # owns, waited out wait_health, and returned ok=true/healthy=false - the UI showed a
    # successful mode change for a model that must not exist. Low mode is a cloud
    # resource policy here, so record it and report the gateway health honestly.
    if _cloud_only():
        write_mode("low", source)
        healthy = False
        try:
            with urllib.request.urlopen("http://127.0.0.1:8090/health", timeout=5) as resp:
                healthy = json.loads(resp.read().decode("utf-8", "replace")).get("ok") is True
        except Exception:
            healthy = False
        return {"ok": healthy, "result": "set_mode", "mode": "low", "source": source,
                "healthy": healthy, "cloud_only": True,
                "error_name": "" if healthy else "GATEWAY_UNHEALTHY",
                "error": "" if healthy else "q_agent generation gateway :8090 is not healthy",
                "note": "cloud-only: no local model is started for low mode"}
    if read_mode().get("mode") == "low" and llama_alive():
        if _llama_running_low():
            return {"ok": True, "result": "set_mode", "mode": "low", "source": source,
                    "healthy": True, "unchanged": True}
        # Bug A (2026-08-13): llama alive but NOT running with --cpu-moe (a leftover
        # full-VRAM instance). Fall through to kill + restart so low mode is applied.
    if not kill_llama():
        return {"ok": False, "error_name": "KILL_FAILED", "error": "llama-server.exe khong tat duoc (zombie)"}
    write_mode("low", source)
    start_llama_mode("low")
    t0 = time.time()
    while time.time() - t0 < wait_health:
        if llama_alive():
            return {"ok": True, "result": "set_mode", "mode": "low", "source": source, "healthy": True}
        time.sleep(2)
    return {"ok": True, "result": "set_mode", "mode": "low", "source": source, "healthy": False,
            "note": "started; health pending"}


if __name__ == "__main__":
    import sys
    act = sys.argv[1] if len(sys.argv) > 1 else "status"
    if act == "status":
        print(json.dumps({"mode_state": read_mode(), "llama_alive": llama_alive(),
                          "job_running": job_running()}, ensure_ascii=False))
    elif act == "set":
        print(json.dumps(set_mode(sys.argv[2], "cli"), ensure_ascii=False))
