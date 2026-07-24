#!/usr/bin/env python3
"""GPU mode manager for the local Qwen llama-server (low/mid/full).

Shared by /ops_set_mode (UI) and idle_watcher.py. One llama-server, one VRAM
footprint. Modes map to start_llama.bat env knobs (P4a):
  low  -> CPU_MOE=1        (--cpu-moe, all experts CPU; minimal VRAM, coexist w/ other GPU apps)
  mid  -> N_CPU_MOE=40     (--n-cpu-moe 40; mid VRAM)
  full -> N_CPU_MOE=10     (--n-cpu-moe 10; Qwen3.6-35B ~16GB ~ GPU 16GB so partial offload, NOT full ngl99)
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


def llama_alive() -> bool:
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{PORT}/v1/models", timeout=3)
        return True
    except Exception:
        return False


def _llama_pid_on_port(port: int = PORT) -> int | None:
    """Find the PID listening on the Qwen port (8088).

    Targeted kill by PID avoids killing the bge-m3 embedding server on 8089,
    which shares the same process name 'llama-server.exe'.
    """
    try:
        out = subprocess.run(["netstat", "-ano", "-p", "TCP"],
                             capture_output=True, text=True, timeout=10)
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
                                 capture_output=True, text=True, timeout=10)
            # H2 fix (2026-07-12 stress-test): exact CSV-quoted PID match, mirroring
            # resident.py — avoids a superstring false-positive (pid 123 matching a
            # "1,234 K" memory column) even though /FI already scopes the query.
            return f'"{pid}"' in (out.stdout or "")
        except Exception:
            return False
    # legacy fallback: any llama-server.exe (broad; only used when pid unknown)
    out = subprocess.run(["tasklist", "/FI", "IMAGENAME eq llama-server.exe", "/FO", "CSV", "/NH"],
                         capture_output=True, text=True)
    return "llama-server.exe" in (out.stdout or "")


def kill_llama(timeout: float = 8.0) -> bool:
    # Kill by PID on the Qwen port only; never touch bge-m3 (8089).
    pid = _llama_pid_on_port(PORT)
    if pid is None:
        # Nothing listening on 8088 -> nothing to kill. Do NOT broad-kill by image name.
        return True
    subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)], capture_output=True, timeout=10)
    t0 = time.time()
    while time.time() - t0 < timeout:
        if not _llama_proc_alive(pid):
            return True
        time.sleep(1)
    return not _llama_proc_alive(pid)


def job_running() -> bool:
    """True if a QSleep/BM25 job holds the lock or an active lease (don't switch)."""
    if (LEDGER / "qsleep.lock").exists():
        return True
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
    if (LEDGER / "bm25.running").exists():
        return True
    return False


def start_llama_mode(mode: str) -> None:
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


def set_mode(mode: str, source: str = "manual", wait_health: float = 60.0) -> dict:
    if mode != "low":
        return {"ok": False, "error_name": "MODE_LOCKED_LOW_ONLY",
                "error": "ToolQ is locked to low mode; mid/full are disabled"}
    if job_running():
        return {"ok": False, "error_name": "JOB_RUNNING", "error": "QSleep/BM25 dang chay; khong doi mode"}
    if read_mode().get("mode") == "low" and llama_alive():
        return {"ok": True, "result": "set_mode", "mode": "low", "source": source,
                "healthy": True, "unchanged": True}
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
