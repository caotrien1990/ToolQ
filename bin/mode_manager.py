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

import json
import os
import shlex
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from importlib.util import module_from_spec, spec_from_file_location
_error_path = Path(__file__).resolve().parent / "clm_lib" / "error_format.py"
_error_spec = spec_from_file_location("_toolq_error_format", _error_path)
if _error_spec is None or _error_spec.loader is None:
    raise ImportError(f"cannot load shared error formatter: {_error_path}")
_error_module = module_from_spec(_error_spec)
_error_spec.loader.exec_module(_error_module)
err_type_and_tail = _error_module.err_type_and_tail

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
STATE = HOME / "qsleep" / "ledger" / "mode_state.json"
_INSTALL = Path(__file__).resolve().parents[1]
START_BAT = _INSTALL / "qsleep" / "bin" / "start_llama.bat"
LEDGER = HOME / "qsleep" / "ledger"
PORT = 8088
MODES = {"low": {"CPU_MOE": "1"}}
EXPECTED_MODEL_ID = Path(os.environ.get("TOOLQ_QWEN_MODEL_ID") or os.environ.get("QWEN_MODEL_ID") or "Qwen3.6-35B-A3B-MXFP4_MOE.gguf").name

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


_RUNLOCK = None


def _owner_alive(pid: int, record=None) -> bool:
    """Only proven death or a birth mismatch releases an owner.

    Unknown probes keep the writer guard closed. Claim timestamps bound the
    owner's birth; they are not a TTL. Import lazily to keep this module usable
    by file-path loaders without bin/ on sys.path.
    """
    global _RUNLOCK
    if _RUNLOCK is None:
        try:
            from clm_lib import runlock
        except ImportError:
            import importlib.util
            path = Path(__file__).resolve().parent / "clm_lib" / "runlock.py"
            spec = importlib.util.spec_from_file_location("_mode_manager_runlock", path)
            if spec is None or spec.loader is None:
                raise ImportError(f"Cannot load owner identity matcher: {path}")
            runlock = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(runlock)
        _RUNLOCK = runlock
    rec = record if isinstance(record, dict) else {}
    claimed = rec.get("written_at")
    if claimed is None:
        claimed = rec.get("started")
    if claimed is None:
        claimed = rec.get("started_at")
    return _RUNLOCK.owner_state(pid, rec.get("create_time"), claimed) is not False


def _process_identity(pid: int) -> dict | None:
    """Return a stable owner snapshot or None when PID generation cannot be proved."""
    owner = _proc_name(pid)
    if not owner:
        return None
    script = (
        "$ErrorActionPreference='Stop';"
        f"$p=Get-Process -Id {pid} -ErrorAction Stop;"
        f"$w=Get-CimInstance Win32_Process -Filter \"ProcessId = {pid}\" -ErrorAction Stop;"
        "$o=[ordered]@{started_at=$p.StartTime.ToUniversalTime().ToString('o');"
        "command_line=[string]$w.CommandLine};$o|ConvertTo-Json -Compress"
    )
    try:
        out = subprocess.run(["powershell", "-NoProfile", "-Command", script],
                             capture_output=True, text=True, timeout=10,
                             creationflags=_no_window_flags())
        data = json.loads((out.stdout or "").strip())
        started_at = str(data.get("started_at") or "").strip()
        command_line = str(data.get("command_line") or "").strip()
        if out.returncode != 0 or not started_at or not command_line:
            return None
        return {"pid": int(pid), "name": owner, "started_at": started_at,
                "command_line": command_line}
    except Exception:
        return None


def _command_model_id(command_line: str) -> str:
    try:
        tokens = shlex.split(command_line, posix=False)
    except ValueError:
        return ""
    for index, token in enumerate(tokens[:-1]):
        if token.lower() in ("-m", "--model"):
            value = tokens[index + 1].strip('\"')
            return value.replace("\\", "/").rsplit("/", 1)[-1]
    return ""


def _model_ids(payload: object) -> list[str]:
    if not isinstance(payload, dict):
        return []
    found: list[str] = []
    for key in ("data", "models"):
        rows = payload.get(key)
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            value = row.get("id") or row.get("name") or row.get("model")
            if value and str(value) not in found:
                found.append(str(value))
    return found


def llama_status(timeout: float = 3.0) -> dict:
    """Classify :8088 without collapsing Loading or ambiguous ownership into down."""
    pid = _llama_pid_on_port(PORT)
    base = {"state": "down", "pid": pid, "process_name": "", "started_at": "",
            "generation": "", "expected_model": EXPECTED_MODEL_ID,
            "model_ids": [], "http_status": None, "reason": "NO_LISTENER"}
    if pid is None:
        return base
    ident = _process_identity(pid)
    if ident is None:
        return {**base, "state": "unknown", "reason": "OWNER_UNREADABLE"}
    owner = str(ident.get("name") or "")
    started_at = str(ident.get("started_at") or "")
    command_line = str(ident.get("command_line") or "")
    generation = f"{pid}:{started_at}" if started_at else ""
    base.update(process_name=owner, started_at=started_at, generation=generation,
                command_line=command_line)
    if "llama-server" not in owner.lower():
        return {**base, "state": "foreign", "reason": "FOREIGN_PROCESS"}
    command_model = _command_model_id(command_line)
    base["command_model"] = command_model
    if not command_model:
        return {**base, "state": "unknown", "reason": "MODEL_ID_UNREADABLE"}
    if command_model.casefold() != EXPECTED_MODEL_ID.casefold():
        return {**base, "state": "foreign", "reason": "MODEL_COMMAND_MISMATCH"}

    url = f"http://127.0.0.1:{PORT}/v1/models"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            http_status = int(getattr(resp, "status", 200) or 200)
            raw = resp.read()
        body = raw.decode("utf-8", "replace")
        payload = json.loads(body)
        ids = _model_ids(payload)
        base.update(http_status=http_status, model_ids=ids, body_preview=body[:500])
        if not (200 <= http_status < 300):
            return {**base, "state": "down", "reason": f"HTTP_{http_status}"}
        if EXPECTED_MODEL_ID not in ids:
            return {**base, "state": "foreign", "reason": "MODEL_MISMATCH"}
        return {**base, "state": "ready", "reason": "READY"}
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read().decode("utf-8", "replace")
        except Exception:
            body = ""
        code = int(getattr(exc, "code", 0) or 0)
        base.update(http_status=code, body_preview=body[:500])
        if code == 503 and "loading model" in " ".join(body.lower().split()):
            return {**base, "state": "loading", "reason": "LOADING_MODEL"}
        return {**base, "state": "down",
                "reason": "HTTP_503_NON_LOADING" if code == 503 else f"HTTP_{code or 'ERROR'}"}
    except Exception as exc:
        return {**base, "state": "down", "reason": type(exc).__name__,
                "error": err_type_and_tail(exc, 160)}


def llama_alive() -> bool:
    """Backward-compatible boolean: only an exact, ready model is alive."""
    return llama_status().get("state") == "ready"


def _llama_running_low(status: dict | None = None) -> bool:
    """True only when the verified :8088 generation has --cpu-moe."""
    status = status or llama_status()
    command_line = str(status.get("command_line") or "")
    return status.get("state") == "ready" and "--cpu-moe" in command_line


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
        # A pid that cannot be inspected is NOT a stopped Qwen: the tasklist copy
        # here answered False on any exception, so kill_llama_checked() reported
        # stopped:True for a llama-server it never saw exit.
        return _owner_alive(pid)
    # legacy fallback: any llama-server.exe (broad; only used when pid unknown)
    out = subprocess.run(["tasklist", "/FI", "IMAGENAME eq llama-server.exe", "/FO", "CSV", "/NH"],
                         capture_output=True, text=True, creationflags=_no_window_flags())
    return "llama-server.exe" in (out.stdout or "")


def kill_llama_checked(timeout: float = 8.0, *, expected_pid: int | None = None,
                       expected_generation: str | None = None) -> dict:
    """Stop only the verified Qwen generation; ambiguous ownership fails closed."""
    observed = llama_status()
    state = str(observed.get("state") or "unknown")
    pid = observed.get("pid")
    generation = str(observed.get("generation") or "")
    if pid is None and state == "down":
        return {"ok": True, "result": "not_running", "stopped": False, "service": observed}
    if state == "loading":
        return {"ok": False, "error_name": "MODEL_LOADING",
                "error": "refusing to stop a model that is still loading", "service": observed}
    if state == "foreign":
        return {"ok": False, "error_name": "PORT_FOREIGN_OWNER",
                "error": "refusing to stop a foreign :8088 owner/model", "service": observed}
    if state == "unknown" or not generation:
        return {"ok": False, "error_name": "OWNER_UNKNOWN",
                "error": "refusing to stop :8088 because process ownership/generation is unknown",
                "service": observed}
    if not isinstance(pid, int):
        return {"ok": False, "error_name": "OWNER_UNKNOWN",
                "error": "the verified :8088 owner did not expose an integer PID",
                "service": observed}
    if expected_pid is not None and pid != int(expected_pid):
        return {"ok": False, "error_name": "PROCESS_PID_CHANGED",
                "error": "the :8088 owner PID changed before stop", "service": observed}
    if expected_generation is not None and generation != str(expected_generation):
        return {"ok": False, "error_name": "PROCESS_GENERATION_CHANGED",
                "error": "the :8088 process generation changed before stop", "service": observed}

    # TOCTOU gate: obtain a fresh PID/start-time/model snapshot immediately before taskkill.
    current = llama_status()
    if current.get("state") == "loading":
        return {"ok": False, "error_name": "MODEL_LOADING",
                "error": "model entered loading state before stop", "service": current}
    if (current.get("pid") != pid or str(current.get("generation") or "") != generation):
        return {"ok": False, "error_name": "PROCESS_GENERATION_CHANGED",
                "error": "the :8088 process generation changed during stop validation",
                "service": current}
    owner = str(current.get("process_name") or "").lower()
    if current.get("state") in ("foreign", "unknown") or "llama-server" not in owner:
        return {"ok": False, "error_name": "OWNER_UNKNOWN",
                "error": "the final :8088 owner check did not prove llama-server",
                "service": current}
    try:
        completed = subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)],
                                   capture_output=True, timeout=10,
                                   creationflags=_no_window_flags())
    except Exception as exc:
        return {"ok": False, "error_name": "TASKKILL_FAILED",
                "error": err_type_and_tail(exc, 160), "service": current}
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if not _llama_proc_alive(int(pid)):
            return {"ok": True, "result": "stopped", "stopped": True,
                    "pid": int(pid), "generation": generation}
        time.sleep(1)
    stopped = not _llama_proc_alive(int(pid))
    return {"ok": stopped, "result": "stopped" if stopped else "error",
            "stopped": stopped, "pid": int(pid), "generation": generation,
            "returncode": getattr(completed, "returncode", None),
            "error_name": "" if stopped else "KILL_TIMEOUT",
            "error": "" if stopped else "llama-server.exe did not exit before timeout"}


def kill_llama(timeout: float = 8.0) -> bool:
    """Compatibility wrapper; safe refusal is False, never a fail-open taskkill."""
    return bool(kill_llama_checked(timeout=timeout).get("ok"))


def _job_running(*, cleanup_stale: bool) -> bool:
    """True if a QSleep/BM25 job holds the lock or an active lease (don't switch)."""
    qlock = LEDGER / "qsleep.lock"
    if qlock.exists():
        # a4-followup (2026-08-17): only a lock whose holder PID is ALIVE counts.
        # A qsleep pass killed mid-flight (e.g. the 6h kick_timeout) leaves the
        # lock behind; treating a dead-holder lock as "running" made every later
        # qnight pass skip p2_dedup with job_running:qsleep and fail forever.
        # Self-heal: reclaim the stale lock so the pipeline recovers, same shape
        # as clm_qnight_resident.qsleep_active().
        # #41 follow-up: the record's create_time/written_at also prove a REUSED
        # pid gone; the bare pid probe read the reuser as the live owner.
        try:
            _q = json.loads(qlock.read_text(encoding="utf-8"))
            _pid = int(_q.get("pid") or 0)
        except (OSError, ValueError, AttributeError, TypeError, json.JSONDecodeError, UnicodeError):
            _q, _pid = {}, 0
        if _pid > 0 and _owner_alive(_pid, _q):
            return True
        if cleanup_stale:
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
            # TTL is the legacy fallback. New leases also name PID + birth:
            # a dead pass cannot block resident admission until its last TTL.
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
                expired = _lease_expired(data, now)
            except (ValueError, TypeError, AttributeError):
                continue  # Preserve legacy corrupt-record recovery in acquire().
            except Exception:
                return True  # Unknown IO/probe failure cannot admit a second writer.
            if not expired:
                return True
    # Fix-ZS 2026-08-22 (root cause, khong chi don rac): truoc day dong nay chi la
    #     if (LEDGER / "bm25.running").exists(): return True
    # tuc mot pid CHET van chan mai mai. Do that: bm25.running giu pid 6304 da chet,
    # va job_running() tra True lien tuc -> set_mode() tra JOB_RUNNING, qnight khong
    # the resume, ca hai deadlock. qsleep.lock ngay tren da co self-heal theo pid tu
    # a4-followup; bm25.running bi bo sot. Ap cung mot khuon: pid con song thi chan,
    # pid chet thi thu hoi (unlink) de pipeline tu hoi phuc.
    # KHONG dung mtime/TTL: mot lan quet bm25 that co the chay rat lau, nen tuoi file
    # Birth stamps distinguish the owner from a process that reused its PID.
    bm25 = LEDGER / "bm25.running"
    if bm25.exists():
        try:
            _record = json.loads(bm25.read_text(encoding="utf-8"))
            _record = _record if isinstance(_record, dict) else {}
            _bpid = int(_record.get("pid") or 0)
        except (OSError, ValueError, TypeError, UnicodeError):
            _record, _bpid = {}, 0
        if _bpid > 0 and _owner_alive(_bpid, _record):
            return True
        if cleanup_stale:
            try:
                bm25.unlink(missing_ok=True)
            except OSError:
                pass
    return False


_LEASE_EXPIRY = None


def _lease_expired(data, now):
    """One lease matcher for admission and fenced reclamation."""
    global _LEASE_EXPIRY
    if _LEASE_EXPIRY is None:
        path = _INSTALL / "qsleep" / "ledger" / "lease_manager.py"
        spec = spec_from_file_location("_mode_lease_manager", path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load lease matcher: {path}")
        module = module_from_spec(spec)
        spec.loader.exec_module(module)
        _LEASE_EXPIRY = module.lease_expired
    return _LEASE_EXPIRY(data, now)

def job_running_snapshot() -> bool:
    """Pure read for status/reporting paths; never deletes ledger markers."""
    return _job_running(cleanup_stale=False)


def job_running() -> bool:
    """Operational guard that also reclaims stale qsleep/BM25 PID markers."""
    return _job_running(cleanup_stale=True)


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
                     creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))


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
        from clm_lib.backend_guard import cloud_flag_raised
        return cloud_flag_raised(ledger=LEDGER)
    except Exception:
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

    # A cloud-only install has no local Qwen lifecycle to mutate.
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

    status = llama_status()
    state = str(status.get("state") or "unknown")
    if state == "loading":
        return {"ok": True, "result": "set_mode", "mode": "low", "source": source,
                "healthy": False, "state": "loading", "loading": True,
                "unchanged": True, "service": status,
                "note": "model is already loading; no kill or relaunch"}
    if state in ("foreign", "unknown"):
        error_name = "PORT_FOREIGN_OWNER" if state == "foreign" else "OWNER_UNKNOWN"
        return {"ok": False, "result": "error", "error_name": error_name,
                "error": "refusing mode change because :8088 ownership is not safely verified",
                "state": state, "service": status}
    if state == "ready" and read_mode().get("mode") == "low" and _llama_running_low(status):
        return {"ok": True, "result": "set_mode", "mode": "low", "source": source,
                "healthy": True, "state": "ready", "unchanged": True, "service": status}

    if status.get("pid") is not None:
        stopped = kill_llama_checked(expected_pid=int(status["pid"]),
                                     expected_generation=str(status.get("generation") or ""))
        if not stopped.get("ok"):
            return {"ok": False, "result": "error",
                    "error_name": stopped.get("error_name") or "KILL_FAILED",
                    "error": stopped.get("error") or "llama-server.exe could not be stopped safely",
                    "state": state, "service": status, "kill": stopped}

    write_mode("low", source)
    start_llama_mode("low")
    deadline = time.monotonic() + max(0.0, wait_health)
    last = {"state": "down", "reason": "STARTED_HEALTH_PENDING"}
    while time.monotonic() < deadline:
        last = llama_status()
        current = str(last.get("state") or "unknown")
        if current == "ready":
            return {"ok": True, "result": "set_mode", "mode": "low", "source": source,
                    "healthy": True, "state": "ready", "service": last}
        if current in ("foreign", "unknown"):
            return {"ok": False, "result": "error",
                    "error_name": "PORT_FOREIGN_OWNER" if current == "foreign" else "OWNER_UNKNOWN",
                    "error": "ownership changed while waiting for the local model",
                    "state": current, "service": last}
        time.sleep(2)
    return {"ok": True, "result": "set_mode", "mode": "low", "source": source,
            "healthy": False, "state": str(last.get("state") or "down"),
            "loading": last.get("state") == "loading", "service": last,
            "note": "started; health pending"}


if __name__ == "__main__":
    import sys
    act = sys.argv[1] if len(sys.argv) > 1 else "status"
    if act == "status":
        print(json.dumps({"mode_state": read_mode(), "llama_alive": llama_alive(),
                          "job_running": job_running_snapshot()}, ensure_ascii=False))
    elif act == "set":
        print(json.dumps(set_mode(sys.argv[2], "cli"), ensure_ascii=False))
