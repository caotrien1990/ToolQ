"""Phase 5 — QWake: teardown, closeout, and cleanup for QSleep.

Stdlib only. Imports LeaseManager from peer module in the same build dir.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

# Path bootstrap: [Q:P] layout controller/ + ../ledger/ -> them ledger vao sys.path;
# qsleep/ itself carries state_io, the one durable writer for ledger state.
import sys as _sys
_BD = Path(__file__).parent.resolve()
for _d in (_BD, _BD.parent, _BD.parent / "ledger", _BD.parent / "schema"):
    if str(_d) not in _sys.path:
        _sys.path.insert(0, str(_d))

from lease_manager import LeaseManager
from state_io import atomic_write_json


# ── helpers ────────────────────────────────────────────────────────────

def _ledger_path(ledger_dir: str, *parts: str) -> Path:
    return Path(ledger_dir).resolve() / "ledger" / os.path.join(*parts)


# ── public API ─────────────────────────────────────────────────────────

def _pid_on_port(port: int = 8088) -> Optional[int]:
    """PID LISTENING on ``port``, or None. Stdlib-only (netstat)."""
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


def _image_name(pid: int) -> str:
    """Lower-cased image name of a PID, or '' when undeterminable."""
    if pid <= 0:
        return ""
    try:
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                             capture_output=True, text=True, timeout=10)
        if out.returncode != 0:
            return ""
        for row in (out.stdout or "").splitlines():
            if row.startswith('"'):
                return row.split('","')[0].strip('"').lower()
    except Exception:
        pass
    return ""


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                             capture_output=True, text=True, timeout=10)
        if out.returncode != 0 or not (out.stdout or "").strip():
            return True  # Inspection failure is not evidence of process exit.
        return f'"{pid}"' in (out.stdout or "")
    except Exception:
        return True  # Same conservative unknown policy as the runlock guard.


def teardown_model_server(ledger_dir: str) -> bool:
    """Kill the Qwen llama-server on :8088. Returns True only when the model is
    confirmed dead afterwards.

    Prefers the legacy pid-file contract (``ledger/llama.pid``) when present;
    otherwise falls back to a port-based lookup so a model launched by
    mode_manager / start_llama.bat (which never writes llama.pid) is still
    stopped - the 2026-08-13 silent-miss fix. Only ever targets a process whose
    image is ``llama-server`` on :8088, so BGE (:8089) and the cloud gateway are
    never touched.
    """
    pid_path = Path(ledger_dir).resolve() / "llama.pid"
    pid = None
    if pid_path.is_file():
        try:
            pid = int(pid_path.read_text(encoding="utf-8").strip())
        except (ValueError, OSError):
            pid_path.unlink(missing_ok=True)
            pid = None
        if pid is not None and not _pid_alive(pid):
            pid = None
    if pid is None:
        # Port fallback: current canonical launchers (mode_manager / start_llama.bat)
        # record no pid file; find the :8088 listener instead.
        found = _pid_on_port(8088)
        if found is not None and "llama-server" in _image_name(found):
            pid = found
    if pid is None:
        return False  # nothing llama-ish on :8088
    image = _image_name(pid)
    if image not in {"llama-server", "llama-server.exe"}:
        return False  # Unknown/foreign image never authorizes termination.
    try:
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)],
                       capture_output=True, text=True, timeout=10)
        t0 = time.monotonic()
        while time.monotonic() - t0 < 8:
            if not _pid_alive(pid):
                break
            time.sleep(1)
        dead = not _pid_alive(pid)
        if dead:
            pid_path.unlink(missing_ok=True)
        return dead
    except (OSError, subprocess.TimeoutExpired):
        return False



def closeout_all(ledger_dir: str) -> None:
    """Close every active (or expired) lease and set shutdown state.

    1. Scan for expired leases via ``LeaseManager.scan_expired_leases()``.
    2. Roll back every surviving lease via ``rollback_pending()``.
    3. Write ``ledger/qsleep_state.json`` with ``status="shutdown"``.
    4. Delete ``qsleep.lock`` if it exists.
    """
    ledger_root = Path(ledger_dir).resolve()
    mgr = LeaseManager(ledger_dir)

    # Expired leases → rollback
    expired = mgr.scan_expired_leases()
    for lease in expired:
        cid = lease.get("cluster_id")
        run_id = lease.get("run_id")
        if cid and run_id and lease.get("status") not in {"corrupt", "io_error"}:
            mgr.rollback_pending(cid, run_id=run_id, require_expired=True)

    # Surviving leases (still on disk) → rollback.
    # Convention: ledger_dir LA thu muc ledger (chua qsleep_state.json + cluster_leases),
    # KHONG nest them 'ledger/' (dong bo voi lease_manager).
    leases_dir = ledger_root / "cluster_leases"
    if leases_dir.is_dir():
        for child in leases_dir.iterdir():
            if child.suffix == ".lease":
                try:
                    observed = mgr._read_lease_unsafe(child.stem)
                except OSError:
                    continue
                if observed is not None:
                    mgr.rollback_pending(child.stem, run_id=observed["run_id"])

    # Preserve model provenance across teardown so shutdown remains auditable.
    state_path = ledger_root / "qsleep_state.json"
    previous = {}
    try:
        previous = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        previous = {}
    if not isinstance(previous, dict):
        previous = {}
    shutdown_state = {
        "status": "shutdown",
        "shutdown_at": time.time(),
    }
    for key in ("model_provenance", "model_routing"):
        if isinstance(previous.get(key), dict):
            shutdown_state[key] = previous[key]
    # kick_safety.should_skip reads this file through read_json, which answers
    # None for a torn file, so a crash mid-write here would open its gate (#114).
    atomic_write_json(state_path, shutdown_state)

    # Clean lock
    lock_path = ledger_root / "qsleep.lock"
    lock_path.unlink(missing_ok=True)


def _read_run_identity(child: Path) -> Optional[Dict[str, Any]]:
    """Merge identity JSON from a run dir. Unreadable => {__unreadable__: True}."""
    merged: Dict[str, Any] = {}
    saw = False
    for name in ("cluster_meta.json", "qsleep_state.json", "state.json"):
        path = child / name
        if not path.is_file():
            continue
        saw = True
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return {"__unreadable__": True}
        if not isinstance(data, dict):
            return {"__unreadable__": True}
        merged.update(data)
    return merged if saw else None


def _parse_ts(value: Any) -> Optional[float]:
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value.strip():
        text = value.strip()
        try:
            return float(text)
        except ValueError:
            pass
        try:
            from datetime import datetime
            return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


_LIVE_STATUSES = frozenset({
    "running", "leased", "qdre1_running", "qdre2_running",
    "qremer_running", "loading",
})


def _foreign_image(pid: int) -> bool:
    """True when PID image is a known recycle host (Chrome/Adobe). Empty = False."""
    try:
        blob = str(_image_name(pid) or "").lower()
    except Exception:
        return False
    if not blob:
        return False
    return (
        "chrome.exe" in blob
        or "msedge.exe" in blob
        or "firefox.exe" in blob
        or "cephtmlengine" in blob
        or blob.endswith(("photoshop.exe", "illustrator.exe", "afterfx.exe", "acrobat.exe"))
    )


def run_dir_liveness(child: Path, now: Optional[float] = None,
                     heartbeat_fresh: float = 3600.0) -> str:
    """Classify a run dir as live / dead / unknown (fail-closed)."""
    if now is None:
        now = time.time()
    ident = _read_run_identity(child)
    if ident is None or ident.get("__unreadable__"):
        return "unknown"
    hb = ident.get("heartbeat_at") or ident.get("updated_at") or ident.get("set_at")
    pid_raw = ident.get("pid")
    pid = None
    if pid_raw is not None and pid_raw != "":
        try:
            pid = int(pid_raw)
        except (TypeError, ValueError):
            return "unknown"
        if pid <= 0:
            pid = None
    if hb is not None:
        ts = _parse_ts(hb)
        if ts is None:
            return "unknown"
        if (now - ts) < float(heartbeat_fresh):
            if pid is None:
                return "live"
            try:
                if _pid_alive(pid):
                    if _foreign_image(pid):
                        return "dead"
                    return "live"
            except Exception:
                return "unknown"
            return "dead"
    if pid is not None:
        try:
            if _pid_alive(pid):
                if _foreign_image(pid):
                    return "dead"
                return "live"
        except Exception:
            return "unknown"
    gen = ident.get("lease_generation")
    if gen is not None and str(gen).strip() != "" and hb is None and pid_raw in (None, ""):
        return "unknown"
    status = str(ident.get("status") or "").lower()
    if ident.get("running") is True or status in _LIVE_STATUSES:
        if hb is None and pid_raw in (None, ""):
            return "unknown"
    return "dead"


def gc_orphan_runs(runs_dir: str, max_age_seconds: float = 3600.0,
                   marker: str = "audit_clean.marker") -> Dict[str, Any]:
    """GC incomplete run dirs older than max_age_seconds.

    Fail-closed: keep if heartbeat/PID/lease generation says live or unknown.
    Recheck identity immediately before any move. Tests must mock shutil.move.
    """
    runs = Path(runs_dir)
    archived: List[str] = []
    kept_recent = 0
    kept_complete = 0
    if not runs.is_dir():
        return {"archived": [], "removed": [], "kept_recent": 0, "kept_complete": 0}
    now = time.time()
    for child in runs.iterdir():
        if not child.is_dir() or child.name.startswith("_"):
            continue
        if (child / marker).is_file():
            kept_complete += 1
            continue
        try:
            age = now - child.stat().st_mtime
        except OSError:
            continue
        if age < max_age_seconds:
            kept_recent += 1
            continue
        if run_dir_liveness(child, now, heartbeat_fresh=max_age_seconds) != "dead":
            kept_recent += 1
            continue
        failed_root = runs / "_failed"
        failed_root.mkdir(exist_ok=True)
        dest = failed_root / child.name
        if dest.exists():
            dest = failed_root / ("%s-%d" % (child.name, int(now)))
        if run_dir_liveness(child, time.time(), heartbeat_fresh=max_age_seconds) != "dead":
            kept_recent += 1
            continue
        try:
            shutil.move(str(child), str(dest))
            archived.append(dest.name)
        except Exception:
            kept_recent += 1
    return {"archived": archived, "removed": [], "kept_recent": kept_recent,
            "kept_complete": kept_complete}


def reclaim_expired_leases(ledger_dir: str) -> List[str]:
    """Rollback moi lease da het TTL -> pending (housekeeping luc khoi dong).

    KHONG dung lease con song (chua het TTL) -> an toan voi run dang chay.
    Snapshot run_id + leased_at/ttl from scan; rollback only that owner.
    A lease acquired between scan and rollback MUST survive.
    Returns list cluster_id da reclaim.
    """
    mgr = LeaseManager(ledger_dir)
    reclaimed: List[str] = []
    for lease in mgr.scan_expired_leases():
        cid = lease.get("cluster_id")
        if not cid:
            continue
        snapshot_run = lease.get("run_id")
        # Owner fence + TTL recheck: a new acquire on the same cid
        # between scan and rollback keeps a different run_id / fresh TTL.
        if mgr.rollback_pending(cid, run_id=snapshot_run, require_expired=True):
            reclaimed.append(cid)
    return reclaimed


_QNIGHT_RUNNING_FLAGS = (
    "metadata.running", "dedup.running", "rerank.running",
    "purge.running", "embed.running", "bm25.running",
)


def _ensure_qnight_pause(ledger_dir: str) -> None:
    """Publish a complete pause file without replacing an existing user pause."""
    import tempfile

    path = Path(ledger_dir).resolve() / "qnight_pause.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="\n", dir=path.parent,
            prefix=".qnight_pause.", suffix=".tmp", delete=False,
        ) as handle:
            temp_path = Path(handle.name)
            json.dump({"paused_at": time.time(), "source": "qwake_cli"}, handle)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temp_path, path)
        except FileExistsError:
            if not path.is_file():
                raise OSError("QNight pause path is not a file")
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)


_OWNER_IDENTITY = None


def _writer_owner_alive(pid: int, record: Dict[str, Any]) -> bool:
    """A dead/reused owner is gone; an unprovable birth still blocks drain."""
    global _OWNER_IDENTITY
    if pid <= 0:
        return True
    if not _pid_alive(pid):
        return False
    try:
        if _OWNER_IDENTITY is None:
            import importlib.util
            path = Path(__file__).resolve().parents[2] / "bin" / "clm_lib" / "runlock.py"
            spec = importlib.util.spec_from_file_location("_qwake_owner_identity", path)
            if spec is None or spec.loader is None:
                return True
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            _OWNER_IDENTITY = module
        claimed = record.get("written_at")
        if claimed is None:
            claimed = record.get("started")
        if claimed is None:
            claimed = record.get("started_at")
        return _OWNER_IDENTITY._birth_matches(pid, record.get("create_time"), claimed) is not False
    except Exception:
        return True


def _quiescence_blockers(ledger_dir: str | Path) -> List[str]:
    """Return live or unverified writers; stale locks with dead PIDs do not block."""
    ledger = Path(ledger_dir).resolve()
    blockers: List[str] = []

    def live_or_unknown(path: Path, *, runlock: bool = False) -> bool:
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return False
        except (OSError, UnicodeError):
            return True
        try:
            if runlock:
                parts = raw.split("|", 1)
                record: Dict[str, Any] = {"pid": parts[0]}
                if len(parts) > 1:
                    try:
                        epoch = int(parts[1])
                        if epoch > 0:
                            record["written_at"] = epoch + 1
                    except ValueError:
                        pass  # A malformed stamp proves nothing about birth.
            else:
                record = json.loads(raw)
            if not isinstance(record, dict) or isinstance(record.get("pid"), bool):
                return True
            pid = int(record["pid"])
        except (ValueError, TypeError, KeyError):
            return True
        return _writer_owner_alive(pid, record)

    runlock = ledger.parents[1] / "locks" / "q_runlock_qnight.lock"
    if live_or_unknown(runlock, runlock=True):
        blockers.append("qnight_runlock")
    for name in _QNIGHT_RUNNING_FLAGS + ("qsleep.lock", "qnight_session_pause.json"):
        if live_or_unknown(ledger / name):
            blockers.append(name)
    state_path = ledger / "qnight_state.json"
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        state = {}
    except (OSError, ValueError, TypeError, UnicodeError):
        blockers.append("qnight_state.json")
        state = {}
    if not isinstance(state, dict):
        blockers.append("qnight_state.json")
    elif state.get("running"):
        worker = state.get("current_worker")
        if not isinstance(worker, dict):
            worker = {}
        record = worker if worker.get("pid") else state
        try:
            raw_pid = record.get("pid")
            pid = 0 if isinstance(raw_pid, bool) else int(raw_pid or 0)
        except (ValueError, TypeError):
            pid = 0
        if _writer_owner_alive(pid, record):
            blockers.append("qnight_state.json")
    return blockers


def _wait_for_quiescence(
    ledger_dir: str | Path, *, timeout_seconds: float = 180.0,
    poll_seconds: float = 1.0,
) -> None:
    """A signal alone is not proof that the current writer has exited."""
    ledger = Path(ledger_dir).resolve()
    pause = ledger / "qnight_pause.json"
    deadline = time.monotonic() + timeout_seconds
    while True:
        if not pause.is_file():
            raise RuntimeError("QNight pause disappeared before QWake teardown")
        blockers = _quiescence_blockers(ledger)
        if not blockers:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError("QNight writer did not quiesce: " + ", ".join(blockers))
        time.sleep(min(poll_seconds, max(0.0, deadline - time.monotonic())))


def qwake(ledger_dir: str, kill_model: bool = True) -> bool:
    """Pause and drain QNight/QSleep writers before lease and model teardown.

    Raises when the pause cannot be published or a writer remains active.
    """
    _ensure_qnight_pause(ledger_dir)
    _wait_for_quiescence(ledger_dir)
    closeout_all(ledger_dir)
    runs_dir = str(Path(ledger_dir).resolve().parent / "runs")
    gc_orphan_runs(runs_dir)
    if kill_model:
        return teardown_model_server(ledger_dir)
    return False


def main() -> None:
    """CLI entrypoint for QWake.bat; report a failed fence with nonzero exit."""
    import sys
    default_ledger = str(Path(__file__).parent.resolve().parent / "ledger")
    raw = sys.argv[1:]
    keep = "--keep-model" in raw
    positional = [a for a in raw if not a.startswith("--")]
    ledger_dir = positional[0] if positional else default_ledger
    try:
        killed = qwake(ledger_dir, kill_model=not keep)
    except (OSError, RuntimeError, TimeoutError) as exc:
        print(json.dumps({
            "ok": False, "qwake": "blocked", "ledger_dir": ledger_dir,
            "error_name": "QWAKE_QUIESCENCE_FAILED", "error": str(exc),
            "teardown_complete": False,
        }, ensure_ascii=False))
        raise SystemExit(75) from exc
    print(json.dumps({
        "ok": True, "qwake": "done",
        "ledger_dir": ledger_dir, "model_killed": killed,
        "kill_requested": not keep, "teardown_complete": True,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
