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

# Path bootstrap: [Q:P] layout controller/ + ../ledger/ -> them ledger vao sys.path
import sys as _sys
_BD = Path(__file__).parent.resolve()
for _d in (_BD, _BD.parent / "ledger", _BD.parent / "schema"):
    if str(_d) not in _sys.path:
        _sys.path.insert(0, str(_d))

from lease_manager import LeaseManager


# ── helpers ────────────────────────────────────────────────────────────

def _ledger_path(ledger_dir: str, *parts: str) -> Path:
    return Path(ledger_dir).resolve() / "ledger" / os.path.join(*parts)


# ── public API ─────────────────────────────────────────────────────────

def _pid_on_port(port: int = 8188) -> Optional[int]:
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
        return f'"{pid}"' in (out.stdout or "")
    except Exception:
        return False


def teardown_model_server(ledger_dir: str) -> bool:
    """Kill the Qwen llama-server on :8188. Returns True only when the model is
    confirmed dead afterwards.

    Prefers the legacy pid-file contract (``ledger/llama.pid``) when present;
    otherwise falls back to a port-based lookup so a model launched by
    mode_manager / start_llama.bat (which never writes llama.pid) is still
    stopped - the 2026-08-13 silent-miss fix. Only ever targets a process whose
    image is ``llama-server`` on :8188, so BGE (:8089) and the cloud gateway are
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
        # record no pid file; find the :8188 listener instead.
        found = _pid_on_port(8188)
        if found is not None and "llama-server" in _image_name(found):
            pid = found
    if pid is None:
        return False  # nothing llama-ish on :8188
    if _image_name(pid) and "llama-server" not in _image_name(pid):
        return False  # cloud gateway owns :8188 - hands off
    try:
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)],
                       capture_output=True, text=True, timeout=10)
        t0 = time.time()
        while time.time() - t0 < 8:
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
        if cid:
            mgr.rollback_pending(cid)

    # Surviving leases (still on disk) → rollback.
    # Convention: ledger_dir LA thu muc ledger (chua qsleep_state.json + cluster_leases),
    # KHONG nest them 'ledger/' (dong bo voi lease_manager).
    leases_dir = ledger_root / "cluster_leases"
    if leases_dir.is_dir():
        for child in leases_dir.iterdir():
            if child.suffix == ".lease":
                mgr.rollback_pending(child.stem)

    # Preserve model provenance across teardown so shutdown remains auditable.
    state_path = ledger_root / "qsleep_state.json"
    state_path.parent.mkdir(parents=True, exist_ok=True)
    previous = {}
    try:
        previous = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        previous = {}
    shutdown_state = {
        "status": "shutdown",
        "shutdown_at": time.time(),
    }
    for key in ("model_provenance", "model_routing"):
        if isinstance(previous.get(key), dict):
            shutdown_state[key] = previous[key]
    state_path.write_text(
        json.dumps(shutdown_state, ensure_ascii=False),
        encoding="utf-8",
    )

    # Clean lock
    lock_path = ledger_root / "qsleep.lock"
    lock_path.unlink(missing_ok=True)


def gc_orphan_runs(runs_dir: str, max_age_seconds: float = 3600.0,
                   marker: str = "audit_clean.marker") -> Dict[str, Any]:
    """GC cac run dir DANG DO (thieu audit_clean.marker) da cu hon max_age_seconds.

    An toan: run dang chay co mtime moi (dang ghi file) -> tuoi < nguong -> GIU.
    Bo qua thu muc bat dau bang '_' (vd _stale). Xoa han (rmtree).

    Returns {archived: [run_id...], removed: [], kept_recent: n, kept_complete: m}.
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
            continue  # hoan chinh -> giu lam artifact
        try:
            age = now - child.stat().st_mtime
        except OSError:
            continue
        if age < max_age_seconds:
            kept_recent += 1  # qua moi -> co the dang chay -> giu
            continue
        failed_root = runs / "_failed"
        failed_root.mkdir(exist_ok=True)
        dest = failed_root / child.name
        if dest.exists():
            dest = failed_root / ("%s-%d" % (child.name, int(now)))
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
    Returns list cluster_id da reclaim.
    """
    mgr = LeaseManager(ledger_dir)
    reclaimed: List[str] = []
    for lease in mgr.scan_expired_leases():
        cid = lease.get("cluster_id")
        if cid:
            mgr.rollback_pending(cid)
            reclaimed.append(cid)
    return reclaimed


def qwake(ledger_dir: str, kill_model: bool = True) -> bool:
    """Full QSleep shutdown sequence. Returns True when the model was confirmed
    stopped (meaningful only when *kill_model* is True).

    ``closeout_all()`` always runs.  ``teardown_model_server()`` runs
    only when *kill_model* is ``True`` (default).  Pass
    ``kill_model=False`` when HermC should retain the model.
    """
    closeout_all(ledger_dir)
    # GC run dir dang do (runs/ la sibling cua ledger/)
    runs_dir = str(Path(ledger_dir).resolve().parent / "runs")
    gc_orphan_runs(runs_dir)
    if kill_model:
        return teardown_model_server(ledger_dir)
    return False


def main() -> None:
    """CLI entrypoint cho QWake.bat.

    Usage: python qwake.py [ledger_dir] [--keep-model]
      ledger_dir   default = <controller>/../ledger
      --keep-model giu llama-server (chi closeout lease + shutdown state)
    """
    import sys
    default_ledger = str(Path(__file__).parent.resolve().parent / "ledger")
    raw = sys.argv[1:]
    keep = "--keep-model" in raw
    positional = [a for a in raw if not a.startswith("--")]
    ledger_dir = positional[0] if positional else default_ledger
    killed = qwake(ledger_dir, kill_model=not keep)
    print(json.dumps({
        "ok": True, "qwake": "done",
        "ledger_dir": ledger_dir, "model_killed": killed,
        "kill_requested": not keep,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
