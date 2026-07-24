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

def teardown_model_server(ledger_dir: str) -> bool:
    """Kill llama-server iff QSleep owns it (pid file exists).

    Reads ``ledger/llama.pid``, sends ``taskkill /F /PID``, deletes
    the pid file.  Returns ``True`` if a pid file was actually found and
    a kill was attempted.  No-op (returns ``False``) when the pid file
    is absent — HermC started the model, not us.
    """
    # ledger_dir LA thu muc ledger (dong bo closeout_all/lease_manager/start_llama.bat);
    # KHONG nest them 'ledger/' (bug cu lam teardown khong tim thay llama.pid).
    pid_path = Path(ledger_dir).resolve() / "llama.pid"
    if not pid_path.is_file():
        return False  # HermC owns it — hands off

    try:
        raw = pid_path.read_text(encoding="utf-8").strip()
        pid = int(raw)
        res = subprocess.run(
            ["taskkill", "/F", "/PID", str(pid)],
            capture_output=True, text=True, timeout=10,
        )
        output = ((res.stdout or "") + "\n" + (res.stderr or "")).lower()
        if res.returncode == 0 or "not found" in output or "not running" in output:
            pid_path.unlink(missing_ok=True)
            return True
        return False
    except ValueError:
        pid_path.unlink(missing_ok=True)
        return False
    except (OSError, subprocess.TimeoutExpired):
        return False

    return True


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

    # Write shutdown state
    state_path = ledger_root / "qsleep_state.json"
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(
        json.dumps({
            "status": "shutdown",
            "shutdown_at": time.time(),
        }, ensure_ascii=False),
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


def qwake(ledger_dir: str, kill_model: bool = True) -> None:
    """Full QSleep shutdown sequence.

    ``closeout_all()`` always runs.  ``teardown_model_server()`` runs
    only when *kill_model* is ``True`` (default).  Pass
    ``kill_model=False`` when HermC should retain the model.
    """
    closeout_all(ledger_dir)
    # GC run dir dang do (runs/ la sibling cua ledger/)
    runs_dir = str(Path(ledger_dir).resolve().parent / "runs")
    gc_orphan_runs(runs_dir)
    if kill_model:
        teardown_model_server(ledger_dir)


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
    qwake(ledger_dir, kill_model=not keep)
    print(json.dumps({
        "ok": True, "qwake": "done",
        "ledger_dir": ledger_dir, "model_killed": not keep,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
