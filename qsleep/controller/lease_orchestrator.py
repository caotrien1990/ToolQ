"""QSleep Phase 3 — lease orchestrator with double-process guard + rollback.

Prevents duplicate cluster processing via LeaseManager.
cluster_id is taken DIRECTLY from machine_report (not hashed).
Uses processed_clusters.jsonl for fast skip lookup.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from lease_manager import LeaseManager


PROCESSED_LOG = "processed_clusters.jsonl"
LEASE_TTL = 600  # 10 minutes


# ── Processed log (fast skip) ──────────────────────────────────────────

def _read_processed_set(ledger_dir: str) -> set[str]:
    """Read processed_clusters.jsonl and return set of cluster_ids done."""
    path = Path(ledger_dir) / PROCESSED_LOG
    if not path.exists():
        return set()
    seen: set[str] = set()
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
                cid = entry.get("cluster_id")
                status = entry.get("status")
                if cid and status in (None, "done", "completed"):
                    seen.add(str(cid))
            except json.JSONDecodeError:
                continue
    return seen


def _append_processed(ledger_dir: str, cluster_id: str, status: str,
                      run_id: Optional[str] = None) -> bool:
    """Durably append one completion per run+cluster idempotency key."""
    path = Path(ledger_dir) / PROCESSED_LOG
    path.parent.mkdir(parents=True, exist_ok=True)
    key = "%s:%s" % (run_id or "legacy", cluster_id)
    if path.exists():
        with open(path, "r", encoding="utf-8") as handle:
            for line in handle:
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    continue
                existing = entry.get("idempotency_key")
                if existing == key or (
                    not existing and run_id is None and entry.get("cluster_id") == cluster_id
                    and entry.get("status") == status
                ):
                    return False
    entry = {
        "cluster_id": cluster_id,
        "run_id": run_id,
        "idempotency_key": key,
        "status": status,
        "completed_at": time.time(),
    }
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    return True


# ── Orchestrator ───────────────────────────────────────────────────────

def process_cluster(
    cluster_id: str,
    run_id: str,
    ledger_dir: str,
    process_callback: Optional[Callable[[str, str], None]] = None,
) -> Dict[str, Any]:
    """Process a single cluster with lease-based concurrency guard.

    Steps
    -----
    1. Fast-skip: check processed_clusters.jsonl — if *cluster_id* already
       done, return immediately with status "skipped".
    2. Acquire lease via LeaseManager.  If another worker holds it, block.
    3. Run *process_callback(cluster_id, run_id)* (placeholder).
    4. Release lease with status "done".
    5. Append to processed_clusters.jsonl.

    If release fails (e.g. process crash before release), the caller should
    run :func:`recover_expired_leases` on startup to rollback pending leases.

    Parameters
    ----------
    cluster_id : str
        Cluster ID DIRECTLY from machine_report.  NOT a hash.
    run_id : str
        The run scope ID for this processing cycle.
    ledger_dir : str
        Root directory for lease files and processed log.
    process_callback : callable or None
        Called as ``callback(cluster_id, run_id)``.
        If None, a no-op placeholder is used.

    Returns
    -------
    Dict with keys: cluster_id, run_id, status ("skipped" | "done" | "acquire_failed").
    """
    mgr = LeaseManager(ledger_dir)

    # 1. Fast-skip: already done?
    done_set = _read_processed_set(ledger_dir)
    if cluster_id in done_set:
        return {
            "cluster_id": cluster_id,
            "run_id": run_id,
            "status": "skipped",
        }

    # 2. Acquire lease
    acquired = mgr.acquire(cluster_id, run_id, ttl=LEASE_TTL)
    if not acquired:
        return {
            "cluster_id": cluster_id,
            "run_id": run_id,
            "status": "acquire_failed",
        }

    # 3. Process
    if process_callback is not None:
        process_callback(cluster_id, run_id)

    # 4. Persist completion before releasing the lease. A crash after this
    # append is safe: retry observes the idempotency record and skips.
    _append_processed(ledger_dir, cluster_id, "done", run_id)

    # 5. Release only after durable completion publication.
    mgr.release(cluster_id, status="done", run_id=run_id)

    return {
        "cluster_id": cluster_id,
        "run_id": run_id,
        "status": "done",
    }


def recover_expired_leases(ledger_dir: str) -> List[Dict[str, Any]]:
    """Scan for expired leases and roll them back to pending.

    Call this at orchestrator startup to clean up after any
    previous crash.

    Returns a list of rollback metadata dicts.
    """
    mgr = LeaseManager(ledger_dir)
    expired = mgr.scan_expired_leases()
    rolled: List[Dict[str, Any]] = []
    for lease in expired:
        cid = lease.get("cluster_id", "")
        run_id = lease.get("run_id")
        if not cid or not run_id or lease.get("status") in {"corrupt", "io_error"}:
            continue
        if not mgr.rollback_pending(cid, run_id=run_id, require_expired=True):
            continue
        # Publish rollback only after the observed owner was actually reclaimed.
        _append_processed(ledger_dir, cid, "pending_rollback", run_id)
        rolled.append({
            "cluster_id": cid,
            "previous_status": lease.get("status", "unknown"),
            "action": "rolled_back",
        })
    return rolled
