"""QSleep Phase 3 — lease orchestrator with double-process guard + rollback.

Prevents duplicate cluster processing via LeaseManager.
cluster_id is taken DIRECTLY from machine_report (not hashed).
Uses processed_clusters.jsonl for fast skip lookup.
"""

from __future__ import annotations

import json
import os
import time
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from lease_manager import LeaseManager


PROCESSED_LOG = "processed_clusters.jsonl"
LEASE_TTL = 600  # 10 minutes


# ── Processed log (fast skip) ──────────────────────────────────────────

class _ProcessedIndex:
    """Process-local view of a newline-committed, append-only journal."""
    def __init__(self) -> None:
        self.identity: tuple[int, int] | None = None
        self.size = 0
        self.mtime_ns = 0
        self.offset = 0
        self.done: set[str] = set()
        self.keys: set[tuple[str, str | None]] = set()
        self.legacy: set[tuple[str, str | None]] = set()


_PROCESSED_LOCK = threading.RLock()
_PROCESSED_CACHE: OrderedDict[str, _ProcessedIndex] = OrderedDict()


def _processed_index(ledger_dir: str) -> _ProcessedIndex:
    """Refresh only the committed tail; caller holds _PROCESSED_LOCK.

    Replacement, truncation, or a same-size rewrite invalidates the cache.
    Publishers append complete newline-terminated records; an unfinished tail
    stays unread until the next refresh. No file handle survives this call.
    """
    path = Path(ledger_dir) / PROCESSED_LOG
    key = os.path.normcase(os.path.abspath(path))
    try:
        stream = path.open("rb")
    except FileNotFoundError:
        _PROCESSED_CACHE.pop(key, None)
        return _ProcessedIndex()
    with stream:
        stat = os.fstat(stream.fileno())
        identity = (stat.st_dev, stat.st_ino)
        index = _PROCESSED_CACHE.get(key)
        if (index is None or index.identity != identity or stat.st_size < index.size
                or (stat.st_size == index.size and stat.st_mtime_ns != index.mtime_ns)):
            index = _ProcessedIndex()
        stream.seek(index.offset)
        while stream.tell() < stat.st_size:
            line = stream.readline(stat.st_size - stream.tell())
            if not line.endswith(b"\n"):
                break
            index.offset = stream.tell()
            try:
                entry = json.loads(line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if not isinstance(entry, dict):
                continue
            cid, status = entry.get("cluster_id"), entry.get("status")
            if cid and status in (None, "done", "completed"):
                index.done.add(str(cid))
            receipt_key = entry.get("idempotency_key")
            if (isinstance(receipt_key, str) and receipt_key
                    and (status is None or isinstance(status, str))):
                index.keys.add((receipt_key, status))
            elif cid and (status is None or isinstance(status, str)):
                index.legacy.add((str(cid), status))
        index.identity, index.size, index.mtime_ns = identity, stat.st_size, stat.st_mtime_ns
    _PROCESSED_CACHE[key] = index
    _PROCESSED_CACHE.move_to_end(key)
    while len(_PROCESSED_CACHE) > 8:
        _PROCESSED_CACHE.popitem(last=False)
    return index


def _read_processed_set(ledger_dir: str) -> set[str]:
    """Compatibility snapshot; the per-cluster hot path uses O(1) membership."""
    with _PROCESSED_LOCK:
        return set(_processed_index(ledger_dir).done)


def _is_processed(ledger_dir: str, cluster_id: str) -> bool:
    with _PROCESSED_LOCK:
        return cluster_id in _processed_index(ledger_dir).done


def _append_processed(ledger_dir: str, cluster_id: str, status: str,
                      run_id: Optional[str] = None) -> bool:
    """Durably append each run+cluster status transition once."""
    path = Path(ledger_dir) / PROCESSED_LOG
    path.parent.mkdir(parents=True, exist_ok=True)
    key = "%s:%s" % (run_id or "legacy", cluster_id)
    with _PROCESSED_LOCK:
        index = _processed_index(ledger_dir)
        if (key, status) in index.keys or (run_id is None and (cluster_id, status) in index.legacy):
            return False
        if index.offset != index.size:
            raise RuntimeError("processed journal has an incomplete trailing record")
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
        # Refresh on next lookup, including any external appends in between.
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
    4. Persist the processed receipt, then release the owner's lease.
    5. On callback failure release as failed without publishing completion.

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
    if _is_processed(ledger_dir, cluster_id):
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

    # A callback failure must not hold the cluster until TTL expiry. Release
    # with the owner fence and FAILED status; never publish a done receipt.
    completed = False
    try:
        # A previous owner may publish while this caller waits to acquire.
        if _is_processed(ledger_dir, cluster_id):
            completed = True
            return {"cluster_id": cluster_id, "run_id": run_id, "status": "skipped"}
        if process_callback is not None:
            process_callback(cluster_id, run_id)
        # Persist before release: retry after a crash observes the done receipt.
        _append_processed(ledger_dir, cluster_id, "done", run_id)
        completed = True
    finally:
        mgr.release(cluster_id, status="done" if completed else "failed", run_id=run_id)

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
