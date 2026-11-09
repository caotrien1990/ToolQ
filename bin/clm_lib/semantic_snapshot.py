"""API-owned exact snapshot. Read workers borrow one shared mapping, never build it."""
from __future__ import annotations

import atexit
import json
import logging
from dataclasses import dataclass
from multiprocessing.shared_memory import SharedMemory
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any

import numpy as np

from clm_lib.semantic_epoch import read_token

_DIM = 1024
_ROW_BYTES = _DIM * 4 + 32
_OFFER: dict[str, Any] | None = None
_EVENT_LOCK = threading.Lock()


def _lifecycle_event(key, serial, event, **values) -> None:
    """Bounded per-process journal; no vector content, SQL or query text."""
    try:
        folder = Path(key[0]).parent / "logs" / "semantic_snapshot"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / (str(os.getpid()) + ".jsonl")
        payload = dict(event=event, ts=time.time(), pid=os.getpid(),
                       serial=serial, model=key[1], **values)
        with _EVENT_LOCK:
            if path.exists() and path.stat().st_size > 2 * 1024 * 1024:
                os.replace(path, path.with_suffix(".jsonl.1"))
            with path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(payload, ensure_ascii=True) + "\n")
    except OSError:
        logging.getLogger(__name__).warning("semantic_snapshot_event_write_failed", exc_info=True)


def _setting(name: str, default: float, low: float, high: float) -> float:
    try:
        value = float(os.environ.get(name, str(default)))
        return value if low <= value <= high else default
    except ValueError:
        return default


def _views(shm: SharedMemory, capacity: int):
    matrix = np.ndarray((capacity, _DIM), np.float32, buffer=shm.buf)
    ids = np.ndarray((capacity,), np.int64, buffer=shm.buf, offset=capacity * _DIM * 4)
    pids = np.ndarray((capacity,), np.int64, buffer=shm.buf, offset=capacity * (_DIM * 4 + 8))
    return matrix, ids, pids


def _source_views(shm: SharedMemory, capacity: int):
    """Private reuse proof: ordered vector IDs and committed row generations."""
    source_ids = np.ndarray((capacity,), np.int64, buffer=shm.buf,
                            offset=capacity * (_DIM * 4 + 16))
    revisions = np.ndarray((capacity,), np.int64, buffer=shm.buf,
                           offset=capacity * (_DIM * 4 + 24))
    return source_ids, revisions


@dataclass(eq=False)
class _Allocation:
    shm: SharedMemory
    capacity: int
    count: int
    token: tuple
    model: str
    refs: int = 0

    def descriptor(self) -> dict:
        return {"name": self.shm.name, "capacity": self.capacity, "count": self.count,
                "token": list(self.token), "model": self.model, "dim": _DIM}

    def close(self) -> None:
        self.shm.close()
        self.shm.unlink()


class Lease:
    def __init__(self, owner: SnapshotManager, allocation: _Allocation | None, status: str):
        self.owner = owner
        self.allocation = allocation
        self.payload = {"status": status, "ready": allocation.descriptor() if allocation else None}

    def close(self) -> None:
        if self.allocation is not None:
            allocation, self.allocation = self.allocation, None
            self.owner.release(allocation)


def _unarmed_bg_refresh() -> dict:
    """D9 health block for a manager whose loop has not armed yet (no
    offer() served): every key present, age fields null, state
    "unarmed"; config mirrors the loop constructor's effective
    settings so the closed D11 row-0 catalog holds before arm too."""
    return {
        "enabled": os.environ.get(
            "CLM_SEM_SNAPSHOT_BG_REFRESH_ENABLED", "1") != "0",
        "armed": False,
        "alive": False,
        "last_tick_age_s": None,
        "state": "unarmed",
        "state_since_s": None,
        "disabled_reason": "none",
        "latched": False,
        "latched_source": "none",
        "latch_error": None,
        "latch_raw": "absent",
        "latch_transitions_last_hour": 0,
        "not_current_for_s": None,
        "last_attempt_age_s": None,
        "consecutive_revision_aborts": 0,
        "attempts_last_hour_p": 0,
        "attempts_last_hour_u": 0,
        "recovery_probe_available": True,
        "next_budget_release_s": None,
        "ledger_persistence": "persisted",
        "ledger_last_drop_reason": "none",
        "unconfirmed_publishes_last_hour": 0,
        "probe_errors": 0,
        "last_probe_age_s": None,
        "probe_blind_for_s": None,
        "contract_check": "not_run",
        "contract_check_age_s": None,
        "waiting_contract_via": "none",
        "contract_wait_for_s": None,
        "paused_observed": False,
        "config": {
            "tick_s": _setting("CLM_SEM_SNAPSHOT_BG_TICK_SEC", 15, 5, 100),
            "quiet_s": _setting("CLM_SEM_SNAPSHOT_BG_QUIET_SEC", 120, 30, 900),
            "max_wait_s": _setting("CLM_SEM_SNAPSHOT_BG_MAX_WAIT_SEC",
                                   900, 300, 3600),
            "budget_p_per_hour": _BG_P_CAP,
            "budget_u_per_hour": _BG_U_CAP,
            "load_sec": _setting("CLM_SEM_SNAPSHOT_LOAD_SEC", 600, 1, 1800),
            "latch_path": None,
        },
    }


class SnapshotManager:
    """Single-flight loader; steady-state corpus only, bounded retries under ingest."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.ready: _Allocation | None = None
        self.retired: list[_Allocation] = []
        self.thread: threading.Thread | None = None
        self.desired: tuple[str, str] | None = None
        self.serial = 0
        self.status = "cold"
        self.retry_after = 0.0
        self.building_bytes = 0
        self.loads = 0
        self.failures = 0
        self.build_attempts = 0
        self.revision_aborts = 0
        self.last_error = ""
        self.observed_token: tuple | None = None
        self.epoch_changes: list[float] = []
        self.last_build: dict[str, Any] = {}
        self.bg_loop: Any = None
        self._bg_verdict_sink: Any = None
        self._bg_sink_thread: Any = None

    def _retire(self) -> None:
        previous, self.ready = self.ready, None
        if previous is not None:
            if previous.refs:
                self.retired.append(previous)
            else:
                previous.close()

    def release(self, allocation: _Allocation) -> None:
        with self.lock:
            allocation.refs -= 1
            if allocation.refs == 0 and allocation in self.retired:
                self.retired.remove(allocation)
                allocation.close()

    def readiness(self, conn, model: str) -> dict:
        """Read-only health proof; never triggers a build or reads vector BLOBs."""
        token = read_token(conn)
        with self.lock:
            current = bool(not self.stop.is_set() and token is not None
                           and self.ready is not None and self.ready.token == token
                           and self.ready.model == model)
            result = {"current": current, "status": self.status,
                    "contract_present": token is not None, "last_error": self.last_error,
                    "failures": self.failures, "revision_aborts": self.revision_aborts,
                    "retry_after_s": max(0., self.retry_after - time.monotonic()),
                    "rows": self.ready.count if self.ready is not None else None,
                    "last_build": dict(self.last_build),
                    "build_attempts": self.build_attempts, "loads": self.loads,
                    "db_revision": token[-1] if token is not None else None,
                    "ready_revision": (self.ready.token[-1]
                                       if self.ready is not None else None)}
            loop = self.bg_loop
        # D9: the loop is the only writer of its state fields; readiness
        # only surfaces the block the loop maintains (state_snapshot),
        # or the unarmed block when no offer() has armed a loop yet.
        result["bg_refresh"] = (loop.state_snapshot() if loop is not None
                                else _unarmed_bg_refresh())
        return result

    def offer(self, db_path: str, model: str) -> Lease:
        if os.environ.get("CLM_SEM_SNAPSHOT_ENABLED", "1") != "1":
            return Lease(self, None, "disabled")
        key = (os.path.normcase(str(Path(db_path).resolve())), model)
        with self.lock:
            if self.stop.is_set():
                return Lease(self, None, "closed")
            if self.desired != key:
                self.desired = key
                self.serial += 1
                self._retire()
                self.retry_after = 0.0
                self.failures = self.build_attempts = self.revision_aborts = 0
                self.last_error = ""
                self.observed_token = None
                self.epoch_changes.clear()
                self.last_build = {}
            now = time.monotonic()
            self.epoch_changes[:] = [t for t in self.epoch_changes if t > now - 3600.]
            if self.thread is None and now >= self.retry_after:
                self.status = "checking" if self.ready else "loading"
                self.thread = threading.Thread(target=self._refresh, args=(key, self.serial),
                                               name="toolq-exact-snapshot", daemon=True)
                self.thread.start()
            allocation = self.ready
            if allocation is not None:
                allocation.refs += 1
            lease = Lease(self, allocation, self.status)
            lease.payload["lifecycle"] = {
                "policy": "steady_state_only", "failures": self.failures,
                "build_attempts": self.build_attempts, "revision_aborts": self.revision_aborts,
                "epoch_changes_last_hour": len(self.epoch_changes),
                "retry_after_s": max(0., self.retry_after - now),
                "breaker_open": self.failures >= 3, "last_error": self.last_error,
                "last_build": dict(self.last_build),
            }
            if self.bg_loop is None:
                try:
                    _loop = BgRefreshLoop(self)
                    self.bg_loop = _loop
                    _loop.arm()
                except Exception:
                    self.bg_loop = None
                    logging.getLogger(__name__).warning(
                        "semantic_snapshot_bg_arm_failed", exc_info=True)
            return lease

    def _current(self, key, serial) -> bool:
        with self.lock:
            return not self.stop.is_set() and self.desired == key and self.serial == serial

    def _connect(self, path: str) -> sqlite3.Connection:
        conn = sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True,
                               timeout=0.05, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        return conn

    def _token(self, conn, key, serial):
        token = read_token(conn)
        with self.lock:
            if self.desired == key and self.serial == serial and token is not None:
                if self.observed_token is not None and self.observed_token != token:
                    now = time.monotonic()
                    self.epoch_changes[:] = [t for t in self.epoch_changes if t > now - 3600.]
                    self.epoch_changes.append(now)
                    # Observed changes, not an invented count of all DB writes.
                    threshold = int(_setting("CLM_SEM_SNAPSHOT_CHURN_ALERT_PER_HOUR", 12, 1, 1000))
                    if len(self.epoch_changes) == threshold:
                        import logging
                        logging.getLogger(__name__).warning(
                            "semantic_snapshot_epoch_churn observed_changes_per_hour=%s policy=steady_state_only",
                            len(self.epoch_changes))
                self.observed_token = token
        return token

    def _refresh(self, key, serial) -> None:
        started = time.monotonic()
        outcome = None
        allocation = None
        conn = None
        matrix = ids = pids = block = membership = None
        parent = None
        old_matrix = old_ids = old_pids = old_sources = old_revisions = None
        source_ids = revisions = reused = None
        try:
            path, model = key
            if not self._current(key, serial):
                raise InterruptedError("load_cancelled")
            conn = self._connect(path)
            token = self._token(conn, key, serial)
            if token is None:
                raise ValueError("schema_unavailable")
            with self.lock:
                if self.stop.is_set() or self.desired != key or self.serial != serial:
                    raise InterruptedError("load_cancelled")
                if self.ready is not None and self.ready.token == token and self.ready.model == model:
                    self.status = "ready"
                    self.failures = 0
                    self.last_error = ""
                    self.retry_after = time.monotonic() + _setting("CLM_SEM_SNAPSHOT_PROBE_SEC", 5, 0, 60)
                    return
                # Pin the immutable source across close()/DB switches while loading.
                if (self.ready is not None and self.ready.token[:-1] == token[:-1]
                        and self.ready.model == model):
                    parent = self.ready
                    parent.refs += 1
                self.build_attempts += 1
            _lifecycle_event(key, serial, "build_started", token=list(token))
            deadline = time.monotonic() + _setting("CLM_SEM_SNAPSHOT_LOAD_SEC", 600, 1, 1800)
            conn.set_progress_handler(lambda: int(time.monotonic() >= deadline or self.stop.is_set()), 1000)
            max_rows = int(_setting("CLM_SEM_MATRIX_MAX_ROWS", 800000, 0, 2000000))
            count_cursor = conn.execute(
                "SELECT COUNT(*) FROM (SELECT 1 FROM vector_chunks_semantic "
                "WHERE model_version=? AND deleted_at IS NULL LIMIT ?)", (model, max_rows + 1))
            try:
                count = int(count_cursor.fetchone()[0])
            finally:
                count_cursor.close()
            if self._token(conn, key, serial) != token:
                raise InterruptedError("revision_changed")
            if max_rows == 0 or count > max_rows:
                raise MemoryError("row_budget")
            capacity = max(1, count)
            size = capacity * _ROW_BYTES
            budget = int(_setting("CLM_SEM_SNAPSHOT_MAX_BYTES", 6 * 1024**3, 1, 64 * 1024**3))
            import psutil
            with self.lock:
                owned = sum(item.shm.size for item in self.retired)
                owned += self.ready.shm.size if self.ready is not None else 0
                scratch = min(capacity, 512) * _DIM * 16 + capacity * 64 + 4096
                if owned + size + scratch > budget or size + scratch > psutil.virtual_memory().available * 0.7:
                    raise MemoryError("memory_budget")
                self.building_bytes = size
            shm = SharedMemory(create=True, size=size)
            allocation = _Allocation(shm, capacity, 0, token, model)
            matrix, ids, pids = _views(shm, capacity)
            source_ids, revisions = _source_views(shm, capacity)
            reused = np.zeros(capacity, dtype=np.bool_)
            old_matrix = old_ids = old_pids = old_sources = old_revisions = None
            if parent is not None:
                old_matrix, old_ids, old_pids = _views(parent.shm, parent.capacity)
                old_sources, old_revisions = _source_views(parent.shm, parent.capacity)
            from clm_semantic_embed import _live_semantic_cursor
            from clm_lib.semantic_snapshot_scan import prepare_membership, snapshot_cursor, snapshot_changed_rows

            def check_page():
                if not self._current(key, serial) or time.monotonic() >= deadline:
                    raise InterruptedError("load_cancelled")
                if self._token(conn, key, serial) != token:
                    raise InterruptedError("revision_changed")

            def reserve_metadata(extra):
                with self.lock:
                    owned = sum(item.shm.size for item in self.retired)
                    owned += self.ready.shm.size if self.ready is not None else 0
                    if (owned + size + scratch + extra > budget
                            or size + scratch + extra > psutil.virtual_memory().available * 0.7):
                        raise MemoryError("membership_memory_budget")

            membership = prepare_membership(conn, check_page, reserve_metadata) if count else None
            delta = parent is not None and membership is not None
            fetched = used = eligible = blob_rows = reused_rows = 0
            last_id: int | None = None
            pacing_started = time.monotonic()
            rate = _setting("CLM_SEM_SNAPSHOT_READ_MIB_PER_SEC", 32, 1, 128) * 1024**2
            while True:
                check_page()
                # Metadata is compact/index-covered. Only changed/new generations
                # read BLOBs; a source-chain change still rechecks all membership.
                cursor = (snapshot_cursor(conn, model, last_id, not delta) if membership is not None
                          else _live_semantic_cursor(conn, model, after_id=last_id, limit=512))
                try:
                    batch = cursor.fetchmany(512)
                finally:
                    cursor.close()
                check_page()
                if not batch:
                    break
                last_id = int(batch[-1]["snapshot_id"])
                fetched += len(batch)
                plans = []
                changed = []
                for row in batch:
                    if membership is not None and (
                        row["chunk_id"] not in membership[0] or row["point_id"] not in membership[1]
                    ):
                        continue
                    eligible += 1
                    vector_id = int(row["snapshot_id"])
                    revision = int(row["vector_revision"]) if "vector_revision" in row.keys() else 0
                    previous = -1
                    if delta:
                        if (parent is None or old_sources is None or old_revisions is None
                                or old_ids is None or old_pids is None):
                            raise RuntimeError("snapshot_source_missing")
                        pos = int(np.searchsorted(old_sources[:parent.count], vector_id))
                        if (pos < parent.count and old_sources[pos] == vector_id
                                and old_revisions[pos] == revision
                                and old_ids[pos] == row["chunk_id"] and old_pids[pos] == row["point_id"]):
                            previous = pos
                    plans.append((row, revision, previous))
                    if previous < 0:
                        changed.append(vector_id)
                blobs = snapshot_changed_rows(conn, model, changed) if delta else {}
                if delta and len(blobs) != len(changed):
                    raise RuntimeError("snapshot_count_changed")
                blob_rows += len(blobs) if delta else len(batch)
                check_page()
                for row, revision, previous in plans:
                    cached = previous >= 0
                    if used >= capacity:
                        raise RuntimeError("snapshot_count_changed")
                    if cached:
                        if old_matrix is None:
                            raise RuntimeError("snapshot_source_missing")
                        matrix[used] = old_matrix[previous]
                    else:
                        blob = blobs[int(row["snapshot_id"])] if delta else row["embedding"]
                        if not isinstance(blob, bytes) or len(blob) != _DIM * 4:
                            continue
                        matrix[used] = np.frombuffer(blob, dtype=np.float32)
                    ids[used], pids[used] = int(row["chunk_id"]), int(row["point_id"])
                    source_ids[used], revisions[used] = int(row["snapshot_id"]), revision
                    reused[used] = cached
                    reused_rows += int(cached)
                    used += 1
                pause = blob_rows * _DIM * 4 / rate - (time.monotonic() - pacing_started)
                if pause > 0 and self.stop.wait(min(pause, 1.0)):
                    raise InterruptedError("load_cancelled")
            if fetched != count:
                raise RuntimeError("snapshot_count_changed")
            conn.close()
            conn = None
            membership = None
            # No SQLite handle is held while normalizing/building the matrix.
            kept = 0
            for start in range(0, used, 512):
                if not self._current(key, serial) or time.monotonic() >= deadline:
                    raise InterruptedError("load_cancelled")
                block = matrix[start:min(start + 512, used)]
                cached = reused[start:start + len(block)]
                norms = np.ones(len(block), dtype=np.float64)
                norms[~cached] = np.linalg.norm(block[~cached].astype(np.float64), axis=1)
                good = np.isfinite(block).all(axis=1) & np.isfinite(norms) & (norms > 0)
                n = int(good.sum())
                values = block[good] / norms[good, None].astype(np.float32)
                chunk_ids, point_ids = ids[start:start + len(block)][good].copy(), pids[start:start + len(block)][good].copy()
                vector_ids = source_ids[start:start + len(block)][good].copy()
                vector_revs = revisions[start:start + len(block)][good].copy()
                matrix[kept:kept + n] = values
                ids[kept:kept + n], pids[kept:kept + n] = chunk_ids, point_ids
                source_ids[kept:kept + n], revisions[kept:kept + n] = vector_ids, vector_revs
                kept += n
            block = None
            if eligible and not kept:
                raise ValueError("invalid_vectors")
            allocation.count = kept
            conn = self._connect(path)
            if self._token(conn, key, serial) != token:
                raise InterruptedError("revision_changed")
            conn.close()
            conn = None
            with self.lock:
                if self.stop.is_set() or self.desired != key or self.serial != serial:
                    raise InterruptedError("load_cancelled")
                self._retire()
                self.ready, allocation = allocation, None
                self.loads += 1
                self.status = "ready"
                self.last_build = {"blob_rows": blob_rows, "reused_rows": reused_rows,
                                   "metadata_rows": fetched, "delta": delta}
                outcome = "ready"
                self.failures = 0
                self.last_error = ""
                self.retry_after = time.monotonic() + _setting("CLM_SEM_SNAPSHOT_PROBE_SEC", 5, 0, 60)
        except Exception as exc:
            outcome = "build_failed"
            with self.lock:
                if self.desired == key and self.serial == serial and not self.stop.is_set():
                    self.last_error = f"{type(exc).__name__}:{exc}"
                    reason = str(exc)
                    if reason == "revision_changed":
                        self.revision_aborts += 1
                        self.status = "revision_changed"
                        delay = 5.
                    elif reason == "schema_unavailable":
                        self.status = "schema_unavailable"
                        delay = 300.
                    else:
                        self.failures += 1
                        self.status = ("circuit_open:" if self.failures >= 3 else "") + self.last_error
                        delay = 300. if self.failures >= 3 else 5. * 2**(self.failures - 1)
                    # Half-open probes remain bounded, but recovery never requires restart.
                    self.retry_after = time.monotonic() + delay
        finally:
            if conn is not None:
                conn.close()
            membership = None
            matrix = ids = pids = block = source_ids = revisions = reused = None
            old_matrix = old_ids = old_pids = old_sources = old_revisions = None
            if parent is not None:
                self.release(parent)
            if allocation is not None:
                allocation.close()
            with self.lock:
                event_data = {
                    "elapsed_ms": round((time.monotonic() - started) * 1000, 3),
                    "status": self.status, "error": self.last_error[:400],
                    "rows": self.ready.count if self.ready is not None else None,
                    "failures": self.failures, "revision_aborts": self.revision_aborts,
                    "retry_after_s": max(0., self.retry_after - time.monotonic()),
                }
            # Never hold the owner mutex during filesystem I/O.
            if outcome is not None:
                _lifecycle_event(key, serial, outcome, **event_data)
            # D6: the verdict of a loop-spawned build is captured HERE, in
            # this build thread's own finally, and delivered only to the
            # sink registered for this exact thread — never read back
            # later from a shared field another offer() may overwrite.
            _sink = self._bg_verdict_sink
            if _sink is not None and threading.current_thread() is self._bg_sink_thread:
                self._bg_verdict_sink = None
                self._bg_sink_thread = None
                _status = event_data["status"]
                if outcome == "ready" or (outcome is None and _status == "ready"):
                    _kind = "publish"
                elif _status == "revision_changed":
                    _kind = "abort"
                elif _status == "schema_unavailable":
                    _kind = "schema_unavailable"
                else:
                    _kind = "fail"
                try:
                    _sink({"kind": _kind, "status": _status,
                           "error": event_data["error"]})
                except Exception:
                    pass
            with self.lock:
                if self.thread is threading.current_thread():
                    self.building_bytes = 0
                    self.thread = None

    def close(self) -> None:
        if self.bg_loop is not None:
            self.bg_loop.close()
        self.stop.set()
        with self.lock:
            self.serial += 1
            self._retire()
            worker = self.thread
        if worker is not None and worker is not threading.current_thread():
            worker.join(timeout=2)




# =====================================================================
# Background snapshot refresh loop (Stage 3, Sprint 2 — design D1-D18
# + Amendment A as accepted in plan section 9(a)). The loop is owned by
# SnapshotManager, is armed lazily by the first offer(), and keeps the
# snapshot current without any interactive query. All ledger state is
# persisted in per-pid segment files inside the qsleep ledger folder
# and merged on read (D7); nothing here ever serves a stale snapshot.
# =====================================================================
import hashlib
import math
import re
import uuid

_BG_P_CAP = 12            # D7 ledger P cap per sliding hour
_BG_U_CAP = 3             # D7 ledger U cap per sliding hour
_BG_FAMILY_CAP = 3        # A3.3 probe-family cap per sliding hour
_BG_REARM_PER_PERIOD = 2  # Amendment A: rearms per exhaustion episode
_BG_REARM_PER_HOUR = 2    # Amendment A: rearms per sliding hour
_BG_WINDOW_S = 3600.0
_BG_FUTURE_TOL_S = 60.0   # D7 future-stamp tolerance
_BG_MAX_STAMPS = 32       # D7 per-segment live-stamp ceiling
_BG_CHURN_QUIET_S = 60.0  # D7 quiet_churn sub-quiet rule
_BG_CHURN_PERIOD_S = 300.0
_BG_DEFER_CAP_S = 120.0   # D13 cumulative gate-defer ceiling
_BG_OUTCOMES = {None, "clean_publish", "unconfirmed_publish", "abort", "fail"}
_SEGMENT_RE = re.compile(r"^sem_snapshot_bg_state\.(.+)\.json$")
_LATCH_NAME = "sem_snapshot_bg_disabled.json"


def _resolve_ledger_dir():
    """D3(a): routes_write globals first, CLAUDE_MEM_HOME fallback.

    Local re-implementation of routes_write._qnight_pause_path's rule
    (no routes_write import at module level - avoids a cycle). Returns
    (ledger_dir, latch_path_source): ledger_dir is the ledger
    directory or None when the path cannot be resolved;
    latch_path_source names the branch that produced it -
    "routes_write_globals" when the routes_write HOME global supplied
    the path, "env_CLAUDE_MEM_HOME" when the CLAUDE_MEM_HOME env
    fallback supplied it, and "unresolved" when no branch yielded
    an absolute path.
    """
    home = None
    source = "unresolved"
    try:
        from clm_lib import routes_write as _rw
        home = getattr(_rw, "HOME", None)
    except Exception:
        home = None
    if home:
        source = "routes_write_globals"
    else:
        home = os.environ.get("CLAUDE_MEM_HOME")
        if home:
            source = "env_CLAUDE_MEM_HOME"
    if not home:
        return None, "unresolved"
    try:
        base = Path(home)
    except Exception:
        return None, "unresolved"
    if not base.is_absolute():
        return None, "unresolved"
    return base / "qsleep" / "ledger", source


def _fsync_dir(folder: Path) -> None:
    """A10.3(d): platform directory fsync (best effort, named operation)."""
    try:
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes
            kernel = ctypes.WinDLL("kernel32", use_last_error=True)
            create = kernel.CreateFileW
            create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                               ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD,
                               wintypes.HANDLE]
            create.restype = wintypes.HANDLE
            handle = create(str(folder), 0x40000000,  # GENERIC_WRITE
                            0x00000001 | 0x00000002,  # FILE_SHARE_READ|WRITE
                            None, 3,  # OPEN_EXISTING
                            0x02000000, None)  # FILE_FLAG_BACKUP_SEMANTICS
            if handle == wintypes.HANDLE(-1).value:
                return
            try:
                kernel.FlushFileBuffers(handle)
            finally:
                kernel.CloseHandle(handle)
        else:
            fd = os.open(str(folder), os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    except Exception:
        pass


def _write_json_atomic(path: Path, payload) -> None:
    """A9.2/A10.3(a)/A11.5 durable atomic write: temp file in the same
    folder -> flush -> fsync file -> close -> ReplaceFileW/os.replace
    -> fsync the containing directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + "." + uuid.uuid4().hex + ".pending")
    with tmp.open("x", encoding="utf-8") as stream:
        json.dump(payload, stream, ensure_ascii=True, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    try:
        from clm_lib.interactive_hold import _replace_gate_file
        _replace_gate_file(tmp, path)
    except ImportError:
        os.replace(tmp, path)
    _fsync_dir(path.parent)


def _segment_name(pid: int, gen: int = 0) -> str:
    if gen:
        return f"sem_snapshot_bg_state.{pid}.g{gen}.json"
    return f"sem_snapshot_bg_state.{pid}.json"


def _segment_parts(name: str):
    """Classify a ledger file name; None when it is not a segment."""
    match = _SEGMENT_RE.match(name)
    if not match:
        return None
    middle = match.group(1)
    if middle.startswith("manual."):
        return {"kind": "manual", "pid": None, "gen": 0}
    gen_match = re.match(r"^(\d+)\.g(\d+)$", middle)
    if gen_match:
        return {"kind": "gen", "pid": int(gen_match.group(1)),
                "gen": int(gen_match.group(2))}
    if middle.isdigit():
        return {"kind": "pid", "pid": int(middle), "gen": 0}
    return None


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _record_schema_ok(rec) -> bool:
    """A5.1 record schema. span_start is an auxiliary field (A10.1(a)):
    a bad span_start never makes the segment schema-invalid (A11.4(a))."""
    if not isinstance(rec, dict):
        return False
    if not _is_number(rec.get("ts_spawn")):
        return False
    if rec.get("admitted_ledger") not in ("P", "U"):
        return False
    if not isinstance(rec.get("probe"), bool):
        return False
    if not isinstance(rec.get("rearm"), bool):
        return False
    period = rec.get("period_opened_ts")
    if period is not None and not _is_number(period):
        return False
    if rec.get("outcome") not in _BG_OUTCOMES:
        return False
    return True


def _segment_schema_ok(data) -> bool:
    """A5.1 + A9.3(c)/A10.3(b): manual block, when present, needs its 4
    typed fields; unknown extra fields are tolerated."""
    if not isinstance(data, dict):
        return False
    records = data.get("records")
    if not isinstance(records, list):
        return False
    if any(not _record_schema_ok(rec) for rec in records):
        return False
    period = data.get("period")
    if period is not None:
        if not isinstance(period, dict) or not _is_number(period.get("opened_ts")):
            return False
        if not isinstance(period.get("rearms_used"), int):
            return False
    consec = data.get("consec_aborts")
    if consec is not None:
        if not isinstance(consec, dict) or not isinstance(consec.get("value"), int):
            return False
        if not _is_number(consec.get("updated_ts")):
            return False
    not_current = data.get("not_current")
    if not_current is not None:
        if not isinstance(not_current, dict) or not _is_number(not_current.get("ts")):
            return False
        if not isinstance(not_current.get("token"), list):
            return False
    manual = data.get("manual")
    if manual is not None:
        if not isinstance(manual, dict):
            return False
        if not _is_number(manual.get("resolved_at")):
            return False
        if not isinstance(manual.get("source_file"), str):
            return False
        if not _is_number(manual.get("source_mtime")):
            return False
        if manual.get("extraction") not in ("full", "partial", "none"):
            return False
    transitions = data.get("latch_transitions")
    if transitions is not None:
        if not isinstance(transitions, list):
            return False
        if any(not _is_number(ts) for ts in transitions):
            return False
    return True


def _attempt_key(rec):
    """A9.1(a): attempt identity = the 6 A5.1 fields, A8.4-normalised."""
    period = rec.get("period_opened_ts")
    return (_ms(rec["ts_spawn"]), rec["admitted_ledger"], bool(rec["probe"]),
            bool(rec["rearm"]), None if period is None else _ms(period),
            rec.get("outcome"))


def _ms(seconds) -> int:
    """A9.3(e): seconds -> integer milliseconds, round half up."""
    return int(math.floor(float(seconds) * 1000.0 + 0.5))


def _time_value(raw) -> float:
    """Manual-block timestamps arrive in the A8.4 normalised form; accept
    either seconds or integer milliseconds (>1e11 reads as ms)."""
    value = float(raw)
    return value / 1000.0 if value > 1e11 else value


def _effective_class(rec, now_wall: float, load_sec: float) -> str:
    """A6.1 effective class + D7 overdue-pending rule."""
    outcome = rec.get("outcome")
    if outcome in ("unconfirmed_publish", "abort"):
        return "U"
    if outcome is None and now_wall - float(rec["ts_spawn"]) > load_sec + 120.0:
        return "U"
    return rec["admitted_ledger"]


def _merge_trace(deduped, period_opened_ms) -> str:
    """A8.4(a): SHA-256 over the canonical JSON of the deduped records
    (sorted by (ts_spawn, segment name, index), keys alphabetical,
    separators (",", ":")), followed by the sorted effective
    period.opened_ts array."""
    rows = []
    for rec in sorted(deduped,
                      key=lambda r: (_ms(r["ts_spawn"]), r["segment"], r["index"])):
        period = rec.get("period_opened_ts")
        rows.append({
            "admitted_ledger": rec["admitted_ledger"],
            "outcome": rec.get("outcome"),
            "period_opened_ts": None if period is None else _ms(period),
            "probe": bool(rec["probe"]),
            "rearm": bool(rec["rearm"]),
            "ts_spawn": _ms(rec["ts_spawn"]),
        })
    blob = json.dumps(rows, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
    blob += json.dumps(sorted(period_opened_ms), ensure_ascii=True,
                       separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def merge_segment_dir(ledger_dir, *, now_wall: float, load_sec: float = 600.0,
                      suspect=None, extra_segments=None) -> dict:
    """Merge every budget segment in the ledger folder (D7 + Amendment A).

    Pure read (no deletes, no writes): returns counts on the deduped
    record set (A9.1/A10.1 dedup applied before counting and before the
    trace, A9.1(c)), the A8.4 trace, completeness flags (A5.2 accounting
    completeness vs A7.3 grant completeness), suspect updates (A6.2),
    dead-segment candidates and manual holds (A8.2(b)).
    """
    suspect = suspect or {}
    result = {
        "records": [], "counts": {"P": 0, "U": 0},
        "stamps_by_class": {"P": [], "U": []},
        "probe_family_last_hour": 0, "rearms_last_hour": 0,
        "unconfirmed_last_hour": 0, "consec_aborts": 0,
        "not_current_candidates": [], "adopted_period": None,
        "adopted_rearms_cache": 0, "persistence": "persisted",
        "drop_reason": "none", "corrupt_files": [], "files_read": [],
        "files_present": [], "listing_ok": True, "complete": True,
        "grant_complete": True, "trace": _merge_trace([], []),
        "manual_hold_until": None, "dead_files": [], "suspect_updates": {},
        "own_corrupt": False, "segments": {},
    }
    folder = Path(ledger_dir)
    try:
        names = sorted(os.listdir(folder))
    except OSError:
        result["listing_ok"] = False
        result["complete"] = False
        result["grant_complete"] = False
        names = []
    present = [n for n in names if _segment_parts(n) is not None]
    result["files_present"] = list(present)
    if extra_segments:
        for name in extra_segments:
            if name not in present:
                present.append(name)
    raw_segments = {}   # name -> parsed data (schema-valid only)
    stamps_by_segment = {}
    future_dropped = False
    for name in present:
        if extra_segments and name in extra_segments:
            data = extra_segments[name]
            if not _segment_schema_ok(data):
                result["corrupt_files"].append(name)
                continue
            raw_segments[name] = data
            result["files_read"].append(name)
            continue
        try:
            raw = (folder / name).read_bytes()
        except FileNotFoundError:
            # H2-03: vanished between listing and open = absent for
            # accounting, but A7.3: not a successful read for grants.
            result["grant_complete"] = False
            continue
        except OSError:
            result["complete"] = False
            result["grant_complete"] = False
            continue
        try:
            data = json.loads(raw.decode("utf-8"))
            if not _segment_schema_ok(data):
                raise ValueError("segment_schema")
        except Exception:
            digest = hashlib.sha256(raw).hexdigest()  # A8.4(b): raw bytes
            previous = suspect.get(name) or {}
            ticks = (int(previous.get("fail_ticks", 0)) + 1
                     if previous.get("content_hash") == digest else 1)
            result["suspect_updates"][name] = {"content_hash": digest,
                                               "fail_ticks": ticks}
            result["corrupt_files"].append(name)
            result["grant_complete"] = False
            if ticks < 2:
                result["complete"] = False  # not yet classified (A5.2)
            continue
        raw_segments[name] = data
        result["files_read"].append(name)
    # Window filtering (future stamps dropped first-class, D7/G2-01).
    for name, data in list(raw_segments.items()):
        kept = []
        for idx, rec in enumerate(data.get("records") or []):
            ts = float(rec["ts_spawn"])
            if ts > now_wall + _BG_FUTURE_TOL_S:
                future_dropped = True
                continue
            if ts <= now_wall - _BG_WINDOW_S:
                continue
            kept.append((idx, rec))
        if len(kept) > _BG_MAX_STAMPS:  # D7: >32 live stamps = corrupt
            result["corrupt_files"].append(name)
            result["files_read"].remove(name)
            del raw_segments[name]
            result["grant_complete"] = False
            continue
        stamps_by_segment[name] = kept
    if result["corrupt_files"]:
        result["persistence"] = "reset_corrupt"
        result["drop_reason"] = "corrupt"
    elif future_dropped:
        result["persistence"] = "reset_corrupt"
        result["drop_reason"] = "future_stamps"
    result["segments"] = raw_segments
    # ---- dedup (A9.1 + A10.1), before counting and before the trace ----
    manual_groups = {}
    plain_names = []
    source_names = set()
    for name, data in raw_segments.items():
        parts = _segment_parts(name)
        if parts and parts["kind"] == "manual" and isinstance(data.get("manual"), dict):
            source = Path(str(data["manual"].get("source_file", ""))).name
            manual_groups.setdefault(source, []).append(name)
            source_names.add(source)
        else:
            plain_names.append(name)
    deduped = []

    def _add(rec, segment, index):
        item = dict(rec)
        item["segment"] = segment
        item["index"] = index
        deduped.append(item)

    for name in plain_names:
        if name in source_names and name in manual_groups:
            continue  # the source F is counted through its group below
        for idx, rec in stamps_by_segment.get(name, []):
            _add(rec, name, idx)
    for source, group_names in manual_groups.items():
        group_names = sorted(group_names)
        f_records = stamps_by_segment.get(source, []) if source in raw_segments else []
        f_by_key = {}
        for idx, rec in f_records:
            f_by_key.setdefault(_attempt_key(rec), []).append((idx, rec))
        # n_M per key: distinct (span_start, key) identities (A10.1(b))
        # plus every no-provenance record counted separately (A11.4(a)).
        identities = {}
        manual_by_key = {}
        serial = 0
        for name in group_names:
            for idx, rec in stamps_by_segment.get(name, []):
                key = _attempt_key(rec)
                span = rec.get("span_start")
                if isinstance(span, int) and not isinstance(span, bool) and span >= 0:
                    identity = ("span", span, key)
                else:
                    serial += 1
                    identity = ("noprovenance", serial, key)
                identities.setdefault(key, set()).add(identity)
                manual_by_key.setdefault(key, []).append((name, idx, rec, identity))
        keys = set(f_by_key) | set(identities)
        for key in keys:
            n_f = len(f_by_key.get(key, []))
            n_m = len(identities.get(key, set()))
            need = max(n_f, n_m) if source in raw_segments else n_m
            taken = 0
            for idx, rec in f_by_key.get(key, []):
                if taken >= need:
                    break
                _add(rec, source, idx)
                taken += 1
            used = set()
            for name, idx, rec, identity in manual_by_key.get(key, []):
                if taken >= need:
                    break
                if identity in used:
                    continue
                used.add(identity)
                _add(rec, name, idx)
                taken += 1
    result["records"] = deduped
    for rec in deduped:
        cls = _effective_class(rec, now_wall, load_sec)
        result["counts"][cls] += 1
        result["stamps_by_class"][cls].append(float(rec["ts_spawn"]))
        if rec.get("probe"):
            result["probe_family_last_hour"] += 1
        if rec.get("rearm"):
            result["rearms_last_hour"] += 1
        if rec.get("outcome") == "unconfirmed_publish":
            result["unconfirmed_last_hour"] += 1
    for stamps in result["stamps_by_class"].values():
        stamps.sort()
    # consec (D7 max-with-age) + adopted period (A3.1) + not-current.
    period_opened = []
    adopted = None
    for name, data in raw_segments.items():
        if not stamps_by_segment.get(name):
            continue
        consec = data.get("consec_aborts")
        if isinstance(consec, dict) and isinstance(consec.get("value"), int):
            result["consec_aborts"] = max(result["consec_aborts"], consec["value"])
        period = data.get("period")
        if isinstance(period, dict) and _is_number(period.get("opened_ts")):
            opened = float(period["opened_ts"])
            if opened > now_wall + _BG_FUTURE_TOL_S:
                future_dropped = True  # A4.4: period ignored on adopt
            else:
                period_opened.append(_ms(opened))
                if adopted is None or opened > adopted:
                    adopted = opened
        not_current = data.get("not_current")
        if isinstance(not_current, dict) and _is_number(not_current.get("ts")):
            result["not_current_candidates"].append(
                {"ts": float(not_current["ts"]), "token": not_current.get("token"),
                 "segment": name})
    if future_dropped and result["drop_reason"] == "none":
        result["persistence"] = "reset_corrupt"
        result["drop_reason"] = "future_stamps"
    result["adopted_period"] = adopted
    if adopted is not None:
        for name, data in raw_segments.items():
            period = data.get("period")
            if (isinstance(period, dict) and _is_number(period.get("opened_ts"))
                    and float(period["opened_ts"]) == adopted):
                result["adopted_rearms_cache"] = max(
                    result["adopted_rearms_cache"], int(period.get("rearms_used", 0)))
    result["trace"] = _merge_trace(deduped, period_opened)
    # Manual holds (A8.2(b)) and dead segments (D7 lifecycle).
    hold_until = None
    for name, data in raw_segments.items():
        manual = data.get("manual")
        if isinstance(manual, dict) and manual.get("extraction") in ("partial", "none"):
            until = (max(_time_value(manual["source_mtime"]),
                         _time_value(manual["resolved_at"])) + _BG_WINDOW_S)
            hold_until = until if hold_until is None else max(hold_until, until)
    result["manual_hold_until"] = hold_until
    for name, data in raw_segments.items():
        if stamps_by_segment.get(name):
            continue
        not_current = data.get("not_current")
        if isinstance(not_current, dict) and _is_number(not_current.get("ts")):
            if float(not_current["ts"]) > now_wall - _BG_WINDOW_S:
                continue  # not-current stamp still live
        manual = data.get("manual")
        if isinstance(manual, dict) and manual.get("extraction") in ("partial", "none"):
            until = (max(_time_value(manual["source_mtime"]),
                         _time_value(manual["resolved_at"])) + _BG_WINDOW_S)
            if until > now_wall:
                continue  # A8.2(d): hold still running
        result["dead_files"].append(name)
    return result




class _RealClock:
    @staticmethod
    def monotonic():
        return time.monotonic()

    @staticmethod
    def time():
        return time.time()


class BgRefreshLoop:
    """D1-D18 background refresh loop, owned by one SnapshotManager.

    Test seams (locked by the plan): the build spawn goes through the
    single internal method _spawn_build(); the clock is injected via
    the constructor; concurrency is exercised through merge_now().
    """

    def __init__(self, manager, *, clock=None, ledger_dir=None, db_path=None,
                 model=None, pid=None, tick_s=None, quiet_s=None,
                 max_wait_s=None, load_sec=None, probe=None, gate_active=None,
                 contract_check=None):
        self.manager = manager
        self._clock = clock or _RealClock()
        self.tick_s = float(tick_s) if tick_s is not None else _setting(
            "CLM_SEM_SNAPSHOT_BG_TICK_SEC", 15, 5, 100)
        self.quiet_s = float(quiet_s) if quiet_s is not None else _setting(
            "CLM_SEM_SNAPSHOT_BG_QUIET_SEC", 120, 30, 900)
        self.max_wait_s = float(max_wait_s) if max_wait_s is not None else _setting(
            "CLM_SEM_SNAPSHOT_BG_MAX_WAIT_SEC", 900, 300, 3600)
        self.load_sec = float(load_sec) if load_sec is not None else _setting(
            "CLM_SEM_SNAPSHOT_LOAD_SEC", 600, 1, 1800)
        self.pid = int(pid) if pid is not None else os.getpid()
        self.ledger_dir = Path(ledger_dir) if ledger_dir is not None else None
        self.latch_path_source = "injected" if ledger_dir is not None else "unresolved"
        self.db_path = db_path
        self.model = model
        self._probe_fn = probe
        self._gate_fn = gate_active
        self._contract_fn = contract_check
        # --- D9 internal state (Sprint 3 health reads this) ---
        self.armed = False
        self.state = "unarmed"
        self.disabled_reason = "none"
        self.latched = False
        self.latched_source = "none"
        self.latch_error = None
        self.latch_raw = "absent"
        self.defer_accum_s = 0.0
        self.paused_observed = False
        self.contract_check = "not_run"
        self.waiting_contract_via = "none"
        # --- internals ---
        self.own_segment_name = _segment_name(self.pid)
        self._records = []
        self._period = None
        self._consec = 0
        self._consec_updated = 0.0
        self._not_current = None
        self._latch_transitions = []
        self._suspects = {}
        self._memory_only = False
        self._inflight = None
        self._awaiting = None
        self._awaiting_tick = -1
        self._spawn_token = None
        self._verdicts = []
        self._last_token = None
        self._token_changed_mono = None
        self._last_attempt_wall = None
        self._last_attempt_mono = None
        self._episode_accum = 0.0
        self._episode_active = False
        self._last_tick_mono = None
        self._tick_no = 0
        self._last_merge = None
        self._last_grant_ready = False
        self._consec_complete_stable = 0
        self._family_hold = False
        self._capped_now = False
        self._blind_now = False
        self._current_now = True
        self._probe_blind_accum = 0.0
        self._probe_errors = 0
        self._last_probe_ok_wall = None
        self._contract_check_wall = None
        self._last_discriminator_mono = None
        self._contract_episode = False
        self._contract_wait_accum = 0.0
        self._churn = False
        self._latch_recent = []
        self._absent_streak = 0
        self._prev_raw = "absent"
        self._state_since_mono = None
        self._prev_merge_snap = None
        self._post_claim_hook = None
        self._retry_until_mono = None
        self._ever_current = False
        self._thread = None
        self._stop = threading.Event()

    # ------------------------------------------------------------ clocks
    def _mono(self):
        return float(self._clock.monotonic())

    def _wall(self):
        return float(self._clock.time())

    @property
    def alive(self):
        """D9: alive = last tick age <= 3 x tick_s (formula, D14)."""
        if not self.armed or self._last_tick_mono is None:
            return False
        return (self._mono() - self._last_tick_mono) <= 3.0 * self.tick_s

    @property
    def not_current_for_s(self):
        """D5/D9: accumulated observed seconds of the live episode."""
        return self._episode_accum if self._episode_active else None

    @property
    def consecutive_revision_aborts(self):
        return self._consec

    @property
    def in_quiet_churn(self):
        return self._churn

    @property
    def ledger_persistence(self):
        if self._memory_only:
            return "memory_only"
        if self._last_merge is not None:
            return self._last_merge["persistence"]
        return "persisted"

    def _start_to_start_sleep(self, elapsed_s):
        """D14: tick period is measured start-to-start."""
        return max(0.0, self.tick_s - float(elapsed_s))

    # ------------------------------------------------------------ lifecycle
    def arm(self, start_thread=True):
        """D2: called from the first offer() the manager serves."""
        if self.armed:
            return
        self.armed = True
        if self.db_path is None and self.manager.desired:
            self.db_path, self.model = self.manager.desired
        if self.ledger_dir is None:
            _resolved = _resolve_ledger_dir()
            if isinstance(_resolved, tuple):
                self.ledger_dir, self.latch_path_source = _resolved
            else:
                self.ledger_dir = _resolved
                self.latch_path_source = (
                    "unresolved" if _resolved is None else "injected")
        if self.ledger_dir is not None:
            try:
                self.ledger_dir.mkdir(parents=True, exist_ok=True)
            except OSError:
                self._memory_only = True
            self._load_own_segment()
            merged = self.merge_now()
            self._restore_from_merge(merged)
            _bg_enabled = (
                os.environ.get("CLM_SEM_SNAPSHOT_ENABLED", "1") == "1"
                and os.environ.get(
                    "CLM_SEM_SNAPSHOT_BG_REFRESH_ENABLED", "1") != "0")
            _lifecycle_event((str(self.db_path or ""), self.model or ""), 0,
                             "bg_refresh_armed",
                             latch_path=str(self.latch_path),
                             latch_path_source=self.latch_path_source,
                             tick_s=self.tick_s, quiet_s=self.quiet_s,
                             max_wait_s=self.max_wait_s,
                             budget_p_per_hour=_BG_P_CAP,
                             budget_u_per_hour=_BG_U_CAP,
                             load_sec=self.load_sec, enabled=_bg_enabled)
        if start_thread and self.ledger_dir is not None:
            self._thread = threading.Thread(
                target=self._run, name="semantic-snapshot-bg-refresh",
                daemon=True)
            self._thread.start()
        if self.ledger_dir is None:
            # D3(a): the park reason is part of the arm outcome, not
            # something the first tick discovers later -- health reads
            # disabled_reason from arm time on (D9 / D11 row 2).
            self.disabled_reason = "path_unresolved"
        self._set_state("disabled" if self.ledger_dir is None else "idle_current")

    def close(self):
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2)
        if self.armed:
            self._set_state("stopped")

    def _run(self):
        while not self._stop.is_set():
            started = self._mono()
            try:
                self.step()
            except Exception:
                logging.getLogger(__name__).warning(
                    "semantic_snapshot_bg_tick_failed", exc_info=True)
                self._set_state("stopped")
                return
            self._stop.wait(self._start_to_start_sleep(self._mono() - started))

    @property
    def latch_path(self):
        if self.ledger_dir is None:
            return None
        return self.ledger_dir / _LATCH_NAME

    # ------------------------------------------------------------ persistence
    def _own_data(self):
        return {
            "records": [dict(r) for r in self._records],
            "period": dict(self._period) if self._period else None,
            "consec_aborts": {"value": int(self._consec),
                              "updated_ts": float(self._consec_updated)},
            "not_current": dict(self._not_current) if self._not_current else None,
            "latch_transitions": [float(t) for t in self._latch_transitions],
            "merge_view": ({"files": list(self._last_merge["files_read"]),
                            "complete": bool(self._last_merge["complete"])}
                           if self._last_merge is not None else None),
            "suspect_segments": dict(self._suspects),
        }

    def _persist(self):
        if self.ledger_dir is None:
            return
        try:
            _write_json_atomic(self.ledger_dir / self.own_segment_name,
                               self._own_data())
        except OSError:
            self._memory_only = True

    def _load_own_segment(self):
        if self.ledger_dir is None:
            return
        path = self.ledger_dir / self.own_segment_name
        try:
            data = json.loads(path.read_bytes().decode("utf-8"))
        except Exception:
            return
        if not _segment_schema_ok(data):
            return
        self._records = [dict(r) for r in data.get("records") or []]
        self._period = data.get("period")
        consec = data.get("consec_aborts")
        if isinstance(consec, dict):
            self._consec = int(consec.get("value", 0))
            self._consec_updated = float(consec.get("updated_ts", 0.0))
        self._not_current = data.get("not_current")
        self._latch_transitions = [float(t) for t in
                                   data.get("latch_transitions") or []]
        suspects = data.get("suspect_segments")
        if isinstance(suspects, dict):
            self._suspects = suspects

    def merge_now(self):
        """Direct merge entry point (T15 seam): merges the ledger folder,
        updates suspect classification (A6.2) and applies the A8.1
        generation switch when this loop's own segment is corrupt."""
        if self.ledger_dir is None:
            return merge_segment_dir(Path("__no_ledger__"),
                                     now_wall=self._wall(),
                                     load_sec=self.load_sec)
        extra = None
        if self._memory_only:
            extra = {self.own_segment_name: self._own_data()}
        merged = merge_segment_dir(self.ledger_dir, now_wall=self._wall(),
                                   load_sec=self.load_sec,
                                   suspect=self._suspects, extra_segments=extra)
        self._suspects.update(merged["suspect_updates"])
        if self.own_segment_name in merged["corrupt_files"]:
            self._switch_generation(merged)
        self._last_merge = merged
        return merged

    def _switch_generation(self, merged):
        """A8.1(a)+A9.3(d)+A10.3(c): never overwrite the corrupt own
        segment; move to .g<gen>, gen derived from the folder listing."""
        gens = []
        for name in merged["files_present"]:
            parts = _segment_parts(name)
            if parts and parts["pid"] == self.pid:
                gens.append(int(parts["gen"]))
        gen = (max(gens) + 1) if gens else 1
        candidate = _segment_name(self.pid, gen)
        present = set(merged["files_present"])
        while candidate in present:
            gen += 1
            candidate = _segment_name(self.pid, gen)
        self.own_segment_name = candidate
        self._persist()

    def _restore_from_merge(self, merged):
        self._consec = max(self._consec, int(merged["consec_aborts"]))
        if self._consec >= 3:
            self._churn = True
        ready_token = (list(self.manager.ready.token)
                       if self.manager.ready is not None else None)
        now = self._wall()
        candidates = [c for c in merged["not_current_candidates"]
                      if c["ts"] <= now + _BG_FUTURE_TOL_S
                      and now - c["ts"] < _BG_WINDOW_S
                      and (ready_token is None or c["token"] != ready_token)]
        own = [c for c in candidates if c["segment"] == self.own_segment_name]
        pick = own[0] if own else (max(candidates, key=lambda c: c["ts"])
                                   if candidates else None)
        if pick is not None:
            self._not_current = {"ts": pick["ts"], "token": pick["token"]}
            self._episode_active = True
            self._episode_accum = max(0.0, now - float(pick["ts"]))

    # ------------------------------------------------------------ probes
    def _probe(self):
        if self._probe_fn is not None:
            try:
                return self._probe_fn()
            except Exception:
                return None
        conn = None
        try:
            conn = self.manager._connect(self.db_path)
            return read_token(conn)
        except Exception:
            return None
        finally:
            if conn is not None:
                conn.close()

    def _contract_discriminator(self):
        """D3: contract-presence check on its own connection (1s)."""
        if self._contract_fn is not None:
            try:
                result = self._contract_fn()
            except Exception:
                return None
            return result if result in (True, False) else None
        db_path = self.db_path
        if db_path is None:
            return None
        conn = None
        try:
            import sqlite3 as _sqlite3
            from clm_lib.semantic_epoch import _contract_present
            conn = _sqlite3.connect(Path(db_path).as_uri() + "?mode=ro",
                                    uri=True, timeout=1.0, isolation_level=None)
            return bool(_contract_present(conn))
        except Exception:
            return None
        finally:
            if conn is not None:
                conn.close()

    def _gate_active(self):
        if self._gate_fn is not None:
            try:
                return bool(self._gate_fn())
            except Exception:
                return False
        try:
            from clm_lib.interactive_hold import active
            return bool(active())
        except Exception:
            return False

    def _read_latch(self):
        """D15: open + read + parse for real; never exists()."""
        path = self.latch_path
        if path is None:
            return "absent", None
        try:
            with path.open("rb") as stream:
                raw = stream.read()
        except FileNotFoundError:
            return "absent", None
        except OSError as exc:
            return "read_error", str(exc)[:120]
        if len(raw) == 0:
            return "file", None
        try:
            json.loads(raw.decode("utf-8"))
        except Exception as exc:
            return "read_error", str(exc)[:120]
        return "file", None

    # ------------------------------------------------------------ build seam
    def _spawn_build(self):
        """The single internal spawn seam (plan Sprint 2, seam (i)).

        Default production path: register the verdict sink for exactly
        the thread this offer spawns (D6 capture happens in that
        thread's finally), then offer and close the lease at once (D4).
        Returns True only when a new build thread was really spawned.
        """
        manager = self.manager
        before = manager.thread
        manager._bg_verdict_sink = self._on_build_verdict
        manager._bg_sink_thread = None
        try:
            lease = manager.offer(self.db_path, self.model)
            lease.close()
        except Exception:
            manager._bg_verdict_sink = None
            return False
        after = manager.thread
        if after is not None and after is not before and after.is_alive():
            manager._bg_sink_thread = after
            return True
        manager._bg_verdict_sink = None
        return False

    def _on_build_verdict(self, verdict):
        self._verdicts.append(verdict)

    # ------------------------------------------------------------ tick
    def _set_state(self, state):
        if state != self.state:
            self.state = state
            self._state_since_mono = self._mono()

    def step(self):
        """One synchronous tick; the background thread calls this."""
        if not self.armed or self._stop.is_set():
            return
        self._tick_no += 1
        now_m = self._mono()
        now_w = self._wall()
        dt = 0.0 if self._last_tick_mono is None else max(
            0.0, now_m - self._last_tick_mono)
        self._last_tick_mono = now_m
        # (1) flags/latch first (D13): park stops the tick here.
        if os.environ.get("CLM_SEM_SNAPSHOT_ENABLED", "1") != "1":
            self.disabled_reason = "global_flag"
            self._set_state("disabled")
            return
        if os.environ.get("CLM_SEM_SNAPSHOT_BG_REFRESH_ENABLED", "1") == "0":
            self.disabled_reason = "bg_flag"
            self._set_state("disabled")
            return
        if self.ledger_dir is None:
            self.disabled_reason = "path_unresolved"
            self._set_state("disabled")
            return
        self.disabled_reason = "none"
        raw, error = self._read_latch()
        self.latch_raw = raw
        if error is not None:
            self.latch_error = error
        elif raw == "file":
            self.latch_error = None
        if raw != self._prev_raw:
            self._latch_transitions.append(now_w)
            self._latch_transitions = [
                t for t in self._latch_transitions if t > now_w - _BG_WINDOW_S]
            self._prev_raw = raw
            self._persist()
        self._latch_recent = (self._latch_recent + [raw])[-3:]
        if raw == "file":
            if not self.latched:
                self.latched, self.latched_source = True, "file"
            self._absent_streak = 0
        elif raw == "read_error":
            if self._latch_recent.count("read_error") >= 2:
                if not self.latched:
                    self.latched, self.latched_source = True, "read_error"
            self._absent_streak = 0
        else:
            if self.latched:
                self._absent_streak += 1
                if self._absent_streak >= 2:
                    self.latched, self.latched_source = False, "none"
                    self._absent_streak = 0
        try:
            self.paused_observed = (self.ledger_dir / "qnight_pause.json").exists()
        except OSError:
            self.paused_observed = False
        self._capped_now = False
        merged = self.merge_now()
        self._consec = int(merged["consec_aborts"])
        if self._consec >= 3:
            self._churn = True
        prev = self._prev_merge_snap
        stable = (prev is not None
                  and merged["files_read"] == prev["files_read"]
                  and merged["trace"] == prev["trace"])
        if merged["grant_complete"] and stable:
            self._consec_complete_stable += 1
        else:
            self._consec_complete_stable = 0
        if merged["corrupt_files"]:
            self._family_hold = True
        elif self._consec_complete_stable >= 2:
            self._family_hold = False
        self._last_grant_ready = bool(merged["grant_complete"] and stable)
        self._prev_merge_snap = {
            "files_read": list(merged["files_read"]), "trace": merged["trace"]}
        for name in merged["dead_files"]:
            if name == self.own_segment_name:
                continue
            try:
                (self.ledger_dir / name).unlink()
            except OSError:
                pass
        self._maintain_period(merged, now_w)
        if self.latched:
            self._set_state("building" if self._build_running() else "latched")
            return
        # verdicts of builds this loop spawned (D6, captured per-spawn)
        self._process_verdicts(now_m, now_w)
        if self._contract_episode:
            self._contract_wait_accum += dt
        # (2) probe (+ discriminator when blind, throttled 1/60s — D3)
        token = self._probe()
        if token is None:
            self._blind_now = True
            self._probe_errors += 1
            self._probe_blind_accum += dt
            self._run_discriminator(now_m, now_w, dt)
            self._compute_state(now_m)
            return
        self._blind_now = False
        self._probe_errors = 0
        self._probe_blind_accum = 0.0
        self._last_probe_ok_wall = now_w
        if self._contract_episode:
            # D8: a readable probe proves the contract is back.
            self._contract_episode = False
            self.waiting_contract_via = "none"
            self._contract_wait_accum = 0.0
        ready_token = (self.manager.ready.token
                       if self.manager.ready is not None else None)
        if self._last_token is None or token != self._last_token:
            self._token_changed_mono = now_m
            self._last_token = token
        current = ready_token is not None and token == ready_token
        self._current_now = current
        if current:
            self._ever_current = True
        # publish confirmation by the NEXT tick's probe (D6)
        if self._awaiting is not None and self._tick_no > self._awaiting_tick:
            if token == self._spawn_token and current:
                self._finalize(self._awaiting, "clean_publish", now_w)
            elif token != self._spawn_token:
                self._finalize(self._awaiting, "unconfirmed_publish", now_w)
            self._awaiting = None
        if current and self._awaiting is None:
            if self._episode_active:
                self._episode_active = False
                self._episode_accum = 0.0
                self.defer_accum_s = 0.0  # D13: defer resets on current
                if self._not_current is not None:
                    self._not_current = None
                    self._persist()
        else:
            if not self._episode_active:
                self._episode_active = True
                self._episode_accum = 0.0
                self._not_current = {"ts": now_w, "token": list(token)}
                self._persist()
            else:
                self._episode_accum += dt
            if raw != "file":  # D13 raw block: file this tick -> no attempt
                self._maybe_attempt(now_m, now_w, token, merged)
        self._compute_state(now_m)

    def _build_running(self):
        return self.manager.thread is not None or self._inflight is not None

    def _run_discriminator(self, now_m, now_w, dt):
        if (self._last_discriminator_mono is not None
                and now_m - self._last_discriminator_mono < 60.0):
            return
        self._last_discriminator_mono = now_m
        result = self._contract_discriminator()
        self._contract_check_wall = now_w
        if result is True:
            self.contract_check = "present"
            if self._contract_episode and self.waiting_contract_via == "probe_discriminator":
                self._contract_episode = False
                self.waiting_contract_via = "none"
                self._contract_wait_accum = 0.0
        elif result is False:
            self.contract_check = "absent"
            if not self._contract_episode:
                self._contract_episode = True
                self.waiting_contract_via = "probe_discriminator"
                self._contract_wait_accum = 0.0
        else:
            self.contract_check = "unknown"

    def _process_verdicts(self, now_m, now_w):
        if self._verdicts:
            # D6: honour the manager's retry_after (set by _refresh in
            # real monotonic time) translated into this loop's injected
            # clock — only at the moment a verdict actually lands, so
            # the gate is never refreshed by empty ticks.
            _remaining = self.manager.retry_after - time.monotonic()
            if _remaining > 0:
                _until = now_m + _remaining
                if self._retry_until_mono is None or _until > self._retry_until_mono:
                    self._retry_until_mono = _until
        while self._verdicts:
            verdict = self._verdicts.pop(0)
            record, self._inflight = self._inflight, None
            if record is None:
                continue
            kind = verdict.get("kind")
            if kind == "publish":
                self._awaiting = record
                self._awaiting_tick = self._tick_no
            elif kind == "abort":
                record["outcome"] = "abort"
                self._consec += 1
                self._consec_updated = now_w
                if self._consec >= 3:
                    self._churn = True
                self._persist()
            elif kind == "schema_unavailable":
                record["outcome"] = "fail"
                self._contract_episode = True
                self.waiting_contract_via = "build_verdict"
                self._contract_wait_accum = 0.0
                self._persist()
            else:
                record["outcome"] = "fail"
                self._persist()

    def _finalize(self, record, outcome, now_w):
        record["outcome"] = outcome
        if outcome == "clean_publish":
            self._consec = 0
            self._consec_updated = now_w
            self._churn = False
            self.defer_accum_s = 0.0
        self._persist()

    def _maintain_period(self, merged, now_w):
        """A4.6/A3.1: open the exhaustion period in our own segment at
        the tick that first observes U at cap; close it when U releases.
        rearms_used is a derived cache — flag counts win (A6.3)."""
        if merged["counts"]["U"] >= _BG_U_CAP and merged["adopted_period"] is None:
            oldest = merged["stamps_by_class"]["U"][0]
            self._period = {"opened_ts": float(oldest), "rearms_used": 0}
            self._persist()
        elif merged["counts"]["U"] < _BG_U_CAP and self._period is not None:
            self._period = None
            self._persist()

    # ------------------------------------------------------------ attempt
    def _probe_availability(self, merged, now_w):
        """Amendment A grant check; returns 'initial' | 'rearm' | None."""
        hold = merged["manual_hold_until"]
        if hold is not None and hold > now_w:
            return None
        if not self._last_grant_ready:
            return None
        if self._family_hold and self._consec_complete_stable < 2:
            return None  # A8.1(c): reopen only from the 2nd stable merge
        if merged["probe_family_last_hour"] >= _BG_FAMILY_CAP:
            return None
        adopted = merged["adopted_period"]
        if adopted is None:
            return "initial"
        probes = [r for r in merged["records"] if r.get("probe")
                  and r.get("period_opened_ts") is not None
                  and float(r["period_opened_ts"]) == float(adopted)]
        if not probes:
            return "initial"
        last = max(probes, key=lambda r: float(r["ts_spawn"]))
        if last.get("outcome") == "unconfirmed_publish":
            rearms = [r for r in probes if r.get("rearm")]
            if (len(rearms) < _BG_REARM_PER_PERIOD
                    and merged["rearms_last_hour"] < _BG_REARM_PER_HOUR):
                return "rearm"
        return None

    def _maybe_attempt(self, now_m, now_w, token, merged):
        self._capped_now = False
        if self._inflight is not None or self._awaiting is not None:
            return
        if self.manager.thread is not None:
            return  # T13/D7: a running build (any origin) -> no attempt
        # NB: manager.retry_after lives in real monotonic time; the
        # domain-correct gate for this loop is _retry_until_mono.
        if self._retry_until_mono is not None and now_m < self._retry_until_mono:
            return  # D6: manager retry_after, in the loop's clock domain
        quiet_elapsed = (now_m - self._token_changed_mono
                         if self._token_changed_mono is not None else 0.0)
        if self._churn:
            # quiet_churn: the effective quiet becomes 300s, or 60s
            # while the snapshot has never been current (A3.5/A6.4)
            churn_quiet = _BG_CHURN_QUIET_S if not self._ever_current else 300.0
            quiet_ok = quiet_elapsed >= churn_quiet
            churn_ok = (not quiet_ok
                        and self._last_attempt_mono is not None
                        and now_m - self._last_attempt_mono >= _BG_CHURN_PERIOD_S)
        else:
            quiet_ok = quiet_elapsed >= self.quiet_s
            churn_ok = False
        maxwait_ok = self._episode_accum >= self.max_wait_s
        if not (quiet_ok or maxwait_ok or churn_ok):
            return
        if self._gate_active():
            self.defer_accum_s += self.tick_s  # D13: +tick_s per deferral
            if self.defer_accum_s <= _BG_DEFER_CAP_S:
                return
        admitted = "P" if quiet_ok else "U"
        counts = merged["counts"]
        is_probe = is_rearm = False
        if admitted == "P":
            if counts["P"] >= _BG_P_CAP:
                self._capped_now = True
                return
            if counts["U"] >= _BG_U_CAP:
                avail = self._probe_availability(merged, now_w)
                if avail is None:
                    self._capped_now = True
                    return
                is_probe, is_rearm = True, avail == "rearm"
        else:
            if counts["U"] >= _BG_U_CAP:
                self._capped_now = True
                return
        adopted = merged["adopted_period"]
        if adopted is None and merged["stamps_by_class"]["U"]:
            adopted = merged["stamps_by_class"]["U"][0]
        record = {"ts_spawn": float(now_w), "admitted_ledger": admitted,
                  "probe": is_probe, "rearm": is_rearm,
                  "period_opened_ts": (float(adopted) if adopted is not None
                                       else None),
                  "outcome": None}
        # Claim protocol (D7/G5-01): write pending -> re-merge -> the
        # earlier (start, pid) wins; on any cap breach withdraw (A6.3).
        self._records.append(record)
        self._persist()
        hook = self._post_claim_hook
        if hook is not None:
            hook()
        remerged = self.merge_now()
        if not self._claim_still_valid(remerged, admitted, is_probe, is_rearm):
            self._records.remove(record)
            self._persist()
            self._capped_now = True
            return
        previous_attempt = (self._last_attempt_wall, self._last_attempt_mono)
        self._inflight = record
        self._spawn_token = token
        self._last_attempt_wall = now_w
        self._last_attempt_mono = now_m
        try:
            spawned = self._spawn_build()
        except Exception:
            spawned = False
        if not spawned:
            # D7/T13: an offer that spawns nothing is not an attempt.
            self._inflight = None
            self._records.remove(record)
            self._persist()
            self._last_attempt_wall, self._last_attempt_mono = previous_attempt

    def _claim_still_valid(self, merged, admitted, is_probe, is_rearm):
        if merged["counts"]["P"] > _BG_P_CAP:
            return False
        if not is_probe and merged["counts"]["U"] > _BG_U_CAP:
            return False  # a probe is the sanctioned U overdraft (A4.4)
        if is_probe and merged["probe_family_last_hour"] > _BG_FAMILY_CAP:
            return False
        if is_rearm:
            if merged["rearms_last_hour"] > _BG_REARM_PER_HOUR:
                return False
            adopted = merged["adopted_period"]
            rearms = [r for r in merged["records"] if r.get("rearm")
                      and adopted is not None
                      and r.get("period_opened_ts") is not None
                      and float(r["period_opened_ts"]) == float(adopted)]
            if len(rearms) > _BG_REARM_PER_PERIOD:
                return False
        return True

    # ------------------------------------------------------------ state
    def _compute_state(self, now_m):
        if self._build_running():
            self._set_state("building")
        elif self.disabled_reason != "none":
            self._set_state("disabled")
        elif self.latched:
            self._set_state("latched")
        elif self._capped_now:
            self._set_state("capped")
        elif self._blind_now:
            self._set_state("probe_blind")
        elif self._contract_episode:
            self._set_state("waiting_contract")
        elif self._churn and not self._current_now:
            self._set_state("quiet_churn")
        elif (not self._current_now
              and self._retry_until_mono is not None
              and now_m < self._retry_until_mono):
            self._set_state("retry_wait")
        elif not self._current_now:
            self._set_state("waiting_quiet")
        elif self.armed:
            self._set_state("idle_current")
        else:
            self._set_state("unarmed")

    def _release_s(self, stamps, cap, now_w):
        if len(stamps) < cap:
            return None
        return stamps[len(stamps) - cap] + _BG_WINDOW_S - now_w  # D9 (C-K+1)

    def state_snapshot(self):
        """D9 internal state surface (health block itself is Sprint 3)."""
        now_m, now_w = self._mono(), self._wall()
        merged = (self.merge_now() if self.ledger_dir is not None
                  else merge_segment_dir(Path("__no_ledger__"), now_wall=now_w,
                                         load_sec=self.load_sec))
        counts = merged["counts"]
        p_rel = self._release_s(merged["stamps_by_class"]["P"], _BG_P_CAP, now_w)
        u_rel = self._release_s(merged["stamps_by_class"]["U"], _BG_U_CAP, now_w)
        raw_avail = self._probe_availability(merged, now_w)
        hold = merged["manual_hold_until"]
        hold_active = hold is not None and hold > now_w
        if counts["U"] < _BG_U_CAP:
            probe_flag = not hold_active
            next_release = p_rel
        elif counts["P"] >= _BG_P_CAP:
            probe_flag = raw_avail is not None and not hold_active
            u_term = 0.0 if raw_avail else u_rel
            next_release = max(p_rel or 0.0, u_term or 0.0)
        else:
            probe_flag = raw_avail is not None and not hold_active
            next_release = 0.0 if raw_avail else u_rel
        return {
            "enabled": self.disabled_reason not in ("bg_flag", "global_flag"),
            "armed": self.armed,
            "alive": self.alive,
            "last_tick_age_s": (None if self._last_tick_mono is None
                                else now_m - self._last_tick_mono),
            "state": self.state,
            "state_since_s": (None if self._state_since_mono is None
                              else now_m - self._state_since_mono),
            "disabled_reason": self.disabled_reason,
            "latched": self.latched,
            "latched_source": self.latched_source,
            "latch_error": self.latch_error,
            "latch_raw": self.latch_raw,
            "latch_transitions_last_hour": len(
                [t for t in self._latch_transitions if t > now_w - _BG_WINDOW_S]),
            "not_current_for_s": self.not_current_for_s,
            "last_attempt_age_s": (None if self._last_attempt_wall is None
                                   else now_w - self._last_attempt_wall),
            "consecutive_revision_aborts": self._consec,
            "attempts_last_hour_p": counts["P"],
            "attempts_last_hour_u": counts["U"],
            "recovery_probe_available": probe_flag,
            "next_budget_release_s": next_release,
            "ledger_persistence": self.ledger_persistence,
            "ledger_last_drop_reason": merged["drop_reason"],
            "unconfirmed_publishes_last_hour": merged["unconfirmed_last_hour"],
            "probe_errors": self._probe_errors,
            "last_probe_age_s": (None if self._last_probe_ok_wall is None
                                 else now_w - self._last_probe_ok_wall),
            "probe_blind_for_s": (self._probe_blind_accum if self._blind_now
                                  else None),
            "contract_check": self.contract_check,
            "contract_check_age_s": (None if self._contract_check_wall is None
                                     else now_w - self._contract_check_wall),
            "waiting_contract_via": self.waiting_contract_via,
            "contract_wait_for_s": (self._contract_wait_accum
                                    if self._contract_episode else None),
            "paused_observed": self.paused_observed,
            "config": {
                "tick_s": self.tick_s, "quiet_s": self.quiet_s,
                "max_wait_s": self.max_wait_s,
                "budget_p_per_hour": _BG_P_CAP, "budget_u_per_hour": _BG_U_CAP,
                "load_sec": self.load_sec,
                "latch_path": (str(self.latch_path)
                               if self.latch_path is not None else None),
            },
        }


OWNER = SnapshotManager()
atexit.register(OWNER.close)


def score_offer(conn, model, query, k, embed, normalize, timed, diagnostics):
    """Return None for safe fallback; caller retains the existing exact/stream path."""
    offer = _OFFER
    if offer is None:
        return None
    if diagnostics is not None:
        diagnostics["snapshot_status"] = offer.get("status", "unknown")
        diagnostics["snapshot_lifecycle"] = offer.get("lifecycle", {})
    desc = offer.get("ready")
    if not desc:
        return None
    shm = None
    matrix = ids = pids = None
    try:
        if conn.in_transaction or desc.get("model") != model or desc.get("dim") != _DIM:
            raise ValueError("snapshot_scope_mismatch")
        token = tuple(desc["token"])
        if read_token(conn) != token:
            raise ValueError("snapshot_stale")
        capacity, count = int(desc["capacity"]), int(desc["count"])
        if not 0 <= count <= capacity <= 2000000:
            raise ValueError("snapshot_shape")
        shm = SharedMemory(name=desc["name"])
        # Windows attachments report the page-rounded mapping size.
        # Prove every view fits; exact equality rejects legitimate small snapshots.
        if shm.size < capacity * _ROW_BYTES:
            raise ValueError("snapshot_size")
        matrix, ids, pids = _views(shm, capacity)
        matrix, ids, pids = matrix[:count], ids[:count], pids[:count]
        matrix.setflags(write=False)
        ids.setflags(write=False)
        pids.setflags(write=False)
        if count:
            qvec = normalize(timed(diagnostics, "embedding_ms", embed, query))
            if qvec is None or qvec.shape != (_DIM,):
                raise ValueError("invalid query embedding")
            if read_token(conn) != token:
                raise ValueError("snapshot_changed_during_embedding")
            def score(matrix, ids, pids):
                scores = matrix @ qvec.astype(np.float32)
                np.clip(scores, -1.0, 1.0, out=scores)
                take = min(count, max(int(k), 1))
                part = np.argpartition(-scores, take - 1)[:take] if count > take else np.arange(count)
                order = part[np.argsort(-scores[part], kind="stable")]
                return [{"id": int(ids[i]), "chunk_id": int(ids[i]), "point_id": int(pids[i]),
                         "score": round(float(scores[i]), 4)} for i in order[:k]]
            hits = timed(diagnostics, "score_ms", score, matrix, ids, pids)
        else:
            hits = []
        if diagnostics is not None:
            diagnostics.update(path="exact_snapshot", rows_read=0, rows_scored=count, complete=True,
                               snapshot_status="ready", snapshot_revision=token[-1])
        return hits
    except Exception as exc:
        if diagnostics is not None:
            diagnostics["snapshot_fallback"] = f"{type(exc).__name__}:{exc}"
        return None
    finally:
        matrix = ids = pids = None
        if shm is not None:
            shm.close()
