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
            return {"current": current, "status": self.status,
                    "contract_present": token is not None, "last_error": self.last_error,
                    "failures": self.failures, "revision_aborts": self.revision_aborts,
                    "retry_after_s": max(0., self.retry_after - time.monotonic()),
                    "rows": self.ready.count if self.ready is not None else None,
                    "last_build": dict(self.last_build)}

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
            with self.lock:
                if self.thread is threading.current_thread():
                    self.building_bytes = 0
                    self.thread = None

    def close(self) -> None:
        self.stop.set()
        with self.lock:
            self.serial += 1
            self._retire()
            worker = self.thread
        if worker is not None and worker is not threading.current_thread():
            worker.join(timeout=2)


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
