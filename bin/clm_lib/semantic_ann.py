"""Optional RAM-only ANN over an immutable, already-filtered semantic snapshot.

No database, filesystem, network or embedding work belongs here. A cache miss
never blocks a request: the caller retains exact scoring as its permanent path.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import importlib
import logging
import os
import threading
import time
from typing import Any, Callable

import numpy as np

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True, eq=False)
class Snapshot:
    # Token provenance is select_live_semantic_rows: DB/model/epoch/content.
    token: object
    ids: tuple[int, ...]
    pids: tuple[int, ...]
    matrix: Any


@dataclass(frozen=True, eq=False)
class ReadyIndex:
    snapshot: Snapshot
    index: Any
    # The Python binding uses native search scratch space; serialize this small
    # section instead of assuming concurrent callers have reserved contexts.
    search_lock: Any = field(default_factory=threading.Lock, repr=False)

    def _ann_search(self, query_vector: Any, k: int) -> list[dict[str, object]]:
        """Score candidates against THIS request's snapshot, never global state."""
        if isinstance(k, bool) or not isinstance(k, int) or k < 0:
            raise ValueError("k must be a nonnegative integer")
        if k == 0:
            return []
        snap = self.snapshot
        query = np.asarray(query_vector, dtype=np.float32)
        if query.shape != (snap.matrix.shape[1],) or not np.isfinite(query).all():
            raise ValueError("invalid ANN query")
        count = min(len(snap.ids), max(k * 4, 32))
        with self.search_lock:
            matches = self.index.search(query, count, threads=1)
            keys = np.asarray(matches.keys).copy()
            distances = np.asarray(matches.distances)
            if (keys.ndim != 1 or len(keys) != count
                    or keys.dtype.kind not in "iu"
                    or len(distances) != count or not np.isfinite(distances).all()
                    or np.any(keys < 0) or np.any(keys >= len(snap.ids))
                    or len(np.unique(keys)) != count):
                raise ValueError("incomplete or invalid ANN candidates")
        # Use the existing normalized f32 cosine contract, not distance rounding
        # or an assumed metric conversion supplied by a native library.
        keys = keys.astype(np.intp)
        scores = snap.matrix[keys] @ query
        if not np.isfinite(scores).all():
            raise ValueError("non-finite ANN score")
        np.clip(scores, -1.0, 1.0, out=scores)
        order = np.lexsort((keys, -scores))[:k]
        return [
            {"id": snap.ids[keys[i]], "chunk_id": snap.ids[keys[i]],
             "point_id": snap.pids[keys[i]], "score": round(float(scores[i]), 4)}
            for i in order
        ]


def _build_index(snapshot: Snapshot, still_current: Callable[[], bool]) -> ReadyIndex:
    """Bounded transient worker: owns data arrays only, never a SQLite connection."""
    mat = snapshot.matrix
    n = len(snapshot.ids)
    if (mat.dtype != np.float32 or mat.ndim != 2 or mat.shape[0] != n
            or n == 0 or len(snapshot.pids) != n or mat.flags.writeable):
        raise ValueError("ANN requires a nonempty immutable f32 snapshot")
    # Conservative working-set estimate: source blobs, matrix, native f32 copy,
    # graph/keys and allocator headroom. This is admission, not a hard RSS limit.
    # Denser construction improves recall; scale the M16 graph allowance with M.
    connectivity = 32
    graph_bytes = n * 512 * connectivity // 16
    estimate = mat.nbytes * 3 + graph_bytes
    budget = int(os.environ.get("CLM_ANN_MAX_BYTES", str(8 * 1024**3)))
    if estimate > budget or budget <= 0:
        raise MemoryError("ANN working-set budget exceeded")
    import psutil
    if mat.nbytes * 2 + graph_bytes > psutil.virtual_memory().available * 0.7:
        raise MemoryError("insufficient available RAM for ANN build")
    if not still_current():
        raise InterruptedError("ANN snapshot superseded")
    # Optional import only happens when ANN is explicitly requested.
    Index = importlib.import_module("usearch.index").Index
    index = Index(ndim=mat.shape[1], metric="cos", dtype="f32",
                  connectivity=connectivity, expansion_add=512, expansion_search=128)
    for start in range(0, n, 1024):
        if not still_current():
            raise InterruptedError("ANN snapshot superseded")
        stop = min(start + 1024, n)
        index.add(np.arange(start, stop, dtype=np.uint64),
                  mat[start:stop], threads=1, copy=True)
    return ReadyIndex(snapshot, index)


class AnnCache:
    """One ready generation and at most one build; no unbounded work queue."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.ready: ReadyIndex | None = None
        self.worker: threading.Thread | None = None
        self.desired: object | None = None
        self.building = False
        self.retry_after = 0.0
        self.last_error: str | None = None

    def invalidate(self) -> None:
        with self.lock:
            self.desired = None
            self.ready = None
            # Keep building=True until the old worker exits: no overlapping builds.

    def reject(self, snapshot: Snapshot) -> None:
        """A broken native generation must not be retried on every request."""
        with self.lock:
            if self.desired is snapshot.token:
                self.ready = None
                self.retry_after = time.monotonic() + 60
                self.last_error = "search_failure"
    def acquire(self, snapshot: Snapshot,
                is_current: Callable[[], bool]) -> ReadyIndex | None:
        with self.lock:
            if not is_current():
                return None
            if self.desired is not snapshot.token:
                self.desired = snapshot.token
                self.ready = None
            if self.ready is not None:
                return self.ready
            if self.building or time.monotonic() < self.retry_after:
                return None
            self.building = True
            self.worker = threading.Thread(
                target=self._build, args=(snapshot, is_current),
                name="toolq-ann-build", daemon=True)
            try:
                self.worker.start()
            except Exception:
                self.building = False
                self.retry_after = time.monotonic() + 60
                raise
            return None

    def _build(self, snapshot: Snapshot, is_current: Callable[[], bool]) -> None:
        def current() -> bool:
            with self.lock:
                return self.desired is snapshot.token and is_current()
        try:
            ready = _build_index(snapshot, current)
            with self.lock:
                if self.desired is snapshot.token and is_current():
                    self.ready = ready
                    self.last_error = None
        except InterruptedError:
            pass  # Superseded work is expected; next request can build the new one.
        except Exception as exc:
            with self.lock:
                self.last_error = type(exc).__name__
                self.retry_after = time.monotonic() + 60
            _LOG.warning("ANN build unavailable; exact fallback: %s", type(exc).__name__)
        finally:
            with self.lock:
                self.building = False


CACHE = AnnCache()
