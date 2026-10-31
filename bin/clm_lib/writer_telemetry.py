"""Writer lifecycle observations only; never consulted by admission decisions.

The observer retains weak trace references, not SQLite connections. Missing events,
a stopped process or a stale heartbeat mean unknown, never released/healthy.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any
import uuid
import weakref

_LOG = logging.getLogger(__name__)
# One reentrant observation mutex avoids an observer/journal lock-order cycle
# when allocation under either lock runs a connection finalizer on that thread.
_JOURNAL_LOCK = threading.RLock()
_OBSERVER_LOCK = _JOURNAL_LOCK
_TRACES: weakref.WeakSet = weakref.WeakSet()
_OBSERVER: threading.Thread | None = None
_WAKE = threading.Event()
_HEARTBEAT_S = 5.0
_IDENTITY: dict[str, Any] = {}
_JOURNAL_SEQUENCE = 0

# Explicit producer mapping, not a prefix-based guess that "api" is interactive.
_FAMILIES = {
    "capture": ("ingest", "capture"),
    "folder_watcher": ("ingest", "watch"),
    "folder_watcher.scan": ("ingest", "scan"),
    "folder_watcher_purge": ("maintenance", "watch_purge"),
    "api.ingest": ("ingest", "api_ingest"),
    "distill": ("distill", "distill"),
    "vector": ("vector", "hash"),
    "semantic_embed": ("vector", "semantic"),
    "review_ingest_outcome": ("sidecar", "review_outcome"),
    "reconcile": ("maintenance", "reconcile"),
    "cd.reclassify": ("maintenance", "reclassify"),
    "qnight.statistics": ("maintenance", "statistics"),
    "qnight.maintenance": ("maintenance", "qnight"),
    "qnight.dedup": ("qnight.dedup", "dedup"),
    "qnight.metadata": ("qnight.metadata", "metadata"),
    "qnight.rerank": ("qnight.rerank", "rerank"),
    "bm25": ("maintenance", "bm25"),
}


def process_identity() -> dict[str, Any]:
    global _IDENTITY, _JOURNAL_SEQUENCE
    pid = os.getpid()
    with _JOURNAL_LOCK:
        if _IDENTITY.get("pid") != pid:
            try:
                import psutil
                birth = psutil.Process(pid).create_time()
            except Exception:
                birth = None
            _IDENTITY = {"pid": pid, "process_birth": birth,
                         "process_nonce": uuid.uuid4().hex}
            _JOURNAL_SEQUENCE = 0
        return dict(_IDENTITY)


def _append(database: Path, payload: dict[str, Any]) -> None:
    global _JOURNAL_SEQUENCE
    with _JOURNAL_LOCK:
        _JOURNAL_SEQUENCE += 1
        payload = {**payload, "journal_sequence": _JOURNAL_SEQUENCE}
        folder = database.parent / "logs" / "writer_transactions"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / (str(os.getpid()) + ".jsonl")
        if path.exists() and path.stat().st_size > 2 * 1024 * 1024:
            os.replace(path, path.with_suffix(".jsonl.1"))
        with path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(payload, ensure_ascii=True) + "\n")


def _watch(trace: "TransactionTrace") -> None:
    global _OBSERVER
    with _OBSERVER_LOCK:
        _TRACES.add(trace)
        if _OBSERVER is None:
            _OBSERVER = threading.Thread(target=_observe, name="writer-telemetry", daemon=True)
            try:
                _OBSERVER.start()
            except Exception:
                _OBSERVER = None
                raise


def _observe() -> None:
    global _OBSERVER
    while not _WAKE.wait(_HEARTBEAT_S):
        with _OBSERVER_LOCK:
            traces = list(_TRACES)
            if not traces:
                _OBSERVER = None
                return
        for trace in traces:
            try:
                trace.heartbeat()
            except Exception:
                _LOG.warning("writer_observer_failed")
        traces.clear()  # Do not keep an otherwise abandoned trace alive for 5s.


class TransactionTrace:
    def __init__(self, database: Path, writer: str, claim: str, start: float,
                 deadline: float, configured_budget_s: float):
        self.database = database
        self.writer = writer
        self.claim = claim
        self.start = start
        self.deadline = deadline
        self.configured_budget_s = configured_budget_s
        self.lock = threading.RLock()
        self.owner_thread = weakref.ref(threading.current_thread())
        self.thread_id = threading.get_ident()
        self.identity = process_identity()
        path = os.path.normcase(str(database.resolve()))
        try:
            stat = database.stat()
            file_identity = [stat.st_dev, stat.st_ino]
        except OSError:
            file_identity = None
        self.db_identity = {"db_path": path,
                            "db_key": hashlib.sha256(path.encode("utf-8")).hexdigest(),
                            "db_file_identity": file_identity}
        self.family, self.phase = _FAMILIES.get(writer, ("unknown", "unknown"))
        self.sequence = 0
        self.metric_io_ms = 0.0
        self.metric_errors = 0
        self.slot_acquired: float | None = None
        self.last_progress = start
        self.last_emitted = start
        self.state = "queued"
        self.closed = False

    def record(self, event: str, *, now: float | None = None, **values: Any) -> None:
        with self.lock:
            if self.closed:
                return
            now = time.monotonic() if now is None else now
            if event == "in_flight" and now - self.last_emitted < _HEARTBEAT_S:
                return
            terminal = event in ("released", "deferred", "cancelled")
            if event == "admitted":
                self.state = "admitted"
                self.slot_acquired = values.pop("slot_acquired_mono", now)
            elif terminal:
                self.state = event
            self.sequence += 1
            self.last_emitted = now
            owner = self.owner_thread()
            observed_ts = time.time()
            # "now" can be the earlier physical-unlock/queue instant. Logging
            # latency must not extend ownership or shift the demand arrival.
            event_ts = observed_ts - max(0., time.monotonic() - now)
            payload = {
                "schema": "writer_lifecycle.v2", **self.identity, **self.db_identity,
                "event": event, "event_sequence": self.sequence, "writer": self.writer,
                "claim": self.claim, "thread": self.thread_id,
                "family": self.family, "phase": self.phase,
                "family_mapping": "explicit" if self.family != "unknown" else "unmapped",
                "ts": event_ts, "utc": datetime.fromtimestamp(event_ts, timezone.utc).isoformat(),
                "observed_ts": observed_ts,
                "mono_s": now, "state": self.state,
                "configured_budget_s": self.configured_budget_s,
                "requested_budget_s": max(0., self.deadline - self.start),
                "deadline_mono_s": self.deadline,
                "age_ms": max(0., (now - self.start) * 1000),
                "admission_wait_ms": max(0., ((self.slot_acquired if self.slot_acquired is not None else now) - self.start) * 1000),
                "hold_ms": max(0., (now - self.slot_acquired) * 1000) if self.slot_acquired is not None else 0.,
                "sqlite_ms": 0.,
                "owner_thread_alive": bool(owner is not None and owner.is_alive()),
                "last_progress_age_ms": max(0., (now - self.last_progress) * 1000),
                "progress_semantics": "completed_call_not_heartbeat",
                "metric_io_ms_before_event": self.metric_io_ms,
                "metric_errors_before_event": self.metric_errors,
                **values,
            }
            if terminal:
                self.closed = True
        if terminal:
            with _OBSERVER_LOCK:
                _TRACES.discard(self)
        # Never retain a trace mutex during journal I/O: JSON allocation may
        # finalize another connection while the observer is emitting its trace.
        # event_sequence, not append order, orders a claim across observer races.
        tick = time.perf_counter()
        failed = 0
        try:
            _append(self.database, payload)
        except Exception:
            failed = 1
            _LOG.warning("writer_admission_metric_failed", exc_info=True)
        finally:
            elapsed = (time.perf_counter() - tick) * 1000
            with self.lock:
                self.metric_errors += failed
                self.metric_io_ms += elapsed

    def progress(self) -> None:
        with self.lock:
            self.last_progress = time.monotonic()

    def heartbeat(self) -> None:
        self.record("in_flight")


def begin(database: Path | None, writer: str, claim: str, start: float,
          deadline: float, configured_budget_s: float) -> TransactionTrace | None:
    if database is None:
        return None
    try:
        trace = TransactionTrace(database, writer, claim, start, deadline, configured_budget_s)
        trace.record("queued", now=start)
        _watch(trace)
        return trace
    except Exception:
        _LOG.warning("writer_telemetry_begin_failed", exc_info=True)
        return None


def reason_for(exc: BaseException) -> str:
    known = {"INTERACTIVE_READER_ACTIVE", "INTERACTIVE_GATE_BUSY", "WRITER_ADMISSION_BUSY",
             "WRITER_REQUEST_DEADLINE", "QNIGHT_APPLY_ACTIVE"}
    text = str(exc)
    return text if text in known else type(exc).__name__
