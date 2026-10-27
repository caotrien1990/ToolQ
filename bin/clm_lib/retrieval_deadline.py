"""Owned-process deadlines for read routes. No caller SQLite connection crosses IPC."""
from __future__ import annotations

from contextvars import ContextVar
import functools
import json
import os
from pathlib import Path
import secrets
import select
import socket
import subprocess
import sys
import threading
import time

_MAX_WIRE = 4 * 1024 * 1024
_SLOTS = threading.BoundedSemaphore(2)
_WORKER_DEADLINE = None
_CHECKPOINT = None
_CHANNEL_DEADLINE: ContextVar[float | None] = ContextVar("retrieval_channel_deadline", default=None)


DEFAULT_QUERY_BUDGET_SECONDS = 40.0


def budget_seconds():
    # A3: /query and /pre_search own a quality-first wall. Legacy P3 LLM
    # stage budgets are a different policy and cannot override this one.
    try:
        raw = str(os.environ.get("CLM_QUERY_DEADLINE_MS") or "").strip()
        return max(2.0, min(120.0, int(raw) / 1000)) if raw else DEFAULT_QUERY_BUDGET_SECONDS
    except (ValueError, OverflowError):
        return DEFAULT_QUERY_BUDGET_SECONDS


def split_budget(total_s: float) -> dict[str, float]:
    """18/20/2 at the approved 40s wall; explicit overrides retain one wall.

    Scale retrieval/rerank together for a shorter operator override, retaining
    at least 1s for response assembly. No channel may extend the hard deadline.
    """
    assembly_s = min(total_s, max(1.0, total_s * .05))
    work_s = max(0.0, total_s - assembly_s)
    return {"total_s": total_s, "retrieval_s": work_s * 9 / 19,
            "rerank_s": work_s * 10 / 19, "assembly_s": assembly_s}


def checkpoint(stage, trace=None, hits=None):
    if _CHECKPOINT is not None:
        _CHECKPOINT(stage, trace or {}, hits)


class ProgressDiagnostics(dict):
    """Publish completed measurements before a hard wall can reap the worker.

    Dictionary wire format stays unchanged. At most four intermediate sends per
    second; the route flushes once at channel exit, including partial/errors.
    No heartbeat thread invents timing for work that has not finished.
    """
    def __init__(self, stage, trace):
        super().__init__()
        self._stage = stage
        self._trace = trace
        self._last_sent = float("-inf")

    def publish(self, *, force=False):
        now = time.monotonic()
        if force or now - self._last_sent >= .25:
            checkpoint(self._stage, self._trace)
            self._last_sent = now

    def __setitem__(self, key, value):
        super().__setitem__(key, value)
        self.publish(force=key == "complete" and value is True)

    def update(self, *args, **kwargs):
        super().update(*args, **kwargs)
        self.publish(force=self.get("complete") is True)


def _degraded(stage, trace, hits, budget, reason, pid=None):
    trace = dict(trace or {})
    events = trace.get("deadline_events")
    events = list(events) if isinstance(events, list) else []
    suffix = stage.rsplit(".", 1)[-1]
    event = "budget_skipped_" + (suffix if suffix in ("semantic", "sparse") else "channel")
    events.append({"stage": stage, "action": "interrupted" if pid else "skipped",
                   "event": event, "reason": reason, "budget_left_ms": 0.0})
    # Record remaining optional channels explicitly, preserving any prior evidence.
    if suffix == "semantic":
        events.append({"stage": stage.rsplit(".", 1)[0] + ".sparse", "action": "skipped",
                       "event": "budget_skipped_sparse", "reason": reason, "budget_left_ms": 0.0})
    for branch in trace.get("branches", []):
        name = branch.get("name", "")
        if name and name != "raw":
            events.append({"stage": name + ".*", "action": "skipped",
                           "event": "budget_skipped_branch", "reason": reason, "budget_left_ms": 0.0})
    trace.update(deadline_events=events, query_budget_ms=round(budget * 1000),
                 deadline_enforced=True, interrupted_stage=stage, worker_pid=pid)
    return {"ok": True, "result": "degraded", "reason": reason,
            "degraded": True, "partial": True, "hits": hits,
            "memory_ids": [h["id"] for h in hits if "id" in h],
            "auto_queried": False, "suggested_query": "", "hints": [],
            "hit_gate": {"accepted": False, "reason_code": reason},
            "negation_gate": {"flagged": False}, "graph_hits": [],
            "retrieval_trace": trace, "events": events}


def _stop_owned(child):
    if child.poll() is None:
        child.terminate()
    try:
        child.wait(timeout=0.15)
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait(timeout=0.15)
    return child.poll() is not None



_IDLE_WORKERS = []
_IDLE_LOCK = threading.Lock()


def _worker_cache_key(routes_path, endpoint):
    root = Path(__file__).resolve().parents[1]
    files = [Path(routes_path), Path(__file__), Path(__file__).with_name("retrieval_deadline_worker.py"),
             root / "clm_semantic_embed.py", root / "clm_librarian_api.py",
             root / "clm_lib" / "semantic_snapshot.py", root / "clm_lib" / "semantic_epoch.py",
             root / "clm_lib" / "schema.py"]
    versions = tuple((str(p.resolve()), p.stat().st_mtime_ns, p.stat().st_size) for p in files)
    return versions, tuple(sorted(os.environ.items()))


def close_idle_workers():
    with _IDLE_LOCK:
        idle, _IDLE_WORKERS[:] = list(_IDLE_WORKERS), []
    for _, child, channel, _ in idle:
        channel.close()
        _stop_owned(child)


def _take_worker(key):
    with _IDLE_LOCK:
        found = next((i for i, item in enumerate(_IDLE_WORKERS) if item[0] == key), None)
        item = _IDLE_WORKERS.pop(found if found is not None else -1) if _IDLE_WORKERS else None
    if item is None:
        return None
    old_key, child, channel, stamp = item
    if old_key == key and child.poll() is None and time.monotonic() - stamp < 50:
        return child, channel
    channel.close()
    _stop_owned(child)
    return None


import atexit as _worker_atexit
_worker_atexit.register(close_idle_workers)


def execute_route(routes_path, endpoint, body, budget, *, reuse_worker=False, snapshot_db=None):
    """Hard request wall includes startup, imports, SQLite, Python, HTTP and BLAS.

    Only the dedicated child is terminated; it opens its own connections.
    Socket IPC is bounded/nonblocking in the parent. No timeout executor threads.
    """
    start = time.monotonic()
    deadline = start + budget
    trace, hits, stage = {}, [], "request.startup"
    checkpoint_started = None
    if not _SLOTS.acquire(blocking=False):
        out = _degraded(stage, trace, hits, budget, "retrieval_capacity")
        out["elapsed_ms"] = round((time.monotonic() - start) * 1000)
        return out
    listener = channel = child = None
    result = None
    # Completed partial results may reuse caches; synthetic timeout results may not.
    completed = False
    retained = False
    cache_key = None
    snapshot_lease = None
    try:
        token = secrets.token_hex(24)
        snapshot_payload = None
        if snapshot_db is not None:
            try:
                from clm_lib.semantic_snapshot import OWNER
                from clm_semantic_embed import MODEL_VERSION
                snapshot_lease = OWNER.offer(str(snapshot_db), MODEL_VERSION)
                snapshot_payload = snapshot_lease.payload
            except Exception as exc:
                snapshot_payload = {"status": f"unavailable:{type(exc).__name__}", "ready": None}
        payload = json.dumps({"body": body, "deadline": deadline, "endpoint": endpoint,
                              "semantic_snapshot": snapshot_payload}, ensure_ascii=False).encode() + b"\n"
        if len(payload) > _MAX_WIRE:
            raise ValueError("retrieval request exceeds IPC bound")
        cache_key = _worker_cache_key(routes_path, endpoint) if reuse_worker else None
        lease = _take_worker(cache_key) if reuse_worker else None
        if lease:
            child, channel = lease
        else:
            listener = socket.socket()
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.setblocking(False)
            env = dict(os.environ)
            env.update(OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1",
                       PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
            worker = Path(__file__).with_name("retrieval_deadline_worker.py")
            child = subprocess.Popen(
                [sys.executable, str(worker), str(listener.getsockname()[1]),
                 token, str(Path(routes_path).resolve()), endpoint],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                env=env, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        incoming = bytearray()
        outgoing = payload if lease else b""
        authenticated = bool(lease)
        while time.monotonic() < deadline:
            left = deadline - time.monotonic()
            watch = channel or listener
            if watch is None:
                raise ValueError("retrieval IPC unavailable")
            readable, writable, _ = select.select(
                [watch], [channel] if channel and outgoing else [], [], min(0.05, max(0, left)))
            if channel is None and listener is not None and readable:
                channel, _ = listener.accept()
                channel.setblocking(False)
                continue
            if writable and channel is not None:
                sent = channel.send(outgoing)
                outgoing = outgoing[sent:]
            if readable and channel:
                chunk = channel.recv(65536)
                if not chunk:
                    break
                incoming.extend(chunk)
                if len(incoming) > _MAX_WIRE:
                    raise ValueError("retrieval response exceeds IPC bound")
                while b"\n" in incoming:
                    line, _, tail = incoming.partition(b"\n")
                    incoming = bytearray(tail)
                    msg = json.loads(line)
                    if not authenticated:
                        if msg != {"token": token}:
                            raise ValueError("retrieval worker authentication failed")
                        authenticated = True
                        outgoing = payload
                        continue
                    if not isinstance(msg, dict):
                        raise ValueError("invalid retrieval worker message")
                    if msg.get("kind") == "checkpoint":
                        next_stage = str(msg.get("stage") or stage)
                        if checkpoint_started is None or next_stage != stage:
                            checkpoint_started = time.monotonic()
                        stage = next_stage
                        if isinstance(msg.get("trace"), dict):
                            trace = msg["trace"]
                        if isinstance(msg.get("hits"), list):
                            hits = [h for h in msg["hits"] if isinstance(h, dict)]
                    elif msg.get("kind") == "result":
                        if not isinstance(msg.get("value"), dict):
                            raise ValueError("invalid retrieval worker result")
                        result = msg["value"]
                        completed = True
                        break
                if result is not None:
                    break
            if child.poll() is not None and not readable:
                break
        if result is None:
            reason = "deadline_exceeded" if time.monotonic() >= deadline else "retrieval_worker_exit"
            result = _degraded(stage, trace, hits, budget, reason, child.pid)
    except (OSError, ValueError, TypeError) as exc:
        result = _degraded(stage, trace, hits, budget, "retrieval_worker_error",
                           child.pid if child else None)
        result["error_name"] = type(exc).__name__
    finally:
        if not completed and result is not None and checkpoint_started is not None:
            result["retrieval_trace"]["interrupted_stage_timing"] = {
                "elapsed_ms": round((time.monotonic() - checkpoint_started) * 1000, 3),
                "source": "parent_checkpoint_receipt",
            }
        if listener:
            listener.close()
        try:
            retained = bool(reuse_worker and cache_key is not None and child and channel
                            and completed and result and result.get("ok")
                            and child.poll() is None and time.monotonic() < deadline)
            if retained:
                with _IDLE_LOCK:
                    _IDLE_WORKERS.append((cache_key, child, channel, time.monotonic()))
                stopped = False
            else:
                if channel:
                    channel.close()
                stopped = _stop_owned(child) if child else True
        finally:
            try:
                if snapshot_lease is not None:
                    snapshot_lease.close()
            finally:
                _SLOTS.release()
    if result is None:
        result = _degraded(stage, trace, hits, budget, "retrieval_worker_exit")
    trace = result.get("retrieval_trace")
    trace = trace if isinstance(trace, dict) else {}
    events = trace.get("deadline_events")
    events = [dict(e) for e in events if isinstance(e, dict)] if isinstance(events, list) else []
    for event in events:
        if not event.get("event"):
            suffix = str(event.get("stage", "channel")).rsplit(".", 1)[-1]
            event["event"] = "budget_skipped_" + suffix
    trace.update(deadline_events=events, query_budget_ms=round(budget * 1000),
                 deadline_enforced=True, worker_reaped=stopped, worker_retained=retained,
                 worker_pid=child.pid if child else None)
    result.update(retrieval_trace=trace, events=events,
                  elapsed_ms=round((time.monotonic() - start) * 1000))
    return result


def bounded_route(fn, routes_path):
    @functools.wraps(fn)
    def bounded(body):
        start = time.monotonic()
        budget = budget_seconds()
        bind = fn.__globals__.get("_bind_api_globals")
        if bind:
            bind()
        result = execute_route(routes_path, fn.__name__, body,
                               max(0.0, budget - (time.monotonic() - start)), reuse_worker=True,
                               snapshot_db=fn.__globals__.get("DB_PATH"))
        feedback = fn.__globals__.get("_schedule_retrieval_feedback")
        if feedback and result.get("hits") and not result.get("partial"):
            from clm_lib.retrieval_contract import query_text
            query = query_text(body, allow_action=fn.__name__ == "handle_pre_search")
            feedback(result["hits"], query)
        result["elapsed_ms"] = round((time.monotonic() - start) * 1000)
        from clm_lib.retrieval_health import record
        record(result, elapsed_ms=result["elapsed_ms"], budget_s=budget)
        return result
    return bounded
