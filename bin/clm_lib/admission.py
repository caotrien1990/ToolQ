# -*- coding: utf-8 -*-
"""Single decision point for LLM generation admission (PLAN -1.3 / 3.10 core).

CONTRACT: Qwen :8088 is a scarce CPU/RAM slot, not an unbounded queue.
  * max active generation (default 2)
  * queue-depth cap — overflow is refused immediately (ADMISSION_QUEUE_FULL)
  * timeout budget starts at the admit request, NOT at generation start
    (queue wait counts)
  * interactive (ask / query / pre_search / ask_stream) outranks batch
    (qsleep / qnight / backfill / distill / embed)

This module is the CODE gate. I1 interactive_gate.json remains the
cross-process yield signal for distill; this pool is the in-process slot
accountant for the HTTP server (ThreadingHTTPServer). Product UI / 429
status / metrics.json live in 3.10B — not here.

There is no silent fallback: a refused request raises AdmissionRejected
with a stable error_name. Callers must not swallow it into a generation.
"""
from __future__ import annotations

import os
import threading
import time
import uuid
from collections import deque
from typing import Any, Callable, Deque, Dict, Optional

INTERACTIVE = "interactive"
BATCH = "batch"
KINDS = frozenset({INTERACTIVE, BATCH})

DEFAULT_MAX_ACTIVE = 2
DEFAULT_QUEUE_DEPTH = 4
DEFAULT_BUDGET_SEC = 180.0
_WAIT_SLICE_SEC = 0.05

ERROR_QUEUE_FULL = "ADMISSION_QUEUE_FULL"
ERROR_TIMEOUT_IN_QUEUE = "ADMISSION_TIMEOUT_IN_QUEUE"
ERROR_BATCH_YIELDED = "ADMISSION_BATCH_YIELDED"
ERROR_KIND = "ADMISSION_KIND_INVALID"

ClockFn = Callable[[], float]
SleepFn = Callable[[float], None]
FlagFn = Callable[[], bool]


def _env_int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        return max(lo, min(hi, int(os.environ.get(name, str(default)))))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float, lo: float, hi: float) -> float:
    try:
        return max(lo, min(hi, float(os.environ.get(name, str(default)))))
    except (TypeError, ValueError):
        return default


def normalize_kind(kind: str) -> str:
    k = str(kind or "").strip().lower()
    if k in ("ask", "ask_stream", "query", "pre_search", "interactive"):
        return INTERACTIVE
    if k in ("batch", "qsleep", "qnight", "backfill", "distill", "embed",
             "adjudicate", "dedup", "metadata", "rerank"):
        return BATCH
    return k


class AdmissionRejected(RuntimeError):
    """Raised when a generation must not start."""

    def __init__(self, error_name: str, kind: str, detail: str = "",
                 snapshot: Optional[Dict[str, Any]] = None):
        self.error_name = str(error_name)
        self.kind = str(kind or "")
        self.detail = str(detail or "")
        self.snapshot = dict(snapshot or {})
        RuntimeError.__init__(
            self,
            "%s: kind=%r %s" % (self.error_name, self.kind, self.detail),
        )

    def as_dict(self) -> Dict[str, Any]:
        out = {
            "error_name": self.error_name,
            "kind": self.kind,
            "detail": self.detail,
        }
        out.update(self.snapshot)
        return out


class AdmissionTicket:
    """Holds one active generation slot. Always release() (or use as CM)."""

    def __init__(self, pool: "AdmissionPool", kind: str, request_id: str,
                 t0: float, granted_at: float, budget_sec: float,
                 clock: ClockFn):
        self.pool = pool
        self.kind = kind
        self.request_id = request_id
        self.t0 = t0
        self.granted_at = granted_at
        self.budget_sec = budget_sec
        self.clock = clock
        self.queue_wait_s = max(0.0, granted_at - t0)
        self._released = False

    def remaining(self) -> float:
        return max(0.0, self.budget_sec - (self.clock() - self.t0))

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        self.pool._release(self)

    def __enter__(self) -> "AdmissionTicket":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


class AdmissionPool:
    """Thread-safe in-process slot accountant.

    ``interactive_active_fn`` is the cross-process I1 signal (gate file).
    Batch is refused while that flag is up OR an interactive request is
    already active/queued in this process.
    """

    def __init__(self, max_active: Optional[int] = None,
                 queue_depth: Optional[int] = None,
                 budget_sec: Optional[float] = None,
                 clock: Optional[ClockFn] = None,
                 sleep_fn: Optional[SleepFn] = None,
                 interactive_active_fn: Optional[FlagFn] = None):
        self.max_active = int(
            max_active if max_active is not None
            else _env_int("CLM_ADMISSION_MAX_ACTIVE", DEFAULT_MAX_ACTIVE, 1, 8)
        )
        self.queue_depth = int(
            queue_depth if queue_depth is not None
            else _env_int("CLM_ADMISSION_QUEUE_DEPTH", DEFAULT_QUEUE_DEPTH, 0, 32)
        )
        self.budget_sec = float(
            budget_sec if budget_sec is not None
            else _env_float("CLM_ADMISSION_BUDGET_SEC", DEFAULT_BUDGET_SEC, 1.0, 3600.0)
        )
        self.clock = clock or time.monotonic
        self.sleep_fn = sleep_fn or time.sleep
        self.interactive_active_fn = interactive_active_fn
        self._lock = threading.Lock()
        self._active: Dict[str, str] = {}
        self._q_interactive: Deque[str] = deque()
        self._q_batch: Deque[str] = deque()
        self.rejected_count = 0
        self.timeout_in_queue_count = 0
        self.batch_yielded_count = 0

    def _queued(self) -> int:
        return len(self._q_interactive) + len(self._q_batch)

    def _interactive_pressure_unlocked(self) -> bool:
        if any(k == INTERACTIVE for k in self._active.values()):
            return True
        if self._q_interactive:
            return True
        fn = self.interactive_active_fn
        if fn is None:
            return False
        try:
            return bool(fn())
        except Exception:
            return False

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "max_active": self.max_active,
                "queue_depth": self.queue_depth,
                "budget_sec": self.budget_sec,
                "active_generations": len(self._active),
                "queue_depth_current": self._queued(),
                "interactive_queued": len(self._q_interactive),
                "batch_queued": len(self._q_batch),
                "rejected_count": self.rejected_count,
                "timeout_in_queue_count": self.timeout_in_queue_count,
                "batch_yielded_count": self.batch_yielded_count,
                "interactive_pressure": self._interactive_pressure_unlocked(),
            }

    def may_generate(self, kind: str) -> bool:
        """Non-blocking: can this kind start (or at least enqueue) right now?"""
        return self.decide(kind)["action"] in ("grant", "enqueue")

    def decide(self, kind: str) -> Dict[str, Any]:
        """The one decision point. Does not wait and does not mutate."""
        k = normalize_kind(kind)
        snap = self.snapshot()
        if k not in KINDS:
            return {
                "action": "reject",
                "error_name": ERROR_KIND,
                "kind": k,
                "reason": "kind_invalid",
                **snap,
            }
        if k == BATCH and snap["interactive_pressure"]:
            return {
                "action": "reject",
                "error_name": ERROR_BATCH_YIELDED,
                "kind": k,
                "reason": "interactive_priority",
                **snap,
            }
        if snap["active_generations"] < self.max_active:
            return {
                "action": "grant",
                "kind": k,
                "reason": "slot_free",
                "position": 0,
                **snap,
            }
        if snap["queue_depth_current"] >= self.queue_depth:
            return {
                "action": "reject",
                "error_name": ERROR_QUEUE_FULL,
                "kind": k,
                "reason": "queue_full",
                **snap,
            }
        position = snap["queue_depth_current"] + 1
        if k == INTERACTIVE:
            position = snap["interactive_queued"] + 1
        else:
            position = snap["interactive_queued"] + snap["batch_queued"] + 1
        return {
            "action": "enqueue",
            "kind": k,
            "reason": "wait_for_slot",
            "position": position,
            **snap,
        }

    def acquire(self, kind: str, budget_sec: Optional[float] = None,
                request_id: Optional[str] = None) -> AdmissionTicket:
        k = normalize_kind(kind)
        if k not in KINDS:
            raise AdmissionRejected(ERROR_KIND, k, "kind must be interactive or batch")
        budget = float(self.budget_sec if budget_sec is None else budget_sec)
        if budget <= 0:
            budget = self.budget_sec
        rid = str(request_id or uuid.uuid4())
        t0 = self.clock()
        enqueued = False
        try:
            while True:
                now = self.clock()
                waited = now - t0
                decision = self.decide(k)
                if decision["action"] == "reject":
                    with self._lock:
                        if decision["error_name"] == ERROR_QUEUE_FULL:
                            self.rejected_count += 1
                        elif decision["error_name"] == ERROR_BATCH_YIELDED:
                            self.batch_yielded_count += 1
                    raise AdmissionRejected(
                        decision["error_name"], k,
                        decision.get("reason") or "",
                        decision,
                    )
                if waited >= budget:
                    with self._lock:
                        self.timeout_in_queue_count += 1
                    raise AdmissionRejected(
                        ERROR_TIMEOUT_IN_QUEUE, k,
                        "queue_wait_s=%.3f budget_s=%.3f" % (waited, budget),
                        self.snapshot(),
                    )
                if decision["action"] == "grant":
                    with self._lock:
                        # re-check under lock; another thread may have taken the slot
                        if k == BATCH and self._interactive_pressure_unlocked():
                            self.batch_yielded_count += 1
                            raise AdmissionRejected(
                                ERROR_BATCH_YIELDED, k, "interactive_priority",
                                self.snapshot(),
                            )
                        if len(self._active) < self.max_active:
                            if enqueued:
                                self._drop_queued(k, rid)
                                enqueued = False
                            self._active[rid] = k
                            return AdmissionTicket(
                                self, k, rid, t0, self.clock(), budget, self.clock,
                            )
                if not enqueued:
                    with self._lock:
                        if self._queued() >= self.queue_depth and rid not in self._q_interactive and rid not in self._q_batch:
                            self.rejected_count += 1
                            raise AdmissionRejected(
                                ERROR_QUEUE_FULL, k, "queue_full", self.snapshot(),
                            )
                        if k == INTERACTIVE:
                            self._q_interactive.append(rid)
                        else:
                            self._q_batch.append(rid)
                        enqueued = True
                remaining = budget - (self.clock() - t0)
                if remaining <= 0:
                    with self._lock:
                        self.timeout_in_queue_count += 1
                    raise AdmissionRejected(
                        ERROR_TIMEOUT_IN_QUEUE, k,
                        "queue_wait_s=%.3f budget_s=%.3f" % (self.clock() - t0, budget),
                        self.snapshot(),
                    )
                self.sleep_fn(min(_WAIT_SLICE_SEC, remaining))
        except AdmissionRejected:
            if enqueued:
                with self._lock:
                    self._drop_queued(k, rid)
            raise

    def _drop_queued(self, kind: str, request_id: str) -> None:
        q = self._q_interactive if kind == INTERACTIVE else self._q_batch
        try:
            q.remove(request_id)
        except ValueError:
            pass

    def _release(self, ticket: AdmissionTicket) -> None:
        with self._lock:
            self._active.pop(ticket.request_id, None)
            self._drop_queued(ticket.kind, ticket.request_id)


_DEFAULT_POOL: Optional[AdmissionPool] = None
_DEFAULT_LOCK = threading.Lock()


def get_pool() -> AdmissionPool:
    global _DEFAULT_POOL
    with _DEFAULT_LOCK:
        if _DEFAULT_POOL is None:
            _DEFAULT_POOL = AdmissionPool()
        return _DEFAULT_POOL


def reset_pool_for_tests() -> None:
    """Drop the process singleton. Tests only."""
    global _DEFAULT_POOL
    with _DEFAULT_LOCK:
        _DEFAULT_POOL = None
