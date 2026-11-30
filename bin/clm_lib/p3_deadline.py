"""Absolute-deadline transport guard + per-request seam account (P3 plan A).

WHY this module exists: asyncio.wait_for only cancels the coroutine wrapper;
the sync worker underneath (asyncio.to_thread) keeps running, and asyncio.run
then WAITS for the default executor at loop shutdown. A urlopen per-op timeout
cannot stop a peer trickling one byte per interval either -- every read stays
under the timeout while the wall clock runs away. The only mechanism proven
live in this repo that interrupts such a peer is the socket-shutdown timer in
the SSE handler (clm_librarian_api.py _ask_stream_local, resp.fp.raw._sock +
threading.Timer + SHUT_RDWR + settimeout(min(idle, remaining)) + 8 MiB wire
budget). TransportGuard reuses exactly that mechanism for the P3 seam.

Components:
- TransportGuard: holds the urllib response socket, arms an absolute-deadline
  Timer that shutdown(SHUT_RDWR)s it, exposes check()/set_read_timeout() for
  the chunked reader, and records a close receipt. If the internal urllib
  socket chain (resp.fp.raw._sock) is unavailable the guard records
  armed=False and fails LOUD at the cancellation gate instead of pretending
  the slow-drip case is covered.
- SeamRequest: one per owned P3 request. Owns the dedicated ThreadPoolExecutor
  (never the loop default executor, so asyncio.run cannot block the caller on
  residual work), the receipt timeline, and the deferred admission release:
  the ticket is released only after EVERY submitted worker has really exited
  (stopped_event), never early in a finally while residue is alive.
- wait_for_local_lease: deadline-bound acquire loop shared by the P3 seam and
  the /ask JSON + SSE local legs (V2 cross-route fence).

All clocks are time.monotonic (the p26 wall-clock inventory must not grow).
Importing this module spawns no thread and opens no socket.
"""
from __future__ import annotations

import socket
import threading
import time
from threading import Timer
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable


class TransportGuard:
    """Absolute deadline for ONE guarded HTTP response (monotonic seconds).

    arm() must be called as soon as headers arrive; the timer then owns the
    interrupt even while a read is blocked. close() cancels/joins the timer
    BEFORE the response descriptor is closed (descriptor ownership stays with
    the response until the timer is joined -- same ordering as the SSE
    handler finally block).
    """

    def __init__(self, deadline: float):
        self.deadline = float(deadline)
        self.expired = threading.Event()
        self.armed = False
        self.transport_closed = False
        self.closed_at: float | None = None
        self.closed_clean = False
        self.bytes_read = 0
        self._sock: socket.socket | None = None
        self._timer: Timer | None = None
        self._lock = threading.Lock()

    def arm(self, resp: Any) -> None:
        # Internal urllib chain, measured live in the SSE handler. A future
        # Python may change it: armed=False is then surfaced, never hidden.
        self._sock = getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)
        if self._sock is None:
            self.armed = False
            return
        self.armed = True
        delay = max(0.0, self.deadline - time.monotonic())
        self._timer = Timer(delay, self._expire)
        self._timer.daemon = True
        self._timer.start()

    def _expire(self) -> None:
        self.expired.set()
        sock = self._sock
        if sock is None:
            return
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        with self._lock:
            self.transport_closed = True
            if self.closed_at is None:
                self.closed_at = time.monotonic()

    def mark_expired(self) -> None:
        self.expired.set()

    def check(self) -> None:
        if self.expired.is_set() or time.monotonic() >= self.deadline:
            self.expired.set()
            raise TimeoutError("P3_DEADLINE_EXCEEDED")

    def set_read_timeout(self, seconds: float) -> None:
        if self._sock is not None:
            try:
                self._sock.settimeout(max(0.05, float(seconds)))
            except OSError:
                pass

    def note_bytes(self, count: int) -> None:
        self.bytes_read += int(count)

    def close(self) -> None:
        timer = self._timer
        if timer is not None:
            timer.cancel()
            if timer.is_alive():
                timer.join(1)
        with self._lock:
            self.closed_clean = True
            if self.closed_at is None:
                self.closed_at = time.monotonic()
            if not self.transport_closed:
                # Normal completion: the caller closes the response right
                # after this returns; record the transport as closed here so
                # the receipt exists on both the happy and cancelled paths.
                self.transport_closed = True

    def receipt(self) -> dict[str, Any]:
        with self._lock:
            return {"armed": self.armed,
                    "expired": self.expired.is_set(),
                    "transport_closed": self.transport_closed,
                    "closed_clean": self.closed_clean,
                    "closed_at": self.closed_at,
                    "bytes_read": self.bytes_read}


class SeamRequest:
    """Per-request owned seam account: executor + receipts + deferred release.

    INV-1 (spec): every acquire has exactly one release, and release happens
    only after all submitted sync workers have exited. Success path releases
    synchronously once all stopped_events are set; a timeout with live residue
    defers the release to the LAST worker exit (worker wrapper callback), so
    the pool keeps counting the residual generation and the next request
    cannot overlap it (INV-2). The executor is per-request and shut down with
    wait=False, so the caller wall is bounded by the deadline, not by residue.

    Known accepted trade-off (spec risk 4): ThreadPoolExecutor workers are
    non-daemon and joined at interpreter exit (Python 3.12 atexit). Residual
    bounds are finite (generation ~ms after socket shutdown; retrieval bounded
    by the landed per-leg walls), so process exit waits at most that bound.
    """

    def __init__(self, receipt: float, deadline: float, stage_total_s: float):
        self.receipt = float(receipt)
        self.deadline = float(deadline)
        self.stage_total_s = float(stage_total_s)
        self.executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="p3-seam")
        self.receipts: dict[str, Any] = {"receipt": self.receipt, "deadline": self.deadline}
        self._stops: list[threading.Event] = []
        self._exit_times: list[float] = []
        self._lock = threading.Lock()
        self._on_quiescent: list[Callable[[], Any]] = []
        self._released = False
        # F-01: submission stays OPEN until the pipeline closes it. While
        # open, a worker exit must NOT fire the final release -- a later
        # stage (llm) may still submit. F-10: after close, ZERO workers is a
        # valid quiescent state (release exactly once).
        self._submission_closed = False
        # R5-N03: per-instance live-worker count (diagnostics only, R6-N04).
        self._live_workers = 0
        # R6-N04: every successfully submitted future, for proven retirement.
        self._futures: list[Any] = []
        # R7-N03: every registered stop still awaiting wrapper exit/cancel.
        self._pending_stops: set[threading.Event] = set()
        # R10-N05: this request's entry lease capability (set by the handler).
        self.entry_lease: Any = None
        # R11-N07: completion-thread guard (declared for atomic check+set).
        self._completion_started = False
        self.release_at: float | None = None
        self.release_mode: str | None = None

    def stamp(self, name: str, value: Any = None) -> None:
        with self._lock:
            self.receipts[name] = time.monotonic() if value is None else value

    def remaining(self) -> float:
        return self.deadline - time.monotonic()

    def submit(self, fn: Callable[[], Any]) -> tuple[threading.Event, Any]:
        """Run one sync worker on the OWNED executor; return (stopped_event, future).

        R9 DETERMINISTIC ACCOUNTING: the stop event is registered under _lock
        BEFORE the executor call. The wrapper checks submission_closed +
        cancelled_flag BEFORE running fn, so a task dispatched after a
        concurrent close/shutdown skips fn and completes its own account.
        Retirement is proven by EXECUTOR TERMINATION (shutdown wait), never by
        a timing-based daemon reconcile or the wrapper-entry counter.
        """
        stopped = threading.Event()
        cancelled_flag = threading.Event()
        with self._lock:
            if self._submission_closed:
                raise RuntimeError("P3_SEAM_SUBMISSION_CLOSED")
            self._stops.append(stopped)

        def wrapper():
            with self._lock:
                self._live_workers += 1
                # R9: a task dispatched but whose submission was closed and
                # cancelled concurrently must NOT run fn; it completes its own
                # account here (no reconcile guess needed).
                skip = cancelled_flag.is_set()
            try:
                if skip:
                    return None
                return fn()
            finally:
                with self._lock:
                    self._live_workers -= 1
                    self._exit_times.append(time.monotonic())
                    self.receipts["thread_stopped_at"] = max(self._exit_times)
                stopped.set()
                self._maybe_fire()

        future = None
        try:
            future = self.executor.submit(wrapper)
            with self._lock:
                self._futures.append(future)
        except BaseException:
            # R2-N04 + R3-N03: submit raised. The task may or may not be
            # enqueued. cancelled_flag makes the wrapper skip fn if it runs.
            # If the executor has NO worker thread, nothing can run it ->
            # retire now; otherwise the wrapper skip (or executor-termination
            # proof at shutdown) completes the account.
            cancelled_flag.set()
            if future is None:
                if not self.executor._threads:
                    stopped.set()
                    self._maybe_fire()
            else:
                try:
                    future.cancel()
                except Exception:
                    pass
                if future.cancelled():
                    stopped.set()
                    self._maybe_fire()
                else:
                    def _on_done(f):
                        stopped.set()
                        self._maybe_fire()
                    future.add_done_callback(_on_done)
            raise
        def _cancelled(evt):
            stopped.set()
            self._maybe_fire()
        future.add_done_callback(lambda f: _cancelled(f) if f.cancelled() else None)
        return stopped, future

    def close_submission(self) -> None:
        """F-01: the pipeline finished submitting; from now on quiescence =
        every accounted worker stopped (or zero workers, F-10)."""
        with self._lock:
            self._submission_closed = True
        self._maybe_fire()

    def on_quiescent(self, callback: Callable[[], Any]) -> None:
        with self._lock:
            if self._released:
                fire = True
            else:
                self._on_quiescent.append(callback)
                fire = False
        if fire:
            callback()

    def _maybe_fire(self) -> None:
        with self._lock:
            if self._released or not self._submission_closed:
                return
            if not all(s.is_set() for s in self._stops):
                return
            # F-10: closed + zero workers IS quiescent.
            self._released = True
            # TRUE release timestamp -- never lifted to thread_stopped_at.
            self.release_at = time.monotonic()
            self.receipts["release_at"] = self.release_at
            callbacks = list(self._on_quiescent)
        for callback in callbacks:
            callback()

    def all_stopped(self) -> bool:
        with self._lock:
            return self._submission_closed and all(s.is_set() for s in self._stops)

    def thread_stopped_at(self) -> float | None:
        with self._lock:
            return max(self._exit_times) if self._exit_times else None

    def wait_stopped(self, timeout: float) -> bool:
        end = time.monotonic() + max(0.0, timeout)
        while True:
            if self.all_stopped():
                return True
            left = end - time.monotonic()
            if left <= 0:
                return False
            time.sleep(min(0.02, left))

    def release(self, mode: str) -> str:
        """Synchronous release ONLY when every worker already exited.

        Returns "released" or "deferred_pending_thread_stop"; the deferred
        path fires the registered callbacks from the worker wrapper instead.
        """
        self.close_submission()
        with self._lock:
            done = self._released
        if done:
            with self._lock:
                self.release_mode = mode
            return "released"
        with self._lock:
            self.release_mode = "deferred_pending_thread_stop"
        return "deferred_pending_thread_stop"

    def shutdown(self, wait_bound: float = 0.0) -> None:
        """R9 DETERMINISTIC SHUTDOWN: close submission, then wait for the
        executor to TERMINATE (bounded by wait_bound). Once terminated, NO
        thread of this executor can run any task, so every still-unset stop
        event is PROVABLY an orphan (queued-cancelled or never-started) and is
        force-set exactly once. No timing-based daemon reconcile; the proof is
        executor termination, not a clock. Running residue keeps its account
        until its wrapper exit sets the stop (before termination).

        wait_bound=0 (default, caller path): do NOT block the caller; a single
        completion thread waits for the REAL termination and retires orphans
        then. wait_bound>0 (test/explicit drain): wait up to that bound inline.
        Either way the retirement proof is executor termination, never a guess
        about live_workers==0, and residue of any length is handled correctly."""
        self.close_submission()
        self.executor.shutdown(wait=False, cancel_futures=True)
        self._retire_on_termination(bound=wait_bound)

    def _retire_on_termination(self, bound: float) -> None:
        """Wait up to `bound` for executor termination; retire orphan stops.
        If not terminated in bound, spawn ONE completion thread that waits for
        the real termination (no fixed 3s guess) and retires then."""
        end = time.monotonic() + max(0.0, bound)
        # bound=0: skip the inline wait entirely; go straight to the completion
        # thread (caller path must not block). Still check immediate termination.
        if self._executor_terminated():
            self._force_retire_orphans()
            return
        while time.monotonic() < end:
            if self._executor_terminated():
                self._force_retire_orphans()
                return
            with self._lock:
                pending = any(not s.is_set() for s in self._stops)
            if not pending:
                return
            time.sleep(0.02)
        # R11-N07: check+set the completion guard INSIDE one critical section
        # so concurrent shutdowns spawn exactly ONE completion thread.
        with self._lock:
            pending = any(not s.is_set() for s in self._stops)
            start_completion = pending and not self._completion_started
            if start_completion:
                self._completion_started = True
        if start_completion:
            threading.Thread(target=self._complete_on_termination, daemon=True,
                             name="p3-seam-completion").start()

    def _executor_terminated(self) -> bool:
        """True when the executor is shut down AND no worker thread of THIS
        executor is alive (all tasks finished/cancelled, queue drained)."""
        if not self.executor._shutdown:
            return False
        return not any(t.is_alive() for t in self.executor._threads)

    def _complete_on_termination(self) -> None:
        # R10-N02: NO fixed 120s clock. Retirement is driven by REAL executor
        # termination, however long the residue lives. The loop waits until the
        # executor is shut down AND no worker thread is alive (the ownership
        # proof), then retires orphan stops exactly once. A worker-exit also
        # calls _maybe_fire; this thread is the producer for LOST queued stops
        # whose wrapper never ran. No hardcoded timeout that could expire before
        # the last worker exits (the 120s bound orphaned a 120.8s residue).
        while True:
            if self._executor_terminated():
                self._force_retire_orphans()
                return
            with self._lock:
                pending = any(not s.is_set() for s in self._stops)
            if not pending:
                return
            time.sleep(0.05)

    def _force_retire_orphans(self) -> None:
        with self._lock:
            for s in self._stops:
                if not s.is_set():
                    s.set()
        self._maybe_fire()


def wait_for_local_lease(url: str, timeout: float) -> Any:
    """Deadline-bound acquire of the cross-route local lease (V2).

    Returns the lease handle, or None when the wait budget ran out. Shared by
    the P3 seam and the /ask JSON + SSE local legs so a second API-owned POST
    cannot overlap the first one on the same normalized endpoint. The fence
    is consulted even when CLM_ASK_SLOTS_GATE=0 or the contract flag is OFF
    while an old owner is still draining (spec V2/V4).
    """
    from clm_lib.p3_local_lease import acquire as lease_acquire
    end = time.monotonic() + max(0.0, float(timeout))
    while True:
        lease = lease_acquire(url)
        if lease is not None:
            return lease
        left = end - time.monotonic()
        if left <= 0:
            return None
        time.sleep(min(0.02, left))
