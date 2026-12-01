"""P3 seam cancellation gates (spec TOOLQ_P3_SEAM_CONVERGENCE_20261129 §5 A/B).

Four cases on an isolated loopback fake server (port 0, never :8088):
(i)   delayed headers  -- absolute deadline cuts BEFORE any response;
(ii)  slow-drip        -- per-op timeouts cannot see it; the socket-shutdown
      timer must cut at D even though bytes keep arriving (positive control:
      bytes WERE received before the cut);
(iii) blocked retrieval + queue delay -- the RECEIPT deadline (V1) is consumed
      by admission queue wait; generation POST count must stay 0; residue is
      accounted (ticket held) until the worker really exits;
(iv)  cancel + linger  -- EOF is not inference-stop; the next request must not
      POST until transport-closed + explicit /slots idle + worker stop, and
      max concurrent generation stays 1.

Mutant controls (spec gate C) are included: disabling the timer, per-op-only
reads, early release, and resetting D after the slot must each turn the
corresponding case RED.
"""
from __future__ import annotations

import json
import os
import threading
import time

import pytest

from clm_lib import admission, backend_guard, p3_ask_adapter, p3_local_lease
from clm_lib import routes_read
from p3_seam_support import (FakeLocalServer, prepared_fixture, seam_threads,
                             wait_no_seam_threads)


@pytest.fixture
def seam_env(monkeypatch, tmp_path):
    """Owned-P3 environment: real pool max_active=1, fake endpoint resolver,
    no live service, contract flag ON, adaptive OFF (deterministic stages)."""
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for name in (*backend_guard.BACKEND_ENV_NAMES, *backend_guard.URL_ENV_NAMES):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(routes_read, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes_read, "log_event", lambda e: None, raising=False)
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "clamp_int", lambda v, d, lo, hi: d, raising=False)
    monkeypatch.setattr(routes_read, "HOME", tmp_path, raising=False)
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()
    pool = admission.AdmissionPool(max_active=1, queue_depth=4, budget_sec=600.0)
    servers = []

    def make_server():
        srv = FakeLocalServer()
        # Healthy default: the fake server reports idle promptly so the lease
        # idle-proof does not park the worker for the full 30s probe window.
        # Cases that model a lingering inference set force_idle=False and
        # mode_busy_until_stop=True explicitly.
        srv.force_idle = True
        servers.append(srv)
        monkeypatch.setattr(backend_guard, "resolve_backend",
                            lambda *a, **k: {"backend": "local", "url": srv.url,
                                             "cloud": False, "headers": {},
                                             "call_context": "ask", "target": "qnight",
                                             "model": "", "cloud_signals": []})
        # R9 grant-at-entry: the entry lease is granted on LOCAL_QWEN_URL, so
        # point it at the fake server too (else idle probes hit real :8088).
        monkeypatch.setattr(backend_guard, "LOCAL_QWEN_URL", srv.base + "/v1/chat/completions", raising=False)
        return srv

    yield pool, make_server
    for srv in servers:
        srv.stop()
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()
    wait_no_seam_threads(3.0)


def _adapter():
    return p3_ask_adapter.install_trusted_p3_ask_adapter()


def _receipt_budget(budget):
    """receipt in the past => D = receipt + min(stage_total=30, pool=600).

    With pool budget 600 the min is the S0 stage total (30s), so a receipt
    (30 - budget) seconds in the past leaves exactly `budget` seconds of D.
    """
    return time.monotonic() - (30.0 - budget)


def test_case_i_delayed_headers_cut_at_receipt_deadline(seam_env, monkeypatch):
    """WHY: a server silent BEFORE headers must be cut at the absolute
    deadline D (receipt-anchored), not at a nominal 180s per-op backstop;
    the worker thread must die and the ticket release exactly once."""
    pool, make_server = seam_env
    srv = make_server()
    srv.url += "?mode=delayed&delay=5"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    adapter = _adapter()
    t0 = time.monotonic()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool,
                               receipt=_receipt_budget(1.5))
    elapsed = time.monotonic() - t0
    assert reply["result"] == "p3_background"
    assert reply["state"] == "degraded"
    assert reply["cut_layer"] == "llm"
    assert reply["reason"] == "stage_s0_llm_budget_exhausted"
    assert elapsed <= 1.5 + 0.6, elapsed  # INV-3: caller wall bounded by D
    assert wait_no_seam_threads(2.0), seam_threads()
    assert pool.snapshot()["active_generations"] == 0
    assert len(srv.posts) == 1
    # the worker stamps the transport receipt after the cut; wait for it
    deadline = time.monotonic() + 3.0
    while not srv.disconnects and time.monotonic() < deadline:
        time.sleep(0.02)
    assert srv.disconnects, "server must see the client cut before its delay"
    assert wait_no_seam_threads(2.0)
    assert not p3_local_lease.busy(srv.url)


def test_case_ii_slow_drip_cut_at_deadline_positive_control(seam_env, monkeypatch):
    """WHY: every read stays under any per-op timeout while bytes drip; only
    the absolute socket-shutdown timer can stop it. Positive control: bytes
    WERE received before the cut, and the cut still lands at D."""
    pool, make_server = seam_env
    srv = make_server()
    srv.url += "?mode=drip&interval=0.05"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    adapter = _adapter()
    t0 = time.monotonic()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool,
                               receipt=_receipt_budget(1.0))
    elapsed = time.monotonic() - t0
    assert reply["state"] == "degraded" and reply["cut_layer"] == "llm"
    assert elapsed <= 1.0 + 0.6, elapsed
    # positive control: the drip ran >5x the per-read idle slice budget share
    # capture the guard receipt (stamped by the worker after the cut)
    from clm_lib import p3_deadline
    captured = []
    orig_receipt = p3_deadline.TransportGuard.receipt
    def cap(self):
        r = orig_receipt(self)
        captured.append(r)
        return r
    monkeypatch.setattr(p3_deadline.TransportGuard, "receipt", cap)
    # re-run to capture (the first run above already validated timing)
    reply2 = p3_ask_adapter.run(adapter, {"question": "q"}, pool,
                                receipt=_receipt_budget(1.5))
    assert reply2["state"] == "degraded"
    assert wait_no_seam_threads(2.0)
    transport = captured[-1]
    assert transport["armed"] is True, "urllib socket chain missing -> gate fails loud"
    assert transport["expired"] is True and transport["transport_closed"] is True
    assert transport["bytes_read"] > 0, "drip must have delivered bytes before the cut"
    assert transport["bytes_read"] < 8 * 1024 * 1024
    assert wait_no_seam_threads(2.0), seam_threads()
    stopped = reply["p3_cancellation"]["thread_stopped_at"]
    closed = reply["p3_cancellation"]["transport_closed"]
    assert stopped is not None and closed is not None
    assert (stopped - closed) <= 0.5, (stopped, closed)  # residual bound
    assert pool.snapshot()["active_generations"] == 0
    assert srv.disconnects, "server must record the forced disconnect"


def test_case_iii_queue_and_retrieval_consume_receipt_no_generation(seam_env, monkeypatch):
    """WHY (V1): D starts at RECEIPT. Admission queue wait and a blocked
    retrieval consume it; generation must never POST once D is exhausted, and
    the residual retrieval worker keeps its ticket until it really exits."""
    pool, make_server = seam_env
    pool.budget_sec = 2.5  # min(stage 30, pool 2.5) = 2.5 -> D = receipt + 2.5
    srv = make_server()
    blocker_ticket = pool.acquire("ask")  # occupy the single slot
    release_gate = threading.Event()
    retrieval_started = threading.Event()
    retrieval_stopped = []

    def blocked_prepare(body):
        retrieval_started.set()
        release_gate.wait(5.0)
        retrieval_stopped.append(time.monotonic())
        return prepared_fixture()

    monkeypatch.setattr(routes_read, "ask_prepare", blocked_prepare)
    adapter = _adapter()
    # receipt 1.5s in the past, pool budget 2.5 -> D = now + 1.0. The blocker
    # holds the slot 0.7s: queue wait CONSUMES D (V1), leaving ~0.3s for the
    # blocked retrieval -> pre_search cut, generation POST 0. A remaining-based
    # budget (mutant: reset D after grant) would keep ~2.5s and run retrieval
    # to completion + generation -> this test goes RED.
    receipt = time.monotonic() - 1.5
    timer = threading.Timer(0.7, blocker_ticket.release)
    timer.start()
    t0 = time.monotonic()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool, receipt=receipt)
    elapsed = time.monotonic() - t0
    timer.join(2)
    assert reply["state"] == "degraded"
    assert reply["cut_layer"] == "pre_search"
    assert reply["reason"] == "stage_s0_pre_search_budget_exhausted"
    assert elapsed <= 1.5, elapsed
    assert len(srv.posts) == 0, "generation POST must be 0 when D is exhausted"
    # residue accounting: the blocked retrieval worker may still be alive at
    # return; its ticket must remain counted until the worker exits (INV-1).
    if not release_gate.is_set():
        assert reply["admission_release"] == "deferred_pending_thread_stop"
        assert pool.snapshot()["active_generations"] == 1
    release_gate.set()
    assert wait_no_seam_threads(3.0), seam_threads()
    deadline = time.monotonic() + 2.0
    while pool.snapshot()["active_generations"] != 0 and time.monotonic() < deadline:
        time.sleep(0.02)
    assert pool.snapshot()["active_generations"] == 0
    assert retrieval_stopped, "blocked retrieval must have exited"
    receipts = reply["p3_cancellation"]
    if receipts.get("release_at") is not None:
        assert receipts["release_at"] >= receipts["thread_stopped_at"]
    assert not p3_local_lease.busy(srv.url)


def test_case_iv_linger_after_eof_blocks_next_post(seam_env, monkeypatch):
    """WHY: EOF/client-shutdown is NOT proof the server stopped generating.
    After cancelling A, the lease must hold until transport-closed AND an
    explicit /slots idle; B submitted immediately must not POST meanwhile.
    F-06: A's ticket released EXACTLY once, after its worker stopped; the next
    POST is at/after A's real idle proof; max concurrency asserted over the
    WHOLE A/B window (no force_idle faking the oracle)."""
    pool, make_server = seam_env
    srv = make_server()
    srv.url += "?mode=drip&interval=0.05"
    # The harness reports idle only when the fake inference REALLY stops
    # (mode_busy_until_stop), not a forced flag.
    srv.mode_busy_until_stop = True
    srv.force_idle = False
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    # Capture the lease objects so the test can read the LIVE idle proof after
    # the reaper finishes (the envelope receipt is a frozen snapshot).
    leases = []
    orig_acquire = p3_local_lease.acquire
    def cap_acquire(*a, **k):
        x = orig_acquire(*a, **k)
        if x is not None:
            leases.append(x)
        return x
    monkeypatch.setattr(p3_local_lease, "acquire", cap_acquire)
    # R11: the seam grants via grant_at_entry (no-capability path); capture it
    # too so the LIVE idle-proof read sees the same lease objects.
    orig_grant = p3_local_lease.grant_at_entry
    def cap_grant(url, owner, *, want_on):
        st, pay = orig_grant(url, owner, want_on=want_on)
        if st == p3_local_lease.ACQUIRED and pay is not None:
            leases.append(pay)
        return st, pay
    monkeypatch.setattr(p3_local_lease, "grant_at_entry", cap_grant)
    # Count A's ticket releases by request_id so B/b2 releases do not pollute.
    a_releases = []
    orig_release = admission.AdmissionTicket.release
    def counting_release(self):
        a_releases.append((self.request_id, time.monotonic()))
        return orig_release(self)
    monkeypatch.setattr(admission.AdmissionTicket, "release", counting_release)
    adapter = _adapter()
    replies = {}

    def run_a():
        replies["a"] = p3_ask_adapter.run(adapter, {"question": "a"}, pool,
                                          receipt=_receipt_budget(0.8))

    ta = threading.Thread(target=run_a)
    ta.start()
    deadline = time.monotonic() + 3.0
    while not srv.posts and time.monotonic() < deadline:
        time.sleep(0.01)
    assert srv.posts, "A must have posted"
    a_ticket_id = replies.get("a", {}).get("p3_cancellation", {}).get("ticket_id")
    # B submitted immediately while A's inference lingers. With max_active=1
    # B queues behind A's ticket; it must not POST concurrently.
    tb = threading.Thread(target=lambda: replies.__setitem__(
        "b", p3_ask_adapter.run(adapter, {"question": "b"}, pool,
                                receipt=time.monotonic())))
    tb.start()
    ta.join(5)
    assert replies["a"]["state"] == "degraded"
    ra = replies["a"]["p3_cancellation"]
    # While A's inference lingers the fence is held; no concurrent POST.
    time.sleep(0.3)
    assert srv.max_inflight == 1, srv.max_inflight
    assert p3_local_lease.busy(srv.base + "/v1/chat/completions"), "fence held"
    # Let the fake inference REALLY stop -> explicit idle -> A's lease releases.
    srv.mode_busy_until_stop = False
    deadline = time.monotonic() + 6.0
    while p3_local_lease.busy(srv.base + "/v1/chat/completions") and time.monotonic() < deadline:
        time.sleep(0.02)
    tb.join(10)
    # F-06: A's ticket released EXACTLY once (filter by A's request id), after
    # its worker stopped. B/b2 have their own tickets, not counted here.
    a_id = ra.get("ticket_id")
    a_rel = [ts for rid, ts in a_releases if rid == a_id] if a_id else [ts for _, ts in a_releases][:1]
    assert len(a_rel) == 1, a_releases
    assert ra["thread_stopped_at"] is not None
    assert a_rel[0] >= ra["thread_stopped_at"]
    # F-06: next_post >= previous idle proof (unconditional). A fresh request
    # after the fence clears completes; its POST is at/after A's real idle.
    srv.url = srv.base + "/v1/chat/completions?mode=normal"
    b2 = p3_ask_adapter.run(adapter, {"question": "b2"}, pool,
                            receipt=time.monotonic())
    assert b2["state"] == "completed", b2
    # The idle proof is stamped by the reaper AFTER the envelope snapshot.
    # Wait for the reaper to finish (fence clears) then read the LIVE lease
    # receipt from the seam account, not the frozen envelope copy.
    deadline = time.monotonic() + 6.0
    idle_at = None
    while time.monotonic() < deadline:
        for lx in leases:
            if lx.idle_at is not None:
                idle_at = lx.idle_at
                break
        if idle_at is not None:
            break
        time.sleep(0.02)
    assert idle_at is not None, "A must have a real idle proof"
    assert srv.posts[-1]["t"] >= idle_at, (srv.posts[-1]["t"], idle_at)
    # F-06: max concurrency over the WHOLE window (assert at the END).
    assert srv.max_inflight == 1, srv.max_inflight
    assert pool.snapshot()["active_generations"] == 0
    assert wait_no_seam_threads(2.0)
    assert replies["a"]["admission_release"] in ("released", "deferred_pending_thread_stop")


def test_mutant_no_timer_single_mechanism(seam_env, monkeypatch):
    """F-07 single-mechanism mutant (R6 fix): remove ONLY the absolute Timer,
    keep the deadline check and the anchored per-op read timeout.

    WHY the old oracle was invalid (audit R5): seam_threads() counts executor
    threads with a live Python frame -- an IDLE ThreadPoolExecutor worker
    waiting on the work queue also has a frame, so `not seam_threads()` printed
    a fake KILLED/SURVIVED signal. R6 uses REAL worker accounting: the seam
    receipts thread_stopped_at / admission_release (stopped_event based).

    Truth recorded here: against the HEALTHY (ii) oracle this mutant SURVIVES
    -- the read-loop left<=0 branch and the anchored settimeout still cut at D
    without the timer. That is a legitimate SURVIVED (the timer is not the
    only mechanism against a drip when per-op timeouts are anchored). We
    ASSERT the healthy invariant instead of printing a verdict: the request
    still degrades at the llm layer, the worker really stops (receipt), the
    ticket releases exactly once and the caller wall stays bounded. The
    fixed-180s variant (test_mutant_per_op_only_drip_survives) is the one that
    goes RED without an absolute mechanism."""
    from clm_lib import p3_deadline
    pool, make_server = seam_env
    srv = make_server()
    srv.url += "?mode=drip&interval=0.05"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())

    class _NoTimer:
        def __init__(self, *a, **k):
            pass
        def start(self):
            pass
        def cancel(self):
            pass
        def join(self, *a):
            pass
        def is_alive(self):
            return False

    monkeypatch.setattr(p3_deadline, "Timer", _NoTimer)
    adapter = _adapter()
    t0 = time.monotonic()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool,
                               receipt=_receipt_budget(0.8))
    elapsed = time.monotonic() - t0
    # Healthy invariant ASSERTED (not printed): timer removed, but the anchored
    # reader still cuts at D -> degraded, real worker stop, bounded wall.
    assert reply["state"] == "degraded"
    assert reply["cut_layer"] == "llm"
    assert elapsed <= 0.8 + 1.2, elapsed
    receipts = reply["p3_cancellation"]
    assert receipts.get("thread_stopped_at") is not None, receipts
    assert reply["admission_release"] == "released", reply
    assert receipts["release_at"] >= receipts["thread_stopped_at"]
    assert pool.snapshot()["active_generations"] == 0
    print("TIMER_ONLY_VS_HEALTHY_II SURVIVED (healthy invariant asserted; "
          "anchored per-op reader still cuts at D)")
    srv.stop()
    wait_no_seam_threads(5.0)
    deadline = time.monotonic() + 3.0
    while pool.snapshot()["active_generations"] != 0 and time.monotonic() < deadline:
        time.sleep(0.02)


def test_mutant_early_release_single_mechanism(seam_env, monkeypatch):
    """F-07 single-mechanism mutant: neutralize ONLY the all-stopped guard
    INSIDE _maybe_fire (keep the submission-closed check).

    WHY this is the correct mutation point (ClauLTN analysis, R4 F-07): at
    entry to _maybe_fire, _released is still False (it is set only AFTER the
    guard passes). The guard `not all(s.is_set() for s in self._stops)` is
    what prevents a release while ANY accounted worker is still running.
    Removing ONLY that guard lets the FIRST worker exit fire the release
    while a SECOND worker is still alive.

    The scenario uses a DIRECT SeamRequest with TWO concurrent workers so the
    submission is closed BEFORE the first worker exits (in the sequential
    pipeline the main-thread close_submission would fire first, masking the
    worker-exit path). Two phases on the SAME scenario:
    - HEALTHY (green control): the real _maybe_fire must NOT release when the
      first worker exits while the second still runs (invariant holds).
    - MUTANT (red): with the guard removed, _maybe_fire fires for real at a
      WORKER-EXIT entry (p3-seam thread) where already_released=False AND
      all_stopped=False in the SAME call. Single mechanism: only the
      all-stopped guard is touched; submission-closed check stays.
    """
    from clm_lib import p3_deadline
    pool, make_server = seam_env
    orig_maybe_fire = p3_deadline.SeamRequest._maybe_fire

    def build_two_worker_seam():
        now = time.monotonic()
        seam = p3_deadline.SeamRequest(now, now + 10.0, 30.0)
        gate1 = threading.Event()
        gate2 = threading.Event()
        released = []
        seam.on_quiescent(lambda: released.append(time.monotonic()))
        seam.submit(lambda: gate1.wait(3.0))
        seam.submit(lambda: gate2.wait(3.0))
        seam.close_submission()
        return seam, gate1, gate2, released

    # ---- Phase 1: HEALTHY green control (no mutation) ----
    seam_h, g1h, g2h, rel_h = build_two_worker_seam()
    healthy_violations = []

    def healthy_guard(self):
        with self._lock:
            was_released = self._released
            all_stopped = all(s.is_set() for s in self._stops)
            closed = self._submission_closed
        orig_maybe_fire(self)
        with self._lock:
            if self._released and not was_released and closed and not all_stopped:
                healthy_violations.append({"all_stopped_at_entry": all_stopped})

    monkeypatch.setattr(p3_deadline.SeamRequest, "_maybe_fire", healthy_guard)
    g1h.set()  # first worker exits while second still runs
    time.sleep(0.25)
    assert rel_h == [], ("healthy released early", rel_h)
    assert healthy_violations == [], ("healthy invariant violated", healthy_violations)
    assert not seam_h.all_stopped()
    g2h.set()
    assert seam_h.wait_stopped(3.0)
    assert len(rel_h) == 1, "healthy releases exactly once after BOTH stop"
    seam_h.shutdown()

    # ---- Phase 2: MUTANT (remove ONLY the all-stopped guard) ----
    seam_m, g1m, g2m, rel_m = build_two_worker_seam()
    mutation_state = {}

    def mutant_maybe_fire(self):
        with self._lock:
            all_stopped = all(s.is_set() for s in self._stops)
            closed = self._submission_closed
            released = self._released
            n = len(self._stops)
            thread_name = threading.current_thread().name
            if "first_call" not in mutation_state and closed and not all_stopped and not released:
                mutation_state["first_call"] = True
                mutation_state["already_released"] = released
                mutation_state["all_stopped"] = all_stopped
                mutation_state["submission_closed"] = closed
                mutation_state["worker_count"] = n
                mutation_state["thread"] = thread_name
            # MUTANT: drop ONLY the all-stopped guard; keep submission-closed.
            if released or not closed:
                return
            self._released = True
            self.release_at = time.monotonic()
            self.receipts["release_at"] = self.release_at
            callbacks = list(self._on_quiescent)
        for cb in callbacks:
            cb()

    monkeypatch.setattr(p3_deadline.SeamRequest, "_maybe_fire", mutant_maybe_fire)
    g1m.set()  # first worker exits while second still runs
    time.sleep(0.25)
    # The mutant fired at a WORKER-EXIT entry with already_released=False AND
    # all_stopped=False at the SAME call -> early release (INV-1 RED).
    assert mutation_state.get("first_call") is True, mutation_state
    assert mutation_state.get("already_released") is False, mutation_state
    assert mutation_state.get("all_stopped") is False, mutation_state
    assert mutation_state.get("worker_count", 0) >= 2, mutation_state
    assert mutation_state.get("thread", "").startswith("p3-seam"), mutation_state
    assert len(rel_m) == 1, "mutant released early while second worker runs"
    assert not seam_m.all_stopped(), "second worker still running at release"
    g2m.set()
    seam_m.wait_stopped(3.0)
    seam_m.shutdown()
def test_mutant_reset_deadline_single_mechanism(seam_env, monkeypatch):
    """F-07 single-mechanism mutant: reset D after the admission grant (the
    V1 defect), keeping a BLOCKED retrieval identical to healthy (iii).
    Healthy (iii): queue wait consumes D -> pre_search cut, POST 0. Mutant:
    fresh D ignores the queue wait -> retrieval completes -> generation POSTs.
    The only changed mechanism is the deadline origin."""
    from clm_lib import p3_deadline
    pool, make_server = seam_env
    pool.budget_sec = 2.5
    srv = make_server()
    srv.url = srv.base + "/v1/chat/completions?mode=normal"
    srv.force_idle = True
    gate = threading.Event()
    def blocked(body):
        gate.wait(0.9)
        return prepared_fixture()
    monkeypatch.setattr(routes_read, "ask_prepare", blocked)
    blocker = pool.acquire("ask")
    orig_init = p3_deadline.SeamRequest.__init__
    def mutant_init(self, receipt, deadline, stage_total_s):
        orig_init(self, time.monotonic(), time.monotonic() + 2.5, stage_total_s)
    monkeypatch.setattr(p3_deadline.SeamRequest, "__init__", mutant_init)
    adapter = _adapter()
    timer = threading.Timer(0.7, blocker.release)
    timer.start()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool,
                               receipt=time.monotonic() - 1.5)
    timer.join(2)
    gate.set()
    assert len(srv.posts) == 1, "reset-D mutant must run generation (POST!=0)"
    assert pool.snapshot()["active_generations"] == 0
    wait_no_seam_threads(3.0)


def test_mutant_no_lease_cross_route_race(seam_env, monkeypatch):
    """Mutant control (gate C): without the exclusive lease, a second
    API-owned generation posts WHILE the P3 owner is in flight -> two
    concurrent generations. The cross-route lease test goes RED."""
    from clm_lib import p3_deadline, p3_seam
    pool, make_server = seam_env
    srv = make_server()
    srv.url += "?mode=delayed&delay=1.0"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())

    class _NullLease:
        def mark_intent(self):
            pass
        def mark_post(self):
            pass
        def note_transport_closed(self, at=None):
            pass
        def wait_idle(self, timeout=30.0):
            return True
        def release(self):
            pass
        def receipt(self):
            return {"idle_proof": True}

    monkeypatch.setattr(p3_seam, "wait_for_local_lease", lambda url, timeout: _NullLease())
    monkeypatch.setattr(p3_local_lease, "busy", lambda url: False)
    adapter = _adapter()
    replies = {}
    ta = threading.Thread(target=lambda: replies.__setitem__(
        "a", p3_ask_adapter.run(adapter, {"question": "a"}, pool,
                                receipt=_receipt_budget(2.5))))
    ta.start()
    deadline = time.monotonic() + 3.0
    while not srv.posts and time.monotonic() < deadline:
        time.sleep(0.01)
    assert srv.posts
    from clm_lib.ask_generation import build_local_payload, post_and_parse
    payload = build_local_payload("s", "u", 128)
    post_and_parse(srv.url, {"Content-Type": "application/json"},
                   payload, timeout=3.0, backend_label="local")
    ta.join(6)
    assert srv.max_inflight == 2, "without the lease the race must overlap"


def test_lease_cross_route_json_refused_while_p3_owner_active(seam_env, monkeypatch):
    """Healthy control for the mutant above: WITH the lease, the JSON local
    leg (handle_ask) must refuse ASK_LOCAL_BUSY while a P3 owner holds the
    endpoint -- no second POST, even with CLM_ASK_SLOTS_GATE=0."""
    pool, make_server = seam_env
    srv = make_server()
    srv.url += "?mode=delayed&delay=1.2"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    adapter = _adapter()
    replies = {}
    ta = threading.Thread(target=lambda: replies.__setitem__(
        "a", p3_ask_adapter.run(adapter, {"question": "a"}, pool,
                                receipt=_receipt_budget(2.5))))
    ta.start()
    deadline = time.monotonic() + 3.0
    while not srv.posts and time.monotonic() < deadline:
        time.sleep(0.01)
    assert srv.posts and p3_local_lease.busy(srv.url)
    # JSON /ask local leg consults the same fence (dispatch-level check)
    monkeypatch.setattr(routes_read, "_active_api_module",
                        lambda: type("M", (), {"P3_ASK_ADAPTER": adapter})())
    reply = routes_read.handle_ask({"question": "b", "backend": "local",
                                    "model_target": "qnight"})
    assert reply["ok"] is False and reply["error_name"] == "ASK_LOCAL_BUSY"
    assert len(srv.posts) == 1, "JSON leg must not add a second POST"
    ta.join(6)
    assert srv.max_inflight == 1

def test_case_iii_landed_retrieval_wall_residual(seam_env, monkeypatch):
    """F-06 (spec §5 A/B): ca (iii) do LANDED production execute_route cleanup
    wall. WHY: the residual must be measured against the REAL retrieval wall
    (retrieval_deadline.execute_route spawns an owned child and terminates it
    at its budget), NOT a manual child.terminate() in the test. The fault is
    injected one layer DOWN (the worker child blocks on a slow route), while
    execute_route itself runs for real and its wall reaps the child. The parent
    seam cuts at the stage cap and keeps the ticket until the worker exits.
    Bound ~165s remains DERIVED until a host measurement (step 6, cho Anh)."""
    import tempfile
    from clm_lib import retrieval_deadline
    pool, make_server = seam_env
    srv = make_server()
    pool.budget_sec = 3.0
    calls = {"n": 0}
    real_execute = retrieval_deadline.execute_route
    def counting_execute(*a, **k):
        calls["n"] += 1
        return real_execute(*a, **k)
    monkeypatch.setattr(retrieval_deadline, "execute_route", counting_execute)
    # ask_prepare drives the REAL execute_route with a short budget; the worker
    # child is spawned and the landed wall terminates it (no manual terminate).
    # Build a real routes module whose handle_pre_search BLOCKS, so the worker
    # child (spawned by the REAL execute_route) sleeps until the landed wall
    # terminates it. The fault is in the child, not in execute_route.
    import textwrap
    routes_dir = tmp_path_factory.mktemp("r3_routes") if False else None
    import pathlib
    rd = pathlib.Path(tempfile.mkdtemp(prefix="r3-routes-"))
    (rd / "slow_routes.py").write_text(textwrap.dedent("""
        import time
        def handle_pre_search(body):
            time.sleep(30)
            return {"ok": True, "hits": []}
        def handle_query(body):
            time.sleep(30)
            return {"ok": True, "hits": []}
    """), encoding="utf-8")
    def prepare_via_execute(body):
        # REAL execute_route spawns the worker which imports slow_routes and
        # blocks; budget 5s > seam D ~1s so the seam cuts pre_search while the
        # child still runs. The landed wall reaps the child (no manual kill).
        retrieval_deadline.execute_route(str(rd / "slow_routes.py"), "handle_pre_search", {}, 5.0, wait_for_slot=2.0)
        return prepared_fixture()
    monkeypatch.setattr(routes_read, "ask_prepare", prepare_via_execute)
    adapter = _adapter()
    t0 = time.monotonic()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool,
                               receipt=time.monotonic() - 2.0)
    elapsed = time.monotonic() - t0
    assert calls["n"] >= 1, ("production execute_route must run", calls)
    assert reply["state"] == "degraded", reply
    assert reply.get("cut_layer") == "pre_search", reply
    assert elapsed <= 1.5, elapsed
    assert len(srv.posts) == 0, "generation POST must be 0"
    # The landed wall reaps its own child; the seam worker exits and the ticket
    # is released by the deferred callback. Measure the drain (no manual kill).
    r0 = time.monotonic()
    assert wait_no_seam_threads(8.0)
    deadline = time.monotonic() + 3.0
    while pool.snapshot()["active_generations"] != 0 and time.monotonic() < deadline:
        time.sleep(0.02)
    drain = time.monotonic() - r0
    print("LANDED_WALL_RESIDUAL_DRAIN_S", round(drain, 3), "execute_route_calls", calls["n"])
    assert pool.snapshot()["active_generations"] == 0
    assert drain <= 8.0, drain



def test_case_iii_subprocess_real_child_residual(seam_env, monkeypatch):
    """F-06: superseded by test_case_iii_landed_retrieval_wall_residual (real
    execute_route + landed wall, no manual child.terminate). Delegates there."""
    test_case_iii_landed_retrieval_wall_residual(seam_env, monkeypatch)


class _FakeLease:
    def mark_intent(self):
        pass
    def mark_post(self):
        pass
    def note_transport_closed(self, at=None):
        pass
    def wait_idle(self, timeout=30.0):
        return True
    def release(self):
        pass
    def receipt(self):
        return {"idle_proof": True}


def test_mutant_no_timer_slow_drip_survives(seam_env, monkeypatch):
    """F-07: superseded by test_mutant_no_timer_single_mechanism. Kept as the
    honest SURVIVED record: timer-only removal vs the healthy (ii) oracle
    survives because the anchored per-op timeout also cuts; the single-
    mechanism proof lives in the replacement test."""
    test_mutant_no_timer_single_mechanism(seam_env, monkeypatch)


def test_mutant_early_release_overlaps_generation(seam_env, monkeypatch):
    """F-07: superseded by test_mutant_early_release_single_mechanism (lease
    fence kept intact; RED signal is the INV-1 ordering violation)."""
    test_mutant_early_release_single_mechanism(seam_env, monkeypatch)


def test_mutant_per_op_only_drip_survives(seam_env, monkeypatch):
    """F-07 single-mechanism mutant: the per-op read timeout is a FIXED 180s
    (legacy, NOT anchored to remaining), the absolute Timer is removed, and the
    between-read deadline check is removed. With no absolute mechanism a drip
    under 180s keeps the worker alive past D -> residue (RED vs healthy ii).
    TRUE fixed-180s variant, not an alias of timer-only. Worker accounting via
    stopped_event, not executor-idle frame presence."""
    from clm_lib import p3_deadline
    pool, make_server = seam_env
    srv = make_server()
    srv.url += "?mode=drip&interval=0.05"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())

    class _NoTimer:
        def __init__(self, *a, **k):
            pass
        def start(self):
            pass
        def cancel(self):
            pass
        def join(self, *a):
            pass
        def is_alive(self):
            return False

    monkeypatch.setattr(p3_deadline, "Timer", _NoTimer)
    def fixed_timeout(self, seconds):
        if self._sock is not None:
            try:
                self._sock.settimeout(180.0)
            except OSError:
                pass
    monkeypatch.setattr(p3_deadline.TransportGuard, "set_read_timeout", fixed_timeout)
    monkeypatch.setattr(p3_deadline.TransportGuard, "check", lambda self: None)
    orig_arm = p3_deadline.TransportGuard.arm
    def arm_far(self, resp):
        orig_arm(self, resp)
        self.deadline = time.monotonic() + 3600
    monkeypatch.setattr(p3_deadline.TransportGuard, "arm", arm_far)
    adapter = _adapter()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool,
                               receipt=_receipt_budget(0.8))
    assert reply["state"] == "degraded"
    time.sleep(0.5)
    # worker accounting: the seam worker has NOT stopped (residue alive).
    assert reply["admission_release"] == "deferred_pending_thread_stop", reply
    srv.stop()
    wait_no_seam_threads(15.0)
    deadline = time.monotonic() + 3.0
    while pool.snapshot()["active_generations"] != 0 and time.monotonic() < deadline:
        time.sleep(0.02)


def test_mutant_reset_deadline_after_slot_runs_generation(seam_env, monkeypatch):
    """F-07: superseded by test_mutant_reset_deadline_single_mechanism (blocked
    retrieval identical to healthy iii; only the deadline origin changes)."""
    test_mutant_reset_deadline_single_mechanism(seam_env, monkeypatch)


def test_positive_control_blocked_send_interrupted_at_deadline(seam_env, monkeypatch):
    """VIỆC 3 (R4 gap): positive control that the cancellation mechanism cuts a
    send that is REALLY blocked, not a fast loopback send.

    WHY this test exists: audit R4 measured "body-send wall 0.0s" -- the
    loopback sendall completed instantly because the Windows kernel drains the
    whole payload into the receiver buffer even when the peer never reads. That
    is NOT a blocked send, so it never proved the interrupt mechanism.

    To create a REAL blocked send we shape the transport test-side: replace
    socket.sendall with a raw-send loop (the same primitive http.client uses
    per chunk). With a non-reading loopback peer the raw send blocks once the
    kernel send/receive windows fill (~0.25 MB of a 64 MB body). The absolute
    deadline watchdog then shutdown(SHUT_RDWR)s the socket, interrupting the
    blocked send. We assert:
    - the caller wall is bounded by D (+ small bound), not by the full send;
    - the server received ONLY PART of the body (send was truly blocked);
    - socket.shutdown fired (the interrupt mechanism, not a per-op timeout);
    - the owned helper thread stopped (transport_closed receipt exists).

    Isolated harness: 127.0.0.1 port 0 only, never :8088/:8082.
    """
    import socket as _socket
    from clm_lib import p3_local_lease
    from clm_lib.p3_deadline import SeamRequest
    from urllib import request as _urlreq

    pool, make_server = seam_env
    # A silent loopback server: accept, read NOTHING, keep the conn open.
    listener = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
    listener.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    accepted = []

    def _accept():
        try:
            conn, _ = listener.accept()
            accepted.append(conn)  # deliberately never recv
        except OSError:
            pass

    acc_thread = threading.Thread(target=_accept, daemon=True)
    acc_thread.start()

    # Test-side transport shaping: sendall -> raw-send loop so the body send
    # REALLY blocks against a non-reading peer (kernel windows fill).
    real_send = _socket.socket.send
    real_sendall = _socket.socket.sendall
    real_shutdown = _socket.socket.shutdown
    shutdown_calls = []

    def blocking_sendall(self, data, *a, **k):
        # Raw-send loop (NOT the kernel-draining real_sendall) so the body
        # send REALLY blocks against a non-reading peer. real_sendall is
        # captured above to document the primitive being replaced.
        assert real_sendall is not None
        mv = memoryview(data)
        sent = 0
        while sent < len(mv):
            n = real_send(self, mv[sent:sent + 65536])
            if n <= 0:
                raise OSError("send returned 0")
            sent += n

    def traced_shutdown(self, *a, **k):
        shutdown_calls.append(time.monotonic())
        return real_shutdown(self, *a, **k)

    monkeypatch.setattr(_socket.socket, "sendall", blocking_sendall)
    monkeypatch.setattr(_socket.socket, "shutdown", traced_shutdown)

    # 64 MB body >> kernel loopback window -> raw send blocks after ~0.25 MB.
    big = "x" * (64 * 1024 * 1024)
    payload = json.dumps({"model": "qwen-local",
                          "messages": [{"role": "user", "content": big}],
                          "max_tokens": 128}).encode("utf-8")
    req = _urlreq.Request("http://127.0.0.1:%d/v1/chat/completions" % port,
                          data=payload,
                          headers={"Content-Type": "application/json"},
                          method="POST")
    budget = 0.5
    now = time.monotonic()
    seam = SeamRequest(now, now + budget, 30.0)
    t0 = time.monotonic()
    err = None
    try:
        p3_local_lease.bounded_urlopen(req, now + budget, owned=seam)
    except BaseException as exc:
        err = type(exc).__name__
    wall = time.monotonic() - t0
    seam.close_submission()
    helper_stopped = seam.wait_stopped(3.0)

    # How many body bytes did the server actually receive? (must be < full)
    server_got = 0
    if accepted:
        accepted[0].settimeout(0.2)
        try:
            while True:
                chunk = accepted[0].recv(1048576)
                if not chunk:
                    break
                server_got += len(chunk)
        except OSError:
            pass

    # --- assertions: the interrupt cut a REAL blocked send ---
    assert err is not None, "blocked send must be interrupted, not complete"
    assert wall <= budget + 0.6, ("caller wall must be bounded by D", wall, budget)
    assert server_got < len(payload), ("server must NOT receive the full body",
                                       server_got, len(payload))
    assert shutdown_calls, "socket.shutdown must fire (the interrupt mechanism)"
    assert helper_stopped, "owned helper thread must stop after the cut"
    assert seam.thread_stopped_at() is not None, "transport_closed receipt exists"
    print("BLOCKED_SEND_CONTROL wall=%.3f server_got=%d full=%d shutdowns=%d"
          % (wall, server_got, len(payload), len(shutdown_calls)))

    # teardown
    seam.shutdown()
    for conn in accepted:
        try:
            conn.close()
        except OSError:
            pass
    try:
        listener.close()
    except OSError:
        pass
    acc_thread.join(2)
    wait_no_seam_threads(3.0)


def test_r5n01_epoch_open_draining_blocks_new_rights(seam_env, monkeypatch):
    """R5-N01 (HIGH): opening the epoch ON must go through DRAINING -- no new
    lease/intent is granted until every OFF-era legacy intent completed.

    WHY: R5 measured max_inflight=2 -- set_contract_epoch(True) set ON BEFORE
    the (outside-lock) drain, so a second ON caller acquired a lease while an
    old legacy POST was still in flight. Three windows are probed:
    (1) flip ON BEFORE the old intent revalidates -> revalidation void, the
        old caller re-decides and is REFUSED while DRAINING;
    (2) flip ON AFTER revalidation -> the old intent keeps its OFF-era right,
        runs to completion; new acquire during the drain is REFUSED/None;
        ON is set only after complete_legacy_intent;
    (3) B acquires DURING the drain -> refused; after drain completes B
        acquires and max POST concurrency stays 1.
    Drain exhaustion decision (recorded): stay DRAINING (fail-closed refuse),
    a later set_contract_epoch(True) retries; never ON with a live old intent.
    """
    from clm_lib import p3_local_lease as L
    pool, make_server = seam_env
    url = "http://127.0.0.1:9/v1/chat/completions"
    L.reset_for_tests()

    # Window 1: intent registered under OFF, flip ON before revalidate.
    st, tok = L.acquire_if_active(url, owner="ask_json")
    assert st == L.INACTIVE and isinstance(tok, str)
    drain_started = threading.Event()
    drain_done = threading.Event()

    def opener():
        drain_started.set()
        L.set_contract_epoch(True)
        drain_done.set()

    th = threading.Thread(target=opener)
    th.start()
    assert drain_started.wait(2)
    # While the drain waits for our intent, the epoch is DRAINING, not ON.
    deadline = time.monotonic() + 2
    while not L.epoch_draining() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert L.epoch_draining() and not L.epoch_on()
    # The old intent has NOT revalidated yet -> its permission is void.
    assert not L.inactive_still_valid(tok)
    # Window 3: a NEW ON caller during the drain gets NO right.
    assert L.acquire(url) is None
    st2, res2 = L.acquire_if_active(url, owner="p3")
    assert st2 == L.REFUSED and res2 is None
    # Complete the old intent -> drain finishes -> ON.
    L.complete_legacy_intent(tok)
    assert drain_done.wait(3)
    th.join(2)
    assert L.epoch_on() and not L.epoch_draining()
    st3, lease3 = L.acquire_if_active(url, owner="p3")
    assert st3 == L.ACQUIRED and lease3 is not None
    lease3.mark_intent(); lease3.mark_post(); lease3.note_transport_closed()
    lease3.idle_proof = True
    lease3.release()
    L.reset_for_tests()

    # Window 2: revalidation SUCCEEDS before the flip; the intent keeps its
    # OFF-era right; ON must not be observable until it completes.
    st, tok = L.acquire_if_active(url, owner="ask_json")
    assert st == L.INACTIVE
    assert L.inactive_still_valid(tok)  # revalidated under OFF
    observed_on_while_pending = []

    def opener2():
        L.set_contract_epoch(True)

    th2 = threading.Thread(target=opener2)
    th2.start()
    deadline = time.monotonic() + 2
    while not L.epoch_draining() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert L.epoch_draining()
    # sample: ON must stay False while the old intent is pending
    for _ in range(5):
        observed_on_while_pending.append(L.epoch_on())
        time.sleep(0.02)
    assert not any(observed_on_while_pending), observed_on_while_pending
    assert L.acquire(url) is None, "no new lease during drain"
    L.complete_legacy_intent(tok)
    th2.join(3)
    assert L.epoch_on() and not L.epoch_draining()
    L.reset_for_tests()


def test_r5n01_drain_exhaustion_stays_fail_closed(seam_env):
    """R5-N01 drain-exhaustion decision: a legacy intent that never completes
    keeps the epoch DRAINING (fail-closed). New rights are REFUSED, ON is never
    set with a live old intent, and a later set_contract_epoch(True) after the
    intent completes finishes the transition (no leak, no overlap)."""
    from clm_lib import p3_local_lease as L
    pool, make_server = seam_env
    url = "http://127.0.0.1:9/v1/chat/completions"
    L.reset_for_tests()
    st, tok = L.acquire_if_active(url, owner="ask_json")
    assert st == L.INACTIVE
    t0 = time.monotonic()
    L.set_contract_epoch(True)  # drains 2s, intent never completes
    wall = time.monotonic() - t0
    assert 1.9 <= wall <= 3.0, wall
    assert L.epoch_draining() and not L.epoch_on()
    assert L.acquire(url) is None
    st2, _ = L.acquire_if_active(url, owner="p3")
    assert st2 == L.REFUSED
    # PRIOR STANDARD (restored R8, R7-N04): after the stuck intent completes,
    # a plain ON retry must open the epoch -- no OFF round-trip required. The
    # exhausted drain owner is inactive, so the retry starts a fresh drain
    # generation with a fresh (now empty) snapshot and commits ON.
    L.complete_legacy_intent(tok)
    L.set_contract_epoch(True)
    assert L.epoch_on() and not L.epoch_draining()
    st3, lease3 = L.acquire_if_active(url, owner="p3")
    assert st3 == L.ACQUIRED and lease3 is not None
    L.reset_for_tests()


def test_r5n01_clean_off_concurrent_keeps_two_posts(seam_env, monkeypatch):
    """R5-N01 guard: a clean OFF (no epoch transition) must keep the HEAD
    behavior -- two concurrent legacy POSTs both proceed (intents do not
    exclude each other without a transition)."""
    from clm_lib import p3_local_lease as L
    pool, make_server = seam_env
    srv = make_server()
    srv.url = srv.base + "/v1/chat/completions?mode=delayed&delay=0.6"
    L.reset_for_tests()
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    from clm_lib.ask_generation import build_local_payload, post_and_parse
    results = {}

    def legacy(name):
        st, tok = L.acquire_if_active(srv.url, owner="ask_json")
        assert st == L.INACTIVE, (name, st)
        try:
            payload = build_local_payload("s", "u", 128)
            ok, *_ = post_and_parse(srv.url, {"Content-Type": "application/json"},
                                    payload, timeout=3.0, backend_label="local")
            results[name] = ok
        finally:
            L.complete_legacy_intent(tok)

    ta = threading.Thread(target=legacy, args=("a",))
    tb = threading.Thread(target=legacy, args=("b",))
    ta.start(); tb.start(); ta.join(6); tb.join(6)
    assert results == {"a": True, "b": True}, results
    assert srv.max_inflight == 2, "clean OFF keeps HEAD concurrent behavior"
    assert not L.epoch_on() and not L.epoch_draining()
    L.reset_for_tests()


def test_r5n02_slots_idle_dns_stall_bounded_and_accounted(seam_env, monkeypatch):
    """R5-N02 (MED): a getaddrinfo stall must not park slots_idle past the
    absolute deadline. The open runs through bounded_urlopen on the lease
    owned account: caller wall bounded, idle=False fail-closed, helper
    accounted (no unowned accumulation), and the helper provably stops after
    the DNS gate opens."""
    import socket as _socket
    from clm_lib import p3_local_lease as L
    from clm_lib.p3_deadline import SeamRequest
    pool, make_server = seam_env
    srv = make_server()
    gate = threading.Event()
    real_gai = _socket.getaddrinfo
    resolve_entered = threading.Event()

    def slow_gai(*a, **k):
        resolve_entered.set()
        gate.wait(5.0)
        return real_gai(*a, **k)

    monkeypatch.setattr(_socket, "getaddrinfo", slow_gai)
    account = SeamRequest(time.monotonic(), time.monotonic() + 10.0, 10.0)
    declared = 0.15
    t0 = time.monotonic()
    idle = L.slots_idle(srv.url, time.monotonic() + declared, owned=account)
    wall = time.monotonic() - t0
    assert idle is False, "DNS stall must fail closed"
    assert wall <= declared + 0.35, ("caller wall bounded by deadline", wall)
    assert resolve_entered.is_set()
    # helper is ACCOUNTED on the owned seam, not an unowned daemon
    account.close_submission()
    assert not account.all_stopped(), "helper still resolving = accounted residue"
    gate.set()
    assert account.wait_stopped(4.0), "helper must stop after the gate opens"
    account.shutdown()
    # no accumulation: 3 more stalled probes, all bounded, all accounted
    gate.clear()
    acc2 = SeamRequest(time.monotonic(), time.monotonic() + 10.0, 10.0)
    walls = []
    for _ in range(3):
        t1 = time.monotonic()
        got = L.slots_idle(srv.url, time.monotonic() + 0.1, owned=acc2)
        walls.append(time.monotonic() - t1)
        assert got is False
    assert all(w <= 0.45 for w in walls), walls
    gate.set()
    acc2.close_submission()
    assert acc2.wait_stopped(5.0)
    acc2.shutdown()
    print("R5N02_DNS_STALL wall=%.3f walls=%s helpers_accounted=True"
          % (wall, [round(w, 3) for w in walls]))


def test_r5n03_foreign_thread_does_not_block_first_start_retire(seam_env):
    """R5-N03 (MED): a FOREIGN thread named p3-seam-* must not keep a
    failed-first-submit account alive. Ownership is per-instance (wrapper
    entry/exit count), not a process-wide name-prefix scan. With no worker of
    THIS instance alive, the failed submit retires immediately: release fires
    exactly once, all_stopped True."""
    from clm_lib.p3_deadline import SeamRequest
    pool, make_server = seam_env
    foreign_stop = threading.Event()
    foreign = threading.Thread(target=lambda: foreign_stop.wait(5.0),
                               name="p3-seam-foreign-unrelated", daemon=True)
    foreign.start()
    try:
        now = time.monotonic()
        seam = SeamRequest(now, now + 5.0, 5.0)
        fired = []
        seam.on_quiescent(lambda: fired.append(time.monotonic()))
        orig_submit = seam.executor.submit

        def failing_submit(*a, **k):
            raise RuntimeError("simulated Thread.start failure")

        seam.executor.submit = failing_submit
        try:
            seam.submit(lambda: None)
            raise AssertionError("submit must propagate the failure")
        except RuntimeError:
            pass
        seam.close_submission()
        # foreign thread is alive but belongs to NO instance -> retire now
        assert seam.wait_stopped(1.0), "failed first submit must retire immediately"
        assert seam.all_stopped()
        assert len(fired) == 1, fired
        seam.shutdown()
    finally:
        foreign_stop.set()
        foreign.join(2)


def test_r5n03_queued_task_with_live_worker_still_completes(seam_env):
    """R5-N03 guard: the per-instance ownership must NOT retire an account
    that a LIVE worker of the same instance can still complete (queued task,
    wrapper skip path). One worker runs; a second submit fails after enqueue;
    the wrapper skip sets the stop event; release fires exactly once."""
    from clm_lib.p3_deadline import SeamRequest
    pool, make_server = seam_env
    now = time.monotonic()
    seam = SeamRequest(now, now + 5.0, 5.0)
    fired = []
    seam.on_quiescent(lambda: fired.append(time.monotonic()))
    gate = threading.Event()
    s1, f1 = seam.submit(lambda: gate.wait(3.0))
    # ensure worker 1 is really running (per-instance count > 0)
    live = 0
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        with seam._lock:
            live = seam._live_workers
        if live > 0:
            break
        time.sleep(0.01)
    assert live > 0
    orig_submit = seam.executor.submit
    calls = {"n": 0}

    def fail_after_enqueue(fn):
        # enqueue the wrapper so the live worker picks it up, then raise as
        # if Thread.start failed for a NEW thread (future returned None path
        # is simulated by raising BEFORE returning while task is queued).
        fut = orig_submit(fn)
        raise RuntimeError("simulated start failure after enqueue")

    seam.executor.submit = fail_after_enqueue
    try:
        seam.submit(lambda: None)
        raise AssertionError("submit must propagate")
    except RuntimeError:
        pass
    seam.executor.submit = orig_submit
    seam.close_submission()
    gate.set()
    # The queued wrapper may be picked up by the live worker slightly later;
    # wait for the account to complete (wrapper skip sets the stop event).
    assert seam.wait_stopped(3.0), "queued task must complete via wrapper skip"
    assert len(fired) == 1, fired
    seam.shutdown()


def test_r5n01_epoch_mutant_control_old_setter_overlaps(seam_env, monkeypatch):
    """R5-N01 mutant control (measured): restoring the OLD setter (ON set
    under lock BEFORE the outside-lock drain) re-opens the overlap window --
    a new ON owner acquires while the revalidated OFF-era legacy POST is still
    in flight and the fake server sees max_inflight=2. The REAL setter
    (DRAINING) keeps max_inflight=1 and refuses B. RED/GREEN pair proving the
    oracle kills the old mechanism, not just passes the new one."""
    from clm_lib import p3_local_lease as L
    from clm_lib.ask_generation import build_local_payload, post_and_parse
    pool, make_server = seam_env
    srv = make_server()
    srv.url = srv.base + "/v1/chat/completions?mode=delayed&delay=0.8"
    endpoint = srv.base + "/v1/chat/completions"

    def scenario(old_setter):
        L.reset_for_tests()
        srv.posts.clear(); srv.inflight_now = 0; srv.max_inflight = 0
        st, tok = L.acquire_if_active(endpoint, owner="ask_json")
        assert st == L.INACTIVE
        assert L.inactive_still_valid(tok)  # A revalidated under OFF
        done = []

        def legacy_a():
            payload = build_local_payload("s", "u", 128)
            ok, *_ = post_and_parse(srv.url, {"Content-Type": "application/json"},
                                    payload, timeout=3.0, backend_label="local")
            L.complete_legacy_intent(tok)
            done.append(("a", ok))

        def setter():
            if old_setter:
                # OLD mechanism (R5-N01 defect): ON before drain.
                with L._LOCK:
                    L._EPOCH_GEN += 1
                    L._EPOCH_ON = True
                    intents = list(L._LEGACY_INTENTS.values())
                deadline = time.monotonic() + 2.0
                for evt in intents:
                    evt.wait(max(0.0, deadline - time.monotonic()))
            else:
                L.set_contract_epoch(True)

        def owner_b():
            time.sleep(0.15)  # setter has begun; A is still POSTing
            lease = L.acquire(endpoint)
            if lease is None:
                done.append(("b", "refused"))
                return
            lease.mark_intent(); lease.mark_post()
            payload = build_local_payload("s", "u", 128)
            ok, *_ = post_and_parse(srv.url, {"Content-Type": "application/json"},
                                    payload, timeout=3.0, backend_label="local")
            lease.note_transport_closed(); lease.idle_proof = True
            lease.release()
            done.append(("b", ok))

        ta = threading.Thread(target=legacy_a)
        ts = threading.Thread(target=setter)
        tb = threading.Thread(target=owner_b)
        ta.start(); ts.start(); tb.start()
        ta.join(6); ts.join(6); tb.join(6)
        return srv.max_inflight, done

    old_max, old_done = scenario(True)
    assert old_max == 2, ("old setter must overlap (mutant RED)", old_max, old_done)
    new_max, new_done = scenario(False)
    assert new_max == 1, ("DRAINING must keep max 1", new_max, new_done)
    assert ("b", "refused") in new_done, new_done
    print("R5N01_MUTANT old_max=%d new_max=%d" % (old_max, new_max))
    L.reset_for_tests()


def test_r6n01_stale_drain_owner_cannot_open_on(seam_env, monkeypatch):
    """R6-N01 (HIGH): an OFF that interleaves a drain invalidates the drain
    owner. WHY: the old owner committed ON from a stale snapshot that never
    saw the NEW OFF-era intent registered after the OFF -> ON opened over a
    live OFF-era POST (measured posts=3 max_inflight=2). The generation-pinned
    commit discards the stale owner; ON is never observable while an OFF-era
    intent is pending; a FRESH ON after all OFF POSTs complete opens cleanly."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    pool, make_server = seam_env
    srv = make_server()
    srv.url = srv.base + "/v1/chat/completions?mode=delayed&delay=1.2"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    L.reset_for_tests()
    violations = []
    stop_sample = threading.Event()

    def sampler():
        while not stop_sample.is_set():
            with L._LOCK:
                on = L._EPOCH_ON
                pend = len(L._LEGACY_INTENTS)
            if on and pend > 0:
                violations.append((on, pend))
            time.sleep(0.005)

    ts = threading.Thread(target=sampler, daemon=True)
    ts.start()
    replies = {}
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    t0 = threading.Thread(target=lambda: replies.__setitem__(
        "a0", routes_read.handle_ask({"question": "a0", "backend": "local"})))
    t0.start()
    end = time.monotonic() + 3
    while not srv.posts and time.monotonic() < end:
        time.sleep(0.01)
    assert srv.posts
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    tb = threading.Thread(target=lambda: replies.__setitem__(
        "b", routes_read.handle_ask({"question": "b", "backend": "local"})))
    tb.start()
    end = time.monotonic() + 2
    while not L.epoch_draining() and time.monotonic() < end:
        time.sleep(0.01)
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    t2 = threading.Thread(target=lambda: replies.__setitem__(
        "a2", routes_read.handle_ask({"question": "a2", "backend": "local"})))
    t2.start()
    time.sleep(0.3)
    t0.join(8); tb.join(8); t2.join(8)
    stop_sample.set(); ts.join(2)
    # The stale ON-B owner must NOT have opened ON over the pending A2 intent.
    assert violations == [], ("ON observed with pending OFF-era intent", violations)
    # A fresh ON after every OFF-era POST completed opens cleanly.
    L.set_contract_epoch(True)
    assert L.epoch_on() and not L.epoch_draining()
    assert len(L._LEGACY_INTENTS) == 0
    L.reset_for_tests()


def test_r6n03_redecide_inactive_token_completed(seam_env, monkeypatch):
    """R6-N03 (HIGH): a second acquire that returns INACTIVE token2 must keep
    the token so the finally completes it. WHY: dropping token2 orphaned the
    intent -> DRAINING pinned forever after the POST finished (measured
    pending=intent-2, ON retry wall=2.0 ON=false). After the fix pending=0
    and the ON retry opens immediately."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    pool, make_server = seam_env
    srv = make_server()
    srv.url = srv.base + "/v1/chat/completions"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    L.reset_for_tests()
    calls = {"n": 0}
    orig_acq = L.acquire_if_active

    def scripted(url, owner="ask_json"):
        calls["n"] += 1
        if calls["n"] == 1:
            return (L.INACTIVE, L.register_legacy_intent(url))
        return orig_acq(url, owner)

    orig_valid = L.inactive_still_valid
    monkeypatch.setattr(L, "acquire_if_active", scripted)
    monkeypatch.setattr(L, "inactive_still_valid",
                        lambda tok: False if calls["n"] == 1 else orig_valid(tok))
    r = routes_read.handle_ask({"question": "q", "backend": "local"})
    assert r.get("ok") is True
    assert len(srv.posts) == 1
    assert len(L._LEGACY_INTENTS) == 0, ("token2 must be completed", list(L._LEGACY_INTENTS))
    t0 = time.monotonic()
    L.set_contract_epoch(True)
    assert time.monotonic() - t0 < 0.5, "ON retry must not drain an orphan"
    assert L.epoch_on() and not L.epoch_draining()
    L.reset_for_tests()


def test_r6n04_shutdown_waits_for_running_future(seam_env):
    """R6-N04 (HIGH): a future marked RUNNING before the wrapper increments
    _live_workers must NOT be force-retired by shutdown. WHY: the old
    count==0 check released the ticket BEFORE fn ran (settrace order
    release-before-fn). Retirement now consults the FUTURE state: a running
    future keeps its account until the wrapper exit sets the stop event."""
    from clm_lib.p3_deadline import SeamRequest
    pool, make_server = seam_env
    now = time.monotonic()
    seam = SeamRequest(now, now + 10, 10.0)
    fired = []
    seam.on_quiescent(lambda: fired.append("release"))
    order = []
    paused = threading.Event()
    resume = threading.Event()

    def fn():
        order.append("fn")
        return 42

    def tracer(frame, event, arg):
        if (event == "call" and frame.f_code.co_name == "wrapper"
                and frame.f_code.co_filename.replace("\\", "/").endswith("clm_lib/p3_deadline.py")
                and threading.current_thread().name.startswith("p3-seam")
                and not paused.is_set()):
            paused.set()
            resume.wait(5.0)
        return tracer

    old = threading.settrace(tracer)
    try:
        stopped, fut = seam.submit(fn)
        assert paused.wait(3), "wrapper must reach call-entry"
        seam.close_submission()
        seam.shutdown()
        # RUNNING future, wrapper paused before increment: NO forced release.
        assert fut.running() and not fut.cancelled()
        assert not stopped.is_set(), "running future must keep its account"
        assert fired == [], "release must not fire before fn"
        resume.set()
    finally:
        threading.settrace(old)
        resume.set()
    fut.result(3)
    assert seam.wait_stopped(2.0)
    assert order == ["fn"]
    assert fired == ["release"], "release fires exactly once AFTER fn exit"
    seam.shutdown()


def test_r6n05_release_keeps_fence_over_live_helper(seam_env):
    """R6-N05 (MED): release() must NOT clear the fence while an owned helper
    is still alive. WHY: wait_stopped(2.0) returning False was ignored ->
    released=true busy=false owned_live=1. Now the holder stays (fail-closed)
    and a bounded release-reaper clears it only after the helper drains. A
    lease with NO owned account releases directly."""
    from clm_lib import p3_local_lease as L
    pool, make_server = seam_env
    L.reset_for_tests()
    url = "http://127.0.0.1:9/v1/chat/completions"
    lease = L.acquire(url)
    lease.mark_intent(); lease.mark_post(); lease.note_transport_closed()
    acc = lease.owned_account()
    gate = threading.Event()
    entered = threading.Event()

    def stuck():
        entered.set()
        gate.wait(8.0)

    acc.submit(stuck)
    assert entered.wait(2)
    lease.idle_proof = True
    lease.idle_at = time.monotonic()
    lease.release()
    assert not lease.released, "fence must stay over live owned work"
    assert L.busy(url), "holder kept fail-closed"
    gate.set()
    end = time.monotonic() + 6
    while not lease.released and time.monotonic() < end:
        time.sleep(0.05)
    assert lease.released, "release-reaper must clear after helper drains"
    assert not L.busy(url)
    acc.shutdown()
    # no-owned path: transport-closed + idle proof, no account -> direct release
    lease2 = L.acquire(url)
    lease2.mark_intent(); lease2.mark_post(); lease2.note_transport_closed()
    lease2.idle_proof = True
    lease2.idle_at = time.monotonic()
    lease2.release()
    assert lease2.released and not L.busy(url)
    L.reset_for_tests()


def test_r7n01_stale_on_caller_no_overlap_barrier(seam_env, monkeypatch):
    """R7-N01 (HIGH): an ON caller whose drain was discarded by an interleaved
    OFF must NOT fall to a legacy INACTIVE POST overlapping the new OFF-era
    generation. WHY: the old code let B (entered ON) continue under epoch OFF
    after the stale drain discard, acquiring a fresh INACTIVE intent and POSTing
    alongside A2 (measured posts=3 max=2 with A0 already complete). The OFF-era
    entry intent is now registered ATOMICALLY with the OFF close, so any ON
    re-enter drains it; the ON caller acquires a lease (ON right) or is refused.
    Barrier: A0 completes BEFORE B/A2 POST; assert max_inflight==1."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    pool, make_server = seam_env
    srv = make_server()
    base = srv.base + "/v1/chat/completions"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    tl = threading.local()

    def resolver(*a, **k):
        q = getattr(tl, "q", "x")
        d = 0.05 if q == "a0" else 1.0
        return {"backend": "local", "url": base + "?mode=delayed&delay=%s" % d,
                "headers": {}, "cloud": False, "call_context": "ask",
                "target": "qnight", "model": "", "cloud_signals": []}

    monkeypatch.setattr(backend_guard, "resolve_backend", resolver)
    L.reset_for_tests()
    replies = {}

    def run(q, c):
        tl.q = q
        os.environ["CLM_ASK_P3_CONTRACT"] = c
        replies[q] = routes_read.handle_ask({"question": q, "backend": "local"})

    t0 = threading.Thread(target=run, args=("a0", "0"))
    t0.start()
    end = time.monotonic() + 3
    while not srv.posts and time.monotonic() < end:
        time.sleep(0.005)
    tb = threading.Thread(target=run, args=("b", "1"))
    tb.start()
    end = time.monotonic() + 2
    while not L.epoch_draining() and time.monotonic() < end:
        time.sleep(0.005)
    t2 = threading.Thread(target=run, args=("a2", "0"))
    t2.start()
    t0.join(8)
    assert "a0" in replies, "A0 must complete before the B/A2 window"
    tb.join(12); t2.join(8)
    assert srv.max_inflight == 1, ("ON caller must not overlap OFF-era POST",
                                   srv.max_inflight, len(srv.posts))
    L.reset_for_tests()


def test_r7n03_cancelled_queue_orphan_retired(seam_env):
    """R7-N03 (MED): a failed submit that enqueued a task before Thread.start
    failed leaves a LOST future; shutdown(cancel_futures) cancels the queued
    task so its wrapper never runs. WHY: the stop event was orphaned
    (stops=[true,false] active=1). The reconcile retires it once no wrapper
    runs and every tracked future is proven cancelled/done. Healthy controls
    (wrapper skip, first-start) stay green."""
    from clm_lib.p3_deadline import SeamRequest
    pool, make_server = seam_env
    now = time.monotonic()
    seam = SeamRequest(now, now + 10, 10.0)
    fired = []
    seam.on_quiescent(lambda: fired.append(1))
    gate = threading.Event()
    seam.submit(lambda: gate.wait(5.0))
    seam.submit(lambda: gate.wait(5.0))
    end = time.monotonic() + 2
    while time.monotonic() < end:
        with seam._lock:
            live = seam._live_workers
        if live >= 2:
            break
        time.sleep(0.01)
    orig = seam.executor.submit

    def fail_after(fn):
        orig(fn)
        raise RuntimeError("third start failure")

    seam.executor.submit = fail_after
    try:
        seam.submit(lambda: None)
        raise AssertionError("submit must propagate")
    except RuntimeError:
        pass
    seam.executor.submit = orig
    seam.close_submission()
    seam.shutdown()
    gate.set()
    assert seam.wait_stopped(3.0), "orphaned stop must be reconciled"
    assert seam.all_stopped()
    assert len(fired) == 1, fired
    seam.shutdown()


def test_r7n04_drain_exhausted_retry_opens_on(seam_env):
    """R7-N04 (MED): after a drain exhausts (intent never completes in 2s) and
    the intent THEN completes, a plain ON retry must open the epoch -- no OFF
    round-trip. WHY: _EPOCH_DRAINING did not distinguish an active owner from
    an exhausted drain, so every ON retry returned immediately (gen stuck,
    retry_wall=0, refused). The owner-active flag lets a fresh ON start a new
    drain generation with a fresh snapshot. PRIOR STANDARD restored."""
    from clm_lib import p3_local_lease as L
    pool, make_server = seam_env
    url = "http://127.0.0.1:9/v1/chat/completions"
    L.reset_for_tests()
    st, tok = L.acquire_if_active(url, owner="ask_json")
    assert st == L.INACTIVE
    t0 = time.monotonic()
    L.set_contract_epoch(True)
    assert 1.9 <= time.monotonic() - t0 <= 3.0
    assert L.epoch_draining() and not L.epoch_on()
    L.complete_legacy_intent(tok)
    L.set_contract_epoch(True)
    assert L.epoch_on() and not L.epoch_draining()
    st2, lease2 = L.acquire_if_active(url, owner="p3")
    assert st2 == L.ACQUIRED and lease2 is not None
    L.reset_for_tests()


def test_r7n05_transient_slots_caller_bounded(seam_env, monkeypatch):
    """R7-N05 (LOW): a direct slots_idle(deadline, owned=None) creates a
    transient account; a DNS stall must not block the caller past the absolute
    deadline by more than a small bound. WHY: the synchronous wait_stopped(2.0)
    cleanup added 2s (caller_wall 2.2s/declared 0.15s). Cleanup is now async
    (bounded daemon drain) and shutdown reconcile is non-blocking."""
    import socket as _socket
    from clm_lib import p3_local_lease as L
    pool, make_server = seam_env
    gate = threading.Event()
    real_gai = _socket.getaddrinfo

    def slow_gai(*a, **k):
        gate.wait(5.0)
        return real_gai(*a, **k)

    monkeypatch.setattr(_socket, "getaddrinfo", slow_gai)
    declared = 0.15
    t0 = time.monotonic()
    idle = L.slots_idle("http://127.0.0.1:9/v1/chat/completions",
                        time.monotonic() + declared, owned=None)
    wall = time.monotonic() - t0
    gate.set()
    assert idle is False
    assert wall <= declared + 0.35, ("transient caller must stay bounded", wall)


def test_r9_grant_at_entry_json_no_compare_acquire_window(seam_env, monkeypatch):
    """R9 GRANT-AT-ENTRY (R8-N01): an ON JSON caller is a HOLDER from entry, so
    pausing it between the epoch decision and generation can never let an OFF
    caller close the epoch and overlap. WHY: four rounds reopened the same
    compare->acquire window; granting the lease atomically at entry removes the
    window entirely. Assert max_inflight==1 (not just 'no ON while pending')."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    pool, make_server = seam_env
    srv = make_server()
    base = srv.base + "/v1/chat/completions"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    monkeypatch.setattr(backend_guard, "resolve_backend",
                        lambda *a, **k: {"backend": "local", "url": base + "?mode=delayed&delay=1.0",
                                         "headers": {}, "cloud": False, "call_context": "ask",
                                         "target": "qnight", "model": "", "cloud_signals": []})
    L.reset_for_tests()
    tl = threading.local()
    b_at_grant = threading.Event()
    b_resume = threading.Event()
    orig_grant = L.grant_at_entry

    def gated(url, owner, *, want_on):
        r = orig_grant(url, owner, want_on=want_on)
        if getattr(tl, "q", "") == "b" and want_on:
            b_at_grant.set()
            b_resume.wait(5.0)
        return r

    monkeypatch.setattr(L, "grant_at_entry", gated)
    replies = {}

    def run(q, c):
        tl.q = q
        os.environ["CLM_ASK_P3_CONTRACT"] = c
        replies[q] = routes_read.handle_ask({"question": q, "backend": "local"})

    tb = threading.Thread(target=run, args=("b", "1"))
    tb.start()
    assert b_at_grant.wait(4)
    t2 = threading.Thread(target=run, args=("a2", "0"))
    t2.start()
    time.sleep(0.3)
    b_resume.set()
    tb.join(10); t2.join(10)
    assert srv.max_inflight == 1, ("grant-at-entry must serialize", srv.max_inflight)
    assert replies.get("a2", {}).get("error_name") == "ASK_LOCAL_BUSY"
    assert replies.get("b", {}).get("ok") is True
    L.reset_for_tests()


def test_r9_grant_at_entry_owned_p3_no_retrieval_window(seam_env, monkeypatch):
    """R9 GRANT-AT-ENTRY (R8-N02): an ON owned-P3 caller holds the entry lease
    through retrieval, so an OFF JSON caller entering during that retrieval is
    refused, never overlapping. Assert max_inflight==1."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    from types import SimpleNamespace
    pool, make_server = seam_env
    srv = make_server()
    base = srv.base + "/v1/chat/completions"
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    tl = threading.local()

    def resolver(*a, **k):
        q = getattr(tl, "q", "x")
        d = 1.5 if q == "a2" else 0.1
        return {"backend": "local", "url": base + "?mode=delayed&delay=%s" % d,
                "cloud": False, "headers": {}, "call_context": "ask",
                "target": "qnight", "model": "", "cloud_signals": []}

    monkeypatch.setattr(backend_guard, "resolve_backend", resolver)
    L.reset_for_tests()
    admission.reset_pool_for_tests()
    pool2 = admission.AdmissionPool(max_active=2, budget_sec=600.0)
    monkeypatch.setattr(admission, "get_pool", lambda: pool2)
    adapter = _adapter()
    monkeypatch.setattr(routes_read, "_active_api_module",
                        lambda: SimpleNamespace(P3_ASK_ADAPTER=adapter))
    replies = {}
    b_ret = threading.Event()
    b_gate = threading.Event()

    def b_prepare(body):
        b_ret.set()
        b_gate.wait(5.0)
        return prepared_fixture()

    def run(q, c):
        tl.q = q
        os.environ["CLM_ASK_P3_CONTRACT"] = c
        replies[q] = routes_read.handle_ask({"question": q, "backend": "local", "model_target": "qnight"})

    monkeypatch.setattr(routes_read, "ask_prepare", b_prepare)
    tb = threading.Thread(target=run, args=("b", "1"))
    tb.start()
    assert b_ret.wait(4)
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    ta = threading.Thread(target=run, args=("a2", "0"))
    ta.start()
    time.sleep(0.4)
    b_gate.set()
    ta.join(10); tb.join(10)
    assert srv.max_inflight == 1, ("owned P3 entry lease must serialize", srv.max_inflight)
    assert replies.get("a2", {}).get("error_name") == "ASK_LOCAL_BUSY"
    assert replies.get("b", {}).get("ok") is True
    L.reset_for_tests()
    admission.reset_pool_for_tests()


def test_r10n01_posted_worker_no_fabricated_release(seam_env, monkeypatch):
    """R9-N01 (HIGH): the wrapper must NOT fabricate transport/idle proof for a
    lease that already POSTed while the generation worker is still alive.
    WHY: transport_closed_at is None != never-posted; a posted worker paused
    before guard.arm had its lease cleared by the wrapper (max=2). Three-state
    cleanup: only a NEVER-posted lease (post_at None) is released by the wrapper."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    from clm_lib.p3_deadline import TransportGuard
    from types import SimpleNamespace
    pool, make_server = seam_env
    srv = make_server()
    base = srv.base + "/v1/chat/completions"
    srv.url = base + "?mode=drip&interval=0.05"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    L.reset_for_tests()
    admission.reset_pool_for_tests()
    pool2 = admission.AdmissionPool(max_active=2, budget_sec=0.3)
    monkeypatch.setattr(admission, "get_pool", lambda: pool2)
    adapter = _adapter()
    monkeypatch.setattr(routes_read, "_active_api_module",
                        lambda: SimpleNamespace(P3_ASK_ADAPTER=adapter))
    paused = threading.Event()
    resume = threading.Event()
    orig_arm = TransportGuard.arm

    def paused_arm(self, resp):
        orig_arm(self, resp)
        if not paused.is_set():
            paused.set()
            resume.wait(8.0)

    monkeypatch.setattr(TransportGuard, "arm", paused_arm)
    ra_box = {}
    ta = threading.Thread(target=lambda: ra_box.update(
        routes_read.handle_ask({"question": "a", "backend": "local", "model_target": "qnight"})))
    ta.start()
    assert paused.wait(5)
    time.sleep(0.6)  # A caller times out; wrapper cleanup while worker paused
    assert L.holder(base) is not None, "posted lease must stay held while worker lives"
    os.environ["CLM_ASK_P3_CONTRACT"] = "0"
    rb = routes_read.handle_ask({"question": "b", "backend": "local"})
    assert rb.get("error_name") == "ASK_LOCAL_BUSY", rb
    resume.set()
    ta.join(10)
    assert srv.max_inflight == 1, srv.max_inflight
    L.reset_for_tests()
    admission.reset_pool_for_tests()


def test_r10n02_completion_no_fixed_clock(seam_env):
    """R9-N02 (MED): completion waits for REAL executor termination, not a fixed
    120s clock. WHY: a 120.8s residue orphaned the lost stop because the
    completion thread died at 120s. Here a residue longer than the old 3s
    reconcile window still retires correctly after the last worker exits."""
    from clm_lib.p3_deadline import SeamRequest
    pool, make_server = seam_env
    now = time.monotonic()
    seam = SeamRequest(now, now + 30, 30.0)
    fired = []
    seam.on_quiescent(lambda: fired.append(1))
    gate = threading.Event()
    seam.submit(lambda: gate.wait(10.0))
    seam.submit(lambda: gate.wait(10.0))
    end = time.monotonic() + 2
    while time.monotonic() < end:
        with seam._lock:
            live = seam._live_workers
        if live >= 2:
            break
        time.sleep(0.01)
    orig = seam.executor.submit

    def fail_after(fn):
        orig(fn)
        raise RuntimeError("third start failure")

    seam.executor.submit = fail_after
    try:
        seam.submit(lambda: None)
        raise AssertionError("submit must propagate")
    except RuntimeError:
        pass
    seam.executor.submit = orig
    seam.close_submission()
    seam.shutdown()
    time.sleep(4.0)  # beyond the old 3s reconcile window
    assert any(t.name == "p3-seam-completion" and t.is_alive()
               for t in threading.enumerate()), "completion must still wait for termination"
    gate.set()
    assert seam.wait_stopped(5.0)
    assert seam.all_stopped()
    assert len(fired) == 1, fired
    seam.shutdown()


def test_r10n03_bg1_image_json_grant_at_entry(seam_env, monkeypatch):
    """R9-N03 (HIGH): a BACKGROUND=1 local request WITH images goes JSON (not
    P3) and MUST grant-at-entry. WHY: _is_local_json excluded all BG1 requests,
    so the image JSON path acquired late and overlapped an OFF caller (max=2)."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    pool, make_server = seam_env
    srv = make_server()
    base = srv.base + "/v1/chat/completions"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setattr(backend_guard, "resolve_backend",
                        lambda *a, **k: {"backend": "local", "url": base + "?mode=delayed&delay=1.0",
                                         "headers": {}, "cloud": False, "call_context": "ask",
                                         "target": "qnight", "model": "", "cloud_signals": []})
    L.reset_for_tests()
    tl = threading.local()
    b_at_grant = threading.Event()
    b_resume = threading.Event()
    orig = L.grant_at_entry

    def gated(url, owner, *, want_on):
        r = orig(url, owner, want_on=want_on)
        if getattr(tl, "q", "") == "b" and want_on:
            b_at_grant.set()
            b_resume.wait(5.0)
        return r

    monkeypatch.setattr(L, "grant_at_entry", gated)
    replies = {}

    def run(q, c, imgs):
        tl.q = q
        os.environ["CLM_ASK_P3_CONTRACT"] = c
        body = {"question": q, "backend": "local"}
        if imgs:
            body["images"] = ["data:image/png;base64,AAAA"]
        replies[q] = routes_read.handle_ask(body)

    tb = threading.Thread(target=run, args=("b", "1", True))
    tb.start()
    assert b_at_grant.wait(4), "BG1 image JSON must grant at entry"
    t2 = threading.Thread(target=run, args=("a2", "0", False))
    t2.start()
    time.sleep(0.3)
    b_resume.set()
    tb.join(10); t2.join(10)
    assert srv.max_inflight == 1, srv.max_inflight
    assert replies.get("a2", {}).get("error_name") == "ASK_LOCAL_BUSY"
    assert replies.get("b", {}).get("ok") is True
    L.reset_for_tests()


def test_r10n04_auto_cloud_not_blocked(seam_env, monkeypatch, tmp_path):
    """R9-N04 (MED): an AUTO request that resolves to cloud must NOT be blocked
    by a local holder at entry. WHY: auto was reserved local at entry, so a
    local holder refused a request the router would send to API cloud. Auto
    grants the local fence only when the local leg is actually chosen."""
    import io
    import json as _json
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner, ask_generation
    pool, make_server = seam_env
    srv = make_server()
    base = srv.base + "/v1/chat/completions"
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    L.reset_for_tests()
    holder = L.acquire(base, "local_holder")
    holder.mark_intent(); holder.mark_post()

    def resolver(leg, *a, **k):
        if leg == "api" or k.get("backend_override") == "api":
            return {"backend": "api", "url": "http://127.0.0.1:9/v1/chat/completions",
                    "cloud": True, "headers": {}, "call_context": "ask",
                    "target": "qnight", "model": "cloud", "cloud_signals": []}
        return {"backend": "local", "url": base, "cloud": False, "headers": {},
                "call_context": "ask", "target": "qnight", "model": "", "cloud_signals": []}

    monkeypatch.setattr(backend_guard, "resolve_backend", resolver)

    def fake_urlopen(req, timeout=None, **k):
        r = io.BytesIO(_json.dumps({"model": "cloud", "choices": [{"message": {
            "content": "Cloud [1].", "reasoning_content": ""}, "finish_reason": "stop"}],
            "usage": {"total_tokens": 5}}).encode())
        setattr(r, "status", 200)
        return r

    monkeypatch.setattr(ask_generation.urlrequest, "urlopen", fake_urlopen)
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text('{"backend":"api","model":"cloud"}')
    monkeypatch.setattr(routes_read, "HOME", tmp_path, raising=False)
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    r = routes_read.handle_ask({"question": "q", "backend": "auto"})
    assert r.get("ok") is True and r.get("backend") == "api", r
    holder.note_transport_closed(); holder.idle_proof = True
    holder.idle_at = time.monotonic(); holder.release()
    L.reset_for_tests()


def test_r10n05_direct_caller_no_holder_alias(seam_env, monkeypatch):
    """R9-N05 (HIGH): a trusted-direct adapter caller must NOT alias a public
    holder by owner string. WHY: the seam fallback took holder owner==p3_owned
    as its own lease, so direct B posted alongside public A (max=2). The lease
    capability is now attached per-request (seam.entry_lease); no capability ->
    independent acquire/refuse."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    from types import SimpleNamespace
    pool, make_server = seam_env
    srv = make_server()
    base = srv.base + "/v1/chat/completions"
    srv.url = base + "?mode=delayed&delay=1.5"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    L.reset_for_tests()
    admission.reset_pool_for_tests()
    pool2 = admission.AdmissionPool(max_active=2, budget_sec=600.0)
    monkeypatch.setattr(admission, "get_pool", lambda: pool2)
    adapter = _adapter()
    monkeypatch.setattr(routes_read, "_active_api_module",
                        lambda: SimpleNamespace(P3_ASK_ADAPTER=adapter))
    os.environ["CLM_ASK_P3_CONTRACT"] = "1"
    ra_box = {}
    ta = threading.Thread(target=lambda: ra_box.update(
        routes_read.handle_ask({"question": "a", "backend": "local", "model_target": "qnight"})))
    ta.start()
    end = time.monotonic() + 3
    while not srv.posts and time.monotonic() < end:
        time.sleep(0.01)
    pool3 = admission.AdmissionPool(max_active=2, budget_sec=600.0)
    rb = p3_ask_adapter.run(adapter, {"question": "b"}, pool3,
                            receipt=time.monotonic(), contract=True)
    ta.join(10)
    # B must NOT overlap A: either refused or serialized after A.
    assert srv.max_inflight == 1, ("direct caller must not alias public holder",
                                   srv.max_inflight)
    L.reset_for_tests()
    admission.reset_pool_for_tests()


def test_r11n01_contextvar_capability_reset(seam_env, monkeypatch):
    """R10-N01 (HIGH): ENTRY_LEASE must be reset after the request so a later
    trusted request on the same thread never inherits a stale capability."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    from clm_lib.p3_seam import ENTRY_LEASE
    from clm_lib.p3_deadline import TransportGuard
    from types import SimpleNamespace
    pool, make_server = seam_env
    srv = make_server()
    srv.url = srv.base + "/v1/chat/completions?mode=drip&interval=0.05"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    L.reset_for_tests(); admission.reset_pool_for_tests()
    pool2 = admission.AdmissionPool(max_active=2, budget_sec=0.3)
    monkeypatch.setattr(admission, "get_pool", lambda: pool2)
    adapter = _adapter()
    monkeypatch.setattr(routes_read, "_active_api_module",
                        lambda: SimpleNamespace(P3_ASK_ADAPTER=adapter))
    paused = threading.Event(); resume = threading.Event()
    orig_arm = TransportGuard.arm
    def paused_arm(self, resp):
        orig_arm(self, resp)
        if not paused.is_set():
            paused.set(); resume.wait(8.0)
    monkeypatch.setattr(TransportGuard, "arm", paused_arm)
    os.environ["CLM_ASK_P3_CONTRACT"] = "1"
    ra = {}
    ta = threading.Thread(target=lambda: ra.update(
        routes_read.handle_ask({"question": "a", "backend": "local", "model_target": "qnight"})))
    ta.start()
    assert paused.wait(5)
    time.sleep(0.6)
    resume.set(); ta.join(10)
    assert ENTRY_LEASE.get() is None, "capability must not leak past the request"
    L.reset_for_tests(); admission.reset_pool_for_tests()


def test_r11n02_trusted_on_waits_off_intent(seam_env, monkeypatch):
    """R10-N02 (HIGH): a trusted ON caller with no capability must go through
    the grant protocol (drain OFF-era intents), not a bare acquire."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    from clm_lib.p3_seam import ENTRY_LEASE
    from types import SimpleNamespace
    pool, make_server = seam_env
    srv = make_server()
    srv.url = srv.base + "/v1/chat/completions?mode=delayed&delay=1.5"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    L.reset_for_tests(); admission.reset_pool_for_tests()
    pool2 = admission.AdmissionPool(max_active=2, budget_sec=600.0)
    monkeypatch.setattr(admission, "get_pool", lambda: pool2)
    adapter = _adapter()
    monkeypatch.setattr(routes_read, "_active_api_module",
                        lambda: SimpleNamespace(P3_ASK_ADAPTER=adapter))
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    ra = {}
    ta = threading.Thread(target=lambda: ra.update(
        routes_read.handle_ask({"question": "a", "backend": "local"})))
    ta.start()
    end = time.monotonic() + 3
    while not srv.posts and time.monotonic() < end:
        time.sleep(0.01)
    ENTRY_LEASE.set(None)
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    pool3 = admission.AdmissionPool(max_active=2, budget_sec=600.0)
    rb = p3_ask_adapter.run(adapter, {"question": "b"}, pool3,
                            receipt=time.monotonic(), contract=True)
    ta.join(10)
    assert srv.max_inflight == 1, ("trusted ON must drain OFF intent", srv.max_inflight)
    L.reset_for_tests(); admission.reset_pool_for_tests()


def test_r11n03_explicit_cloud_not_fenced(seam_env, monkeypatch, tmp_path):
    """R10-N03 (MED): explicit api/cli must NOT be fenced by a local intent."""
    import io
    import json as _json
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner, ask_generation
    pool, make_server = seam_env
    srv = make_server()
    base = srv.base + "/v1/chat/completions"
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    L.reset_for_tests()
    tok = L.close_epoch_and_register_intent()

    def resolver(leg, *a, **k):
        if leg in ("api", "cli") or k.get("backend_override") in ("api", "cli"):
            return {"backend": leg, "url": "http://127.0.0.1:9/v1/chat/completions",
                    "cloud": True, "headers": {}, "call_context": "ask",
                    "target": "qnight", "model": "cloud", "cloud_signals": []}
        return {"backend": "local", "url": base, "cloud": False, "headers": {},
                "call_context": "ask", "target": "qnight", "model": "", "cloud_signals": []}

    monkeypatch.setattr(backend_guard, "resolve_backend", resolver)
    def fake_urlopen(req, timeout=None, **k):
        r = io.BytesIO(_json.dumps({"model": "cloud", "choices": [{"message": {
            "content": "C [1].", "reasoning_content": ""}, "finish_reason": "stop"}],
            "usage": {"total_tokens": 5}}).encode())
        setattr(r, "status", 200)
        return r
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen", fake_urlopen)
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text('{"backend":"api","model":"cloud"}')
    monkeypatch.setattr(routes_read, "HOME", tmp_path, raising=False)
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    for be in ("api", "cli"):
        r = routes_read.handle_ask({"question": "q", "backend": be})
        assert r.get("ok") is True and r.get("backend") == be, (be, r)
    L.complete_legacy_intent(tok)
    L.reset_for_tests()


def test_r11n04_cleanoff_auto_after_drained_on(seam_env, monkeypatch, tmp_path):
    """R10-N04 (MED): after an ON request drains (holder empty), a clean OFF
    auto must keep HEAD semantics: 2 concurrent auto -> 2 POST max2, no fence."""
    from clm_lib import p3_local_lease as L
    from clm_lib import ask_planner
    pool, make_server = seam_env
    srv = make_server()
    srv.url = srv.base + "/v1/chat/completions?mode=delayed&delay=0.6"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"], "sources": [{"n": 1}]})
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text('{"backend":"local","model":"qwen-local"}')
    monkeypatch.setattr(routes_read, "HOME", tmp_path, raising=False)
    L.reset_for_tests()
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    r0 = routes_read.handle_ask({"question": "warm", "backend": "local"})
    assert r0.get("ok") is True
    assert not L.any_holders()
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    res = {}
    def call(n):
        res[n] = routes_read.handle_ask({"question": "q%d" % n, "backend": "auto"})
    t1 = threading.Thread(target=call, args=(1,))
    t2 = threading.Thread(target=call, args=(2,))
    t1.start(); t2.start(); t1.join(15); t2.join(15)
    assert res.get(1, {}).get("ok") is True and res.get(2, {}).get("ok") is True, res
    assert srv.max_inflight == 2, ("clean OFF auto must stay concurrent", srv.max_inflight)
    L.reset_for_tests()


def test_r11n06_release_after_helper_stop_post_exhaustion(seam_env):
    """R10-N06 (MED): when an owned helper stops AFTER the release reaper would
    have exhausted, the lifecycle must still complete automatically (producer-
    driven release on helper quiescence), not strand the holder/executor."""
    from clm_lib import p3_local_lease as L
    pool, make_server = seam_env
    L.reset_for_tests()
    url = "http://127.0.0.1:9/v1/chat/completions"
    lease = L.acquire(url)
    lease.mark_intent(); lease.mark_post(); lease.note_transport_closed()
    lease.idle_proof = True; lease.idle_at = time.monotonic()
    acc = lease.owned_account()
    gate = threading.Event(); entered = threading.Event()
    def stuck():
        entered.set(); gate.wait(6.0)
    acc.submit(stuck)
    assert entered.wait(2)
    lease.release()  # inline 2s wait fails -> reaper
    assert not lease.released and L.busy(url)
    gate.set()  # helper stops; quiescent callback must auto-release
    end = time.monotonic() + 8
    while not lease.released and time.monotonic() < end:
        time.sleep(0.05)
    assert lease.released, "release must complete after helper stops"
    assert not L.busy(url)
    acc.shutdown()
    L.reset_for_tests()


def test_r11n07_single_completion_under_concurrent_shutdown(seam_env):
    """R10-N07 (LOW): concurrent shutdowns spawn exactly ONE completion thread
    (atomic check+set guard), and callbacks fire once after the worker exits."""
    from clm_lib.p3_deadline import SeamRequest
    pool, make_server = seam_env
    now = time.monotonic()
    seam = SeamRequest(now, now + 20, 20.0)
    fired = []
    seam.on_quiescent(lambda: fired.append(1))
    gate = threading.Event()
    seam.submit(lambda: gate.wait(8.0))
    end = time.monotonic() + 2
    while time.monotonic() < end:
        with seam._lock:
            live = seam._live_workers
        if live > 0:
            break
        time.sleep(0.01)
    seam.close_submission()
    ths = [threading.Thread(target=seam.shutdown) for _ in range(4)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(5)
    time.sleep(0.3)
    comp = sum(1 for t in threading.enumerate()
               if t.name == "p3-seam-completion" and t.is_alive())
    assert comp == 1, ("exactly one completion thread", comp)
    gate.set()
    assert seam.wait_stopped(5.0)
    assert seam.all_stopped()
    assert len(fired) == 1, fired
    seam.shutdown()


# ---------------------------------------------------------------------------
# R12 (audit R11-N01/N02): SSE GRANT-AT-ENTRY + clean-OFF epoch close.
# The production _ask_stream_local is AST-extracted (same pattern as
# test_ask_conflict_surfacing) and driven over a REAL loopback HTTP server so
# the measurements are wire-level POST counts, not stubbed concurrency.
# ---------------------------------------------------------------------------

def _r12_sse_fn():
    import ast
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    src = (root / "bin" / "clm_librarian_api.py").read_text(encoding="utf-8-sig")
    tree = ast.parse(src)
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    fn = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "_ask_stream_local")
    extra = [n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "_SseReceiptSink"]
    ns: dict = {}
    _body: list[ast.stmt] = [*extra, fn]
    exec(compile(ast.Module(body=_body, type_ignores=[]), "<r12 sse>", "exec"), ns)
    return ns["_ask_stream_local"]


class _R12Sink:
    def __init__(self):
        import io
        self.wfile = io.BytesIO()

    def send_response(self, *a):
        pass

    def send_header(self, *a):
        pass

    def end_headers(self):
        pass


def _r12_sse_isolation(monkeypatch, tmp_path):
    from clm_lib import ask_planner
    for name in (*backend_guard.BACKEND_ENV_NAMES, *backend_guard.URL_ENV_NAMES):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for name, value in {
        "_bind_api_globals": lambda: None, "HOME": tmp_path,
        "clean_space": lambda v: " ".join(str(v or "").split()),
        "clamp_int": lambda v, d, lo, hi: d, "log_event": lambda e: None,
        "_ask_fields": lambda *a: {}, "_local_slots_busy": lambda u: False,
    }.items():
        monkeypatch.setattr(routes_read, name, value, raising=False)
    monkeypatch.setattr(routes_read, "ask_prepare", lambda b: prepared_fixture())
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"],
        "sources": [{"n": 1}]})
    monkeypatch.setattr(admission, "get_pool",
                        lambda: admission.AdmissionPool(max_active=4, budget_sec=30))
    p3_local_lease.reset_for_tests()


def _r12_counting_server(delay=0.6):
    """ThreadingHTTPServer counting generation POSTs + /slots probes."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    state = {"active": 0, "max": 0, "posts": 0, "slots": 0, "kinds": []}
    lock = threading.Lock()
    posted = threading.Event()

    class H(BaseHTTPRequestHandler):
        def log_message(self, format, *args):  # noqa: A002 - match base signature
            pass

        def do_GET(self):
            with lock:
                state["slots"] += 1
                busy = state["active"] > 0
            data = json.dumps([{"is_processing": busy}]).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            stream = bool(body.get("stream", False))
            with lock:
                state["active"] += 1
                state["posts"] += 1
                state["kinds"].append("sse" if stream else "json")
                state["max"] = max(state["max"], state["active"])
            posted.set()
            time.sleep(delay)
            if stream:
                data = b'data: {"choices":[{"delta":{"content":"S [1]."},"finish_reason":"stop"}]}\n\n'
            else:
                data = json.dumps({"model": "qwen-local", "choices": [
                    {"message": {"content": "J [1]."}, "finish_reason": "stop"}]}).encode()
            with lock:
                state["active"] -= 1
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = "http://127.0.0.1:%d/v1/chat/completions" % srv.server_port
    return srv, url, state, lock, posted


def test_r12n01_sse_entry_grant_survives_off_flip(monkeypatch, tmp_path):
    """WHY (R11-N01 HIGH): an SSE that STARTED under ON must hold its entry
    lease through retrieval; an OFF flip mid-retrieval must NOT let a JSON OFF
    request POST concurrently (auditor measured posts=["json","sse"] max=2).
    The flag is snapshotted at entry; the JSON OFF caller sees the live holder
    and is refused ASK_LOCAL_BUSY. max_inflight must stay 1."""
    _r12_sse_isolation(monkeypatch, tmp_path)
    fn = _r12_sse_fn()
    srv, url, state, lock, posted = _r12_counting_server(delay=0.6)
    try:
        monkeypatch.setattr(backend_guard, "LOCAL_QWEN_URL", url)
        monkeypatch.setattr(backend_guard, "resolve_backend",
                            lambda *a, **k: {"url": url, "headers": {},
                                             "cloud": False, "backend": "local"})
        monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
        paused = threading.Event()
        resume = threading.Event()

        def slow_prep(body):
            paused.set()
            resume.wait(6)
            return prepared_fixture()

        monkeypatch.setattr(routes_read, "ask_prepare", slow_prep)
        sink = _R12Sink()
        t = threading.Thread(target=lambda: fn(sink, {"question": "on-sse"}, from_ask=True))
        t.start()
        assert paused.wait(3), "SSE must reach retrieval"
        # entry grant already happened: holder + epoch ON before any POST
        assert p3_local_lease.any_holders(), "entry lease must be held during retrieval"
        assert p3_local_lease.epoch_on()
        assert state["posts"] == 0
        monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
        jr: dict = {}
        jt = threading.Thread(target=lambda: jr.update(
            routes_read.handle_ask({"question": "off-json", "backend": "local"})))
        jt.start()
        posted_during = posted.wait(1.5)
        resume.set()
        t.join(10)
        jt.join(10)
        assert not posted_during, "JSON OFF must not POST while the ON entry holder lives"
        assert jr.get("error_name") == "ASK_LOCAL_BUSY", jr
        assert b'"ok": true' in sink.wfile.getvalue(), "SSE keeps its ON snapshot and succeeds"
        with lock:
            assert state["max"] == 1, state
            assert state["kinds"] == ["sse"], state
        assert not p3_local_lease.any_holders()
    finally:
        srv.shutdown()
        srv.server_close()
        p3_local_lease.reset_for_tests()


def test_r12n01_sse_steady_on_control(monkeypatch, tmp_path):
    """WHY (one-variable control for R11-N01): with the flag kept ON the JSON
    leg is ALSO refused by the live SSE entry holder -- proving the refusal in
    the flip case comes from the entry lease, not from the OFF discipline."""
    _r12_sse_isolation(monkeypatch, tmp_path)
    fn = _r12_sse_fn()
    srv, url, state, lock, posted = _r12_counting_server(delay=0.6)
    try:
        monkeypatch.setattr(backend_guard, "LOCAL_QWEN_URL", url)
        monkeypatch.setattr(backend_guard, "resolve_backend",
                            lambda *a, **k: {"url": url, "headers": {},
                                             "cloud": False, "backend": "local"})
        monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
        paused = threading.Event()
        resume = threading.Event()

        def slow_prep(body):
            paused.set()
            resume.wait(6)
            return prepared_fixture()

        monkeypatch.setattr(routes_read, "ask_prepare", slow_prep)
        sink = _R12Sink()
        t = threading.Thread(target=lambda: fn(sink, {"question": "on-sse"}, from_ask=True))
        t.start()
        assert paused.wait(3)
        jr: dict = {}
        jt = threading.Thread(target=lambda: jr.update(
            routes_read.handle_ask({"question": "on-json", "backend": "local"})))
        jt.start()
        posted_during = posted.wait(1.5)
        resume.set()
        t.join(10)
        jt.join(10)
        assert not posted_during
        assert jr.get("error_name") == "ASK_LOCAL_BUSY", jr
        assert b'"ok": true' in sink.wfile.getvalue()
        with lock:
            assert state["max"] == 1 and state["kinds"] == ["sse"], state
    finally:
        srv.shutdown()
        srv.server_close()
        p3_local_lease.reset_for_tests()


@pytest.mark.parametrize("delay", [0.6, 2.8])
def test_r12n02_sse_cleanoff_after_drained_on_matches_head(monkeypatch, tmp_path, delay):
    """WHY (R11-N02 MED): after a successful ON request drained (holder empty,
    epoch still ON), a clean OFF SSE must close the epoch atomically and run
    byte-equal HEAD: two concurrent OFF streams both POST (max 2), no /slots
    probe, no ASK_LOCAL_BUSY. The auditor measured WT max=1 + one busy + stale
    ON epoch at delay 2.8s. Both peer-generation delays are covered."""
    _r12_sse_isolation(monkeypatch, tmp_path)
    fn = _r12_sse_fn()
    srv, url, state, lock, posted = _r12_counting_server(delay=delay)
    try:
        monkeypatch.setattr(backend_guard, "LOCAL_QWEN_URL", url)
        monkeypatch.setattr(backend_guard, "resolve_backend",
                            lambda *a, **k: {"url": url, "headers": {},
                                             "cloud": False, "backend": "local"})
        monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
        warm = _R12Sink()
        fn(warm, {"question": "warm"}, from_ask=True)
        assert b'"ok": true' in warm.wfile.getvalue()
        end = time.monotonic() + 5
        while p3_local_lease.any_holders() and time.monotonic() < end:
            time.sleep(0.02)
        assert not p3_local_lease.any_holders()
        assert p3_local_lease.epoch_on(), "drained ON leaves the epoch open (precondition)"
        with lock:
            state.update(active=0, max=0, posts=0, slots=0, kinds=[])
        monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
        sinks = [_R12Sink(), _R12Sink()]
        bar = threading.Barrier(3)

        def call(s):
            bar.wait()
            fn(s, {"question": "off"}, from_ask=True)

        ts = [threading.Thread(target=call, args=(s,)) for s in sinks]
        for t in ts:
            t.start()
        bar.wait()
        for t in ts:
            t.join(10)
        oks = [b'"ok": true' in s.wfile.getvalue() for s in sinks]
        busies = [b"ASK_LOCAL_BUSY" in s.wfile.getvalue() for s in sinks]
        assert oks == [True, True], (oks, busies)
        assert busies == [False, False], busies
        with lock:
            assert state["posts"] == 2 and state["max"] == 2, state
            assert state["slots"] == 0, ("clean OFF must not probe /slots", state)
        assert not p3_local_lease.epoch_on(), "clean OFF must close the stale ON epoch"
        assert not p3_local_lease.any_holders()
    finally:
        srv.shutdown()
        srv.server_close()
        p3_local_lease.reset_for_tests()


def test_r12n02_sse_off_refuses_while_on_holder_lives(monkeypatch, tmp_path):
    """WHY (rollback fence, must NOT be broken by the clean-OFF close): while
    an ON SSE entry holder is alive (paused in retrieval), an OFF SSE request
    must be REFUSED -- grant_at_entry(want_on=False) never closes the epoch
    under a live holder. The ON stream then completes normally."""
    _r12_sse_isolation(monkeypatch, tmp_path)
    fn = _r12_sse_fn()
    srv, url, state, lock, posted = _r12_counting_server(delay=0.3)
    try:
        monkeypatch.setattr(backend_guard, "LOCAL_QWEN_URL", url)
        monkeypatch.setattr(backend_guard, "resolve_backend",
                            lambda *a, **k: {"url": url, "headers": {},
                                             "cloud": False, "backend": "local"})
        monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
        paused = threading.Event()
        resume = threading.Event()

        def slow_prep(body):
            paused.set()
            resume.wait(6)
            return prepared_fixture()

        monkeypatch.setattr(routes_read, "ask_prepare", slow_prep)
        on_sink = _R12Sink()
        t = threading.Thread(target=lambda: fn(on_sink, {"question": "on"}, from_ask=True))
        t.start()
        assert paused.wait(3)
        monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
        off_sink = _R12Sink()
        fn(off_sink, {"question": "off"}, from_ask=True)
        assert b"ASK_LOCAL_BUSY" in off_sink.wfile.getvalue(), "OFF must refuse under a live holder"
        assert p3_local_lease.epoch_on(), "epoch must NOT close under a live holder"
        resume.set()
        t.join(10)
        assert b'"ok": true' in on_sink.wfile.getvalue()
        with lock:
            assert state["posts"] == 1 and state["max"] == 1, state
    finally:
        srv.shutdown()
        srv.server_close()
        p3_local_lease.reset_for_tests()


def test_r12n01_sse_no_context_releases_entry_lease(monkeypatch, tmp_path):
    """WHY (R12-N01 cleanup): an ON SSE granted at entry that ends WITHOUT a
    POST (no_context) must release the entry lease directly (3-state rule,
    never fabricate an idle probe) so the next request is not fenced."""
    _r12_sse_isolation(monkeypatch, tmp_path)
    fn = _r12_sse_fn()
    srv, url, state, lock, posted = _r12_counting_server(delay=0.1)
    try:
        monkeypatch.setattr(backend_guard, "LOCAL_QWEN_URL", url)
        monkeypatch.setattr(backend_guard, "resolve_backend",
                            lambda *a, **k: {"url": url, "headers": {},
                                             "cloud": False, "backend": "local"})
        monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
        monkeypatch.setattr(routes_read, "ask_prepare",
                            lambda b: {"ok": True, "result": "no_context", "note": "empty"})
        sink = _R12Sink()
        fn(sink, {"question": "nothing"}, from_ask=True)
        assert b'"ok": true' in sink.wfile.getvalue()
        assert state["posts"] == 0
        assert not p3_local_lease.any_holders(), "no-POST entry lease must be released"
        # a following ON request can grant immediately (no stale fence)
        monkeypatch.setattr(routes_read, "ask_prepare", lambda b: prepared_fixture())
        sink2 = _R12Sink()
        fn(sink2, {"question": "next"}, from_ask=True)
        assert b'"ok": true' in sink2.wfile.getvalue()
        assert state["posts"] == 1
    finally:
        srv.shutdown()
        srv.server_close()
        p3_local_lease.reset_for_tests()


def test_p2n01_body_silence_after_headers_cut_at_deadline(seam_env, monkeypatch):
    """WHY (P2-N01, 2026-12-01): headers arrive ON TIME then the body goes
    SILENT (> one idle slice). On CPython 3.11 a per-read socket.timeout
    POISONS the SocketIO reader: the old buffered read(1) loop's next read
    raised OSError("cannot read from timed out object") IMMEDIATELY, escaped
    the (socket.timeout, TimeoutError) catch, and cut at ~one idle slice
    BEFORE D with expired=False and the WRONG error layer (QWEN_UNAVAILABLE).
    Measured RED on the pre-fix code x3: cut-D = -0.985/-0.984/-0.985,
    error_name=QWEN_UNAVAILABLE, expired=False, bytes_read=0.

    The fix reads the body via the RAW socket (never poisons) and enforces the
    ABSOLUTE deadline between recvs. This gate asserts the GREEN invariant:
    cut AT D (|cut-D| <= 0.6), expired=True, error_name=P3_DEADLINE_EXCEEDED,
    bytes_read=0 (no body byte arrived), transport_closed=True. The fake server
    body_silence mode (Content-Length framing) models the real :8088
    stream=false response that goes quiet after headers.
    """
    from clm_lib.ask_generation import build_local_payload, post_and_parse
    from clm_lib.p3_deadline import TransportGuard
    pool, make_server = seam_env
    srv = make_server()
    # body_silence: headers immediately, then 5s of NO body byte. D=1.2s so the
    # idle slice (1.0s) fires first -- the exact condition that exposed the poison.
    srv.url = srv.base + "/v1/chat/completions?mode=body_silence&delay=5"
    payload = build_local_payload("s", "u", 128)
    budget = 1.2
    D = time.monotonic() + budget
    guard = TransportGuard(D)
    t0 = time.monotonic()
    ok, ans, mu, en, er, usage, kind, rc, finish = post_and_parse(
        srv.url, {"Content-Type": "application/json"}, payload,
        timeout=budget + 3, guard=guard, backend_label="local")
    wall = time.monotonic() - t0
    assert ok is False
    assert en == "P3_DEADLINE_EXCEEDED", ("wrong error layer (poison escape)", en, er)
    assert guard.expired.is_set(), "absolute deadline must fire"
    assert abs(wall - budget) <= 0.6, ("cut must land AT D, not one idle slice early", wall, budget)
    receipt = guard.receipt()
    assert receipt["bytes_read"] == 0, "body was silent: no byte may be counted"
    assert receipt["transport_closed"] is True
    assert receipt["armed"] is True, "urllib socket chain missing -> gate fails loud"
    # the server must observe the client cut before its 5s silence ends
    deadline = time.monotonic() + 3.0
    while not srv.disconnects and time.monotonic() < deadline:
        time.sleep(0.02)
    assert srv.disconnects, "server must record the forced disconnect at D"
    assert wait_no_seam_threads(2.0), seam_threads()


def test_p2n01_body_silence_chunked_cut_at_deadline(seam_env, monkeypatch):
    """WHY (P2-N01 chunked variant): the same poison escape occurs with
    Transfer-Encoding: chunked framing when the body goes silent after headers
    (no chunk-size line arrives). The raw-socket reader must cut at D with the
    correct layer for chunked too, not only Content-Length. Uses a local raw
    loopback server (port 0) sending chunked headers then silence."""
    import socket as _socket
    from clm_lib.ask_generation import build_local_payload, post_and_parse
    from clm_lib.p3_deadline import TransportGuard
    pool, make_server = seam_env
    listener = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
    listener.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    disconnects = []

    def silent_chunked_peer():
        conn, _ = listener.accept()
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = conn.recv(65536)
            if not chunk:
                break
            data += chunk
        try:
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                         b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
        except OSError:
            conn.close()
            return
        # body silence: poll the peer so the client cut is recorded promptly
        end = time.monotonic() + 5
        conn.settimeout(0.05)
        while time.monotonic() < end:
            try:
                probe = conn.recv(1)
                if not probe:
                    disconnects.append(time.monotonic())
                    break
            except _socket.timeout:
                continue
            except OSError:
                disconnects.append(time.monotonic())
                break
        conn.close()

    th = threading.Thread(target=silent_chunked_peer, daemon=True)
    th.start()
    try:
        url = "http://127.0.0.1:%d/v1/chat/completions" % port
        payload = build_local_payload("s", "u", 128)
        budget = 1.2
        D = time.monotonic() + budget
        guard = TransportGuard(D)
        t0 = time.monotonic()
        ok, ans, mu, en, er, *_ = post_and_parse(
            url, {"Content-Type": "application/json"}, payload,
            timeout=budget + 3, guard=guard, backend_label="local")
        wall = time.monotonic() - t0
        assert ok is False
        assert en == "P3_DEADLINE_EXCEEDED", ("chunked wrong layer", en, er)
        assert guard.expired.is_set()
        assert abs(wall - budget) <= 0.6, ("chunked cut not at D", wall, budget)
        assert guard.receipt()["bytes_read"] == 0
        deadline = time.monotonic() + 3.0
        while not disconnects and time.monotonic() < deadline:
            time.sleep(0.02)
        assert disconnects, "chunked peer must record the cut"
    finally:
        listener.close()
        th.join(2)


def test_p2n01_slow_drip_slower_than_idle_slice_completes(seam_env, monkeypatch):
    """WHY (P2-N01 regression guard): a body whose chunks arrive SLOWER than
    the idle slice (a per-read timeout between EVERY chunk) must still assemble
    the FULL body and return the answer -- the raw-socket reader must treat a
    per-read timeout as 'keep waiting under D', NOT as EOF. The pre-fix loop
    poisoned on the first timeout; a naive raw loop that treats timeout as EOF
    would truncate the body. This gate sends a valid JSON answer split into 3
    chunks with 1.3s silence between (> idle slice 1.0s) and asserts the answer
    survives. D is generous (8s) so the absolute deadline never fires."""
    import socket as _socket
    from clm_lib.ask_generation import build_local_payload, post_and_parse
    from clm_lib.p3_deadline import TransportGuard
    pool, make_server = seam_env
    listener = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
    listener.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    answer_body = json.dumps({"model": "qwen-local",
                              "choices": [{"message": {"content": "SD [1].",
                                                       "reasoning_content": ""},
                                           "finish_reason": "stop"}],
                              "usage": {}}).encode("utf-8")

    def slow_peer():
        conn, _ = listener.accept()
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = conn.recv(65536)
            if not chunk:
                break
            data += chunk
        try:
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                         b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
            parts = [answer_body[:10], answer_body[10:25], answer_body[25:]]
            for i, part in enumerate(parts):
                conn.sendall(format(len(part), "x").encode() + b"\r\n" + part + b"\r\n")
                if i < len(parts) - 1:
                    time.sleep(1.3)  # silence > idle slice between chunks
            conn.sendall(b"0\r\n\r\n")
            time.sleep(0.5)  # linger so the client reads EOF, not a RST
        except OSError:
            pass
        conn.close()

    th = threading.Thread(target=slow_peer, daemon=True)
    th.start()
    try:
        url = "http://127.0.0.1:%d/v1/chat/completions" % port
        payload = build_local_payload("s", "u", 128)
        budget = 8.0
        D = time.monotonic() + budget
        guard = TransportGuard(D)
        ok, ans, mu, en, er, *_ = post_and_parse(
            url, {"Content-Type": "application/json"}, payload,
            timeout=budget + 3, guard=guard, backend_label="local")
        assert ok is True, ("slow drip must complete", en, er)
        assert ans == "SD [1]."
        assert not guard.expired.is_set()
        assert guard.receipt()["bytes_read"] > 0
    finally:
        listener.close()
        th.join(3)
