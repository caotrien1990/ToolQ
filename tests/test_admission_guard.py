# -*- coding: utf-8 -*-
"""-1.3: admission helper — max active, queue cap, timeout includes wait, interactive > batch."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.admission import (  # noqa: E402
    ERROR_BATCH_YIELDED,
    ERROR_QUEUE_FULL,
    ERROR_TIMEOUT_IN_QUEUE,
    AdmissionPool,
    AdmissionRejected,
    AdmissionTicket,
    normalize_kind,
    reset_pool_for_tests,
)


class FakeClock:
    def __init__(self, t: float = 0.0):
        self.t = t
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.sleeps.append(s)
        self.t += s


def test_normalize_kind_maps_endpoints_and_phases():
    assert normalize_kind("ask") == "interactive"
    assert normalize_kind("ASK_STREAM") == "interactive"
    assert normalize_kind("query") == "interactive"
    assert normalize_kind("pre_search") == "interactive"
    assert normalize_kind("qnight") == "batch"
    assert normalize_kind("backfill") == "batch"
    assert normalize_kind("distill") == "batch"


def test_two_slots_grant_immediately():
    # WHY: immediate means no queue sleep, not zero OS scheduling overhead.
    clock = FakeClock()
    pool = AdmissionPool(max_active=2, queue_depth=4, budget_sec=30.0,
                         clock=clock, sleep_fn=clock.sleep)
    a = pool.acquire("ask")
    b = pool.acquire("ask")
    assert a.queue_wait_s == 0.0
    assert b.queue_wait_s == 0.0
    snap = pool.snapshot()
    assert snap["active_generations"] == 2
    assert pool.decide("ask")["action"] == "enqueue"
    a.release()
    b.release()
    assert pool.snapshot()["active_generations"] == 0


def test_overflow_past_queue_depth_is_refused_not_queued():
    """queue_depth=0: the next request is refused immediately, never waits."""
    clock = FakeClock(0.0)
    pool = AdmissionPool(max_active=1, queue_depth=0, budget_sec=30.0,
                         clock=clock, sleep_fn=clock.sleep)
    held = pool.acquire("ask")
    d = pool.decide("ask")
    assert d["action"] == "reject"
    assert d["error_name"] == ERROR_QUEUE_FULL
    try:
        pool.acquire("ask")
        raise AssertionError("must refuse, not queue")
    except AdmissionRejected as exc:
        assert exc.error_name == ERROR_QUEUE_FULL
    assert clock.sleeps == []
    assert pool.snapshot()["rejected_count"] >= 1
    held.release()


def test_timeout_counts_queue_wait_not_just_generation():
    clock = FakeClock(0.0)
    pool = AdmissionPool(max_active=1, queue_depth=4, budget_sec=0.2,
                         clock=clock, sleep_fn=clock.sleep)
    held = pool.acquire("ask")
    try:
        pool.acquire("ask")
        raise AssertionError("waiter must time out in queue")
    except AdmissionRejected as exc:
        assert exc.error_name == ERROR_TIMEOUT_IN_QUEUE
        assert clock.t >= 0.2
        assert clock.sleeps, "must have waited, not instant-fail"
    assert pool.snapshot()["timeout_in_queue_count"] >= 1
    held.release()


def test_ticket_remaining_shrinks_by_queue_wait():
    clock = FakeClock(13.0)
    pool = AdmissionPool(max_active=1, queue_depth=2, budget_sec=5.0,
                         clock=clock, sleep_fn=clock.sleep)
    tix = AdmissionTicket(pool, "interactive", "x", t0=10.0, granted_at=13.0,
                          budget_sec=5.0, clock=clock)
    assert tix.queue_wait_s == 3.0
    assert abs(tix.remaining() - 2.0) < 1e-9
    tix.release()


def test_batch_yields_to_active_interactive():
    pool = AdmissionPool(max_active=2, queue_depth=4, budget_sec=30.0)
    slot = pool.acquire("ask")
    d = pool.decide("qnight")
    assert d["action"] == "reject"
    assert d["error_name"] == ERROR_BATCH_YIELDED
    try:
        pool.acquire("backfill")
        raise AssertionError("batch must not start while interactive holds a slot")
    except AdmissionRejected as exc:
        assert exc.error_name == ERROR_BATCH_YIELDED
    assert pool.snapshot()["batch_yielded_count"] >= 1
    slot.release()
    b = pool.acquire("qsleep")
    assert b.kind == "batch"
    b.release()


def test_batch_yields_to_cross_process_interactive_gate():
    flag = {"up": True}
    pool = AdmissionPool(
        max_active=2, queue_depth=4, budget_sec=30.0,
        interactive_active_fn=lambda: flag["up"],
    )
    d = pool.decide("distill")
    assert d["action"] == "reject"
    assert d["error_name"] == ERROR_BATCH_YIELDED
    flag["up"] = False
    d2 = pool.decide("distill")
    assert d2["action"] == "grant"


def test_interactive_still_grants_under_gate_flag():
    pool = AdmissionPool(
        max_active=2, queue_depth=4, budget_sec=30.0,
        interactive_active_fn=lambda: True,
    )
    t = pool.acquire("query")
    assert t.kind == "interactive"
    t.release()


def test_decide_is_pure_and_does_not_mutate():
    pool = AdmissionPool(max_active=1, queue_depth=0, budget_sec=10.0)
    held = pool.acquire("ask")
    before = pool.snapshot()
    d = pool.decide("ask")
    assert d["action"] == "reject"
    assert d["error_name"] == ERROR_QUEUE_FULL
    after = pool.snapshot()
    assert after["rejected_count"] == before["rejected_count"]
    assert after["active_generations"] == 1
    held.release()


def test_context_manager_releases_on_exception():
    pool = AdmissionPool(max_active=1, queue_depth=0, budget_sec=10.0)
    try:
        with pool.acquire("ask") as t:
            assert t.kind == "interactive"
            raise RuntimeError("boom")
    except RuntimeError:
        pass
    assert pool.snapshot()["active_generations"] == 0


def test_reset_pool_for_tests_drops_singleton():
    reset_pool_for_tests()
    from clm_lib.admission import get_pool
    p1 = get_pool()
    t = p1.acquire("ask")
    reset_pool_for_tests()
    p2 = get_pool()
    assert p2 is not p1
    assert p2.snapshot()["active_generations"] == 0
    t.release()
    reset_pool_for_tests()
