"""WHY (C3 parallel legs, R4 2026-11-29): run_planned_retrieval may run the
plan queries concurrently (CLM_ASK_PARALLEL_LEGS, default on) ONLY when no
qnight apply is active; groups/pre_list/query_errors must keep QUERY INDEX
order, never completion order, so merge_hit_lists semantics are unchanged.

Measured motivation (muse MUSE1 A2): each /pre_search leg ~17s under
contention, 3 sequential legs ~54s; adaptive-leg1 was rejected (leg1 0/7
phase). Parallel-with-gate keeps all 3 legs but overlaps their walls.

The sequential path (flag off OR apply_active) must stay byte-for-byte the
legacy behavior. No existing test is modified.
"""
from __future__ import annotations

import json
import threading
import time

import pytest

from clm_lib import ask_planner
from clm_lib import qnight_apply_pause


PLAN3 = json.dumps({"queries": ["legA", "legB", "legC"], "zones": [],
                    "use_graph": False, "top_k": 8})


@pytest.fixture(autouse=True)
def _gate_env(monkeypatch, tmp_path):
    # Default flag ON; ledger isolated so the live apply signal cannot leak in.
    monkeypatch.setenv("CLM_ASK_PARALLEL_LEGS", "1")
    monkeypatch.setattr(ask_planner, "_apply_ledger_path", lambda: tmp_path / "ledger")


def _hits(tag):
    return [{"id": {"legA": 1, "legB": 2, "legC": 3}[tag], "score": 0.5,
             "point": tag}]


class _Recorder:
    """Thread-safe concurrency + order recorder for fake legs."""

    def __init__(self, delays=None, fail=()):
        self.delays = delays or {}
        self.fail = set(fail)
        self.lock = threading.Lock()
        self.active = 0
        self.max_active = 0
        self.start_order = []
        self.end_order = []

    def __call__(self, body):
        q = body["query"]
        with self.lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            self.start_order.append(q)
        try:
            time.sleep(self.delays.get(q, 0.0))
            if q in self.fail:
                raise TimeoutError("synthetic leg failure: " + q)
            return {"ok": True, "hits": _hits(q), "query_echo": q}
        finally:
            with self.lock:
                self.active -= 1
                self.end_order.append(q)


def _run(rec):
    return ask_planner.run_planned_retrieval(
        "q", {"agent_id": "ask"}, handle_pre_search=rec, planner_text=PLAN3)


def test_parallel_keeps_query_index_order_not_completion_order():
    # R4b waves of 2: A+B start together, C waits for a free worker. legA is
    # slowest so it finishes LAST even though it started first: completion
    # order must NOT reorder groups (index order A,B,C wins).
    rec = _Recorder(delays={"legA": 0.25, "legB": 0.12, "legC": 0.02})
    out = _run(rec)
    assert out["ok"] is True
    assert rec.max_active == 2, "legs did not overlap; parallel path not taken"
    assert rec.end_order[-1] == "legA", "slowest leg must finish last"
    assert rec.end_order != ["legA", "legB", "legC"]
    # merge_hit_lists receives groups in index order A,B,C -> ids 1,2,3.
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]
    pre_list = out["pre"]["pre_list"]
    assert [p["query_echo"] for p in pre_list] == ["legA", "legB", "legC"]


def test_apply_active_forces_sequential(monkeypatch, tmp_path):
    # R4c single-snapshot: a REAL active signal (own pid, fresh, valid ttl)
    # must force sequential via the snapshot semantics; apply_active is NOT
    # called by the gate anymore (pin that it is never invoked).
    ledger = tmp_path / "ledger"
    ledger.mkdir(parents=True, exist_ok=True)
    import os as _os
    import time as _time
    (ledger / qnight_apply_pause.FLAG_NAME).write_text(json.dumps(
        {"pid": _os.getpid(), "started_at": _time.time(), "ttl_sec": 1800}),
        encoding="utf-8")
    def boom(ledger, **kw):
        raise AssertionError("gate must decide from ONE snapshot, not apply_active")
    monkeypatch.setattr(qnight_apply_pause, "apply_active", boom)
    rec = _Recorder(delays={"legA": 0.05, "legB": 0.05, "legC": 0.05})
    out = _run(rec)
    assert out["ok"] is True
    assert rec.max_active == 1, "apply active must keep legs sequential"
    assert rec.start_order == ["legA", "legB", "legC"]
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]


def test_flag_off_forces_sequential(monkeypatch):
    monkeypatch.setenv("CLM_ASK_PARALLEL_LEGS", "0")

    def boom(ledger):
        raise AssertionError("apply probe must not run when flag off")
    monkeypatch.setattr(qnight_apply_pause, "apply_active", boom)
    rec = _Recorder(delays={"legA": 0.05, "legB": 0.05, "legC": 0.05})
    out = _run(rec)
    assert out["ok"] is True
    assert rec.max_active == 1
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]


def test_parallel_one_leg_exception_keeps_other_groups_in_order():
    rec = _Recorder(delays={"legA": 0.05, "legB": 0.15, "legC": 0.02},
                    fail=("legB",))
    out = _run(rec)
    assert out["ok"] is True
    # legB contributed no group; A and C keep index order.
    assert [h["id"] for h in out["hits"]] == [1, 3]
    errs = out["pre"]["query_errors"]
    assert [e["query"] for e in errs] == ["legB"]
    assert "TimeoutError" in errs[0]["error"]
    pre_list = out["pre"]["pre_list"]
    assert [p.get("query_echo") or p.get("query") for p in pre_list] == [
        "legA", "legB", "legC"]
    assert pre_list[1]["ok"] is False
    assert pre_list[1]["error_name"] == "QUERY_FAILED"


def test_parallel_all_legs_fail_returns_error_like_sequential():
    rec = _Recorder(fail=("legA", "legB", "legC"))
    out = _run(rec)
    assert out["ok"] is False
    assert [e["query"] for e in out["pre"]["query_errors"]] == [
        "legA", "legB", "legC"]
    assert out["hits"] == []


def test_single_query_plan_never_spawns_pool(monkeypatch):
    # A 1-query plan must not pay executor setup; behavior identical either way.
    rec = _Recorder()
    out = ask_planner.run_planned_retrieval(
        "q", {"agent_id": "ask"}, handle_pre_search=rec,
        planner_text=json.dumps({"queries": ["legA"], "zones": [],
                                 "use_graph": False, "top_k": 8}))
    assert out["ok"] is True
    assert rec.max_active == 1
    assert [h["id"] for h in out["hits"]] == [1]


def test_apply_probe_failure_falls_back_to_sequential(monkeypatch, tmp_path):
    # R4c single-snapshot: the owner probe (owner_state) is the only step
    # after the read; if it raises, the gate must fail safe to sequential.
    ledger = tmp_path / "ledger"
    ledger.mkdir(parents=True, exist_ok=True)
    import time as _time
    (ledger / qnight_apply_pause.FLAG_NAME).write_text(json.dumps(
        {"pid": 999999999, "started_at": _time.time(), "ttl_sec": 1800}),
        encoding="utf-8")
    from clm_lib import runlock
    def boom(pid, create_time=None, written_at=None):
        raise OSError("owner probe unreadable")
    monkeypatch.setattr(runlock, "owner_state", boom)
    rec = _Recorder(delays={"legA": 0.03, "legB": 0.03, "legC": 0.03})
    out = _run(rec)
    assert out["ok"] is True
    assert rec.max_active == 1, "unreadable apply signal must fail safe to sequential"
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]


# --- F1 (R4b): tri-state apply-signal boundary, REAL file reads --------------
# _read() in qnight_apply_pause swallows OSError/JSON errors into {}, so the
# gate must classify the raw boundary itself: missing=inactive, unreadable/
# invalid=UNKNOWN->sequential, readable dict -> existing apply_active semantics.


def _signal(tmp_path, content=None):
    ledger = tmp_path / "ledger"
    ledger.mkdir(parents=True, exist_ok=True)
    if content is not None:
        (ledger / qnight_apply_pause.FLAG_NAME).write_text(content, encoding="utf-8")
    return ledger


def test_f1_missing_signal_allows_parallel(tmp_path):
    _signal(tmp_path)  # ledger exists, no signal file
    assert ask_planner._parallel_legs_enabled(3) is True


def test_f1_permission_error_is_unknown_sequential(tmp_path, monkeypatch):
    _signal(tmp_path, "{}")
    import pathlib
    real_open = pathlib.Path.open
    def guarded_open(self, *a, **k):
        if self.name == qnight_apply_pause.FLAG_NAME:
            raise PermissionError("synthetic ACL denial")
        return real_open(self, *a, **k)
    monkeypatch.setattr(pathlib.Path, "open", guarded_open)
    assert ask_planner._parallel_legs_enabled(3) is False
    rec = _Recorder(delays={"legA": 0.03, "legB": 0.03, "legC": 0.03})
    out = _run(rec)
    assert rec.max_active == 1
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]


def test_f1_corrupt_json_is_unknown_sequential(tmp_path):
    _signal(tmp_path, "{not json")
    assert ask_planner._parallel_legs_enabled(3) is False
    rec = _Recorder()
    out = _run(rec)
    assert rec.max_active == 1


def test_f1_non_object_signal_is_unknown_sequential(tmp_path):
    _signal(tmp_path, "[1, 2, 3]")
    assert ask_planner._parallel_legs_enabled(3) is False


def test_f1_oversized_signal_is_unknown_sequential(tmp_path):
    _signal(tmp_path, "{" + " " * 5000 + "}")
    assert ask_planner._parallel_legs_enabled(3) is False


def test_f1_readable_inactive_signal_allows_parallel(tmp_path):
    # Valid dict but no live owner (pid missing) -> apply_active False.
    _signal(tmp_path, "{}")
    assert ask_planner._parallel_legs_enabled(3) is True


def test_f1_readable_active_signal_forces_sequential(tmp_path, monkeypatch):
    import os as _os
    import time as _time
    _signal(tmp_path, json.dumps({"pid": _os.getpid(),
                                  "started_at": _time.time(), "ttl_sec": 1800}))
    # Real apply_active: own pid is alive and born before the claim.
    assert qnight_apply_pause.apply_active(tmp_path / "ledger") is True
    assert ask_planner._parallel_legs_enabled(3) is False
    rec = _Recorder(delays={"legA": 0.03, "legB": 0.03, "legC": 0.03})
    out = _run(rec)
    assert rec.max_active == 1
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]


# --- F2 (R4b): wrapped handler kept, max_workers=2, no leg degrades ----------


def test_f2_parallel_calls_handler_as_given_no_unwrap():
    # A wrapped-style handler: the planner must call the OUTER callable,
    # never reach through __wrapped__ (hard wall + _SLOTS stay in charge).
    rec = _Recorder(delays={"legA": 0.05, "legB": 0.05, "legC": 0.05})
    calls = []
    def inner(body):
        raise AssertionError("inner fn must not be called directly")
    def wrapped(body):
        calls.append(body["query"])
        return rec(body)
    setattr(wrapped, "__wrapped__", inner)
    out = ask_planner.run_planned_retrieval(
        "q", {"agent_id": "ask"}, handle_pre_search=wrapped, planner_text=PLAN3)
    assert out["ok"] is True
    assert sorted(calls) == ["legA", "legB", "legC"]
    assert rec.max_active <= 2, "max_workers must match _SLOTS=2"
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]


def test_f2_two_waves_never_exceed_two_concurrent():
    rec = _Recorder(delays={"legA": 0.12, "legB": 0.12, "legC": 0.12})
    out = _run(rec)
    assert out["ok"] is True
    assert rec.max_active == 2, "3 legs must run as waves of 2, never 3"
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]
    assert [p["query_echo"] for p in out["pre"]["pre_list"]] == [
        "legA", "legB", "legC"]


def test_f2_degraded_packet_folds_like_any_not_ok_leg(tmp_path):
    # Under a saturated process pool the WRAPPER returns retrieval_capacity.
    # The planner folds that packet like any not-ok leg (no group); the
    # other legs keep their hits. max_workers=2 means the planner itself
    # never adds a third concurrent caller to the semaphore.
    _signal(tmp_path)
    def wrapped(body):
        if body["query"] == "legB":
            return {"ok": True, "result": "degraded",
                    "reason": "retrieval_capacity", "hits": [], "degraded": True}
        return {"ok": True, "hits": _hits(body["query"]),
                "query_echo": body["query"]}
    out = ask_planner.run_planned_retrieval(
        "q", {"agent_id": "ask"}, handle_pre_search=wrapped, planner_text=PLAN3)
    assert out["ok"] is True
    assert [h["id"] for h in out["hits"]] == [1, 3]


# --- F3 (R4b): feedback lifecycle stays on the wrapper path ------------------


def test_f3_wrapper_owns_feedback_schedule_per_leg(tmp_path, monkeypatch):
    # R4c: REAL wrapper mechanics + REAL scheduler + REAL after_reader_release.
    # bounded_route calls _schedule_retrieval_feedback on the calling thread;
    # executor threads must carry the PARENT hold stack so submissions defer
    # to parent release (0 before, 3 deferred, 3 after) like sequential.
    # Name kept for history; the fake-events pin is replaced by real lifecycle.
    from clm_lib import interactive_hold as ih, routes_read as routes
    from clm_lib import retrieval_deadline as wall
    _signal(tmp_path)
    gate = tmp_path / "gate.json"
    submitted = []
    class _Pool:
        def submit(self, cb):
            submitted.append(cb)
    monkeypatch.setattr(routes, "_feedback_pool", lambda: _Pool())
    # Real bounded_route mechanics; wrap the UNWRAPPED inner fn (production
    # wraps the inner fn at import time) so the wrapper reads routes.__dict__
    # for the feedback scheduler/pool. Only execute_route is stubbed (offline).
    def fake_execute(routes_path, endpoint, body, budget, **kw):
        assert kw.get("wait_for_slot", 0) > 0, "planner must opt into waiting"
        return {"ok": True, "hits": _hits(body["query"]),
                "query_echo": body["query"]}
    monkeypatch.setattr(wall, "execute_route", fake_execute)
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    wrapped = wall.bounded_route(routes.handle_pre_search.__wrapped__, "unused")
    with ih.InteractiveHold("ask", path=gate) as hold:
        out = ask_planner.run_planned_retrieval(
            "q", {"agent_id": "ask"}, handle_pre_search=wrapped,
            planner_text=PLAN3)
        assert out["ok"] is True
        assert submitted == [], "no feedback may run before parent release"
        deferred = hold._release_callbacks
        assert len(deferred) == 3, "all 3 legs must defer on the parent hold"
    assert len(submitted) == 3, "parent release must dispatch all 3"


# --- F4 (R4b): fold hardening for packets without error ----------------------


def test_f4_query_failed_without_error_uses_reason():
    def handler(body):
        q = body["query"]
        if q == "legB":
            return {"ok": False, "error_name": "QUERY_FAILED",
                    "reason": "synthetic reason only"}
        return {"ok": True, "hits": _hits(q), "query_echo": q}
    out = ask_planner.run_planned_retrieval(
        "q", {"agent_id": "ask"}, handle_pre_search=handler, planner_text=PLAN3)
    assert out["ok"] is True
    assert [h["id"] for h in out["hits"]] == [1, 3]
    errs = out["pre"]["query_errors"]
    assert errs == [{"query": "legB", "error": "synthetic reason only"}]


def test_f4_query_failed_without_error_or_reason_falls_back():
    def handler(body):
        q = body["query"]
        if q == "legB":
            return {"ok": False, "error_name": "QUERY_FAILED"}
        return {"ok": True, "hits": _hits(q), "query_echo": q}
    out = ask_planner.run_planned_retrieval(
        "q", {"agent_id": "ask"}, handle_pre_search=handler, planner_text=PLAN3)
    assert out["ok"] is True
    assert [h["id"] for h in out["hits"]] == [1, 3]
    assert out["pre"]["query_errors"] == [{"query": "legB", "error": "query failed"}]


# --- F1 (R4c): ONE snapshot — a second-read failure cannot fail open ---------


def test_f1_single_read_second_read_error_cannot_fail_open(tmp_path, monkeypatch):
    # Auditor probe: first read OK, second read PermissionError. With ONE
    # snapshot the gate never reads twice, so the injected second-read error
    # is never reached and the valid active signal still forces sequential.
    import pathlib
    import os as _os
    import time as _time
    _signal(tmp_path, json.dumps({"pid": _os.getpid(),
                                  "started_at": _time.time(), "ttl_sec": 1800}))
    reads = {"n": 0}
    real_open = pathlib.Path.open
    def counting_open(self, *a, **k):
        if self.name == qnight_apply_pause.FLAG_NAME:
            reads["n"] += 1
            if reads["n"] >= 2:
                raise PermissionError("second read must never happen")
        return real_open(self, *a, **k)
    monkeypatch.setattr(pathlib.Path, "open", counting_open)
    assert ask_planner._parallel_legs_enabled(3) is False
    assert reads["n"] == 1, "gate must read the signal exactly once"


def test_f1_snapshot_semantics_match_apply_active(tmp_path):
    # The snapshot decision must equal apply_active on the same readable file.
    import os as _os
    import time as _time
    cases = [
        ({}, True),
        ({"pid": _os.getpid(), "started_at": _time.time(), "ttl_sec": 1800}, False),
        ({"pid": -1, "started_at": _time.time(), "ttl_sec": 1800}, True),
        ({"pid": True, "started_at": _time.time(), "ttl_sec": 1800}, True),
        ({"pid": _os.getpid(), "started_at": "x", "ttl_sec": 1800}, True),
        ({"pid": _os.getpid(), "started_at": _time.time(), "ttl_sec": 0}, True),
        ({"pid": _os.getpid(), "started_at": _time.time() - 99999, "ttl_sec": 1800}, True),
        ({"pid": _os.getpid(), "started_at": _time.time() + 50, "ttl_sec": 1800}, True),
    ]
    for value, expected in cases:
        _signal(tmp_path, json.dumps(value))
        assert ask_planner._parallel_legs_enabled(3) is expected, value
        assert qnight_apply_pause.apply_active(tmp_path / "ledger") is (not expected), value


# --- F2 (R4c): saturated admission WAITS, permanent saturation degrades ------


def test_f2_saturated_pool_waits_then_succeeds(tmp_path, monkeypatch):
    from clm_lib import retrieval_deadline as wall
    _signal(tmp_path)
    # Saturate 2/2 slots, release after 0.3s: legs must WAIT and succeed.
    assert wall._SLOTS.acquire(blocking=False)
    assert wall._SLOTS.acquire(blocking=False)
    import threading
    def release_later():
        time.sleep(0.3)
        wall._SLOTS.release()
        wall._SLOTS.release()
    t = threading.Thread(target=release_later, daemon=True)
    t.start()
    seen_wait = []
    # Real bounded_route mechanics; wrap the UNWRAPPED inner fn so the
    # wrapper reads routes.__dict__ like production. Only the subprocess
    # retrieval is stubbed; admission uses the REAL _SLOTS semaphore.
    def fake_execute(routes_path, endpoint, body, budget, **kw):
        seen_wait.append(kw.get("wait_for_slot", 0))
        assert wall._SLOTS.acquire(blocking=True,
                                   timeout=kw.get("wait_for_slot", 0) or 0.001)
        try:
            return {"ok": True, "hits": _hits(body["query"]),
                    "query_echo": body["query"]}
        finally:
            wall._SLOTS.release()
    from clm_lib import routes_read as routes
    monkeypatch.setattr(wall, "execute_route", fake_execute)
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "_schedule_retrieval_feedback", lambda *a: None)
    wrapped = wall.bounded_route(routes.handle_pre_search.__wrapped__, "unused")
    t0 = time.perf_counter()
    out = ask_planner.run_planned_retrieval(
        "q", {"agent_id": "ask"}, handle_pre_search=wrapped, planner_text=PLAN3)
    elapsed = time.perf_counter() - t0
    t.join(2)
    assert out["ok"] is True
    assert [h["id"] for h in out["hits"]] == [1, 2, 3]
    assert all(w > 0 for w in seen_wait), "planner must opt into waiting"
    assert elapsed >= 0.25, "legs must have waited for the release"


def test_f2_permanent_saturation_degrades_controlled(tmp_path, monkeypatch):
    from clm_lib import retrieval_deadline as wall
    _signal(tmp_path)
    monkeypatch.setenv("CLM_QUERY_DEADLINE_MS", "400")
    assert wall._SLOTS.acquire(blocking=False)
    assert wall._SLOTS.acquire(blocking=False)
    try:
        from clm_lib import routes_read as routes
        monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
        monkeypatch.setattr(routes, "_schedule_retrieval_feedback", lambda *a: None)
        # REAL execute_route: wait_for_slot=0.4 blocks, times out, degrades.
        wrapped = wall.bounded_route(routes.handle_pre_search.__wrapped__, "unused")
        t0 = time.perf_counter()
        out = ask_planner.run_planned_retrieval(
            "q", {"agent_id": "ask"}, handle_pre_search=wrapped,
            planner_text=PLAN3)
        elapsed = time.perf_counter() - t0
        # Every leg waited ~0.4s then degraded retrieval_capacity (controlled,
        # bounded by the wait timeout); no hang, no exception. Waves of 2:
        # 2 legs x ~0.4s + 1 leg x ~0.4s ≈ 0.8s total, well under 5s.
        assert elapsed < 5.0
        pres = out["pre"]["pre_list"]
        assert all(p.get("reason") == "retrieval_capacity" for p in pres)
    finally:
        wall._SLOTS.release()
        wall._SLOTS.release()


def test_f2_default_execute_route_still_nonblocking(tmp_path):
    # Additive default: existing consumers (no wait_for_slot) keep the
    # instant retrieval_capacity behavior when the pool is saturated.
    from clm_lib import retrieval_deadline as wall
    assert wall._SLOTS.acquire(blocking=False)
    assert wall._SLOTS.acquire(blocking=False)
    try:
        t0 = time.perf_counter()
        out = wall.execute_route("unused", "handle_pre_search", {}, 2.0)
        elapsed = time.perf_counter() - t0
        assert out.get("reason") == "retrieval_capacity"
        assert elapsed < 0.2, "default must not block"
    finally:
        wall._SLOTS.release()
        wall._SLOTS.release()


# --- F2 (R4d): admission wait must NOT eat the retrieval hard wall -----------


def test_f2_slot_wait_does_not_eat_retrieval_budget(tmp_path, monkeypatch):
    # Auditor probe shape: budget 2s, slot held 1s. The wait is admission-only:
    # after a successful acquire the hard wall restarts, so the worker deadline
    # must be >= wait_end + budget (the wait did NOT eat the retrieval wall).
    from clm_lib import retrieval_deadline as wall
    import threading
    assert wall._SLOTS.acquire(blocking=False)
    assert wall._SLOTS.acquire(blocking=False)
    def release_later():
        time.sleep(1.0)
        wall._SLOTS.release()
        wall._SLOTS.release()
    t = threading.Thread(target=release_later, daemon=True)
    t.start()
    payloads = []
    real_dumps = wall.json.dumps
    def spy_dumps(obj, *a, **k):
        if isinstance(obj, dict) and "deadline" in obj and "body" in obj:
            payloads.append(obj["deadline"])
        return real_dumps(obj, *a, **k)
    monkeypatch.setattr(wall.json, "dumps", spy_dumps)
    class _FakeChild:
        pid = 4242
        def poll(self):
            return 0  # worker exits immediately -> controlled degraded path
        def wait(self, timeout=None):
            return 0
        def terminate(self):
            pass
        def kill(self):
            pass
    monkeypatch.setattr(wall.subprocess, "Popen", lambda *a, **k: _FakeChild())
    class _FakeListener:
        def bind(self, *a): pass
        def listen(self, *a): pass
        def setblocking(self, *a): pass
        def getsockname(self): return ("127.0.0.1", 1)
        def close(self): pass
    monkeypatch.setattr(wall.socket, "socket", lambda *a, **k: _FakeListener())
    monkeypatch.setattr(wall.select, "select", lambda r, w, x, t: ([], [], []))
    t0 = time.monotonic()
    out = wall.execute_route("unused", "handle_pre_search", {}, 2.0, wait_for_slot=5.0)
    elapsed = time.monotonic() - t0
    t.join(3)
    assert payloads, "worker payload must carry a deadline"
    # Clock reset after the ~1s wait: deadline >= t0 + 1.0 + 2.0 (minus slack).
    assert payloads[0] >= t0 + 1.0 + 2.0 - 0.25, (
        "deadline must start AFTER the slot wait, not before it")
    assert elapsed >= 0.9, "must have waited for the release"
    assert out.get("reason") in ("retrieval_worker_exit", "deadline_exceeded")


def test_f2_wait_success_completes_within_reset_budget(monkeypatch):
    # End-to-end auditor probe: budget 2s, slot held 1s, retrieval 1.4s ->
    # leg SUCCEEDS (1.4 < 2 reset wall), not deadline_exceeded. Real
    # execute_route admission + IPC loop; fake worker answers after 1.4s.
    from clm_lib import retrieval_deadline as wall
    import threading
    assert wall._SLOTS.acquire(blocking=False)
    assert wall._SLOTS.acquire(blocking=False)
    def release_later():
        time.sleep(1.0)
        wall._SLOTS.release()
        wall._SLOTS.release()
    t = threading.Thread(target=release_later, daemon=True)
    t.start()
    monkeypatch.setattr(wall.secrets, "token_hex", lambda n: "tok123")
    class _FakeChild:
        pid = 4243
        def poll(self):
            return None
        def wait(self, timeout=None):
            return 0
        def terminate(self):
            pass
        def kill(self):
            pass
    monkeypatch.setattr(wall.subprocess, "Popen", lambda *a, **k: _FakeChild())
    monkeypatch.setattr(wall, "_stop_owned", lambda child: True)
    NL = bytes([10])
    accepted = {"v": False}
    class _Channel:
        def __init__(self):
            self.stage = 0
            self.t0 = 0.0
        def setblocking(self, *a): pass
        def send(self, data):
            return len(data)
        def recv(self, n):
            if self.stage == 0:
                self.stage = 1
                self.t0 = time.monotonic()
                return json.dumps({"token": "tok123"}).encode() + NL
            if self.stage == 1:
                time.sleep(max(0.0, 1.4 - (time.monotonic() - self.t0)))
                self.stage = 2
                return json.dumps({"kind": "result", "value": {
                    "ok": True, "hits": [{"id": 7}], "result": "hint"}}).encode() + NL
            return b""
        def close(self): pass
    chan = _Channel()
    class _FakeListener:
        def bind(self, *a): pass
        def listen(self, *a): pass
        def setblocking(self, *a): pass
        def getsockname(self): return ("127.0.0.1", 1)
        def accept(self):
            accepted["v"] = True
            return chan, None
        def close(self): pass
    monkeypatch.setattr(wall.socket, "socket", lambda *a, **k: _FakeListener())
    def fake_select(r, w, x, t):
        # listener readable until accept; then the channel is always readable
        # (recv drives the auth -> 1.4s work -> result stages).
        if not accepted["v"]:
            return (r, w, [])
        return (r, w, [])
    monkeypatch.setattr(wall.select, "select", fake_select)
    t0 = time.monotonic()
    out = wall.execute_route("unused", "handle_pre_search", {}, 2.0, wait_for_slot=5.0)
    elapsed = time.monotonic() - t0
    t.join(3)
    assert out.get("ok") is True, out.get("reason")
    assert out.get("reason") != "deadline_exceeded", "reset wall must not expire"
    assert out.get("hits") == [{"id": 7}]
    assert elapsed >= 2.3, "1s wait + 1.4s retrieval"
    assert elapsed < 4.5


def test_f3_sequential_keeps_parent_hold_no_bind_none(tmp_path, monkeypatch):
    # R4d: sequential runs on the calling thread which OWNS its hold stack;
    # _run_leg must NOT bind None (that erased the stack and submitted
    # feedback before release). Real lifecycle: 0 before / 3 deferred / 3 after.
    from clm_lib import interactive_hold as ih, routes_read as routes
    from clm_lib import retrieval_deadline as wall
    _signal(tmp_path)
    monkeypatch.setenv("CLM_ASK_PARALLEL_LEGS", "0")
    gate = tmp_path / "gate.json"
    submitted = []
    class _Pool:
        def submit(self, cb):
            submitted.append(cb)
    monkeypatch.setattr(routes, "_feedback_pool", lambda: _Pool())
    def fake_execute(routes_path, endpoint, body, budget, **kw):
        return {"ok": True, "hits": _hits(body["query"]),
                "query_echo": body["query"]}
    monkeypatch.setattr(wall, "execute_route", fake_execute)
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    wrapped = wall.bounded_route(routes.handle_pre_search.__wrapped__, "unused")
    with ih.InteractiveHold("ask", path=gate) as hold:
        out = ask_planner.run_planned_retrieval(
            "q", {"agent_id": "ask"}, handle_pre_search=wrapped,
            planner_text=PLAN3)
        assert out["ok"] is True
        assert submitted == [], "sequential must not submit before release"
        assert len(hold._release_callbacks) == 3, "all 3 defer on parent hold"
    assert len(submitted) == 3, "parent release dispatches all 3"
