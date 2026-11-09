"""Tests for the :8082 snapshot fix plan — Sprint 1 (T-RC3).

File test cua plan fix :8082 (ISSUE_8082_SNAPSHOT_20261108), Stage 3.
Sprint 1: T-RC3 — semantic_capability() must not label a stale snapshot
(current=False, status="ready") as "snapshot_ready"; the correct label
is "snapshot_stale". Cac sprint sau them test vao cung file nay.
"""
from __future__ import annotations

import pytest

from clm_lib import routes_read, semantic_snapshot


class _FakeConn:
    def close(self) -> None:
        pass


class _FakeOwner:
    def __init__(self, state):
        self._state = state

    def readiness(self, conn, model):
        return dict(self._state)


def _state(current, status):
    return {
        "current": current,
        "status": status,
        "contract_present": True,
        "last_error": "",
        "failures": 0,
        "revision_aborts": 0,
        "retry_after_s": 0.0,
        "rows": 1,
        "last_build": {},
    }


@pytest.mark.parametrize(
    "current,status,expected",
    [
        (True, "ready", None),
        (False, "ready", "snapshot_stale"),
        (False, "cold", "snapshot_cold"),
        (False, "loading", "snapshot_loading"),
    ],
)
def test_semantic_capability_last_semantic_error(monkeypatch, current, status, expected):
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_ENABLED", "1")
    state = _state(current, status)
    monkeypatch.setattr(semantic_snapshot, "OWNER", _FakeOwner(state))
    monkeypatch.setattr(routes_read, "connect_readonly", lambda: _FakeConn(), raising=False)
    result = routes_read.semantic_capability()
    assert result["semantic_ready"] is current
    assert result["semantic_available"] is True
    assert result["semantic_snapshot"] == state
    assert result["last_semantic_error"] == expected


# =====================================================================
# Sprint 2 — Loop core (RC-1 + RC-5 + RC-11 + Amendment A, plan §9(a)).
# Tests drive the loop through its locked seams (plan Sprint 2, P3-01):
# (i) one internal spawn method replaced by a stub, (ii) one FakeClock
# instance owned by the fixture and injected via the constructor,
# (iii) T15 concurrency checked by calling the merge directly.
# All time assertions use the fake clock (R10) — no long real sleeps.
# =====================================================================
import hashlib
import json
import os
import threading
import time as _time
from pathlib import Path
from typing import TypedDict

from clm_lib import semantic_snapshot as ss


class FakeClock:
    """Single injected clock: monotonic + wall advance together."""

    def __init__(self, start_wall=1_700_000_000.0):
        self.mono = 0.0
        self.wall = float(start_wall)

    def monotonic(self):
        return self.mono

    def time(self):
        return self.wall

    def advance(self, dt):
        self.mono += float(dt)
        self.wall += float(dt)


@pytest.fixture
def clock():
    return FakeClock()


class _Alloc:
    def __init__(self, token):
        self.token = token
        self.refs = 0
        self.count = 1


class _Env:
    def __init__(self):
        self.token: tuple[str, int] = ("db", 1)  # DB token the probe reads
        self.blind = False              # probe returns None
        self.contract_result = True     # discriminator: True/False/None
        self.gate = False
        self.spawns = []                # one entry per stub spawn


def _set_ready(manager, token):
    if manager.ready is None:
        manager.ready = _Alloc(token)
    else:
        manager.ready.token = token


def _make_loop(tmp_path, clock, env, *, tick=5.0, quiet=20.0, max_wait=100.0,
               load_sec=60.0, pid=4242, manager=None):
    manager = manager or ss.SnapshotManager()
    _set_ready(manager, env.token)
    loop = ss.BgRefreshLoop(
        manager,
        clock=clock,
        ledger_dir=Path(tmp_path) / "ledger",
        db_path="fake.db",
        model="m",
        pid=pid,
        tick_s=tick,
        quiet_s=quiet,
        max_wait_s=max_wait,
        load_sec=load_sec,
        probe=lambda: None if env.blind else env.token,
        gate_active=lambda: env.gate,
        contract_check=lambda: env.contract_result,
    )
    (Path(tmp_path) / "ledger").mkdir(parents=True, exist_ok=True)
    loop.arm(start_thread=False)
    return loop, manager


def _stub(loop, env, manager, mode):
    """The single spawn seam: replace the loop's build-spawn method."""

    def spawn():
        env.spawns.append(loop._spawn_token)
        if mode == "nospawn":
            return False
        if mode == "pending":
            return True  # build in flight; verdict delivered by the test
        kind = {"publish": "publish", "abort": "abort", "fail": "fail",
                "schema": "schema_unavailable"}[mode]
        if kind == "publish":
            _set_ready(manager, loop._spawn_token)
        loop._on_build_verdict({"kind": kind, "status": "", "error": ""})
        # _refresh sets retry_after when a build ends (semantic_snapshot
        # :425-434): 5s for revision_changed/first failure, 300s schema.
        if kind in ("abort", "fail"):
            manager.retry_after = _time.monotonic() + 5.0
        elif kind == "schema_unavailable":
            manager.retry_after = _time.monotonic() + 300.0
        return True

    return spawn


def _step(loop, clock, dt=None):
    clock.advance(loop.tick_s if dt is None else dt)
    loop.step()


def _steps(loop, clock, n):
    for _ in range(n):
        _step(loop, clock)


def _step_until(loop, clock, cond, max_steps=40):
    for _ in range(max_steps):
        if cond():
            return True
        _step(loop, clock)
    return cond()


def _rec(ts, admitted="P", probe=False, rearm=False, period=None, outcome=None,
         span=None):
    rec = {"ts_spawn": float(ts), "admitted_ledger": admitted, "probe": probe,
           "rearm": rearm, "period_opened_ts": period, "outcome": outcome}
    if span is not None:
        rec["span_start"] = span
    return rec


class _RecKey(TypedDict):
    """Kwargs bundle for _rec, one declared type per key.

    A plain dict(...) gives every key the union of all value types, which
    pyright cannot unpack into _rec's parameters; the bundle's real shape
    is one type per key, declared here.
    """

    admitted: str
    probe: bool
    rearm: bool
    period: None
    outcome: str


def _write_segment(ledger, name, records, *, period=None, consec=None,
                   not_current=None, manual=None):
    ledger = Path(ledger)
    ledger.mkdir(parents=True, exist_ok=True)
    data = {"records": list(records), "period": period,
            "consec_aborts": consec, "not_current": not_current,
            "latch_transitions": [], "merge_view": None,
            "suspect_segments": {}}
    if manual is not None:
        data["manual"] = manual
    path = ledger / name
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def _merge(loop):
    return loop.merge_now()


# ---------------------------------------------------------------- T1
def test_t1_no_query_episode_recovers_with_one_loop_build(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _step(loop, clock)  # observes current
    assert loop.state == "idle_current"
    env.token = ("db", 2)  # a write lands; no query ever comes
    _step(loop, clock)  # first not-current observation
    assert loop.not_current_for_s is not None
    _steps(loop, clock, 3)  # quiet (20s) not yet reached
    assert env.spawns == []
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 6)
    assert len(env.spawns) == 1
    assert manager.revision_aborts == 0
    accum_before_confirm = loop.not_current_for_s
    assert accum_before_confirm is not None and accum_before_confirm > 0
    _step(loop, clock)  # verdict processed -> awaiting confirmation
    assert loop.not_current_for_s is not None  # attempt did not reset it
    _step(loop, clock)  # probe confirms the publish
    assert loop.state == "idle_current"
    assert loop.not_current_for_s is None
    assert len(env.spawns) == 1


# ---------------------------------------------------------------- T2
def test_t2i_attempt_after_abort_passes_quiet_gate_again(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    _steps(loop, clock, 2)  # abort verdict lands
    assert loop.consecutive_revision_aborts == 1
    env.token = ("db", 3)  # another write resets the quiet clock
    _step(loop, clock)
    spawns_seen = len(env.spawns)
    _steps(loop, clock, 3)  # < quiet since the new token
    assert len(env.spawns) == spawns_seen
    _step_until(loop, clock, lambda: len(env.spawns) == spawns_seen + 1, 6)


def test_t2i_quiet_churn_uses_60s_or_300s_not_quiet_param(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    # quiet_churn adopted from the merged ledger (consec=3, U has room)
    ledger = Path(loop.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.4242.json",
                   [_rec(clock.wall - 10.0, admitted="U", outcome="abort")],
                    consec={"value": 3, "updated_ts": clock.wall - 10.0})
    env.token = ("db", 2)  # never current in this fixture (ready is ("db", 1))
    _step(loop, clock)
    assert loop.in_quiet_churn is True
    env.token = ("db", 9)
    _step(loop, clock)  # token change observed
    spawns_seen = len(env.spawns)
    _steps(loop, clock, 8)  # 40s still: past quiet param (20) but < 60
    assert len(env.spawns) == spawns_seen
    _step_until(loop, clock, lambda: len(env.spawns) == spawns_seen + 1, 6)  # 60s rule
    assert len(env.spawns) == spawns_seen + 1


def test_t2ii_clean_publish_resets_consecutive_aborts(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    _step(loop, clock)  # abort verdict lands
    assert loop.consecutive_revision_aborts == 1
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _step_until(loop, clock, lambda: len(env.spawns) == 2, 10)
    _steps(loop, clock, 3)  # verdict + confirmation
    assert loop.consecutive_revision_aborts == 0


def test_t2iii_three_consecutive_aborts_enter_quiet_churn(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    for i in range(3):
        _step_until(loop, clock, lambda n=i: len(env.spawns) > n, 12)
        _step(loop, clock)  # verdict lands
    assert loop.consecutive_revision_aborts == 3
    assert loop.in_quiet_churn is True


def test_t2iv_accounting_follows_outcome_not_admission(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)  # P-admitted
    _step(loop, clock)  # abort verdict lands
    snap = loop.state_snapshot()
    assert snap["attempts_last_hour_u"] == 1  # abort always lands on U
    assert snap["attempts_last_hour_p"] == 0
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _step_until(loop, clock, lambda: len(env.spawns) == 2, 10)
    _steps(loop, clock, 3)  # verdict + confirmation
    snap = loop.state_snapshot()
    assert snap["attempts_last_hour_p"] == 1  # clean publish stays on P
    assert snap["attempts_last_hour_u"] == 1


def test_t2v_u_cap_blocks_except_one_recovery_probe(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    for i in range(3):  # fill U with 3 aborts
        _step_until(loop, clock, lambda n=i: len(env.spawns) > n, 12)
        _step(loop, clock)  # verdict lands
    assert loop.state_snapshot()["attempts_last_hour_u"] == 3
    loop._spawn_build = _stub(loop, env, manager, "fail")
    _steps(loop, clock, 2)  # stabilise merges for the family grant
    # the one recovery probe for this U-exhaustion episode (quiet attempt)
    assert _step_until(loop, clock, lambda: len(env.spawns) == 4, 12)
    _step(loop, clock)  # probe fails normally -> probe is consumed
    assert loop.state_snapshot()["recovery_probe_available"] is False
    _steps(loop, clock, 6)
    assert len(env.spawns) == 4  # no second probe in the same episode


def test_t2v_probe_abort_overdrafts_u_and_blocks(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    for i in range(3):
        _step_until(loop, clock, lambda n=i: len(env.spawns) > n, 12)
        _step(loop, clock)  # verdict lands
    assert loop.state_snapshot()["attempts_last_hour_u"] == 3
    _steps(loop, clock, 2)  # stabilise merges for the family grant
    assert _step_until(loop, clock, lambda: len(env.spawns) == 4, 12)  # probe
    _step(loop, clock)  # probe aborts -> overdraft
    assert loop.state_snapshot()["attempts_last_hour_u"] == 4
    _steps(loop, clock, 6)
    assert len(env.spawns) == 4


def test_t2vi_unconfirmed_publish_moves_to_u_without_abort_count(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    _step(loop, clock)  # abort verdict lands
    assert loop.consecutive_revision_aborts == 1
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _step_until(loop, clock, lambda: len(env.spawns) == 2, 10)
    _step(loop, clock)  # verdict processed, awaiting confirmation
    env.token = ("db", 3)  # tail write lands inside the confirmation window
    _step(loop, clock)  # confirmation probe sees a different token
    snap = loop.state_snapshot()
    assert loop.not_current_for_s is not None  # episode did not close
    assert loop.consecutive_revision_aborts == 1  # not an abort
    assert snap["attempts_last_hour_u"] == 2  # abort + unconfirmed
    assert snap["attempts_last_hour_p"] == 0
    assert snap["unconfirmed_publishes_last_hour"] == 1


# ------------------------------------------------------- A6.1 / A4.5
@pytest.mark.parametrize(
    "admitted,outcome,expected",
    [
        ("P", "clean_publish", "P"), ("P", "fail", "P"),
        ("P", "abort", "U"), ("P", "unconfirmed_publish", "U"),
        ("P", None, "P"),
        ("U", "clean_publish", "U"), ("U", "fail", "U"),
        ("U", "abort", "U"), ("U", "unconfirmed_publish", "U"),
        ("U", None, "U"),
    ],
)
def test_a61_effective_class_table(tmp_path, clock, admitted, outcome, expected):
    ledger = Path(tmp_path) / "ledger"
    _write_segment(ledger, "sem_snapshot_bg_state.777.json",
                   [_rec(clock.wall, admitted=admitted, outcome=outcome)])
    loop, _m = _make_loop(tmp_path, clock, _Env(), pid=777)
    merged = _merge(loop)
    counts = merged["counts"]
    assert counts[expected] == 1
    assert counts["U" if expected == "P" else "P"] == 0


def test_a45_probe_family_count_survives_abort_and_ledger_transfer(tmp_path, clock):
    ledger = Path(tmp_path) / "ledger"
    _write_segment(ledger, "sem_snapshot_bg_state.777.json", [
        _rec(clock.wall, admitted="P", probe=True, outcome="abort"),
        _rec(clock.wall, admitted="P", probe=True,
             outcome="unconfirmed_publish"),
    ])
    loop, _m = _make_loop(tmp_path, clock, _Env(), pid=777)
    merged = _merge(loop)
    # both records count once into the probe family, in both cases via U
    assert merged["probe_family_last_hour"] == 2
    assert merged["counts"]["U"] == 2


# ---------------------------------------------------------------- T4
def test_t4_lease_hygiene_after_many_ticks(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _steps(loop, clock, 30)
    env.token = ("db", 2)
    _steps(loop, clock, 10)
    assert manager.ready.refs == 0
    assert manager.retired == []


# ---------------------------------------------------------------- T5
def test_t5_lazy_arm_on_first_offer(tmp_path, monkeypatch):
    from clm_lib.schema import ensure_schema
    import sqlite3
    db = tmp_path / "t5.db"
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    from clm_lib.semantic_epoch import ensure_epoch
    ensure_epoch(conn)
    conn.commit()
    conn.close()
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_ENABLED", "1")
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_MAX_BYTES", str(16 * 1024**2))
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path / "clmhome"))
    bg_threads = [t for t in threading.enumerate()
                  if t.name == "semantic-snapshot-bg-refresh"]
    assert bg_threads == []
    manager = ss.SnapshotManager()
    assert manager.bg_loop is None
    lease = manager.offer(str(db), "bge-m3-q8")
    lease.close()
    try:
        assert manager.bg_loop is not None
        assert manager.bg_loop.armed is True
        alive = [t for t in threading.enumerate()
                 if t.name == "semantic-snapshot-bg-refresh" and t.is_alive()]
        assert alive, "bg thread must be born inside the first offer()"
    finally:
        manager.close()


# ---------------------------------------------------------------- T6
def _latch_path(loop):
    return Path(loop.ledger_dir) / "sem_snapshot_bg_disabled.json"


def test_t6_latch_file_enters_latched_in_one_tick(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    env.token = ("db", 2)
    _latch_path(loop).write_text("{}", encoding="utf-8")
    _step(loop, clock)
    assert loop.latched is True
    assert loop.latched_source == "file"
    assert loop.state == "latched"
    _steps(loop, clock, 6)
    assert env.spawns == []  # zero builds while latched


def test_t6_latch_zero_byte_is_file_source(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env)
    _latch_path(loop).write_bytes(b"")
    _step(loop, clock)
    assert loop.latch_raw == "file"
    assert loop.latched is True
    assert loop.latched_source == "file"


def test_t6_latch_unparseable_is_read_error(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env)
    _latch_path(loop).write_text("{not json", encoding="utf-8")
    _step(loop, clock)
    assert loop.latch_raw == "read_error"
    assert loop.latch_error  # shortened error string is exposed


def test_t6_latch_directory_is_read_error(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env)
    _latch_path(loop).mkdir()
    _step(loop, clock)
    assert loop.latch_raw == "read_error"


def test_t6_read_error_alternating_enters_latched_within_3_ticks(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env)
    path = _latch_path(loop)
    path.write_text("{bad", encoding="utf-8")
    _step(loop, clock)          # read_error (1 of last 3)
    path.unlink()
    _step(loop, clock)          # absent
    path.write_text("{bad", encoding="utf-8")
    _step(loop, clock)          # read_error (2 of last 3) -> latched
    assert loop.latched is True
    assert loop.latched_source == "read_error"


def test_t6_file_flicker_stays_latched_and_raw_tracks(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env)
    path = _latch_path(loop)
    raws = []
    latched_seen = []
    for i in range(8):
        if i % 2 == 0:
            path.write_text("{}", encoding="utf-8")
        elif path.exists():
            path.unlink()
        _step(loop, clock)
        raws.append(loop.latch_raw)
        latched_seen.append(loop.latched)
    assert raws == ["file", "absent"] * 4
    assert sum(latched_seen) >= 6  # fail-closed bias: latched most of the time
    assert loop.state_snapshot()["latch_transitions_last_hour"] >= 7


def test_t6_exit_needs_two_consistent_ticks(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env)
    path = _latch_path(loop)
    path.write_text("{}", encoding="utf-8")
    _step(loop, clock)
    assert loop.latched is True
    path.unlink()
    _step(loop, clock)
    assert loop.latched is True  # one absent tick is not enough
    _step(loop, clock)
    assert loop.latched is False


def test_t6_raw_file_read_blocks_attempt_that_same_tick(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    env.token = ("db", 2)
    _steps(loop, clock, 4)  # quiet reached; next tick would attempt
    _latch_path(loop).write_text("{}", encoding="utf-8")
    _step(loop, clock)  # raw latch=file this tick -> no attempt (D13)
    assert env.spawns == []


def test_t6_bg_flag_zero_disables(tmp_path, clock, monkeypatch):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env)
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_BG_REFRESH_ENABLED", "0")
    _step(loop, clock)
    assert loop.state == "disabled"
    assert loop.disabled_reason == "bg_flag"


def test_t6_global_flag_not_one_disables(tmp_path, clock, monkeypatch):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env)
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_ENABLED", "0")
    _step(loop, clock)
    assert loop.state == "disabled"
    assert loop.disabled_reason == "global_flag"


def test_t6_path_resolution_failure_parks(tmp_path, clock, monkeypatch):
    monkeypatch.delenv("CLAUDE_MEM_HOME", raising=False)
    monkeypatch.setattr(ss, "_resolve_ledger_dir", lambda: None)
    manager = ss.SnapshotManager()
    _set_ready(manager, ("db", 1))
    loop = ss.BgRefreshLoop(manager, clock=clock, db_path="fake.db", model="m",
                            pid=4242, probe=lambda: ("db", 1),
                            gate_active=lambda: False,
                            contract_check=lambda: True)
    loop.arm(start_thread=False)
    _step(loop, clock)
    assert loop.state == "disabled"
    assert loop.disabled_reason == "path_unresolved"


# ---------------------------------------------------------------- T7
def test_t7_gate_defer_accumulates_and_overrides_after_120s(tmp_path, clock):
    env = _Env()
    env.gate = True
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    env.token = ("db", 2)
    _steps(loop, clock, 5)  # quiet reached, gate defers each eligible tick
    assert env.spawns == []
    assert loop.defer_accum_s >= loop.tick_s
    before = loop.defer_accum_s
    _step(loop, clock)
    assert loop.defer_accum_s == before + loop.tick_s  # +tick_s per tick (D13)
    # cumulative defer beyond 120s -> build despite the gate
    assert _step_until(loop, clock, lambda: len(env.spawns) == 1, 30)


def test_t7_gate_never_cancels_a_running_build(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "pending")
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    env.gate = True
    loop._on_build_verdict({"kind": "publish", "status": "", "error": ""})
    _set_ready(manager, ("db", 2))
    _steps(loop, clock, 3)
    assert loop.state == "idle_current"  # verdict still finalized under gate


# --------------------------------------------------------------- T11
def test_t11a_churn_caps_speculative_attempts_then_probe_recovers(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, quiet=20.0, max_wait=30.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    rev = 2
    # continuous churn: token changes every tick, builds abort
    for _ in range(60):
        env.token = ("db", rev)
        rev += 1
        _step(loop, clock)
        if len(env.spawns) >= 3:
            break
    assert len(env.spawns) == 3  # speculative attempts capped by ledger U
    for _ in range(4):  # keep churning: probe needs quiet, churn gives none
        env.token = ("db", rev)
        rev += 1
        _step(loop, clock)
    assert len(env.spawns) == 3
    # churn stops: token settles
    env.token = ("db", 999)
    _set_ready(manager, ("db", 1))
    stable_at = clock.wall
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _steps(loop, clock, 3)  # merge stabilises for the family grant
    assert _step_until(loop, clock, lambda: len(env.spawns) == 4, 12)
    _steps(loop, clock, 3)  # verdict + confirmation
    assert loop.state == "idle_current"
    # recovery after the writes stopped: quiet + tick + build (fake time)
    assert clock.wall - stable_at <= 20.0 + 3 * loop.tick_s + 60.0


def test_t11b_benign_writes_every_514s_recover_on_p(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, quiet=20.0,
                               max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    for ep in range(7):
        env.token = ("db", 100 + ep)
        start = clock.wall
        _step_until(loop, clock, lambda n=ep: len(env.spawns) > n, 130)
        _steps(loop, clock, 3)
        assert loop.state == "idle_current"
        assert clock.wall - start <= 600.0
        clock.advance(514.0 - (clock.wall - start))
    snap = loop.state_snapshot()
    assert snap["attempts_last_hour_p"] <= 12  # P never touches its cap
    assert len(env.spawns) == 7


def test_t11c_phase_locked_churn_never_silent(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, quiet=20.0, max_wait=30.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    rev = 2
    # writes every 200s of fake time; builds take 160s then abort
    for _ in range(40):
        env.token = ("db", rev)
        rev += 1
        clock.advance(200.0)
        loop.step()
        _steps(loop, clock, 2)
    assert loop.state != "idle_current"
    # not-current is observed and keeps accumulating (D11 row 14 territory)
    assert loop.not_current_for_s is not None
    assert loop.not_current_for_s > 1800.0 or loop.in_quiet_churn


def test_t11d_interleaved_aborts_still_capped_at_four_per_hour(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    env.token = ("db", 2)
    modes = ["abort", "abort", "publish", "abort", "abort", "abort"]
    for mode in modes:
        loop._spawn_build = _stub(loop, env, manager, mode)
        before = len(env.spawns)
        _steps(loop, clock, 3)  # stabilise merges between attempts
        ok = _step_until(loop, clock, lambda b=before: len(env.spawns) > b, 12)
        if not ok:
            break
        _steps(loop, clock, 3)
        if mode == "publish":
            env.token = ("db", 3)  # next episode
            _step(loop, clock)
    snap = loop.state_snapshot()
    aborts = snap["attempts_last_hour_u"]
    assert aborts <= 4  # 3 U + 1 recovery probe (D7/E2-02 arithmetic)
    assert len(env.spawns) <= 6


def test_t11e_p_exhausted_waits_for_budget_release(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    ledger = Path(loop.ledger_dir)
    w0 = clock.wall
    stamps = [_rec(w0 - 600.0 + i, admitted="P",
                   outcome="clean_publish") for i in range(12)]
    _write_segment(ledger, "sem_snapshot_bg_state.777.json", stamps)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    env.token = ("db", 2)
    _steps(loop, clock, 8)  # quiet reached but P is full
    assert env.spawns == []
    assert loop.state == "capped"
    snap = loop.state_snapshot()
    expected = (w0 - 600.0) + 3600.0 - clock.wall
    assert snap["next_budget_release_s"] is not None
    assert abs(snap["next_budget_release_s"] - expected) <= loop.tick_s * 3
    clock.advance(1900.0)
    _step(loop, clock)
    assert loop.not_current_for_s is not None
    assert loop.not_current_for_s > 1800.0  # D11 row 14 condition, via fields


def test_t11f_amendment_a_rearms_probe_after_unconfirmed(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    for i in range(3):  # exhaust U -> period opens
        _step_until(loop, clock, lambda n=i: len(env.spawns) > n, 12)
        _step(loop, clock)  # verdict lands
    assert loop.state_snapshot()["attempts_last_hour_u"] == 3

    def probe_cycle(unconfirm):
        loop._spawn_build = _stub(loop, env, manager, "publish")
        before = len(env.spawns)
        assert _step_until(loop, clock, lambda b=before: len(env.spawns) > b, 75)
        _step(loop, clock)  # verdict -> awaiting confirmation
        if unconfirm:
            env.token = ("db", env.token[1] + 100)  # tail write in window
            _set_ready(manager, ("db", env.token[1] - 100))
        _step(loop, clock)  # confirmation probe

    probe_cycle(unconfirm=True)   # initial probe, unconfirmed
    assert loop.state_snapshot()["unconfirmed_publishes_last_hour"] == 1
    assert loop.state_snapshot()["recovery_probe_available"] is True  # rearm 1
    probe_cycle(unconfirm=True)   # rearm 1, unconfirmed
    assert loop.state_snapshot()["unconfirmed_publishes_last_hour"] == 2
    assert loop.state_snapshot()["recovery_probe_available"] is True  # rearm 2
    probe_cycle(unconfirm=False)  # rearm 2 publishes clean -> episode closes
    assert loop.state == "idle_current"
    family = _merge(loop)["probe_family_last_hour"]
    assert family == 3  # 1 original + at most 2 rearms per episode (A3.3)


# --------------------------------------------------------------- T13
def test_t13_offer_during_query_build_records_no_attempt(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    manager.thread = object()  # a query-triggered build is running
    env.token = ("db", 2)
    _steps(loop, clock, 8)  # fully eligible, but single-flight is busy
    assert env.spawns == []
    snap = loop.state_snapshot()
    assert snap["attempts_last_hour_p"] == 0
    assert snap["attempts_last_hour_u"] == 0
    assert snap["last_attempt_age_s"] is None
    manager.thread = None


def test_t13_spawn_refused_withdraws_the_pending_stamp(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "nospawn")
    env.token = ("db", 2)
    _steps(loop, clock, 8)
    merged = _merge(loop)
    assert merged["counts"] == {"P": 0, "U": 0}  # claim was withdrawn
    assert loop.state_snapshot()["last_attempt_age_s"] is None


# --------------------------------------------------------------- T15
def test_t15_restart_merges_previous_pid_segment(tmp_path, clock):
    env = _Env()
    loop1, _m1 = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop1.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.1111.json", [
        _rec(clock.wall - 100.0, admitted="P", outcome="clean_publish"),
        _rec(clock.wall - 90.0, admitted="P", outcome="abort"),
        _rec(clock.wall - 80.0, admitted="U", outcome="abort"),
    ], consec={"value": 2, "updated_ts": clock.wall - 80.0},
        not_current={"ts": clock.wall - 80.0, "token": ["db", 7]})
    loop2, _m2 = _make_loop(tmp_path, clock, env, pid=2222)
    merged = _merge(loop2)
    assert merged["counts"] == {"P": 1, "U": 2}
    assert merged["consec_aborts"] == 2
    assert merged["not_current_candidates"], "not-current stamp must merge"
    cand = merged["not_current_candidates"][0]
    assert cand["ts"] == clock.wall - 80.0


def test_t15_two_live_instances_merge_without_loss(tmp_path, clock):
    env = _Env()
    loop1, _m1 = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop1.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.1111.json",
                   [_rec(clock.wall - 10.0, admitted="P",
                         outcome="clean_publish")])
    _write_segment(ledger, "sem_snapshot_bg_state.2222.json",
                   [_rec(clock.wall - 9.0, admitted="U", outcome="abort")])
    merged = _merge(loop1)
    assert merged["counts"] == {"P": 1, "U": 1}


def test_t15_concurrent_claim_exactly_one_spawns(tmp_path, clock):
    env = _Env()
    loop_a, mgr_a = _make_loop(tmp_path, clock, env, pid=1111,
                               max_wait=30.0, quiet=1000.0)
    loop_b, mgr_b = _make_loop(tmp_path, clock, env, pid=2222,
                               max_wait=30.0, quiet=1000.0)
    ledger = Path(loop_a.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.9999.json", [
        _rec(clock.wall - 50.0, admitted="U", outcome="abort"),
        _rec(clock.wall - 40.0, admitted="U", outcome="abort"),
    ])  # U has exactly one slot left
    env.token = ("db", 2)
    loop_a._spawn_build = _stub(loop_a, env, mgr_a, "pending")
    loop_b._spawn_build = _stub(loop_b, env, mgr_b, "pending")
    _step(loop_a, clock)   # both observe not-current
    _step(loop_b, clock)
    clock.advance(40.0)    # max-wait reached for both
    loop_a.step()          # A claims the last U slot and spawns
    loop_b.step()          # B re-merges, sees the cap, defers
    assert len(env.spawns) == 1


def test_t15_future_stamp_dropped_and_merge_stable(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.1111.json",
                   [_rec(clock.wall + 3600.0, admitted="P",
                         outcome="clean_publish")])
    merged1 = _merge(loop)
    assert merged1["counts"] == {"P": 0, "U": 0}
    assert merged1["persistence"] == "reset_corrupt"
    assert merged1["drop_reason"] == "future_stamps"
    merged2 = _merge(loop)
    assert merged2["counts"] == merged1["counts"]  # no immortal stamp
    assert merged2["trace"] == merged1["trace"]


def test_t15_expired_segment_contributes_zero_consec(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.1111.json",
                   [_rec(clock.wall - 7200.0, admitted="U", outcome="abort")],
                   consec={"value": 3, "updated_ts": clock.wall - 7200.0})
    merged = _merge(loop)
    assert merged["consec_aborts"] == 0
    assert merged["counts"] == {"P": 0, "U": 0}


def test_t15_dead_segment_is_deleted(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    dead = _write_segment(ledger, "sem_snapshot_bg_state.8888.json",
                          [_rec(clock.wall - 7200.0, admitted="P",
                                outcome="clean_publish")])
    _step(loop, clock)
    assert not dead.exists()


def test_t15_same_pid_segment_is_previous_life(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.1111.json",
                   [_rec(clock.wall - 5.0, admitted="P",
                         outcome="clean_publish")])
    merged = _merge(loop)
    assert merged["counts"]["P"] == 1


def test_t15_overdue_pending_becomes_abort_on_u(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111, load_sec=60.0)
    ledger = Path(loop.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.1111.json",
                   [_rec(clock.wall - 60.0 - 120.0 - 5.0, admitted="P",
                         outcome=None)])
    merged = _merge(loop)
    assert merged["counts"]["U"] == 1
    assert merged["counts"]["P"] == 0


def test_t15_leftover_temp_file_invisible_to_merge(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    ledger.mkdir(parents=True, exist_ok=True)
    (ledger / ".sem_snapshot_bg_state.1111.json.abc123.pending").write_text(
        "{broken", encoding="utf-8")
    merged = _merge(loop)
    assert merged["persistence"] == "persisted"
    assert merged["counts"] == {"P": 0, "U": 0}


def test_t15_corrupt_segment_skipped_with_reset_corrupt(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    ledger.mkdir(parents=True, exist_ok=True)
    (ledger / "sem_snapshot_bg_state.3131.json").write_text(
        "{not json", encoding="utf-8")
    merged = _merge(loop)
    assert merged["persistence"] == "reset_corrupt"
    assert merged["drop_reason"] == "corrupt"
    assert "sem_snapshot_bg_state.3131.json" in merged["corrupt_files"]


def test_t15_vanishing_segment_is_absent_not_corrupt(tmp_path, clock, monkeypatch):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    _write_segment(ledger, "sem_snapshot_bg_state.4545.json",
                   [_rec(clock.wall - 5.0, admitted="P",
                         outcome="clean_publish")])
    real_read = Path.read_bytes

    def flaky(self):
        if self.name == "sem_snapshot_bg_state.4545.json":
            raise FileNotFoundError(self.name)
        return real_read(self)

    monkeypatch.setattr(Path, "read_bytes", flaky)
    merged = _merge(loop)
    assert merged["drop_reason"] != "corrupt"
    assert merged["counts"] == {"P": 0, "U": 0}


def test_t15_future_only_segment_is_dead_and_deleted(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    seg = _write_segment(ledger, "sem_snapshot_bg_state.8888.json",
                         [_rec(clock.wall + 3600.0, admitted="P",
                               outcome="clean_publish")])
    _step(loop, clock)
    assert not seg.exists()
    merged = _merge(loop)
    assert merged["persistence"] == "persisted"


def test_t15_unwritable_ledger_is_memory_only(tmp_path, clock):
    env = _Env()
    manager = ss.SnapshotManager()
    _set_ready(manager, env.token)
    blocker = Path(tmp_path) / "blocker"
    blocker.write_text("not a dir", encoding="utf-8")
    loop = ss.BgRefreshLoop(
        manager, clock=clock, ledger_dir=blocker / "ledger",
        db_path="fake.db", model="m", pid=4242, tick_s=5.0, quiet_s=20.0,
        max_wait_s=100000.0, load_sec=60.0,
        probe=lambda: env.token, gate_active=lambda: False,
        contract_check=lambda: True)
    loop.arm(start_thread=False)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 12)
    assert loop.ledger_persistence == "memory_only"


# ------------------------------------------- T15 Amendment A ca (a)-(h)
def _exhaust_u(loop, env, manager, clock):
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    for i in range(3):
        _step_until(loop, clock, lambda n=i: len(env.spawns) > n, 12)
        _steps(loop, clock, 2)
    _steps(loop, clock, 3)


def test_t15a_content_change_between_ticks_defers_probe_grant(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    ledger = Path(loop.ledger_dir)
    now = clock.wall
    _write_segment(ledger, "sem_snapshot_bg_state.9999.json", [
        _rec(now - 30.0, admitted="U", outcome="abort"),
        _rec(now - 29.0, admitted="U", outcome="abort"),
        _rec(now - 28.0, admitted="U", outcome="abort"),
    ], period={"opened_ts": now - 30.0, "rearms_used": 0})
    loop._spawn_build = _stub(loop, env, manager, "publish")
    env.token = ("db", 2)
    _step(loop, clock)  # first merge: no previous snapshot -> not stable
    _steps(loop, clock, 3)  # merges stable; quiet (20s) not yet reached
    assert env.spawns == []
    # content of another segment changes on the very tick quiet is met
    _write_segment(ledger, "sem_snapshot_bg_state.777.json",
                   [_rec(clock.wall - 30.0, admitted="P",
                         outcome="clean_publish")])
    _step(loop, clock)  # quiet met but the merge changed -> grant deferred
    assert env.spawns == []
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 4)


def test_t15b_partner_pending_pushes_cap_after_remerge_withdraws(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    ledger = Path(loop.ledger_dir)
    now = clock.wall
    _write_segment(ledger, "sem_snapshot_bg_state.9999.json", [
        _rec(now - 30.0, admitted="U", outcome="abort"),
        _rec(now - 29.0, admitted="U", outcome="abort"),
        _rec(now - 28.0, admitted="U", outcome="abort"),
    ], period={"opened_ts": now - 30.0, "rearms_used": 0})
    partner = _write_segment(ledger, "sem_snapshot_bg_state.2222.json", [
        _rec(now - 200.0, admitted="P", probe=True, outcome="abort"),
        _rec(now - 150.0, admitted="P", probe=True, outcome="abort"),
    ])
    loop._spawn_build = _stub(loop, env, manager, "publish")
    env.token = ("db", 2)

    def inject_partner_pending():
        # a partner claim with an earlier (start, pid) lands between this
        # loop's claim-write and its re-merge, taking the last family slot
        recs = json.loads(partner.read_text(encoding="utf-8"))
        recs["records"].append(_rec(clock.wall - 1.0, admitted="P",
                                    probe=True, outcome=None))
        partner.write_text(json.dumps(recs), encoding="utf-8")

    loop._post_claim_hook = inject_partner_pending
    _steps(loop, clock, 8)
    assert env.spawns == []  # own claim withdrawn, nothing spawned
    own = [r for r in _merge(loop)["records"]
           if r["segment"] == loop.own_segment_name]
    assert all(r["outcome"] is not None for r in own)  # pending was removed


def test_t15c_two_instances_same_trace_and_merge_view_is_transparent(
        tmp_path, clock):
    env = _Env()
    ledger = Path(tmp_path) / "ledger"
    _write_segment(ledger, "sem_snapshot_bg_state.1111.json", [
        _rec(clock.wall - 10.0, admitted="P", outcome="clean_publish"),
        _rec(clock.wall - 9.0, admitted="U", outcome="abort"),
    ], period={"opened_ts": clock.wall - 9.0, "rearms_used": 0})
    loop_a, _ma = _make_loop(tmp_path, clock, env, pid=1111)
    loop_b, _mb = _make_loop(tmp_path, clock, env, pid=2222)
    trace_a = _merge(loop_a)["trace"]
    trace_b = _merge(loop_b)["trace"]
    assert trace_a == trace_b  # byte-for-byte identical (A8.4 serializer)
    # a tick that only changes merge_view must not move the trace (A7.4)
    loop_a._persist()
    assert _merge(loop_a)["trace"] == trace_a


def test_t15d_own_corrupt_segment_generation_write_and_grant_held(
        tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, pid=1111,
                               max_wait=100000.0)
    ledger = Path(loop.ledger_dir)
    own = ledger / "sem_snapshot_bg_state.1111.json"
    own.parent.mkdir(parents=True, exist_ok=True)
    own.write_text("{corrupt", encoding="utf-8")
    digest_before = hashlib.sha256(own.read_bytes()).hexdigest()
    _step(loop, clock)
    assert loop.own_segment_name == "sem_snapshot_bg_state.1111.g1.json"
    _steps(loop, clock, 3)
    assert hashlib.sha256(own.read_bytes()).hexdigest() == digest_before
    # family grants stay held while the corrupt segment is present (A7.1)
    _exhaust_u(loop, env, manager, clock)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _steps(loop, clock, 6)
    assert len(env.spawns) == 3  # only the abort fills, no probe granted


def test_t15e_manual_resolution_stamps_count_until_window_end(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    manual = {"resolved_at": clock.wall, "source_file": "sem_snapshot_bg_state.6666.json",
              "source_mtime": clock.wall - 10.0, "extraction": "full"}
    _write_segment(ledger, "sem_snapshot_bg_state.manual.20260101000000.json",
                   [_rec(clock.wall - 20.0, admitted="U", outcome="abort")],
                   manual=manual)
    merged = _merge(loop)
    assert merged["counts"]["U"] == 1


def test_t15e_partial_or_none_extraction_holds_family_grants(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, pid=1111,
                               max_wait=100000.0)
    ledger = Path(loop.ledger_dir)
    manual = {"resolved_at": clock.wall, "source_file": "sem_snapshot_bg_state.6666.json",
              "source_mtime": clock.wall - 10.0, "extraction": "partial"}
    _write_segment(ledger, "sem_snapshot_bg_state.manual.20260101000000.json",
                   [], manual=manual)
    _step(loop, clock)
    snap = loop.state_snapshot()
    assert snap["recovery_probe_available"] is False  # held by A8.2(b) anchor
    assert _merge(loop)["manual_hold_until"] is not None
    assert _merge(loop)["manual_hold_until"] >= clock.wall + 3500.0


def test_t15f_restart_keeps_grant_held_and_original_bytes(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, pid=1111,
                               max_wait=100000.0)
    ledger = Path(loop.ledger_dir)
    own = ledger / "sem_snapshot_bg_state.1111.json"
    own.parent.mkdir(parents=True, exist_ok=True)
    own.write_text("{corrupt", encoding="utf-8")
    digest_before = hashlib.sha256(own.read_bytes()).hexdigest()
    _steps(loop, clock, 3)
    assert hashlib.sha256(own.read_bytes()).hexdigest() == digest_before
    # simulated restart: new instance, empty memory, new pid
    loop2, _m2 = _make_loop(tmp_path, clock, env, pid=2222,
                            max_wait=100000.0)
    merged = _merge(loop2)
    assert merged["grant_complete"] is False  # first merge cannot be complete
    assert "sem_snapshot_bg_state.1111.json" in merged["corrupt_files"]


def test_t15g_no_family_grants_before_resolution_second_stable_merge(
        tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, pid=1111,
                               max_wait=100000.0)
    ledger = Path(loop.ledger_dir)
    own = ledger / "sem_snapshot_bg_state.1111.json"
    own.parent.mkdir(parents=True, exist_ok=True)
    own.write_text("{corrupt", encoding="utf-8")
    _exhaust_u(loop, env, manager, clock)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _steps(loop, clock, 5)
    assert len(env.spawns) == 3  # zero family grants across the corrupt span
    # simulated manual resolution per A8.2: manual segment in, corrupt out
    manual = {"resolved_at": clock.wall, "source_file": own.name,
              "source_mtime": clock.wall - 5.0, "extraction": "full"}
    _write_segment(ledger, "sem_snapshot_bg_state.manual.20260101000001.json",
                   [], manual=manual)
    own.unlink()
    _step(loop, clock)  # first complete merge after resolution: still held
    assert len(env.spawns) == 3
    _step(loop, clock)  # second consecutive complete+stable merge
    _step_until(loop, clock, lambda: len(env.spawns) == 4, 6)


def _h_counts(tmp_path, clock, files):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, pid=1111)
    ledger = Path(loop.ledger_dir)
    for name, records, manual in files:
        _write_segment(ledger, name, records, manual=manual)
    return _merge(loop)["counts"]


def _manual(source, clock, extraction="full"):
    return {"resolved_at": clock.wall, "source_file": source,
            "source_mtime": clock.wall - 10.0, "extraction": extraction}


_SRC = "sem_snapshot_bg_state.6666.json"
_MAN1 = "sem_snapshot_bg_state.manual.20260101000000.json"
_MAN2 = "sem_snapshot_bg_state.manual.20260101000001.json"
_KEY: _RecKey = {"admitted": "P", "probe": False, "rearm": False,
                 "period": None, "outcome": "clean_publish"}


def test_t15h1_fix_in_place_with_manual_counts_once(tmp_path, clock):
    rec = _rec(clock.wall - 30.0, span=0, **_KEY)
    counts = _h_counts(tmp_path, clock, [
        (_SRC, [dict(rec)], None),
        (_MAN1, [dict(rec)], _manual(_SRC, clock)),
    ])
    assert counts == {"P": 1, "U": 0}  # max(n_F, n_M), never 2 (A9.1)
    counts = _h_counts(tmp_path / "b", clock, [
        (_MAN1, [dict(rec)], _manual(_SRC, clock)),
    ])
    assert counts == {"P": 1, "U": 0}  # manual alone before the fix lands


def test_t15h2_duplicate_manual_segments_count_once(tmp_path, clock):
    rec = _rec(clock.wall - 30.0, span=0, **_KEY)
    counts = _h_counts(tmp_path, clock, [
        (_SRC, [dict(rec)], None),
        (_MAN1, [dict(rec)], _manual(_SRC, clock)),
        (_MAN2, [dict(rec)], _manual(_SRC, clock)),
    ])
    assert counts == {"P": 1, "U": 0}  # same (span, key) identity (A10.1)
    counts = _h_counts(tmp_path / "b", clock, [
        (_MAN1, [dict(rec)], _manual(_SRC, clock)),
        (_MAN2, [dict(rec)], _manual(_SRC, clock)),
    ])
    assert counts == {"P": 1, "U": 0}  # also on the removal branch


def test_t15h3_distinct_attempts_same_key_different_spans_count_two(
        tmp_path, clock):
    counts = _h_counts(tmp_path, clock, [
        (_MAN1, [_rec(clock.wall - 30.0, span=0, **_KEY)], _manual(_SRC, clock)),
        (_MAN2, [_rec(clock.wall - 30.0, span=500, **_KEY)],
         _manual(_SRC, clock)),
    ])
    assert counts == {"P": 2, "U": 0}


def test_t15h4_partial_overlap_m1_m2_f(tmp_path, clock):
    a = _rec(clock.wall - 30.0, admitted="P", outcome="clean_publish", span=0)
    b = _rec(clock.wall - 29.0, admitted="U", outcome="abort", span=100)
    c = _rec(clock.wall - 28.0, admitted="P", outcome="fail", span=200)
    counts = _h_counts(tmp_path, clock, [
        (_SRC, [dict(b)], None),
        (_MAN1, [dict(a), dict(b)], _manual(_SRC, clock)),
        (_MAN2, [dict(b), dict(c)], _manual(_SRC, clock)),
    ])
    assert counts == {"P": 2, "U": 1}  # A=1, B=1, C=1


def test_t15h5_disjoint_partial_extractions_count_two(tmp_path, clock):
    counts = _h_counts(tmp_path, clock, [
        (_MAN1, [_rec(clock.wall - 30.0, span=0, **_KEY)], _manual(_SRC, clock)),
        (_MAN2, [_rec(clock.wall - 30.0, span=900, **_KEY)],
         _manual(_SRC, clock)),
    ])
    assert counts == {"P": 2, "U": 0}


def test_t15h6_restart_mid_resolution_keeps_counts(tmp_path, clock):
    rec = _rec(clock.wall - 30.0, span=0, **_KEY)
    files = [(_MAN1, [dict(rec)], _manual(_SRC, clock)),
             (_MAN2, [dict(rec)], _manual(_SRC, clock))]
    counts_a = _h_counts(tmp_path, clock, files)
    counts_b = _h_counts(tmp_path, clock, files)  # fresh instance = restart
    assert counts_a == counts_b == {"P": 1, "U": 0}


def test_t15h7_records_without_span_are_never_deduped(tmp_path, clock):
    rec = _rec(clock.wall - 30.0, **_KEY)  # no span_start -> no provenance
    counts = _h_counts(tmp_path, clock, [
        (_MAN1, [dict(rec)], _manual(_SRC, clock)),
        (_MAN2, [dict(rec)], _manual(_SRC, clock)),
    ])
    assert counts == {"P": 2, "U": 0}  # fail-safe: count separately (A10.1(c))


def test_t15h8_exact_offset_shift_counts_one_by_declared_concession(
        tmp_path, clock):
    # A11.3(c): A extracted at span s; fix drops A, B shifts onto span s;
    # M2 extracts B at (s, k). Same identity -> counted once. This is the
    # declared under-count concession of A10.2(b)(ii), not the physical 2.
    k: _RecKey = {"admitted": "P", "probe": False, "rearm": False,
                  "period": None, "outcome": "clean_publish"}
    counts = _h_counts(tmp_path, clock, [
        (_MAN1, [_rec(clock.wall - 30.0, span=100, **k)], _manual(_SRC, clock)),
        (_MAN2, [_rec(clock.wall - 30.0, span=100, **k)], _manual(_SRC, clock)),
    ])
    assert counts == {"P": 1, "U": 0}


# --------------------------------------------------------------- T16
def test_t16_tick_formulas_follow_configured_tick(tmp_path, clock):
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, tick=30.0)
    snap = loop.state_snapshot()
    assert snap["config"]["tick_s"] == 30.0
    _step(loop, clock)
    assert loop.alive is True
    clock.advance(89.0)
    assert loop.alive is True   # alive = last tick age <= 3 * tick_s
    clock.advance(2.0)
    assert loop.alive is False
    # start-to-start cadence: sleep is what remains of the tick (D14)
    assert loop._start_to_start_sleep(10.0) == 20.0
    assert loop._start_to_start_sleep(45.0) == 0.0


# --------------------------------------------------------------- T17
def test_t17_query_aborts_never_touch_loop_accounting(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "pending")
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    # two query-triggered builds abort in between (manager-level counters)
    manager.revision_aborts += 2
    manager._last_build_verdict = {"kind": "abort"}  # shared field, late
    # the loop's own build publishes; verdict was captured in its finally
    _set_ready(manager, ("db", 2))
    loop._on_build_verdict({"kind": "publish", "status": "", "error": ""})
    _steps(loop, clock, 3)
    assert loop.consecutive_revision_aborts == 0
    assert loop.in_quiet_churn is False
    snap = loop.state_snapshot()
    assert snap["attempts_last_hour_p"] == 1
    assert snap["attempts_last_hour_u"] == 0
    assert loop.state == "idle_current"


def test_t17_loop_build_abort_counts_exactly_once(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "abort")
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    _set_ready(manager, ("db", 2))  # episode ends before the verdict lands
    _step(loop, clock)  # the loop build's verdict is captured exactly once
    assert loop.consecutive_revision_aborts == 1
    _steps(loop, clock, 3)
    assert loop.consecutive_revision_aborts == 1  # never double-counted


# --------------------------------------------------------------- F-1 fix
def test_f1_arm_event_payload_carries_source_and_effective_params(
        tmp_path, clock, monkeypatch):
    # D3(a): the bg_refresh_armed lifecycle event must record the
    # absolute latch path, the latch_path_source branch that produced
    # it, and every effective loop parameter in force at arm time.
    captured = []

    def _capture(key, serial, event, **values):
        captured.append(dict(event=event, **values))

    monkeypatch.setattr(ss, "_lifecycle_event", _capture)
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_ENABLED", "1")
    monkeypatch.delenv("CLM_SEM_SNAPSHOT_BG_REFRESH_ENABLED", raising=False)
    valid_sources = {"routes_write_globals", "env_CLAUDE_MEM_HOME",
                     "injected", "unresolved"}
    # (1) injected ledger_dir (the _make_loop seam): source=injected,
    # params equal the injected configuration of this loop.
    env = _Env()
    loop, _m = _make_loop(tmp_path, clock, env, tick=7.0, quiet=33.0,
                          max_wait=444.0, load_sec=55.0)
    armed = [e for e in captured if e["event"] == "bg_refresh_armed"]
    assert len(armed) == 1
    payload = armed[0]
    assert Path(payload["latch_path"]).is_absolute()
    assert payload["latch_path"] == str(loop.latch_path)
    assert payload["latch_path_source"] in valid_sources
    assert payload["latch_path_source"] == "injected"
    assert loop.latch_path_source == payload["latch_path_source"]
    assert payload["tick_s"] == 7.0
    assert payload["quiet_s"] == 33.0
    assert payload["max_wait_s"] == 444.0
    assert payload["budget_p_per_hour"] == 12
    assert payload["budget_u_per_hour"] == 3
    assert payload["load_sec"] == 55.0
    assert payload["enabled"] is True
    loop.arm(start_thread=False)  # already armed: no second event
    armed = [e for e in captured if e["event"] == "bg_refresh_armed"]
    assert len(armed) == 1
    # (2) env-resolved ledger_dir: routes_write HOME cleared, so the
    # CLAUDE_MEM_HOME fallback branch must be the recorded source,
    # and the resolved ledger must stay inside the temp tree.
    from clm_lib import routes_write as _rw_mod
    monkeypatch.setattr(_rw_mod, "HOME", None, raising=False)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path / "clmhome_f1"))
    manager2 = ss.SnapshotManager()
    _set_ready(manager2, ("db", 1))
    loop2 = ss.BgRefreshLoop(
        manager2, clock=clock, db_path="fake.db", model="m", pid=4243,
        tick_s=9.0, quiet_s=44.0, max_wait_s=555.0, load_sec=66.0,
        probe=lambda: ("db", 1), gate_active=lambda: False,
        contract_check=lambda: True)
    loop2.arm(start_thread=False)
    armed = [e for e in captured if e["event"] == "bg_refresh_armed"]
    assert len(armed) == 2
    payload2 = armed[1]
    assert payload2["latch_path_source"] in valid_sources
    assert payload2["latch_path_source"] == "env_CLAUDE_MEM_HOME"
    assert loop2.latch_path_source == "env_CLAUDE_MEM_HOME"
    expected_latch = (tmp_path / "clmhome_f1" / "qsleep" / "ledger" /
                      "sem_snapshot_bg_disabled.json")
    assert Path(payload2["latch_path"]).is_absolute()
    assert payload2["latch_path"] == str(expected_latch)
    assert payload2["tick_s"] == 9.0
    assert payload2["quiet_s"] == 44.0
    assert payload2["max_wait_s"] == 555.0
    assert payload2["budget_p_per_hour"] == 12
    assert payload2["budget_u_per_hour"] == 3
    assert payload2["load_sec"] == 66.0
    assert payload2["enabled"] is True

# =====================================================================
# Sprint 3 — Health + monitor (RC-4): D9 health surface + D11 table.
# T6 (health part only — the flag/latch *behaviour* of T6 was Sprint 2),
# T8, T9, T10, T12, T14. The D11 decision table is encoded below as
# data (_D11_ROWS + _D11_CASES) and applied to built payloads — the
# monitor prompt (MONITOR_PROMPT_D11.md) is the operational copy of
# the same table. All time movement goes through the FakeClock seam
# (R10); no real sleeps.
# =====================================================================
from clm_lib import interactive_hold, routes_write

_D9_BG_KEYS = {
    "enabled", "armed", "alive", "last_tick_age_s", "state",
    "state_since_s", "disabled_reason", "latched", "latched_source",
    "latch_error", "latch_raw", "latch_transitions_last_hour",
    "not_current_for_s", "last_attempt_age_s",
    "consecutive_revision_aborts", "attempts_last_hour_p",
    "attempts_last_hour_u", "recovery_probe_available",
    "next_budget_release_s", "ledger_persistence",
    "ledger_last_drop_reason", "unconfirmed_publishes_last_hour",
    "probe_errors", "last_probe_age_s", "probe_blind_for_s",
    "contract_check", "contract_check_age_s", "waiting_contract_via",
    "contract_wait_for_s", "paused_observed", "config",
}
_D9_CONFIG_KEYS = {
    "tick_s", "quiet_s", "max_wait_s", "budget_p_per_hour",
    "budget_u_per_hour", "load_sec", "latch_path",
}
_D9_STATES = {
    "unarmed", "disabled", "latched", "idle_current", "waiting_quiet",
    "building", "retry_wait", "quiet_churn", "capped",
    "waiting_contract", "probe_blind", "stopped",
}
# D11 row 0 closed catalog at the semantic_snapshot level (the monitor
# reads last_semantic_error from the capability payload; readiness()
# carries the same value under "last_error" — the payload builder
# below exposes it under the D11 name as well).
_D11_SEM_KEYS = {
    "status", "current", "failures", "contract_present",
    "last_semantic_error", "db_revision", "ready_revision",
    "build_attempts", "loads",
}


class _AllocM(_Alloc):
    """Ready allocation with the model attribute readiness() reads."""

    def __init__(self, token, model="m"):
        super().__init__(token)
        self.model = model


def _wire_ready(manager, token, model="m"):
    manager.ready = _AllocM(token, model)


def _readiness(manager, monkeypatch, token):
    monkeypatch.setattr(ss, "read_token", lambda conn: token)
    return manager.readiness(None, "m")


def _health_payload(manager, monkeypatch, token):
    """Monitor-facing payload: the readiness dict as semantic_snapshot,
    with last_semantic_error exposed under its D11 catalog name."""
    state = _readiness(manager, monkeypatch, token)
    sem = dict(state)
    sem["last_semantic_error"] = sem["last_error"]
    return {"semantic_snapshot": sem, "retrieval": {"samples": 0}}


# ------------------------------------------------------- D11 harness
def _gt(value, threshold):
    return value is not None and value > threshold


def _ge(value, threshold):
    return value is not None and value >= threshold


def _d11_row0(payload, obs):
    sem = payload.get("semantic_snapshot")
    if not isinstance(sem, dict):
        return "BAO"
    if sem.get("status") == "disabled":
        return None  # row 1 owns the globally-disabled payload
    bg = sem.get("bg_refresh")
    if not isinstance(bg, dict):
        return "BAO"
    if any(key not in bg for key in _D9_BG_KEYS):
        return "BAO"
    config = bg.get("config")
    if not isinstance(config, dict):
        return "BAO"
    if any(key not in config for key in _D9_CONFIG_KEYS):
        return "BAO"
    if any(key not in sem for key in _D11_SEM_KEYS):
        return "BAO"
    return None


def _d11_row1(payload, obs):
    sem = payload["semantic_snapshot"]
    return "SILENT" if sem.get("status") == "disabled" else None


def _d11_row2(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    return "BAO" if bg.get("disabled_reason") == "path_unresolved" else None


def _d11_row3(payload, obs):
    sem = payload["semantic_snapshot"]
    return "SILENT" if sem.get("current") is True else None


def _d11_row4(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    return None if bg.get("state") in _D9_STATES else "BAO"


def _d11_row5(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    if bg.get("state") != "unarmed":
        return None
    if (bg.get("armed") is False
            and int(obs.get("samples_ticks", 0)) >= 2
            and float(obs.get("samples_span_s", 0.0)) >= 300.0):
        return "BAO"  # arm roi: queries seen across >=2 monitor ticks
    return "SILENT"


def _d11_row6(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    return "BAO" if bg.get("state") == "stopped" else None


def _d11_row7(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    tick_s = float(bg["config"]["tick_s"])
    return "BAO" if _gt(bg.get("last_tick_age_s"), 8.0 * tick_s) else None


def _d11_row8(payload, obs):
    sem = payload["semantic_snapshot"]
    if sem.get("status") not in ("checking", "loading"):
        return None
    load_sec = float(sem["bg_refresh"]["config"]["load_sec"])
    duration = obs.get("building_duration_s")
    return "BAO" if _gt(duration, load_sec + 120.0) else None


def _d11_row9(payload, obs):
    sem = payload["semantic_snapshot"]
    return "BAO" if int(sem.get("failures") or 0) >= 3 else None


def _d11_row10(payload, obs):
    sem = payload["semantic_snapshot"]
    bg = sem["bg_refresh"]
    if bg.get("ledger_persistence") != "persisted" \
            and sem.get("current") is False:
        return "BAO"
    return None


def _d11_row11(payload, obs):
    sem = payload["semantic_snapshot"]
    bg = sem["bg_refresh"]
    if sem.get("contract_present") is True:
        return None  # fresh field wins: the loop exits next tick (F2-06)
    wait = bg.get("contract_wait_for_s")
    if wait is None:
        return None
    if bg.get("waiting_contract_via") == "probe_discriminator" \
            and wait >= 300.0:
        return "BAO"
    return "BAO" if wait > 1800.0 else None


def _d11_row12(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    if _ge(bg.get("probe_blind_for_s"), 300.0) \
            and bg.get("contract_check") != "absent":
        return "BAO"
    return None


def _d11_row13(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    if bg.get("state") == "disabled" or bg.get("latched") is True:
        duration = float(obs.get("park_duration_s", 0.0))
        return "BAO" if duration > 1800.0 else "SILENT"
    return None


def _d11_row14(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    return "BAO" if _gt(bg.get("not_current_for_s"), 1800.0) else None


def _d11_row15(payload, obs):
    bg = payload["semantic_snapshot"]["bg_refresh"]
    if not _gt(bg.get("not_current_for_s"), 900.0):
        return None
    if bg.get("state") not in ("waiting_quiet", "retry_wait"):
        return None
    tick_s = float(bg["config"]["tick_s"])
    age = bg.get("last_attempt_age_s")
    return "BAO" if age is None or age > 300.0 + 4.0 * tick_s else None


def _d11_row16(payload, obs):
    return "SILENT"


# The table itself, as data: rows apply in order; the first row whose
# check returns a verdict owns the conclusion (a vetoed/excluded row
# falls through to the rows below — G3-06).
_D11_ROWS = [
    (0, _d11_row0), (1, _d11_row1), (2, _d11_row2), (3, _d11_row3),
    (4, _d11_row4), (5, _d11_row5), (6, _d11_row6), (7, _d11_row7),
    (8, _d11_row8), (9, _d11_row9), (10, _d11_row10), (11, _d11_row11),
    (12, _d11_row12), (13, _d11_row13), (14, _d11_row14),
    (15, _d11_row15), (16, _d11_row16),
]


def _d11(payload, obs=None):
    obs = obs or {}
    for row_no, check in _D11_ROWS:
        verdict = check(payload, obs)
        if verdict is not None:
            return row_no, verdict
    return 16, "SILENT"  # unreachable: row 16 always concludes


def _mk_payload():
    """A complete, benign, not-current monitor payload (row 16)."""
    return {
        "semantic_snapshot": {
            "status": "ready", "current": False, "failures": 0,
            "contract_present": True,
            "last_semantic_error": "snapshot_stale",
            "last_error": "snapshot_stale",
            "db_revision": 9, "ready_revision": 7,
            "build_attempts": 3, "loads": 2,
            "revision_aborts": 0, "retry_after_s": 0.0, "rows": 10,
            "last_build": {},
            "bg_refresh": {
                "enabled": True, "armed": True, "alive": True,
                "last_tick_age_s": 5.0, "state": "waiting_quiet",
                "state_since_s": 30.0, "disabled_reason": "none",
                "latched": False, "latched_source": "none",
                "latch_error": None, "latch_raw": "absent",
                "latch_transitions_last_hour": 0,
                "not_current_for_s": 100.0, "last_attempt_age_s": 40.0,
                "consecutive_revision_aborts": 0,
                "attempts_last_hour_p": 1, "attempts_last_hour_u": 0,
                "recovery_probe_available": True,
                "next_budget_release_s": None,
                "ledger_persistence": "persisted",
                "ledger_last_drop_reason": "none",
                "unconfirmed_publishes_last_hour": 0,
                "probe_errors": 0, "last_probe_age_s": 5.0,
                "probe_blind_for_s": None, "contract_check": "not_run",
                "contract_check_age_s": None,
                "waiting_contract_via": "none",
                "contract_wait_for_s": None, "paused_observed": False,
                "config": {
                    "tick_s": 15.0, "quiet_s": 120.0,
                    "max_wait_s": 900.0, "budget_p_per_hour": 12,
                    "budget_u_per_hour": 3, "load_sec": 600.0,
                    "latch_path": "C:\\ledger\\sem_snapshot_bg_disabled.json",
                },
            },
        },
        "retrieval": {"samples": 0},
    }


def _bg_of(payload):
    return payload["semantic_snapshot"]["bg_refresh"]


# ------------------------------------------------------------ T6 (health)
def test_t6h_unarmed_block_complete_with_d9_nulls(monkeypatch):
    for var in ("CLM_SEM_SNAPSHOT_BG_TICK_SEC",
                "CLM_SEM_SNAPSHOT_BG_QUIET_SEC",
                "CLM_SEM_SNAPSHOT_BG_MAX_WAIT_SEC",
                "CLM_SEM_SNAPSHOT_LOAD_SEC",
                "CLM_SEM_SNAPSHOT_BG_REFRESH_ENABLED"):
        monkeypatch.delenv(var, raising=False)
    manager = ss.SnapshotManager()
    _wire_ready(manager, ("path", 1, 2, 3, 4, "ident", 5))
    manager.build_attempts = 4
    manager.loads = 2
    state = _readiness(manager, monkeypatch,
                       ("path", 1, 2, 3, 4, "ident", 7))
    # semantic_snapshot level (D9, outside the block)
    assert state["build_attempts"] == 4
    assert state["loads"] == 2
    assert state["db_revision"] == 7       # token[-1] of the DB token
    assert state["ready_revision"] == 5    # token[-1] of the ready token
    assert state["current"] is False
    assert state["contract_present"] is True
    bg = state["bg_refresh"]
    assert set(bg) == _D9_BG_KEYS          # closed key set, nothing extra
    assert set(bg["config"]) == _D9_CONFIG_KEYS
    assert bg["enabled"] is True
    assert bg["armed"] is False
    assert bg["alive"] is False
    assert bg["last_tick_age_s"] is None   # null, not absent (D9)
    assert bg["state"] == "unarmed"
    assert bg["state"] in _D9_STATES
    assert bg["state_since_s"] is None
    assert bg["disabled_reason"] == "none"
    assert bg["latched"] is False
    assert bg["latched_source"] == "none"
    assert bg["latch_error"] is None
    assert bg["latch_raw"] == "absent"
    assert bg["latch_transitions_last_hour"] == 0
    assert bg["not_current_for_s"] is None
    assert bg["last_attempt_age_s"] is None
    assert bg["consecutive_revision_aborts"] == 0
    assert bg["attempts_last_hour_p"] == 0
    assert bg["attempts_last_hour_u"] == 0
    assert bg["recovery_probe_available"] is True
    assert bg["next_budget_release_s"] is None
    assert bg["ledger_persistence"] == "persisted"
    assert bg["ledger_last_drop_reason"] == "none"
    assert bg["unconfirmed_publishes_last_hour"] == 0
    assert bg["probe_errors"] == 0
    assert bg["last_probe_age_s"] is None
    assert bg["probe_blind_for_s"] is None
    assert bg["contract_check"] == "not_run"
    assert bg["contract_check_age_s"] is None
    assert bg["waiting_contract_via"] == "none"
    assert bg["contract_wait_for_s"] is None
    assert bg["paused_observed"] is False
    assert bg["config"]["tick_s"] == 15.0
    assert bg["config"]["quiet_s"] == 120.0
    assert bg["config"]["max_wait_s"] == 900.0
    assert bg["config"]["budget_p_per_hour"] == 12
    assert bg["config"]["budget_u_per_hour"] == 3
    assert bg["config"]["load_sec"] == 600.0
    assert bg["config"]["latch_path"] is None
    # the unarmed payload passes the D11 closed catalog (row 0) and is
    # SILENT at row 5 while the monitor has seen no queries
    payload = _health_payload(manager, monkeypatch,
                              ("path", 1, 2, 3, 4, "ident", 7))
    assert _d11(payload) == (5, "SILENT")


def test_t6h_revision_fields_follow_token_presence(monkeypatch):
    manager = ss.SnapshotManager()
    _wire_ready(manager, ("db", 5))
    state = _readiness(manager, monkeypatch, None)
    assert state["contract_present"] is False
    assert state["db_revision"] is None    # no token -> null, key present
    assert state["ready_revision"] == 5
    assert state["current"] is False
    manager.ready = None
    state = _readiness(manager, monkeypatch, ("db", 9))
    assert state["db_revision"] == 9
    assert state["ready_revision"] is None
    assert state["rows"] is None


def test_t6h_armed_block_matches_loop_state_snapshot(
        tmp_path, clock, monkeypatch):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env)
    _wire_ready(manager, env.token)
    manager.bg_loop = loop
    state = _readiness(manager, monkeypatch, env.token)
    bg = state["bg_refresh"]
    assert bg == loop.state_snapshot()
    assert set(bg) == _D9_BG_KEYS
    assert bg["armed"] is True
    assert bg["state"] == "idle_current"
    assert bg["config"]["latch_path"] == str(loop.latch_path)
    assert state["current"] is True
    assert state["db_revision"] == 1
    assert state["ready_revision"] == 1
    _step(loop, clock)
    bg = _readiness(manager, monkeypatch, env.token)["bg_refresh"]
    assert bg["alive"] is True
    assert bg["last_tick_age_s"] == 0.0
    clock.advance(3.0 * loop.tick_s)       # alive boundary: <= 3 x tick_s
    bg = _readiness(manager, monkeypatch, env.token)["bg_refresh"]
    assert bg["alive"] is True
    clock.advance(0.5)
    bg = _readiness(manager, monkeypatch, env.token)["bg_refresh"]
    assert bg["alive"] is False
    assert bg["last_tick_age_s"] > 3.0 * loop.tick_s


def test_t6h_latched_disabled_and_unresolved_surface_in_health(
        tmp_path, clock, monkeypatch):
    # latched: the block carries state + the dedicated latch fields
    env = _Env()
    loop, manager = _make_loop(tmp_path / "latched", clock, env)
    _wire_ready(manager, env.token)
    manager.bg_loop = loop
    _latch_path(loop).write_text("{}", encoding="utf-8")
    _step(loop, clock)
    bg = _readiness(manager, monkeypatch, env.token)["bg_refresh"]
    assert bg["state"] == "latched"
    assert bg["latched"] is True
    assert bg["latched_source"] == "file"
    assert bg["latch_raw"] == "file"
    assert bg["enabled"] is True
    # bg flag: state disabled with its reason, enabled False
    env2 = _Env()
    loop2, manager2 = _make_loop(tmp_path / "flagged", clock, env2)
    _wire_ready(manager2, env2.token)
    manager2.bg_loop = loop2
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_BG_REFRESH_ENABLED", "0")
    _step(loop2, clock)
    bg2 = _readiness(manager2, monkeypatch, env2.token)["bg_refresh"]
    assert bg2["state"] == "disabled"
    assert bg2["disabled_reason"] == "bg_flag"
    assert bg2["enabled"] is False
    monkeypatch.delenv("CLM_SEM_SNAPSHOT_BG_REFRESH_ENABLED")
    # path unresolved: D11 row 2 fires even on a current snapshot
    monkeypatch.delenv("CLAUDE_MEM_HOME", raising=False)
    monkeypatch.setattr(ss, "_resolve_ledger_dir",
                        lambda: (None, "unresolved"))
    manager3 = ss.SnapshotManager()
    _wire_ready(manager3, ("db", 1))
    loop3 = ss.BgRefreshLoop(manager3, clock=clock, db_path="fake.db",
                             model="m", pid=4242,
                             probe=lambda: ("db", 1),
                             gate_active=lambda: False,
                             contract_check=lambda: True)
    loop3.arm(start_thread=False)
    manager3.bg_loop = loop3
    payload = _health_payload(manager3, monkeypatch, ("db", 1))
    bg3 = payload["semantic_snapshot"]["bg_refresh"]
    assert bg3["state"] == "disabled"
    assert bg3["disabled_reason"] == "path_unresolved"
    assert payload["semantic_snapshot"]["current"] is True
    assert _d11(payload) == (2, "BAO")     # row 2 sits above row 3


def test_t6h_readiness_is_a_pure_read(tmp_path, clock, monkeypatch):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _wire_ready(manager, env.token)
    manager.bg_loop = loop
    env.token = ("db", 2)
    _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    _steps(loop, clock, 2)
    ledger = Path(tmp_path) / "ledger"
    files_before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in ledger.iterdir() if p.is_file()}
    counters_before = (manager.build_attempts, manager.loads,
                       manager.failures, manager.revision_aborts)
    thread_before = manager.thread
    first = _readiness(manager, monkeypatch, env.token)
    second = _readiness(manager, monkeypatch, env.token)
    third = _readiness(manager, monkeypatch, env.token)
    assert first == second == third        # frozen clock: identical reads
    assert first["bg_refresh"]["state"] == "idle_current"
    assert (manager.build_attempts, manager.loads, manager.failures,
            manager.revision_aborts) == counters_before
    assert manager.thread is thread_before  # no build spawned by reading
    assert len(env.spawns) == 1
    files_after = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                   for p in ledger.iterdir() if p.is_file()}
    assert files_after == files_before     # no segment written or removed


# ------------------------------------------------------------ T8
def test_t8_loop_never_changes_manager_key_or_offers_another_key(
        tmp_path, clock, monkeypatch):
    env = _Env()
    manager = ss.SnapshotManager()
    desired = ("fake.db", "m")
    manager.desired = desired
    _wire_ready(manager, env.token)
    loop = ss.BgRefreshLoop(
        manager, clock=clock, ledger_dir=Path(tmp_path) / "ledger",
        pid=4242, tick_s=5.0, quiet_s=20.0, max_wait_s=100.0,
        load_sec=60.0, probe=lambda: None if env.blind else env.token,
        gate_active=lambda: env.gate,
        contract_check=lambda: env.contract_result)
    (Path(tmp_path) / "ledger").mkdir(parents=True, exist_ok=True)
    loop.arm(start_thread=False)
    # the loop adopted the manager's own key at arm time (D2/D8)
    assert loop.db_path == "fake.db"
    assert loop.model == "m"
    loop._spawn_build = _stub(loop, env, manager, "publish")
    # churn + latch + blind phases: the key must never move
    env.token = ("db", 2)
    _steps(loop, clock, 6)
    _latch_path(loop).write_text("{}", encoding="utf-8")
    _steps(loop, clock, 3)
    _latch_path(loop).unlink()
    env.blind = True
    _steps(loop, clock, 3)
    env.blind = False
    _steps(loop, clock, 3)
    assert manager.desired is desired
    assert loop.db_path == "fake.db"
    assert loop.model == "m"
    assert env.spawns  # the loop did build during the phases above
    assert all(token[0] == "db" for token in env.spawns)
    del loop._spawn_build  # part A stubbed the seam; restore the real one
    # the real spawn seam offers exactly the manager's key, nothing else
    calls = []
    gate = threading.Event()
    thread = threading.Thread(target=gate.wait)

    class _FakeLease:
        def close(self):
            pass

    def fake_offer(db_path, model):
        calls.append((db_path, model))
        manager.thread = thread
        if not thread.is_alive():
            thread.start()
        return _FakeLease()

    monkeypatch.setattr(manager, "offer", fake_offer)
    manager.thread = None
    try:
        assert loop._spawn_build() is True
    finally:
        gate.set()
        if thread.is_alive():
            thread.join(timeout=5)
        manager.thread = None
    assert calls == [("fake.db", "m")]
    assert manager.desired is desired


# ------------------------------------------------------------ T9
def test_t9_probe_blind_when_contract_present_and_d11_row12(
        tmp_path, clock, monkeypatch):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _wire_ready(manager, env.token)
    manager.bg_loop = loop
    env.token = ("db", 2)
    _step(loop, clock)                     # episode opens
    _step(loop, clock)
    assert loop.not_current_for_s == 5.0
    env.blind = True                       # write lock held: probe -> None
    env.contract_result = True             # discriminator: contract present
    _step(loop, clock)
    assert loop.contract_check == "present"
    assert loop.state == "probe_blind"     # not waiting_contract (D3/T9)
    frozen = loop.not_current_for_s
    _steps(loop, clock, 3)
    assert loop.not_current_for_s == frozen  # quiet does not accumulate
    assert _step_until(
        loop, clock,
        lambda: (loop.state_snapshot()["probe_blind_for_s"] or 0) >= 300.0,
        90)
    snap = loop.state_snapshot()
    assert snap["probe_blind_for_s"] >= 300.0
    assert snap["probe_errors"] >= 1
    assert snap["last_probe_age_s"] is not None
    assert snap["contract_check"] == "present"
    payload = _health_payload(manager, monkeypatch, ("db", 2))
    assert _d11(payload) == (12, "BAO")    # blind >= 300s: row 12 (D11)
    env.blind = False                      # lock released
    ticks = 0
    while len(env.spawns) < 1 and ticks < 5:
        _step(loop, clock)
        ticks += 1
    assert len(env.spawns) == 1            # D4 gate, no 300s wait
    _steps(loop, clock, 2)
    assert loop.state == "idle_current"


# ------------------------------------------------------------ T10
def test_t10a_contract_absent_via_probe_discriminator(
        tmp_path, clock, monkeypatch):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _wire_ready(manager, env.token)
    manager.bg_loop = loop
    _step(loop, clock)                     # one healthy tick
    assert loop.state == "idle_current"
    env.token = ("db", 2)
    env.blind = True                       # contract gone: token unreadable
    env.contract_result = False            # discriminator: absent
    _step(loop, clock)
    assert loop.contract_check == "absent"
    assert loop.waiting_contract_via == "probe_discriminator"
    assert env.spawns == []                # no build was needed (D8 path 2)
    # D9 priority: probe_blind shadows waiting_contract on the state
    # label; the contract episode is carried by the dedicated fields
    assert loop.state == "probe_blind"
    assert _step_until(
        loop, clock,
        lambda: (loop.state_snapshot()["contract_wait_for_s"] or 0) >= 300.0,
        100)
    payload = _health_payload(manager, monkeypatch, None)
    assert payload["semantic_snapshot"]["contract_present"] is False
    assert _d11(payload) == (11, "BAO")    # discriminator + >=300s: row 11
    vetoed = _health_payload(manager, monkeypatch, ("db", 2))
    assert vetoed["semantic_snapshot"]["contract_present"] is True
    row, _verdict = _d11(vetoed)
    assert row != 11                       # fresh field vetoes row 11
    env.blind = False                      # contract returns
    env.contract_result = True
    _step(loop, clock)
    snap = loop.state_snapshot()
    assert snap["waiting_contract_via"] == "none"
    assert snap["contract_wait_for_s"] is None
    assert _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    _steps(loop, clock, 2)
    assert loop.state == "idle_current"    # self-heals


def test_t10b_contract_lost_at_build_verdict(
        tmp_path, clock, monkeypatch):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "schema")
    _wire_ready(manager, env.token)
    manager.bg_loop = loop
    env.token = ("db", 2)
    assert _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    # the build verdict is schema_unavailable; from here the contract
    # is really gone, so the probe can no longer read a token either
    env.blind = True
    env.contract_result = False
    _step(loop, clock)                     # verdict processed this tick
    snap = loop.state_snapshot()
    assert snap["waiting_contract_via"] == "build_verdict"  # D8 path 1
    assert snap["contract_wait_for_s"] is not None
    assert snap["contract_check"] == "absent"
    first_wait = snap["contract_wait_for_s"]
    payload = _health_payload(manager, monkeypatch, None)
    bg = payload["semantic_snapshot"]["bg_refresh"]
    assert bg["waiting_contract_via"] == "build_verdict"
    _steps(loop, clock, 10)
    snap = loop.state_snapshot()
    assert snap["contract_wait_for_s"] > first_wait  # keeps counting (D8)
    assert len(env.spawns) == 1            # 300s retry rhythm: no new build
    env.blind = False                      # contract returns
    env.contract_result = True
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _step(loop, clock)
    assert loop.state_snapshot()["waiting_contract_via"] == "none"
    assert _step_until(loop, clock, lambda: len(env.spawns) == 2, 90)
    _steps(loop, clock, 2)
    assert loop.state == "idle_current"    # self-heals


# ------------------------------------------------------------ T12
def test_t12_latch_dir_matches_qnight_pause_dir(tmp_path, clock,
                                                monkeypatch):
    monkeypatch.setattr(routes_write, "HOME", str(tmp_path / "home"),
                        raising=False)
    pause_path = routes_write._qnight_pause_path()
    resolved, source = ss._resolve_ledger_dir()
    assert source == "routes_write_globals"
    assert resolved == pause_path.parent
    manager = ss.SnapshotManager()
    _wire_ready(manager, ("db", 1))
    loop = ss.BgRefreshLoop(manager, clock=clock, db_path="fake.db",
                            model="m", pid=4242,
                            probe=lambda: ("db", 1),
                            contract_check=lambda: True)
    # no gate_active injected: the gate is read through the real
    # interactive_hold.active() (D12/D13)
    assert loop._gate_active() == interactive_hold.active()
    assert isinstance(loop._gate_active(), bool)
    loop.arm(start_thread=False)
    assert loop.ledger_dir == pause_path.parent
    assert loop.latch_path is not None
    assert loop.latch_path.parent == pause_path.parent
    assert loop.latch_path.name == "sem_snapshot_bg_disabled.json"
    manager.bg_loop = loop
    bg = _readiness(manager, monkeypatch, ("db", 1))["bg_refresh"]
    assert bg["config"]["latch_path"] == str(loop.latch_path)


# ------------------------------------------------------------ T14
def _d11_case(name, mut, obs, row, verdict):
    return {"name": name, "mut": mut, "obs": obs, "row": row,
            "verdict": verdict}


def _set_bg(payload, **values):
    _bg_of(payload).update(values)


def _set_sem(payload, **values):
    payload["semantic_snapshot"].update(values)


def _drop_bg_key(payload, key):
    del _bg_of(payload)[key]


def _drop_config_key(payload, key):
    del _bg_of(payload)["config"][key]


def _drop_sem_key(payload, key):
    del payload["semantic_snapshot"][key]


def _drop_bg(payload):
    del payload["semantic_snapshot"]["bg_refresh"]


_D11_CASES = [
    _d11_case("row0-no-semantic-snapshot",
              lambda p: p.pop("semantic_snapshot"), {}, 0, "BAO"),
    _d11_case("row0-bg-missing", _drop_bg, {}, 0, "BAO"),
    _d11_case("row0-bg-key-missing",
              lambda p: _drop_bg_key(p, "probe_errors"), {}, 0, "BAO"),
    _d11_case("row0-config-key-missing",
              lambda p: _drop_config_key(p, "latch_path"), {}, 0, "BAO"),
    _d11_case("row0-sem-key-missing",
              lambda p: _drop_sem_key(p, "db_revision"), {}, 0, "BAO"),
    _d11_case("row0-bg-missing-but-disabled",
              lambda p: (_drop_bg(p), _set_sem(p, status="disabled")),
              {}, 1, "SILENT"),
    _d11_case("row1-disabled", lambda p: _set_sem(p, status="disabled"),
              {}, 1, "SILENT"),
    _d11_case("row2-path-unresolved-beats-current",
              lambda p: (_set_bg(p, disabled_reason="path_unresolved"),
                         _set_sem(p, current=True)), {}, 2, "BAO"),
    _d11_case("row3-current", lambda p: _set_sem(p, current=True),
              {}, 3, "SILENT"),
    _d11_case("row4-unknown-state", lambda p: _set_bg(p, state="bogus"),
              {}, 4, "BAO"),
    _d11_case("row5-unarmed-no-queries",
              lambda p: _set_bg(p, state="unarmed", armed=False,
                                last_tick_age_s=None),
              {"samples_ticks": 0, "samples_span_s": 0.0}, 5, "SILENT"),
    _d11_case("row5-unarmed-one-tick-of-queries",
              lambda p: _set_bg(p, state="unarmed", armed=False,
                                last_tick_age_s=None),
              {"samples_ticks": 1, "samples_span_s": 400.0}, 5, "SILENT"),
    _d11_case("row5-arm-dropped",
              lambda p: _set_bg(p, state="unarmed", armed=False,
                                last_tick_age_s=None),
              {"samples_ticks": 2, "samples_span_s": 400.0}, 5, "BAO"),
    _d11_case("row6-stopped", lambda p: _set_bg(p, state="stopped"),
              {}, 6, "BAO"),
    _d11_case("row7-loop-not-ticking",
              lambda p: _set_bg(p, last_tick_age_s=121.0), {}, 7, "BAO"),
    _d11_case("row7-boundary-is-not-dead",
              lambda p: _set_bg(p, last_tick_age_s=120.0), {}, 16, "SILENT"),
    _d11_case("row8-build-stuck",
              lambda p: _set_sem(p, status="checking"),
              {"building_duration_s": 721.0}, 8, "BAO"),
    _d11_case("row8-build-within-deadline",
              lambda p: _set_sem(p, status="loading"),
              {"building_duration_s": 720.0}, 16, "SILENT"),
    _d11_case("row9-circuit-open-beats-latch",
              lambda p: (_set_sem(p, failures=3), _set_bg(p, latched=True)),
              {"park_duration_s": 99999.0}, 9, "BAO"),
    _d11_case("row10-ledger-not-persisted",
              lambda p: _set_bg(p, ledger_persistence="reset_corrupt",
                                ledger_last_drop_reason="corrupt"),
              {}, 10, "BAO"),
    _d11_case("row10-memory-only",
              lambda p: _set_bg(p, ledger_persistence="memory_only"),
              {}, 10, "BAO"),
    _d11_case("row11-discriminator-300s",
              lambda p: (_set_bg(p, waiting_contract_via="probe_discriminator",
                                 contract_wait_for_s=300.0,
                                 contract_check="absent"),
                         _set_sem(p, contract_present=False)),
              {}, 11, "BAO"),
    _d11_case("row11-any-via-over-1800s",
              lambda p: (_set_bg(p, waiting_contract_via="build_verdict",
                                 contract_wait_for_s=1801.0),
                         _set_sem(p, contract_present=False)),
              {}, 11, "BAO"),
    _d11_case("row11-build-verdict-300s-is-not-enough",
              lambda p: (_set_bg(p, waiting_contract_via="build_verdict",
                                 contract_wait_for_s=300.0),
                         _set_sem(p, contract_present=False)),
              {}, 16, "SILENT"),
    _d11_case("row11-vetoed-by-fresh-contract-field",
              lambda p: (_set_bg(p, waiting_contract_via="probe_discriminator",
                                 contract_wait_for_s=400.0,
                                 contract_check="absent"),
                         _set_sem(p, contract_present=True)),
              {}, 16, "SILENT"),
    _d11_case("row12-probe-blind-300s",
              lambda p: _set_bg(p, probe_blind_for_s=300.0,
                                contract_check="present"),
              {}, 12, "BAO"),
    _d11_case("row12-absent-belongs-to-row11",
              lambda p: (_set_bg(p, probe_blind_for_s=400.0,
                                 contract_check="absent"),
                         _set_sem(p, contract_present=False)),
              {}, 16, "SILENT"),
    _d11_case("row13-latched-too-long",
              lambda p: _set_bg(p, latched=True),
              {"park_duration_s": 1801.0}, 13, "BAO"),
    _d11_case("row13-latched-within-plan",
              lambda p: _set_bg(p, latched=True),
              {"park_duration_s": 1800.0}, 13, "SILENT"),
    _d11_case("row13-disabled-too-long",
              lambda p: _set_bg(p, state="disabled",
                                disabled_reason="bg_flag"),
              {"park_duration_s": 1801.0}, 13, "BAO"),
    _d11_case("row14-not-current-over-1800s",
              lambda p: _set_bg(p, not_current_for_s=1801.0), {}, 14, "BAO"),
    _d11_case("row15-no-recent-attempt-null-age",
              lambda p: _set_bg(p, not_current_for_s=901.0,
                                last_attempt_age_s=None),
              {}, 15, "BAO"),
    _d11_case("row15-no-recent-attempt-stale-age",
              lambda p: _set_bg(p, not_current_for_s=901.0,
                                last_attempt_age_s=361.0),
              {}, 15, "BAO"),
    _d11_case("row15-recent-attempt-is-fine",
              lambda p: _set_bg(p, not_current_for_s=901.0,
                                last_attempt_age_s=360.0),
              {}, 16, "SILENT"),
    _d11_case("row15-only-quiet-states-owe-attempts",
              lambda p: _set_bg(p, not_current_for_s=901.0,
                                last_attempt_age_s=None, state="capped"),
              {}, 16, "SILENT"),
    _d11_case("row16-benign-not-current", lambda p: None, {}, 16, "SILENT"),
]


@pytest.mark.parametrize("case", _D11_CASES,
                         ids=[case["name"] for case in _D11_CASES])
def test_t14_d11_decision_table(case):
    payload = _mk_payload()
    case["mut"](payload)
    assert _d11(payload, case["obs"]) == (case["row"], case["verdict"])


def _pair_loop(tmp_path, clock):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env)
    return loop, manager


def test_t14_priority_pairs_surface_through_health(
        tmp_path, clock, monkeypatch):
    # building + latched: building wins the label (D9 priority), the
    # latch stays visible on its own field, and D11 row 13 is measured
    # from the latched field — the building label cannot mask it.
    env = _Env()
    loop, manager = _make_loop(tmp_path / "building", clock, env)
    _wire_ready(manager, env.token)
    manager.bg_loop = loop
    _latch_path(loop).write_text("{}", encoding="utf-8")
    _step(loop, clock)
    assert loop.state == "latched"
    manager.thread = threading.Thread(target=lambda: None)
    _step(loop, clock)
    assert loop.state == "building"
    payload = _health_payload(manager, monkeypatch, ("db", 9))
    bg = payload["semantic_snapshot"]["bg_refresh"]
    assert bg["state"] == "building"
    assert bg["latched"] is True
    assert bg["latched_source"] == "file"
    assert _d11(payload, {"park_duration_s": 1900.0}) == (13, "BAO")
    assert _d11(payload, {"park_duration_s": 60.0}) == (13, "SILENT")
    manager.thread = None
    # capped + probe_blind: capped wins the label, row 12 still fires
    # from the probe_blind_for_s field (fall-through past the label).
    loop2, manager2 = _pair_loop(tmp_path / "capped", clock)
    _wire_ready(manager2, env.token)
    manager2.bg_loop = loop2
    loop2._capped_now = True
    loop2._blind_now = True
    loop2._probe_blind_accum = 400.0
    loop2._compute_state(clock.mono)
    assert loop2.state == "capped"
    payload2 = _health_payload(manager2, monkeypatch, ("db", 9))
    bg2 = payload2["semantic_snapshot"]["bg_refresh"]
    assert bg2["state"] == "capped"
    assert bg2["probe_blind_for_s"] == 400.0
    assert _d11(payload2) == (12, "BAO")
    # latched + probe_blind: latched wins the label, row 12 fires first
    loop3, manager3 = _pair_loop(tmp_path / "latched_blind", clock)
    _wire_ready(manager3, env.token)
    manager3.bg_loop = loop3
    loop3.latched = True
    loop3.latched_source = "file"
    loop3._blind_now = True
    loop3._probe_blind_accum = 350.0
    loop3._compute_state(clock.mono)
    assert loop3.state == "latched"
    payload3 = _health_payload(manager3, monkeypatch, ("db", 9))
    assert _d11(payload3, {"park_duration_s": 10.0}) == (12, "BAO")


def test_t14_state_priority_adjacent_pairs(tmp_path, clock):
    # D9 closed priority order, exercised pairwise through
    # _compute_state: stopped > building > disabled > latched >
    # capped > probe_blind > waiting_contract > quiet_churn >
    # retry_wait > waiting_quiet > idle_current > unarmed. "stopped"
    # is a lifecycle state (close()/fatal tick), not a _compute_state
    # condition, so it is asserted separately below; idle_current and
    # waiting_quiet are the two faces of one condition (current or
    # not), so they are asserted as singles.
    def set_building(loop, manager):
        manager.thread = threading.Thread(target=lambda: None)

    def set_disabled(loop, manager):
        loop.disabled_reason = "bg_flag"

    def set_latched(loop, manager):
        loop.latched = True

    def set_capped(loop, manager):
        loop._capped_now = True

    def set_blind(loop, manager):
        loop._blind_now = True

    def set_contract(loop, manager):
        loop._contract_episode = True

    def set_churn(loop, manager):
        loop._churn = True
        loop._current_now = False

    def set_retry(loop, manager):
        loop._current_now = False
        loop._retry_until_mono = clock.mono + 100.0

    order = [
        ("building", set_building), ("disabled", set_disabled),
        ("latched", set_latched), ("capped", set_capped),
        ("probe_blind", set_blind), ("waiting_contract", set_contract),
        ("quiet_churn", set_churn), ("retry_wait", set_retry),
    ]
    for index in range(len(order) - 1):
        higher, set_higher = order[index]
        lower, set_lower = order[index + 1]
        loop, manager = _pair_loop(tmp_path / f"pair{index}", clock)
        set_lower(loop, manager)
        set_higher(loop, manager)
        loop._compute_state(clock.mono)
        assert loop.state == higher, (higher, lower)
    loop, _m = _pair_loop(tmp_path / "single_quiet", clock)
    loop._current_now = False
    loop._compute_state(clock.mono)
    assert loop.state == "waiting_quiet"
    loop, _m = _pair_loop(tmp_path / "single_idle", clock)
    loop._current_now = True
    loop._compute_state(clock.mono)
    assert loop.state == "idle_current"
    loop, _m = _pair_loop(tmp_path / "single_stopped", clock)
    loop.close()
    assert loop.state == "stopped"
    manager = ss.SnapshotManager()
    fresh = ss.BgRefreshLoop(manager, clock=clock, db_path="fake.db",
                             model="m", pid=4242,
                             probe=lambda: ("db", 1),
                             gate_active=lambda: False,
                             contract_check=lambda: True)
    assert fresh.state == "unarmed"
    assert fresh.state_snapshot()["state"] == "unarmed"


def test_t14_park_unpark_freezes_not_current(tmp_path, clock, monkeypatch):
    env = _Env()
    loop, manager = _make_loop(tmp_path, clock, env, max_wait=100000.0)
    loop._spawn_build = _stub(loop, env, manager, "publish")
    _wire_ready(manager, env.token)
    manager.bg_loop = loop
    env.token = ("db", 2)                  # episode 1: one real attempt
    assert _step_until(loop, clock, lambda: len(env.spawns) == 1, 10)
    _steps(loop, clock, 2)
    assert loop.state == "idle_current"
    env.token = ("db", 3)                  # episode 2 opens
    _step(loop, clock)
    _step(loop, clock)
    frozen = loop.state_snapshot()["not_current_for_s"]
    assert frozen == 5.0
    age_before = loop.state_snapshot()["last_attempt_age_s"]
    assert age_before is not None
    _latch_path(loop).write_text("{}", encoding="utf-8")
    _step(loop, clock)
    assert loop.state == "latched"
    _steps(loop, clock, 400)               # ~2000s of park, fake clock
    snap = loop.state_snapshot()
    assert snap["not_current_for_s"] == frozen  # frozen, not wall-clock
    assert snap["last_attempt_age_s"] > age_before + 1500.0
    payload = _health_payload(manager, monkeypatch, ("db", 3))
    # rows 14/15 must not fire from the episode's wall-clock age while
    # parked; row 13 owns the park and is still within its window
    assert _d11(payload, {"park_duration_s": 60.0}) == (13, "SILENT")
    _latch_path(loop).unlink()
    _step(loop, clock)
    assert loop.latched is True            # exit needs 2 consistent ticks
    _step(loop, clock)
    assert loop.latched is False
    assert _step_until(loop, clock, lambda: len(env.spawns) == 2, 6)
    _steps(loop, clock, 2)
    assert loop.state == "idle_current"
    assert loop.state_snapshot()["not_current_for_s"] is None
