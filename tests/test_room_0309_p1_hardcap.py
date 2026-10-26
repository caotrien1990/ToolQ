"""ST02: P1 hardcap is budget exhaustion, not model/queue/lock.

Invariant: admission, execution and retries consume one phase wall
within the remaining pass budget. A retry receives only its remainder;
an exhausted wall never respawns. stale_kill / lock / model stay
non-retryable and separately classed.
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNNER_PATH = ROOT / "qsleep" / "bin" / "clm_qnight_runner.py"


def _load_runner():
    spec = importlib.util.spec_from_file_location("test_st02_runner", RUNNER_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_hardcap_retry_skipped_when_remaining_budget_lt_attempt(monkeypatch):
    """One exhausted phase wall cannot respawn and spend the same budget twice."""
    runner = _load_runner()
    calls = []
    clock = [0.0]
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])

    def fake_watchdog(run_cmd, job_key, ledger_dir, stale_sec=1800, poll_sec=30, hard_cap_sec=14400):
        calls.append(int(hard_cap_sec))
        clock[0] += hard_cap_sec
        return "err: watchdog hardcap_%ss (last_progress_ts=1)" % hard_cap_sec

    monkeypatch.setattr(runner, "_run_with_watchdog", fake_watchdog)
    monkeypatch.setattr(runner, "LEDGER", Path("."))
    monkeypatch.setattr(runner, "MAX_HARDCAP_RETRY", 2)

    result, retries, attempts = runner._run_phase_with_retry(
        ["fake"],
        "metadata",
        "p1_metadata",
        lambda st: None,
        hard_cap_sec=3000,
        budget_left_cb=lambda: 900.0,
    )

    assert calls == [900], calls  # Even the first child must fit the pass remainder.
    assert retries == 0
    assert "hardcap_budget_exhausted" in attempts[-1]
    assert "hardcap_budget_exhausted" in result
    payload = runner._normalize_phase_result(result)
    assert payload["ok"] is False
    err = str(payload.get("error") or "").lower()
    assert "hardcap" in err
    assert "lock" not in err
    assert "model" not in err
    assert "stale_kill" not in err


def test_stale_kill_is_not_hardcap_retry(monkeypatch):
    runner = _load_runner()
    calls = []

    def fake_watchdog(*a, **kw):
        calls.append(kw.get("hard_cap_sec"))
        return "err: watchdog stale_kill_5400s (last_progress_ts=1)"

    monkeypatch.setattr(runner, "_run_with_watchdog", fake_watchdog)
    monkeypatch.setattr(runner, "LEDGER", Path("."))

    result, retries, attempts = runner._run_phase_with_retry(
        ["fake"],
        "metadata",
        "p1_metadata",
        lambda st: None,
        hard_cap_sec=3000,
        budget_left_cb=lambda: 10000.0,
    )
    assert len(calls) == 1
    assert retries == 0
    assert len(attempts) == 1
    assert "stale_kill" in result
    assert "hardcap" not in result


def test_lock_error_is_not_hardcap_retry(monkeypatch):
    runner = _load_runner()
    calls = []

    def fake_watchdog(*a, **kw):
        calls.append(1)
        return "err: exit=1 database is locked"

    monkeypatch.setattr(runner, "_run_with_watchdog", fake_watchdog)
    monkeypatch.setattr(runner, "LEDGER", Path("."))

    result, retries, attempts = runner._run_phase_with_retry(
        ["fake"],
        "metadata",
        "p1_metadata",
        lambda st: None,
        hard_cap_sec=3000,
        budget_left_cb=lambda: 10000.0,
    )
    assert calls == [1]
    assert retries == 0
    assert "locked" in result.lower()
    assert "hardcap" not in result


def test_retry_allowed_only_when_leftover_covers_attempt(monkeypatch):
    runner = _load_runner()
    calls = []
    clock = [0.0]
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])

    def fake_watchdog(run_cmd, job_key, ledger_dir, stale_sec=1800, poll_sec=30, hard_cap_sec=14400):
        calls.append(int(hard_cap_sec))
        if len(calls) == 1:
            clock[0] += 1000.0
            return "err: watchdog hardcap_%ss (last_progress_ts=1)" % hard_cap_sec
        return '{"ok":true,"stopped_by_cap":true,"cap_sec":%s}' % hard_cap_sec

    monkeypatch.setattr(runner, "_run_with_watchdog", fake_watchdog)
    monkeypatch.setattr(runner, "LEDGER", Path("."))
    monkeypatch.setattr(runner, "MAX_HARDCAP_RETRY", 2)

    result, retries, attempts = runner._run_phase_with_retry(
        ["fake"],
        "metadata",
        "p1_metadata",
        lambda st: None,
        hard_cap_sec=3000,
        budget_left_cb=lambda: 3500.0,
    )
    assert calls == [3000, 2000]  # The retry cannot buy a fresh phase wall.
    assert retries == 1
    assert runner._normalize_phase_result(result).get("ok") is True
    assert runner._normalize_phase_result(result).get("stopped_by_cap") is True
