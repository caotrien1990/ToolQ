"""Sprint 5 (MODEL_BACKEND_DOWN campaign): collisions and deferrals are not failures.

Pins PLAN.md Sprint 5 Changes 1-4: classify's collision branch (first),
fold() precedence, the pass-account handler, _run_cycle_pass, the
_cycle_with_backoff guard predicate, and the collisions state field.
Harness mirrors tests/test_v15c_resident_accounting.py's resident fixture.
"""
import importlib.util
import json
import time
from pathlib import Path

import pytest

from clm_lib import qnight_accounting as accounting
from clm_lib.qnight_pass import classify
from qsleep.state_io import atomic_write_json

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def resident(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    spec = importlib.util.spec_from_file_location(
        "sprint5_resident", ROOT / "qsleep/bin/clm_qnight_resident.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    for name, path in {
        "HOME": tmp_path, "LED": tmp_path / "qsleep/ledger",
        "STATE": tmp_path / "qsleep/ledger/qnight_state.json",
        "SESSION_PAUSE": tmp_path / "qsleep/ledger/qnight_session_pause.json",
    }.items():
        monkeypatch.setattr(mod, name, path)
    mod.LED.mkdir(parents=True)
    monkeypatch.setattr(mod, "require_local", lambda _: None)
    monkeypatch.setattr(mod, "_log", lambda _: None)
    monkeypatch.setattr(mod, "session_pause_active", lambda _: False)
    monkeypatch.setattr(mod, "_recover_passes", lambda: None)
    return mod


def make_item(outcome, *, alarms=(), accounted_at=1000.):
    return dict(outcome=outcome, alarms=list(alarms), accounted_at=accounted_at,
                pending=False, run_id="test-pass")


def seed_book(resident, items):
    book = {"applied": dict(items), "counts": {}, "debt": {}, "parks": {}}
    accounting.save_book(resident.LED, book)


def seed_state(resident, state):
    atomic_write_json(resident.LED / "resident_retry.json", state)


def read_state(resident):
    return json.loads((resident.LED / "resident_retry.json").read_text())


def run_backoff(resident, monkeypatch, cycle_result="paused(test)"):
    monkeypatch.setattr(resident, "cycle", lambda: cycle_result)
    return resident._cycle_with_backoff()


# --- Change 1: classify -------------------------------------------------

def test_classify_collision_record():
    record = {"final": True, "summary": {"ok": False, "error": "qnight_already_running"}}
    assert classify(record, 3) == ("collision", "already_running")


def test_classify_collision_wins_over_failed_looking_summary():
    record = {"final": True, "summary": {"ok": False, "error": "qnight_already_running",
                                         "failed_phases": ["p1_metadata"]}}
    assert classify(record, 3) == ("collision", "already_running")


# --- Change 2 + 4: fold --------------------------------------------------

def test_fold_collision_only_counts_collision_not_failure(resident, monkeypatch):
    seed_state(resident, {"failures": 2, "next_retry_at": 1000.})
    seed_book(resident, {"tok1": make_item("collision")})
    run_backoff(resident, monkeypatch)
    state = read_state(resident)
    assert state["failures"] == 2
    assert state["next_retry_at"] == 1000.
    assert state["collisions"] == 1


def test_fold_collision_with_deferrals_alarm_identical(resident, monkeypatch):
    seed_state(resident, {"failures": 2, "next_retry_at": 1000.})
    seed_book(resident, {"tok1": make_item("collision", alarms=["deferrals"])})
    run_backoff(resident, monkeypatch)
    state = read_state(resident)
    assert state["failures"] == 2
    assert state["next_retry_at"] == 1000.
    assert state["collisions"] == 1


def test_fold_three_deferred_third_with_alarm_not_failed(resident, monkeypatch):
    seed_state(resident, {"failures": 1, "next_retry_at": 1000.})
    seed_book(resident, {
        "tok1": make_item("deferred_phase"),
        "tok2": make_item("deferred_phase"),
        "tok3": make_item("deferred_phase", alarms=["deferrals"]),
    })
    run_backoff(resident, monkeypatch)
    state = read_state(resident)
    assert state["failures"] == 1
    assert state["next_retry_at"] == 1000.


def test_fold_single_deferred_not_failed(resident, monkeypatch):
    seed_state(resident, {"failures": 0, "next_retry_at": 0})
    seed_book(resident, {"tok1": make_item("deferred_phase")})
    run_backoff(resident, monkeypatch)
    state = read_state(resident)
    assert state["failures"] == 0
    assert state["next_retry_at"] == 0


def test_fold_failed_increments_with_plan_delay(resident, monkeypatch):
    accounted = time.time()
    seed_state(resident, {"failures": 0, "next_retry_at": 0})
    seed_book(resident, {"tok1": make_item("failed", accounted_at=accounted)})
    run_backoff(resident, monkeypatch)
    state = read_state(resident)
    assert state["failures"] == 1
    assert state["next_retry_at"] - accounted == pytest.approx(
        min(3600, 90 * 2 ** min(1, 6)))


def test_fold_completed_resets_failures(resident, monkeypatch):
    seed_state(resident, {"failures": 3, "next_retry_at": 1000.})
    seed_book(resident, {"tok1": make_item("completed")})
    run_backoff(resident, monkeypatch)
    state = read_state(resident)
    assert state["failures"] == 0
    assert state["next_retry_at"] == 0


# --- Change 3(a): pass-account handler -----------------------------------

def test_handler_deferred_with_alarms_not_false(resident, monkeypatch):
    book = accounting.load_book(resident.LED)
    book["counts"] = {"deferrals": 2}
    accounting.save_book(resident.LED, book)

    def run(cmd, **kwargs):
        token = kwargs["env"]["QNIGHT_PASS_TOKEN"]
        rec = dict(token=token, run_id="test-pass", pid=12345, timestamp=1000,
                   final=True, summary={"ok": False, "deferred_phases": ["p1_metadata"]})
        atomic_write_json(resident.LED / "qnight_pass_results" / (token + ".json"), rec)
        return 75, "", "", None

    monkeypatch.setattr(resident, "_run_capture_tree", run)
    result = resident.run_qnight_low()
    assert result is not False
    assert result is None
    assert resident._LAST_PASS_ACCOUNT["outcome"] == "deferred_phase"
    assert resident._LAST_PASS_ACCOUNT["alarms"] == ["deferrals"]


# --- Change 3(b): _run_cycle_pass ----------------------------------------

def _cycle_pass_setup(resident, monkeypatch, item):
    calls = []

    def fake_run(**kwargs):
        resident._LAST_PASS_ACCOUNT = item
        return True

    monkeypatch.setattr(resident, "run_qnight_low", fake_run)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: calls.append("post") or True)
    book = {"applied": {}, "counts": {},
            "debt": {"tokx": {"done": ["p1"], "pending": False}}, "parks": {}}
    accounting.save_book(resident.LED, book)
    return calls


def test_run_cycle_pass_deferred_with_alarms_returns_kind_and_discharges(
        resident, monkeypatch):
    item = make_item("deferred_phase", alarms=["deferrals"])
    calls = _cycle_pass_setup(resident, monkeypatch, item)
    assert resident._run_cycle_pass() == "deferred_phase"
    assert calls == ["post"]


def test_run_cycle_pass_collision_returns_collision(resident, monkeypatch):
    item = make_item("collision")
    _cycle_pass_setup(resident, monkeypatch, item)
    assert resident._run_cycle_pass() == "collision"


# --- Change 3(c): _cycle_with_backoff guards -----------------------------

def _cycle_writing(resident, item, *, result="failed", raises=False):
    def cyc():
        book = accounting.load_book(resident.LED)
        book["applied"]["tok_new"] = item
        accounting.save_book(resident.LED, book)
        if raises:
            raise RuntimeError("boom")
        return result
    return cyc


def test_guard_result_failed_only_deferred_alarm_item_books_once(
        resident, monkeypatch):
    seed_state(resident, {"failures": 0, "next_retry_at": 0})
    seed_book(resident, {})
    item = make_item("deferred_phase", alarms=["deferrals"], accounted_at=time.time())
    monkeypatch.setattr(resident, "cycle", _cycle_writing(resident, item))
    assert resident._cycle_with_backoff() == "failed"
    assert read_state(resident)["failures"] == 1


def test_guard_exception_only_deferred_alarm_item_books_once(
        resident, monkeypatch):
    seed_state(resident, {"failures": 0, "next_retry_at": 0})
    seed_book(resident, {})
    item = make_item("deferred_phase", alarms=["deferrals"], accounted_at=time.time())
    monkeypatch.setattr(
        resident, "cycle", _cycle_writing(resident, item, raises=True))
    with pytest.raises(RuntimeError):
        resident._cycle_with_backoff()
    assert read_state(resident)["failures"] == 1


def test_guard_suppression_when_fold_booked_failed(resident, monkeypatch):
    seed_state(resident, {"failures": 0, "next_retry_at": 0})
    seed_book(resident, {})
    item = make_item("failed", accounted_at=time.time())
    monkeypatch.setattr(resident, "cycle", _cycle_writing(resident, item))
    assert resident._cycle_with_backoff() == "failed"
    assert read_state(resident)["failures"] == 1


def test_guard_suppression_when_fold_booked_alarm_on_other_outcome(
        resident, monkeypatch):
    seed_state(resident, {"failures": 0, "next_retry_at": 0})
    seed_book(resident, {})
    item = make_item("interrupted_progressing", alarms=["interruptions"],
                     accounted_at=time.time())
    monkeypatch.setattr(resident, "cycle", _cycle_writing(resident, item))
    assert resident._cycle_with_backoff() == "failed"
    assert read_state(resident)["failures"] == 1


# --- Change 4: state validation ------------------------------------------

def test_state_collisions_wrong_type_raises(resident, monkeypatch):
    seed_state(resident, {"failures": 0, "next_retry_at": 0, "collisions": "x"})
    seed_book(resident, {})
    monkeypatch.setattr(resident, "cycle", lambda: "paused(test)")
    with pytest.raises(ValueError, match="RESIDENT_RETRY_ACCOUNTING_INVALID"):
        resident._cycle_with_backoff()
