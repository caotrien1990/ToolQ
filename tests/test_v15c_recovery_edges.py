"""WHY: restart/late cleanup must preserve ownership, errors and scheduling evidence."""
import json

import pytest

from clm_lib import qnight_accounting as qa
from clm_lib.qnight_pass import Frame, classify
from qsleep.state_io import atomic_write_json, read_json
from test_v15c_resident_accounting import resident, record  # noqa: F401
from test_v15c_qnight_retry import runner  # noqa: F401
from test_v15c_pass_budget import pass_runner  # noqa: F401


def test_missing_lock_does_not_erase_live_park(tmp_path, monkeypatch):
    book = qa.load_book(tmp_path)
    qa.parked(tmp_path, book, {"key": "42|900", "alive": True}, 1000, lambda _: None)
    monkeypatch.setattr(qa, "owner_state", lambda *a, **k: True)
    assert qa.parked(tmp_path, book, None, 23000, lambda _: None)
    assert book["parks"]["42|900"]["since"] == 1000


def test_dead_owner_park_closes_only_after_classification(tmp_path, monkeypatch):
    book = qa.load_book(tmp_path)
    qa.parked(tmp_path, book, {"key": "42|900", "alive": True}, 1000, lambda _: None)
    monkeypatch.setattr(qa, "owner_state", lambda *a, **k: False)
    assert qa.parked(tmp_path, book, {"key": "42|900", "alive": False}, 2000, lambda _: None)
    token = "f" * 32
    rec = record(token, final=True, body={"ok": True, "owner_key": "42|900"}, stamp=1001)
    rec["pid"] = 42
    atomic_write_json(tmp_path / "qnight_pass_results" / (token + ".json"), rec)
    qa.sweep(tmp_path, book, lambda _: None)
    assert not qa.parked(tmp_path, book, None, 2100, lambda _: None)
    assert book["parks"]["42|900"]["closed_at"] == 2100


def test_unreadable_then_same_owner_inherits_earliest_park(tmp_path):
    book = qa.load_book(tmp_path)
    qa.parked(tmp_path, book, {"key": "unreadable", "alive": None}, 1000, lambda _: None)
    qa.parked(tmp_path, book, {"key": "42|900", "alive": True}, 23000, lambda _: None)
    assert book["parks"]["42|900"]["since"] == 1000
    assert book["parks"]["42|900"]["six_hour_periods"] == 1


def test_exception_after_accounting_does_not_double_increment(resident, monkeypatch):
    monkeypatch.setattr(resident, "_recover_passes", lambda: None)
    def cycle():
        token = "a" * 32
        qa.account(resident.LED, qa.load_book(resident.LED), token,
                   record(token, final=True, body={"ok": False, "error_name": "REAL_FAILURE"}),
                   1, False, resident.time.time(), source="pass_record")
        raise RuntimeError("failure already recorded")
    monkeypatch.setattr(resident, "cycle", cycle)
    with pytest.raises(RuntimeError):
        resident._cycle_with_backoff()
    assert read_json(resident.LED / "resident_retry.json")["failures"] == 1


@pytest.mark.parametrize("kind", ["budget_exhausted", "interrupted_progressing"])
def test_healthy_partial_retries_without_poll_sleep(resident, monkeypatch, kind):
    monkeypatch.setattr(resident.sys, "argv", ["resident"])
    monkeypatch.setattr(resident, "singleton", lambda: True)
    monkeypatch.setattr(resident, "_release_lock", lambda: None)
    calls = []
    def cycle():
        calls.append(1)
        if len(calls) == 2:
            raise KeyboardInterrupt
        return kind
    monkeypatch.setattr(resident, "_cycle_with_backoff", cycle)
    monkeypatch.setattr(resident.time, "sleep", lambda _: pytest.fail("healthy slice incurred poll tax"))
    with pytest.raises(KeyboardInterrupt):
        resident.main()
    assert len(calls) == 2


def test_error_survives_later_checkpoint_but_defer_is_not_an_error():
    frame = Frame({}, 1000, 0)
    frame.evidence({"error_name": "WRITER_BUSY", "deferred": True})
    assert not frame.evidence({}).get("error_name")
    frame.evidence({"failed_phases": ["p2"], "error_name": "BAD_APPLY"})
    later = frame.evidence({"paused": True, "failed_phases": []})
    assert later["failed_phases"] == ["p2"] and later["error_name"] == "BAD_APPLY"
    assert classify({"final": False, "evidence": later}, "timeout", killed=True)[0] == "failed"


def test_checkpoint_timestamp_uses_pass_clock(pass_runner, monkeypatch):
    runner, frame, clock = pass_runner
    clock[0] = 25
    monkeypatch.setattr(runner.time, "time", lambda: 1000000.)
    runner._checkpoint_pass({"current": "p1", "done": []})
    rec = read_json(runner.STATE.parent / "qnight_pass_results" / ("a"*32+".json"))
    from datetime import datetime
    assert datetime.fromisoformat(rec["timestamp"].replace("Z", "+00:00")).timestamp() == 1025


def test_apply_pause_is_not_a_successful_drain(pass_runner, monkeypatch):
    runner, frame, clock = pass_runner
    results = iter([{"ok": True}, {"ok": True, "paused": True, "failed": 0}])
    monkeypatch.setattr(runner, "_admitted_post", lambda *a, **k: json.dumps(next(results)).encode())
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "fixture")
    from contextlib import nullcontext
    monkeypatch.setattr(__import__("clm_lib.qnight_apply_pause", fromlist=["pause_distill"]),
                        "pause_distill", lambda _: nullcontext())
    _, apply, paused, error = runner._drain_published_queues(runner.HOME)
    assert paused and apply["paused"] and error is None


def test_previous_pass_failure_cannot_poison_new_opening(pass_runner, monkeypatch):
    runner, frame, clock = pass_runner
    monkeypatch.setattr(runner, "_runner_state", lambda: {
        "run_id": "old-pass", "failed_phases": ["p2"], "error_name": "OLD_FAILURE",
        "results": {"p2": {"ok": False, "error_name": "OLD_FAILURE"}}, "done": []})
    monkeypatch.setattr(runner, "_read_pipeline_config", lambda *a, **k: {})
    monkeypatch.setattr(runner, "_publish_state", lambda _: True)
    runner._state({"running": False, "paused": True, "current": "gpu_mode"})
    rec = read_json(runner.STATE.parent / "qnight_pass_results" / ("a"*32+".json"))
    assert classify(rec, 0)[0] == "interrupted_paused"
    assert not rec["evidence"].get("failed_phases")


def test_carried_phase_error_is_not_current_pass_evidence():
    frame = Frame({}, 1000, 0)
    body = frame.evidence({"ok": True, "results": {
        "p2": {"error_name": "OLD_ERROR", "carried_from_pass": "old"}}})
    assert classify({"final": True, "summary": body}, 0)[0] == "completed"


def test_calibration_probes_live_model_before_history(pass_runner, monkeypatch):
    runner, frame, clock = pass_runner
    from clm_lib import qnight_history
    monkeypatch.setattr(runner, "_json_dict", lambda _: {
        "backend": "local", "model": "same", "model_fingerprint": {"sha256": "old"}})
    monkeypatch.setattr(runner, "_read_pipeline_config", lambda *a, **k: {
        "backend": "local", "model": "same", "model_fingerprint": {"sha256": "new"}})
    seen = []
    def history(ledger, config):
        seen.append(config)
        return dict(frame.metrics)
    monkeypatch.setattr(qnight_history, "from_ledger", history)
    clock[0] = 20.
    runner._calibrate_pass()
    assert seen[0]["model_fingerprint"]["sha256"] == "new"
    assert seen[0]["calibration_since"] == 1020.
    assert frame.budget.left(20.) == 7980.


def test_budget_before_phase_does_not_claim_unstarted_work(pass_runner):
    runner, frame, clock = pass_runner
    runner._seal_budget("p2_dedup")
    assert frame.sealed and "p2_dedup" not in frame.sealed["done"]
    assert frame.sealed["stopped_before"] == "p2_dedup"


def test_pause_during_apply_keeps_phase_pending(pass_runner, monkeypatch, capsys):
    from types import SimpleNamespace
    runner, frame, clock = pass_runner
    args = SimpleNamespace(skip_qsleep=True, p5_only=False, p2_llm=False, release_after=False,
                           qsleep_max=0, qsleep_max_audit_fails=1, qsleep_hermes_timeout_sec=10,
                           gpu_mode="low", no_auto_apply=False)
    monkeypatch.setattr(runner.argparse.ArgumentParser, "parse_args", lambda _: args)
    monkeypatch.setattr(runner, "acquire_singleton_lock", lambda *a, **k: object())
    monkeypatch.setattr(runner, "_calibrate_pass", lambda: None)
    monkeypatch.setattr(runner, "_runner_state", lambda: {})
    monkeypatch.setattr(runner, "_ensure_local_model_mode", lambda *a, **k: {"ok": True})
    monkeypatch.setattr(runner, "_sweep_orphan_flags", lambda _: None)
    monkeypatch.setattr(runner, "_reset_stale_qsleep_progress", lambda _: None)
    monkeypatch.setattr(runner, "_precision_job", lambda *a: [])
    states = []
    monkeypatch.setattr(runner, "_state", states.append)
    monkeypatch.setattr(runner, "_run_phase_with_retry", lambda *a, **k: ({"ok": True}, 0, []))
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "test")
    monkeypatch.setattr(runner, "_admitted_post", lambda *a: b'{"ok":true,"paused":true,"failed":0}')
    monkeypatch.setattr(runner, "_maintenance", lambda *a: pytest.fail("pause admitted later work"))
    runner.main()
    assert states[-1]["paused"] and "p1_metadata" not in states[-1]["done"]

def test_recovery_replays_observed_kill_time_when_book_publish_failed(tmp_path, monkeypatch):
    token = "1" * 32
    rec = record(token, body={
        "done": ["p1"], "progress": {"with_qsleep": True, "completed_clusters": 1,
                                    "last_completed_at": 995},
        "calibration": {"fresh_seconds": 20}}, stamp=1000)
    atomic_write_json(tmp_path / "qnight_pass_results" / (token + ".json"), rec)
    original = qa.save_book
    monkeypatch.setattr(qa, "save_book", lambda *a: (_ for _ in ()).throw(OSError("book unavailable")))
    with pytest.raises(OSError):
        qa.account(tmp_path, qa.load_book(tmp_path), token, rec, "timeout", True, 1100,
                   source="pass_checkpoint", run_error="kick_timeout")
    terminal_path = tmp_path / "qnight_pass_results" / (token + ".terminal.json")
    terminal_before = terminal_path.read_bytes()
    monkeypatch.setattr(qa, "save_book", original)
    monkeypatch.setattr(qa, "owner_state", lambda *a, **k: False)
    book = qa.load_book(tmp_path)
    recovered = qa.sweep(tmp_path, book, lambda _: None)
    assert recovered[0]["outcome"] == "failed", "do not recompute freshness at earlier checkpoint time"
    assert recovered[0]["accounted_at"] == 1100
    assert book["counts"]["interruptions"] == 0
    assert terminal_path.read_bytes() == terminal_before, "observed terminal is immutable evidence"
    assert qa.sweep(tmp_path, qa.load_book(tmp_path), lambda _: None) == []


def test_orphan_final_has_no_fabricated_zero_closing_measurement(tmp_path, monkeypatch):
    token = "2" * 32
    rec = record(token, final=True, body={
        "ok": True, "incomplete": True, "outcome": "budget_exhausted", "done": ["p1"],
        "progress": {"with_qsleep": False, "completed_phases": 1,
                     "phase_completion_in_slice": True}}, stamp=1000)
    atomic_write_json(tmp_path / "qnight_pass_results" / (token + ".json"), rec)
    monkeypatch.setattr(qa, "owner_state", lambda *a, **k: False)
    found = qa.sweep(tmp_path, qa.load_book(tmp_path), lambda _: None)
    assert found[0]["closing_seconds"] is None, "sweep did not observe the process exit time"

def test_recovery_replays_terminal_even_without_runner_checkpoint(tmp_path, monkeypatch):
    token = "3" * 32
    original = qa.save_book
    def interrupted(*args):
        raise OSError("crash after terminal")
    monkeypatch.setattr(qa, "save_book", interrupted)
    with pytest.raises(OSError):
        qa.account(tmp_path, qa.load_book(tmp_path), token, {}, 1, True, 1100,
                   source="unavailable", run_id="orphan", stderr="child failed")
    monkeypatch.setattr(qa, "save_book", original)
    book = qa.load_book(tmp_path)
    assert qa.sweep(tmp_path, book, lambda _: None)[0]["cause"] == "crash"
    assert book["applied"][token]["run_id"] == "orphan"


def test_defer_without_final_never_schedules_post_from_checkpoint(tmp_path):
    token = "4" * 32
    rec = record(token, body={"done": ["p1"], "current": "p2"})
    book = qa.load_book(tmp_path)
    item = qa.account(tmp_path, book, token, rec, 75, False, 1200, source="pass_checkpoint")
    assert item["outcome"] == "deferred_phase" and book["counts"]["deferrals"] == 1
    assert not book["debt"]


def test_pending_orphan_defers_post_until_next_cycle(resident, monkeypatch):
    token = "5" * 32
    rec = record(token, final=True, body={"ok": True, "done": ["p1"],
                                         "state_publication": {"pending": True}})
    atomic_write_json(resident.LED / "qnight_pass_results" / (token + ".json"), rec)
    monkeypatch.setattr(qa, "owner_state", lambda *a, **k: False)
    calls = []
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: calls.append(1) or True)
    assert resident._recover_passes() == "deferred(state_publication)"
    assert calls == [] and token in qa.load_book(resident.LED)["debt"]
    assert resident._recover_passes() is None
    assert calls == [1] and not qa.load_book(resident.LED)["debt"]
