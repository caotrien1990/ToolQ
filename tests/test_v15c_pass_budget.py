"""WHY: admission stops before a two-hour cluster; publication precedes closing I/O."""
import json
from types import SimpleNamespace
import time

import pytest

from clm_lib.qnight_pass import Frame, classify
from test_v15c_qnight_retry import runner  # noqa: F401


@pytest.fixture
def pass_runner(runner, tmp_path, monkeypatch):
    clock = [0.]
    monkeypatch.setattr(runner, "time", SimpleNamespace(
        monotonic=lambda: clock[0], time=lambda: 1000 + clock[0],
        strftime=time.strftime))
    monkeypatch.setenv("QNIGHT_PASS_TOKEN", "a" * 32)
    monkeypatch.setattr(runner, "_RUN_ID", "pass-a")
    monkeypatch.setattr(runner, "HOME", tmp_path)
    led = tmp_path / "qsleep/ledger"
    led.mkdir(parents=True)
    monkeypatch.setattr(runner, "LEDGER", led)
    monkeypatch.setattr(runner, "STATE", led / "qnight_state.json")
    frame = Frame({"QNIGHT_PASS_BUDGET_SEC": "8000"}, 1000., 0.)
    monkeypatch.setattr(runner, "_PASS_FRAME", frame)
    monkeypatch.setattr(runner, "_runner_state", lambda: {
        "run_id": "pass-a", "current": "qsleep", "done": ["p1_metadata"],
        "results": {"p1_metadata": {"ok": True}}, "failed_phases": []})
    monkeypatch.setattr(runner, "qpause_requested", lambda: False)
    monkeypatch.setattr(runner, "_runner_interactive_checkpoint", lambda: None)
    monkeypatch.setattr(runner, "_resolve_distill_env", lambda: (
        {"QSLEEP_KICK_TIMEOUT_SEC": "7200"}, "local", "fixture"))
    selection = {"groups": [{"raw_ids": [n], "zone": "Z"} for n in range(10)],
                 "eligible_groups_total": 10, "deferred_raw_total": 0,
                 "eligible_raw_total": 10, "eligible_by_zone": {"Z": 10},
                 "selected_by_zone": {"Z": 10}, "zone_quota_default": 1,
                 "zone_quotas": {}, "group_size": 1}
    monkeypatch.setattr(runner, "_select_qsleep_groups", lambda *a, **k: selection)
    return runner, frame, clock


def test_cluster_full_timeout_fits_and_final_exists_before_closing(pass_runner, monkeypatch):
    runner, frame, clock = pass_runner
    calls = []
    def capture(cmd, timeout, **kwargs):
        assert timeout == 7200, "audit timeout must not be shortened to fit the slice"
        assert clock[0] + timeout <= 8000
        clock[0] += 700
        calls.append(cmd)
        return 0, json.dumps({"ok": True, "approved": 1, "cluster_id": str(len(calls))}), "", None
    drains = []
    def drain(root):
        if drains:
            record = json.loads((runner.STATE.parent / "qnight_pass_results" / ("a"*32+".json")).read_text())
            assert record["final"] and record["summary"]["incomplete"]
            assert record["summary"]["outcome"] == "budget_exhausted"
            assert record["summary"]["done"] == ["p1_metadata", "qsleep"]
            assert not record["summary"].get("deferred_phases")
            assert classify(record, "timeout", killed=True)[0] == "budget_exhausted"
        drains.append(root)
        return {"ok": True}, {"ok": True}, False, None
    monkeypatch.setattr(runner, "_run_capture_tree", capture)
    monkeypatch.setattr(runner, "_drain_published_queues", drain)
    out = runner.run_qsleep_loop(500)
    assert len(calls) == 2 and len(drains) == 2
    assert out["groups_tried"] == 2 and out["remaining"] == 10
    assert frame.sealed and frame.sealed["progress"]["completed_clusters"] == 2
    frozen = (runner.STATE.parent / "qnight_pass_results" / ("a"*32+".json")).read_bytes()
    runner._emit_result(json.dumps({"ok": False, "error_name": "CLOSING_FAILED"}))
    assert (runner.STATE.parent / "qnight_pass_results" / ("a"*32+".json")).read_bytes() == frozen


def test_checkpoint_carries_identity_but_never_looks_like_a_final(pass_runner):
    runner, frame, clock = pass_runner
    frame.cluster_completed(20)
    clock[0] = 40
    runner._checkpoint_pass({"done": ["p1_metadata"], "current": "qsleep"})
    record = json.loads((runner.STATE.parent / "qnight_pass_results" / ("a"*32+".json")).read_text())
    assert record["final"] is False and "summary" not in record
    assert record["token"] == "a"*32 and record["run_id"] == "pass-a"
    assert record["evidence"]["progress"]["last_completed_at"] == 1020
    assert classify(record, 0)[0] == "failed", "checkpoint is evidence, never completion"


def test_pause_cannot_wash_previous_phase_failure():
    record = {"final": False, "evidence": {"paused": True, "failed_phases": ["p2"]}}
    assert classify(record, 0)[0] == "failed"


def test_completed_slice_of_p5_counts_only_when_inserted():
    frame = Frame({}, 1000, 0)
    frame.observe({"current": "p5_embed:done", "results": {
        "p5_embed": {"ok": True, "incomplete": True, "inserted": 25}}}, 10)
    assert frame.progress()["completed_phases"] == 1
