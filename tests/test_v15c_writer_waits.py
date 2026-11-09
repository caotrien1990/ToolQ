"""WHY: contention waiting must be bounded once and recorded as censored evidence."""
import json

import pytest

from clm_lib.qnight_pass import Frame, calibration
from test_qnight_writer_admission import runner  # noqa: F401


def frame(runner, monkeypatch):
    result = Frame({}, 1000, 0)
    result.metrics["inprocess_wait_s"] = 120.
    result.metrics["writer_wait_s"] = 120.
    monkeypatch.setattr(runner, "_PASS_FRAME", result)
    monkeypatch.setattr(runner, "_checkpoint_pass", lambda _: None)
    monkeypatch.setattr(runner, "_runner_state", lambda: {})
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    return result


@pytest.mark.parametrize("release,censored", [(15., False), (999., True)])
def test_inprocess_wait_records_each_episode_and_respects_cap(runner, monkeypatch, release, censored):
    active = frame(runner, monkeypatch)
    monkeypatch.setattr(runner, "_qc_other_job_running",
                        lambda *a, **k: "folder_watcher" if runner.test_clock[0] < release else None)
    result = runner._wait_inprocess("qsleep")
    assert bool(result) == censored
    assert runner.test_clock[0] == min(120., release)
    events = active.wait_events
    assert len(events) == 1 and events[0]["censored"] is censored
    assert events[0]["seconds"] == min(120., release)
    totals = active.evidence({})["writer_wait_by_phase"]["qsleep"]
    assert totals["wait_count"] == 1 and totals["wait_seconds"] > 0


def test_inprocess_wait_never_borrows_next_phase_budget(runner, monkeypatch):
    active = frame(runner, monkeypatch)
    active.budget.soft = 7
    monkeypatch.setattr(runner, "_qc_other_job_running", lambda *a, **k: "folder_watcher")
    assert runner._wait_inprocess("p5_embed")["deferred"]
    assert runner.test_clock[0] == 7 and active.wait_events[0]["censored"]


def test_subprocess_release_is_measured_without_an_extra_wait(runner, monkeypatch):
    active = frame(runner, monkeypatch)
    calls = []
    def child(*a, **k):
        calls.append(1)
        return json.dumps({"ok": False, "skipped": "job_running:folder_watcher"}) if len(calls) == 1 else '{"ok":true}'
    monkeypatch.setattr(runner, "_run_with_watchdog", child)
    monkeypatch.setattr(runner, "_qc_other_job_running",
                        lambda *a, **k: "folder_watcher" if runner.test_clock[0] < 15 else None)
    result, _, _ = runner._run_phase_with_retry([], "metadata", "p1_metadata", lambda _: None, 100)
    assert json.loads(result)["ok"] and calls == [1, 1]
    assert active.wait_events == [{"seconds": 15., "censored": False, "phase": "p1_metadata",
                                  "reason": "job_running:folder_watcher", "lane": "subprocess"}]


def test_censored_sample_cannot_confirm_truncated_300_second_p95():
    result = calibration([], [], [{"seconds": 300, "censored": True}] * 20)
    assert result["writer_wait_s"] == 600 and not result["writer_wait_identified"]


def test_admission_precedes_apply_and_uncertain_post_is_not_retried(runner, monkeypatch):
    frame(runner, monkeypatch)
    posts = []
    monkeypatch.setattr(runner, "_qc_other_job_running",
                        lambda *a, **k: "folder_watcher" if runner.test_clock[0] < 10 else None)
    def post(*args):
        posts.append((runner.test_clock[0], args))
        raise TimeoutError("outcome unknown")
    monkeypatch.setattr(runner, "_ka_post", post)
    with pytest.raises(TimeoutError, match="outcome unknown"):
        runner._admitted_post("p2_apply", "/unused", b"{}", 100)
    assert len(posts) == 1 and posts[0][0] == 10


def test_closing_mutation_gets_only_remaining_reserve_and_one_post(runner, monkeypatch):
    active = frame(runner, monkeypatch)
    active.budget.soft = 10.
    active.sealed = {"outcome": "budget_exhausted"}
    active.close_started = 10.
    runner.test_clock[0] = 585.
    seen = []
    monkeypatch.setattr(runner, "_ka_post", lambda url, body, timeout: seen.append(timeout) or b'{"ok":true,"failed":0}')
    assert json.loads(runner._admitted_post("redistill_apply", "/mock", b"{}", 900))["ok"]
    assert seen == [25.]
    runner.test_clock[0] = 611.
    deferred = runner._parse_apply_result(runner._admitted_post("redistill_apply", "/mock", b"{}", 900).decode("utf8"))
    assert runner._apply_result_deferred(deferred) and seen == [25.]


def test_exhausted_admission_before_apply_is_not_an_apply_failure(runner, monkeypatch):
    frame(runner, monkeypatch)
    monkeypatch.setattr(runner, "_qc_other_job_running", lambda *a, **k: "folder_watcher")
    monkeypatch.setattr(runner, "_ka_post", lambda *a: pytest.fail("busy writer must not submit"))
    result = runner._parse_apply_result(runner._admitted_post("p1_apply", "/mock", b"{}", 900).decode("utf8"))
    assert runner._apply_result_deferred(result)
