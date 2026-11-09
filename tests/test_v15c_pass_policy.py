"""WHY: wall kills cannot turn completed work into failure or grant another slice."""
import pytest

from clm_lib.qnight_pass import Budget, calibration, classify, count_transition


def test_spawn_setup_is_charged_once_and_wall_changes_cannot_extend_slice():
    budget = Budget({"QNIGHT_PASS_SPAWNED_AT": "1000"}, 1300, 500, reserve=900)
    assert budget.left(500) == 20400
    assert budget.left(19000) == 1900
    assert not budget.admits(7200, 19000)


@pytest.mark.parametrize("env", [{"QNIGHT_PASS_BUDGET_SEC": "nan"},
                                 {"QNIGHT_PASS_BUDGET_SEC": "inf"},
                                 {"QNIGHT_PASS_SPAWNED_AT": "nan"}])
def test_invalid_clock_input_fails_loud(env):
    with pytest.raises(ValueError):
        Budget(env, 1000, 10)


def final(**summary):
    return {"final": True, "summary": summary}


def test_budget_sealed_before_close_wins_a_later_kill():
    record = final(ok=True, incomplete=True, outcome="budget_exhausted",
                   progress={"with_qsleep": True, "admission_window_s": 3000,
                             "cluster_median_s": 500, "completed_clusters": 4,
                             "completion_in_later_half": True})
    assert classify(record, "timeout", killed=True) == ("budget_exhausted", "budget")
    record["summary"]["paused"] = True
    assert classify(record, "timeout", killed=True)[0] == "interrupted_paused"


def test_actual_errors_win_over_budget_but_writer_wait_does_not():
    record = final(incomplete=True, outcome="budget_exhausted",
                   progress={"completed_phases": 1, "phase_completion_in_slice": True},
                   results={"p2": {"error_name": "WRITER_BUSY", "deferred": True}})
    assert classify(record, 0)[0] == "budget_exhausted"
    record["summary"]["results"]["p1"] = {"error_name": "JSON_INVALID"}
    assert classify(record, 0) == ("failed", "error")


def test_heartbeat_is_not_progress_and_legacy_final_remains_readable():
    record = {"final": False, "evidence": {"heartbeat_at": "now"}}
    assert classify(record, "timeout", killed=True) == ("failed", "freshness")
    assert classify(record, "timeout", killed=True, completion_age=80,
                    fresh_seconds=100)[0] == "interrupted_progressing"
    assert classify({"summary": {"ok": True}}, 0)[0] == "completed"
    assert classify({}, 75)[0] == "deferred_phase"


def test_tiny_admission_window_requires_one_completion_not_late_half():
    record = final(incomplete=True, outcome="budget_exhausted",
                   progress={"with_qsleep": True, "admission_window_s": 20,
                             "cluster_median_s": 500, "completed_clusters": 1})
    assert classify(record, 0)[0] == "budget_exhausted"
    record["summary"]["progress"]["completed_clusters"] = 0
    assert classify(record, 0)[0] == "stalled_unhealthy"


def test_leaky_counters_alarm_only_on_crossing_and_freshness_failure_is_neutral():
    counts, alarm = count_transition({"interruptions": 2, "deferrals": 2},
                                     "interrupted_progressing", "freshness")
    assert counts == {"interruptions": 3, "deferrals": 2} and alarm == ["interruptions"]
    counts, alarm = count_transition(counts, "interrupted_progressing", "freshness")
    assert counts["interruptions"] == 4 and not alarm
    assert count_transition(counts, "failed", "freshness")[0] == counts
    assert count_transition(counts, "budget_exhausted", "budget")[0] == {
        "interruptions": 3, "deferrals": 1}


def test_calibration_small_sample_uses_conservative_floor_without_hiding_drift():
    small = calibration([100] * 5, [720, 900], [{"seconds": 300, "censored": True}])
    assert small["provisional"] and small["cluster_median_s"] == 488
    assert small["drift_alert"], "clamping the small sample must not hide backend speed changes"
    assert small["close_seconds"] == 900
    assert not small["writer_wait_identified"] and small["writer_wait_s"] == 600
    known = calibration([400] * 250, [610], [{"seconds": 220, "censored": False}] * 20)
    assert known["writer_wait_identified"] and known["writer_wait_s"] == 220
