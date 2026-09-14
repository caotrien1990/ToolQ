from dataclasses import replace

import pytest
from p3_adaptive import Telemetry, choose

LIMITS: dict[str, float] = {"S0": 10000, "S1": 6000, "S2": 4000}


def sample(stage="S0", days=3, p95=1000):
    return Telemetry(p95, days, 30, 10, True, p95 + 100, False, 1, stage)


@pytest.mark.parametrize("stage,days,p95,expected", [
    ("S0", 1, 1000, "S0"), ("S0", 3, 1000, "S1"),
    ("S1", 3, 2999, "S2"), ("S2", 3, 3000, "S1"), ("S1", 3, 5000, "S0")])
def test_single_step_and_three_day_evidence(stage, days, p95, expected):
    assert choose(stage, sample(stage, days, p95), p99_limits_ms=LIMITS)["stage"] == expected


@pytest.mark.parametrize("telemetry", [None, Telemetry(float("nan"), 3, 30, 0, True),
    Telemetry(1, 3, 29, 0, True), Telemetry(1, 3, 30, 301, True)])
def test_unknown_cannot_upgrade(telemetry):
    assert choose("S0", telemetry) == {
        "stage": "S0", "status": "unknown", "reason": "telemetry_unqualified"}


def test_ann_failure_downgrades():
    assert choose("S2", replace(sample("S2"), ann_ready=False, age_seconds=999))["stage"] == "S0"


@pytest.mark.parametrize("field,value", [
    ("p99_ms", None), ("p99_ms", float("nan")), ("p99_ms", 1),
    ("pressure", None), ("days_since_upgrade", None),
    ("days_since_upgrade", True), ("measured_stage", "S0")])
def test_incomplete_or_wrong_stage_evidence_cannot_upgrade(field, value):
    result = choose("S1", replace(sample("S1"), **{field: value}), p99_limits_ms=LIMITS)
    assert result["stage"] == "S1" and result["status"] == "unknown"


def test_same_evidence_cannot_jump_two_stages():
    t = sample()
    assert choose("S0", t, p99_limits_ms=LIMITS)["stage"] == "S1"
    assert choose("S1", t, p99_limits_ms=LIMITS)["status"] == "unknown"
    result = choose("S1", replace(sample("S1"), days_since_upgrade=0.999), p99_limits_ms=LIMITS)
    assert result["stage"] == "S1" and result["reason"] == "upgrade_cooldown"


def test_tail_regression_and_pressure_override_upgrade():
    result = choose("S1", replace(sample("S1"), p99_ms=6001), p99_limits_ms=LIMITS)
    assert result["stage"] == "S0" and result["reason"] == "p99_regression"
    result = choose("S2", replace(sample("S2"), pressure=True, age_seconds=999))
    assert result["stage"] == "S1" and result["reason"] == "resource_pressure"


def test_unconfigured_tail_budget_is_not_guessed():
    assert choose("S0", sample())["status"] == "unknown"
