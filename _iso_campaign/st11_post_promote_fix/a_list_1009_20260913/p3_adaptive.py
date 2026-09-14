"""R7 adaptive policy on caller-supplied, stage-specific telemetry; no live writes."""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TypeGuard


@dataclass(frozen=True)
class Telemetry:
    p95_ms: float
    stable_days: float
    samples: int
    age_seconds: float
    ann_ready: bool
    p99_ms: float | None = None
    pressure: bool | None = None
    days_since_upgrade: float | None = None
    measured_stage: str | None = None


def _finite_nonnegative(value: object) -> TypeGuard[int | float]:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0


def choose(stage: str, t: Telemetry | None, *,
           p99_limits_ms: dict[str, float] | None = None) -> dict[str, str]:
    current = stage if stage in ("S0", "S1", "S2") else "S0"
    result = {"stage": current, "status": "unknown", "reason": "telemetry_unqualified"}
    if t is None:
        return result
    # Safety signals must work even if latency samples are stale or incomplete.
    if t.ann_ready is False:
        return {"stage": "S0", "status": "degraded", "reason": "ann_not_ready"}
    if t.pressure is True:
        return {"stage": "S1" if current == "S2" else "S0",
                "status": "degraded", "reason": "resource_pressure"}
    if (t.ann_ready is not True or
            any(not _finite_nonnegative(v) for v in
                (t.p95_ms, t.stable_days, t.age_seconds)) or
            type(t.samples) is not int or t.samples < 30 or t.age_seconds > 300):
        return result
    if current == "S2" and t.p95_ms >= 3000:
        return {"stage": "S1", "status": "degraded", "reason": "p95_regression"}
    if current == "S1" and t.p95_ms >= 5000:
        return {"stage": "S0", "status": "degraded", "reason": "p95_regression"}
    limit = (p99_limits_ms or {}).get(current)
    if (not _finite_nonnegative(limit) or limit == 0 or
            not _finite_nonnegative(t.p99_ms) or t.p99_ms < t.p95_ms or
            t.pressure is not False or t.measured_stage != current):
        return result
    if t.p99_ms > limit:
        return {"stage": "S1" if current == "S2" else "S0",
                "status": "degraded", "reason": "p99_regression"}
    threshold = 5000 if current == "S0" else 3000
    if current != "S2" and t.stable_days >= 3 and t.p95_ms < threshold:
        if not _finite_nonnegative(t.days_since_upgrade):
            return result
        if t.days_since_upgrade < 1:
            return {"stage": current, "status": "held", "reason": "upgrade_cooldown"}
        return {"stage": "S1" if current == "S0" else "S2",
                "status": "qualified", "reason": "three_day_hysteresis"}
    return {"stage": current, "status": "held", "reason": "hysteresis_hold"}
