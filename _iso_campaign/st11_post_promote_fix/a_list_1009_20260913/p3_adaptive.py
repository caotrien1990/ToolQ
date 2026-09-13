"""P3-RETRIEVAL-ADAPT isolated hysteresis; no live flags/state writes."""
from __future__ import annotations
import math
from dataclasses import dataclass

@dataclass(frozen=True)
class Telemetry:
    p95_ms: float
    stable_days: float
    samples: int
    age_seconds: float
    ann_ready: bool

def choose(stage: str, t: Telemetry | None) -> dict[str,str]:
    current=stage if stage in ("S0","S1","S2") else "S0"
    if t is None or any(type(v) not in (int,float) or not math.isfinite(v) or v<0
                        for v in (t.p95_ms,t.stable_days,t.age_seconds)) or type(t.samples) is not int or t.samples<30 or t.age_seconds>300:
        return {"stage":current,"status":"unknown","reason":"telemetry_unqualified"}
    if t.ann_ready is not True:
        return {"stage":"S0","status":"degraded","reason":"ann_not_ready"}
    if current=="S2" and t.p95_ms>=3000:
        return {"stage":"S1","status":"degraded","reason":"p95_regression"}
    if current=="S1" and t.p95_ms>=5000:
        return {"stage":"S0","status":"degraded","reason":"p95_regression"}
    threshold=5000 if current=="S0" else 3000
    if current!="S2" and t.stable_days>=3 and t.p95_ms<threshold:
        return {"stage":"S1" if current=="S0" else "S2","status":"qualified","reason":"three_day_hysteresis"}
    return {"stage":current,"status":"held","reason":"hysteresis_hold"}
