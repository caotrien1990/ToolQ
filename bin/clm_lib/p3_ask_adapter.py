"""Trusted in-process async ask adapter; HTTP payloads cannot install callbacks."""
from __future__ import annotations

import asyncio
import inspect
import math
from dataclasses import dataclass
from typing import Any

from clm_lib.p3_candidates import adaptive_stage, ask_background


@dataclass(frozen=True)
class AskAdapter:
    url: str
    steps: tuple
    stage: str = "S0"
    telemetry: Any = None
    p99_limits_ms: Any = None


def run(adapter: AskAdapter, body: dict[str, Any], admission):
    if adapter.stage not in ("S0", "S1", "S2"):
        raise ValueError("P3_ASK_STAGE_INVALID")
    if not adapter.steps or any(not isinstance(step, tuple) or len(step) != 2 or
            not inspect.iscoroutinefunction(step[1]) for step in adapter.steps):
        raise ValueError("P3_ASK_COOPERATIVE_ASYNC_REQUIRED")
    # Never run a nested event loop or create an untracked background worker.
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise ValueError("P3_ASK_SYNC_CALLER_REQUIRED")
    decision = adaptive_stage(adapter.stage, adapter.telemetry,
                              p99_limits_ms=adapter.p99_limits_ms)
    ticket = admission.acquire("ask")
    try:
        remaining = ticket.remaining()
        if type(remaining) not in (int, float) or not math.isfinite(remaining) or remaining <= 0:
            return {"ok": True, "state": "degraded", "reason": "admission_budget_exhausted"}
        def bind(operation):
            async def call(outputs, cap):
                return await operation(dict(body), outputs, cap)
            return call
        result = asyncio.run(ask_background(adapter.url,
            [(name, bind(operation)) for name, operation in adapter.steps],
            stage=decision["stage"], total_s=remaining))
        return {**result, "result": "p3_background", "adaptive": decision}
    finally:
        ticket.release()