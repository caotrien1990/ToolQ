"""Opt-in P3 caller boundary. No queues, DB discovery, model loading or flag writes."""
from __future__ import annotations

import os
from typing import Any, Callable, Mapping


def enabled(name: str) -> bool:
    return os.environ.get("CLM_P3_" + name, "0") == "1"


def deferred(reason: str) -> dict[str, Any]:
    return {"status": "DEFERRED", "executed": False, "reason": reason}


def distill_candidate(source, judge):
    if not enabled("DISTILL"):
        return deferred("feature_disabled")
    from clm_lib.p3_distill import distill
    return distill(source, judge)


def delta_candidate(before, after, **counters):
    if not enabled("DELTA"):
        return deferred("feature_disabled")
    from clm_lib.p3_delta import summarize
    return summarize(before, after, **counters)


async def background_candidate(url, steps, **budget):
    if not enabled("BACKGROUND"):
        return deferred("feature_disabled")
    from clm_lib.p3_background import run_local
    return await run_local(url, steps, **budget)


def adaptive_candidate(stage, telemetry, **policy):
    if not enabled("ADAPTIVE"):
        return {"stage": stage, "status": "unknown", "reason": "feature_disabled"}
    from clm_lib.p3_adaptive import choose
    return choose(stage, telemetry, **policy)


def scheduled_snapshot(*, acquire_window=None,
                       build: Callable[[], tuple[Mapping[str, Any], dict[str, Any]]] | None = None,
                       publish: Callable[[Mapping[str, Any]], None] | None = None,
                       p5_active=None, scheduled=False):
    if scheduled is not True:
        return deferred("scheduled_only")
    if p5_active is not False:
        return deferred("p5_active_or_unknown")
    if acquire_window is None:
        return deferred("exclusive_writer_coordinator_unavailable")
    if not enabled("SNAPSHOT"):
        return deferred("feature_disabled")
    if not callable(build) or not callable(publish):
        return deferred("snapshot_callbacks_unavailable")
    from clm_lib.ret_ui_snapshot_gate import run_scheduled_snapshot
    from clm_lib.snapshot_artifact import envelope
    def construct():
        payload, metadata = build()
        return envelope(payload, **metadata)
    return run_scheduled_snapshot(acquire_window, construct, publish)
async def owned_ask_background(url, steps, *, stage="S0", deadline):
    """Owned P3 entry (CLM_ASK_P3_CONTRACT). Same BACKGROUND gate as legacy.

    The contract flag is checked by the adapter; this entry only forwards to
    run_owned_local so the receipt deadline reaches every layer unchanged.
    """
    if not enabled("BACKGROUND"):
        return deferred("feature_disabled")
    from clm_lib.p3_background import run_owned_local
    return await run_owned_local(url, steps, stage=stage, deadline=deadline)
