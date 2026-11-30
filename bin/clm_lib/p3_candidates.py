"""Explicit P3 candidate API for production callers; flag-off by default.

No runtime worker is registered. Callers supply evidence, callbacks and owned paths.
Existing live distill/ask/qnight loops remain legacy until separately wired.
"""
from __future__ import annotations

from clm_lib import p3_hooks


def distill_preview(turn, judge):
    source = turn.user_prompt if (turn.source_type or "").lower() == "file" else turn.assistant_response
    return p3_hooks.distill_candidate(source, judge)


def qnight_checkpoint(before, after, **counters):
    return p3_hooks.delta_candidate(before, after, **counters)


async def ask_background(url, steps, **budget):
    return await p3_hooks.background_candidate(url, steps, **budget)


def adaptive_stage(stage, telemetry, **policy):
    return p3_hooks.adaptive_candidate(stage, telemetry, **policy)


def freeze_cohort(path, *, owner_root, **metadata):
    if not p3_hooks.enabled("FREEZE"):
        return p3_hooks.deferred("feature_disabled")
    if path.resolve().parent != owner_root.resolve(strict=True):
        raise ValueError("P3_FREEZE_OWNER_PATH_MISMATCH")
    from clm_lib.p3_freeze import freeze
    return freeze(path, **metadata)


def cohort_metrics(conn, cohort):
    if not p3_hooks.enabled("COHORT"):
        return p3_hooks.deferred("feature_disabled")
    from clm_lib.metrics_cohort import measure
    return measure(conn, cohort)
async def owned_ask_background(url, steps, **kw):
    return await p3_hooks.owned_ask_background(url, steps, **kw)