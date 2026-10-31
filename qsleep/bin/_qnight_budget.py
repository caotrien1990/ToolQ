"""Pass-cap budget for one model call, shared by every QNight phase that calls a model.

clm_qtask_metadata and clm_qtask_dedup each carried a private copy of this arithmetic
and the copies drifted (measured 2026-09-23):

* metadata handed ``int(budget)`` to enrich_one. A sub-second remainder truncated to 0,
  enrich_one reads a non-positive timeout as "invalid" and substitutes 120s, so the
  LAST call of a pass could run a full 120s past the cap it was meant to respect.
* metadata filed a TimeoutError against a cap-derived deadline as a model error, so a
  pass that simply ran out of time reported MODEL_REQUEST_FAILURES and blamed the
  cluster. dedup had already learned (budget_contracts tests) that such a timeout is a
  cap stop BY CONSTRUCTION.

One function per question, so the two phases cannot disagree again.
"""
import math
import time


def call_budget(job, per_call):
    """Return ``(seconds, from_cap)`` for the next model call; ``seconds`` None = cap spent.

    ``seconds`` is a float and is never rounded: rounding down can reach 0, which the
    callee treats as "no timeout given" and replaces with its full default. ``from_cap``
    is True when the pass cap, not ``per_call``, set the budget -- a timeout against
    that deadline means the pass ran out of time, not that the model failed.
    A job without a cap (no ``_max_sec`` / ``_cap_started``) always gets ``per_call``.
    """
    per_call = float(per_call)
    max_sec = getattr(job, "_max_sec", 0)
    started = getattr(job, "_cap_started", None)
    if not max_sec or started is None:
        return per_call, False
    remaining = max_sec - (time.monotonic() - started)
    if not math.isfinite(remaining) or remaining <= 0:
        return None, True
    if remaining < per_call:
        return remaining, True
    return per_call, False


def cap_spent(job):
    """True once the pass cap clock has reached ``_max_sec`` (False for an uncapped job)."""
    max_sec = getattr(job, "_max_sec", 0)
    started = getattr(job, "_cap_started", None)
    return bool(max_sec) and started is not None and time.monotonic() - started >= max_sec


def is_timeout(exc):
    """A TimeoutError, or a URLError whose reason is one (how urllib wraps a socket timeout)."""
    return isinstance(exc, TimeoutError) or isinstance(getattr(exc, "reason", None), TimeoutError)


def stopped_by_cap(job, exc, from_cap):
    """Classify a failed model call: True = the pass cap ran out, not a model failure."""
    return is_timeout(exc) and (from_cap or cap_spent(job))
