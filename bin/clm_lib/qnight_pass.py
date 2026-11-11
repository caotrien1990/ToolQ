"""Pass scheduling policy. Durations are monotonic; evidence timestamps persist in UTC."""
from __future__ import annotations

import math
import statistics


DEFER_ERRORS = {"WRITER_BUSY", "MODEL_LOADING", "MODEL_UNAVAILABLE", "REVIEW_INGEST_DEADLINE"}


def deferred(payload):
    return (payload.get("deferred") is True
            or payload.get("error_name") in DEFER_ERRORS
            or str(payload.get("reason") or "").startswith(("DISK_PRESSURE", "BOOT_WRITER_STAGGER")))


def failure_evidence(summary):
    if summary.get("failed_phases"):
        return True
    units = [summary, *(v for v in (summary.get("results") or {}).values() if isinstance(v, dict) and not v.get("carried_from_pass"))]
    return any(unit.get("error_name") and not deferred(unit) for unit in units)


def useful_progress(summary):
    progress = summary.get("progress", {})
    window = max(0., float(progress.get("admission_window_s", 0)))
    if not progress.get("with_qsleep") or window == 0:
        return int(progress.get("completed_phases", 0)) > 0 and bool(progress.get("phase_completion_in_slice"))
    period = max(1., float(progress.get("cluster_median_s", 488)))
    floor = max(1., min(5., window / period * .25))
    enough = int(progress.get("completed_clusters", 0)) >= floor
    recent = window < 2 * period or bool(progress.get("completion_in_later_half"))
    return enough and recent


def classify(record, code, *, killed=False, completion_age=None, fresh_seconds: float = 0.):
    """Return class and assignment rule. The rule drives durable counter transitions."""
    is_final = bool(record) and record.get("final") is not False
    summary = (record.get("summary") if is_final else record.get("evidence")) if record else {}
    summary = summary if isinstance(summary, dict) else {}
    if summary.get("error") == "qnight_already_running":
        return "collision", "already_running"
    if failure_evidence(summary):
        return "failed", "error"
    if summary.get("paused") is True:
        return "interrupted_paused", "pause"
    if (is_final and record.get("final") is True and summary.get("incomplete") is True
            and summary.get("outcome") in ("budget_exhausted", "stalled_unhealthy")):
        return ("budget_exhausted" if useful_progress(summary) else "stalled_unhealthy"), "budget"
    if killed:
        fresh = completion_age is not None and 0 <= completion_age <= fresh_seconds
        return ("interrupted_progressing" if fresh else "failed"), "freshness"
    phase_defer = summary.get("deferred_phases")
    if code == 75 and (not is_final or (isinstance(phase_defer, list) and bool(phase_defer))):
        return "deferred_phase", "defer"
    if code == 0 and summary.get("ok") is True and is_final:
        return "completed", "completed"
    return "failed", "fallback"


def count_transition(counts, outcome, rule):
    counts = dict(counts)
    alarm = []
    for key, increase, decrease in (
        ("interruptions", outcome == "interrupted_progressing", outcome in ("completed", "budget_exhausted")),
        ("deferrals", outcome == "deferred_phase",
         outcome in ("completed", "budget_exhausted", "stalled_unhealthy")
         or (outcome == "failed" and rule != "freshness")),
    ):
        old = int(counts.get(key, 0))
        new = max(0, old + int(increase) - int(decrease))
        counts[key] = new
        if old < 3 <= new:
            alarm.append(key)
    return counts, alarm


def percentile(values, quantile):
    values = sorted(float(v) for v in values if math.isfinite(v) and v >= 0)
    return values[max(0, math.ceil(quantile * len(values)) - 1)] if values else None


def calibration(gaps, close_seconds, waits, *, markers=None):
    """Waits carry duration/censored; Kaplan-Meier keeps exhausted waits censored."""
    raw_median = median = statistics.median(gaps) if gaps else 488.
    fresh = percentile(gaps, .95) or 1696.27
    provisional = (markers if markers is not None else len(gaps) + 1) < 200
    if provisional:
        median = max(488., median)
        fresh = max(1696.27, fresh)
    closing = max(600., percentile(close_seconds, .95) or 0.)
    survival, at_risk = 1., len(waits)
    waiting = None
    for duration in sorted({float(x["seconds"]) for x in waits}):
        group = [x for x in waits if float(x["seconds"]) == duration]
        events = sum(not x["censored"] for x in group)
        survival *= 1 - events / at_risk
        if survival <= .05:
            waiting = duration
            break
        at_risk -= len(group)
    # An unidentifiable p95 is explicit right-censoring, bounded by the policy cap.
    wait_cap = min(600., max(120., waiting if waiting is not None else 600.))
    return dict(cluster_median_s=median, fresh_seconds=max(median, fresh), close_seconds=closing,
                provisional=provisional, closing_observed=bool(close_seconds),
                writer_wait_s=wait_cap, writer_wait_identified=waiting is not None,
                drift_alert=raw_median > 2 * 488 or raw_median < 488 / 2)


class Budget:
    def __init__(self, env, wall, mono, *, hard=21600., reserve=600.):
        stamp = float(env.get("QNIGHT_PASS_SPAWNED_AT") or wall)
        if not math.isfinite(stamp):
            raise ValueError("INVALID_PASS_SPAWN_EPOCH")
        cap = float(env.get("QNIGHT_PASS_BUDGET_SEC") or hard)
        if not all(math.isfinite(v) and v >= 0 for v in (cap, hard, reserve)):
            raise ValueError("INVALID_PASS_BUDGET")
        origin = env.get("QNIGHT_PASS_SPAWNED_MONO")
        # Monotonic is system-wide on supported Windows/Python. Older parents only
        # supply a UTC stamp, so retain their setup charge during rolling upgrades.
        self.origin = float(origin) if origin is not None else mono - max(0., wall - stamp)
        if not math.isfinite(self.origin) or self.origin > mono:
            raise ValueError("INVALID_PASS_SPAWN_MONO")
        self.reserve = max(600., reserve)
        self.soft = max(0., min(cap, hard - self.reserve))

    def left(self, mono):
        return max(0., self.soft - (mono - self.origin))

    def admits(self, seconds, mono):
        return math.isfinite(seconds) and seconds > 0 and seconds <= self.left(mono)


class Frame:
    """One invocation; inherited results and heartbeat never manufacture progress."""
    def __init__(self, env, wall, mono, metrics=None):
        self.metrics = metrics or calibration([], [], [])
        self.budget = Budget(env, wall, mono, reserve=self.metrics["close_seconds"])
        self.spawn_epoch = float(env.get("QNIGHT_PASS_SPAWNED_AT") or wall)
        self.completed = {}
        self.cluster_times = []
        self.qsleep_start = None
        self.kick_timeout = 7200.
        self.wait_events = []
        self.sealed = None
        self.failed_phases = []
        self.error_name = None
        self.owner_key = None
        self.p5_only = False
        self.close_started: float | None = None
    def epoch(self, mono):
        return self.spawn_epoch + mono - self.budget.origin

    def observe(self, state, mono):
        current = str(state.get("current") or "")
        if not current.endswith(":done"):
            return
        name = current.removesuffix(":done")
        result = (state.get("results") or {}).get(name, {})
        if (not isinstance(result, dict) or result.get("carried_from_pass")
                or deferred(result)
                or result.get("error") or result.get("error_name")
                or result.get("ok") is False):
            return
        if name == "p5_embed" and int(result.get("inserted") or 0) <= 0:
            return
        self.completed.setdefault(name, self.epoch(mono))

    def begin_qsleep(self, mono, timeout):
        self.qsleep_start = mono
        self.kick_timeout = timeout

    def cluster_completed(self, mono):
        self.cluster_times.append(mono)

    def progress(self):
        start = self.qsleep_start
        endpoint = self.budget.origin + self.budget.soft - self.kick_timeout
        window = max(0., endpoint - start) if start is not None else 0.
        late = bool(start is not None and any(start + window / 2 <= t <= endpoint for t in self.cluster_times))
        completions = [*self.completed.values(), *(self.epoch(t) for t in self.cluster_times)]
        return dict(with_qsleep=start is not None, admission_window_s=window,
                    cluster_median_s=self.metrics["cluster_median_s"],
                    completed_clusters=len(self.cluster_times),
                    completion_in_later_half=late, completed_phases=len(self.completed),
                    phase_completion_in_slice=bool(self.completed),
                    phase_gaps=[b-a for a,b in zip([self.spawn_epoch, *self.completed.values()],
                                                   self.completed.values()) if b > a],
                    last_completed_at=max(completions) if completions else None)

    def evidence(self, state):
        result = dict(state)
        for phase in state.get("failed_phases") or []:
            if phase not in self.failed_phases:
                self.failed_phases.append(phase)
        if state.get("error_name") and not deferred(state):
            self.error_name = state["error_name"]
        if self.failed_phases:
            result["failed_phases"] = list(self.failed_phases)
        if self.error_name:
            result["error_name"] = self.error_name
        result["owner_key"] = self.owner_key
        result["p5_only"] = self.p5_only
        result["progress"] = self.progress()
        result["calibration"] = dict(self.metrics)
        result["wait_events"] = list(self.wait_events)
        phases = {}
        for event in self.wait_events:
            total = phases.setdefault(event["phase"], {"wait_count": 0, "wait_seconds": 0.})
            total["wait_count"] += 1
            total["wait_seconds"] += event["seconds"]
            total["defer_reason"] = event["reason"]
        result["writer_wait_by_phase"] = phases
        return result
