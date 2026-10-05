"""Cooperative post-channel budget; hard wall remains owned by retrieval_deadline."""
import time

from clm_lib import retrieval_deadline as wall


def budget_left(start):
    local = wall.budget_seconds() - (time.perf_counter() - start)
    return min(local, wall._WORKER_DEADLINE - time.monotonic()) if wall._WORKER_DEADLINE else local


def exhausted(start, trace, stage):
    left = budget_left(start)
    if left >= 0.5:
        return False
    trace.setdefault("deadline_events", []).append({
        "stage": stage, "event": "budget_skipped_postprocess",
        "action": "skipped", "budget_left_ms": round(left * 1000, 1),
    })
    trace["postprocess_budget_exhausted"] = True
    return True


def partial_hits(hit_lists, top_k, *, zones=None, subzones=None, class_filter=False):
    # Pre-policy candidates must never escape a zone/class boundary on timeout.
    if zones or subzones or class_filter:
        return []
    result, seen = [], set()
    for hits in hit_lists:
        for hit in hits:
            identity = hit.get("id")
            if identity is None or identity in seen:
                continue
            seen.add(identity)
            result.append(hit)
            if len(result) >= top_k:
                return result
    return result


def skipped_graph():
    return {"graph_status": "degraded", "graph_used": False,
            "graph_degraded_reason": "retrieval_budget_exhausted", "graph_hits": []}
