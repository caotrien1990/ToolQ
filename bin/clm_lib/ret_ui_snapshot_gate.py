"""Scheduled RET-UI snapshot harness, isolated only.

No live coordinator is installed here. The caller must supply an exclusive
window that closes admission for ALL writers and stays held until __exit__.
A dead PID, a quiet WAL or a stale heartbeat is never an exclusive window.
build/publish are injected so importing or testing this file cannot open a DB.
publish must atomically replace the artifact; exceptions propagate to the job.
"""
from __future__ import annotations

import math
import time
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class WindowProof:
    owner: str
    lease_id: str
    admission_closed: bool
    active_writers: int | None
    observed_at: float
    still_owned: Callable[[], bool]


def _blocked(proof: WindowProof, now: float) -> str | None:
    if not proof.owner.strip() or not proof.lease_id.strip():
        return "writer_window_identity_unknown"
    if proof.admission_closed is not True:
        return "writer_admission_open"
    if type(proof.active_writers) is not int:
        return "writer_count_unknown"
    if proof.active_writers != 0:
        return "writers_active"
    if not math.isfinite(now) or not math.isfinite(proof.observed_at):
        return "writer_observation_unknown"
    if not 0 <= now - proof.observed_at <= 30:
        return "writer_observation_stale"
    if proof.still_owned() is not True:
        return "writer_window_not_owned"
    return None


def run_scheduled_snapshot(
    acquire_window: Callable[[], AbstractContextManager[WindowProof]] | None,
    build: Callable[[], Mapping[str, Any]],
    publish: Callable[[Mapping[str, Any]], None],
    *,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """Run only within the supplied coordinator's exclusive window.

    A missing production adapter is an explicit DEFERRED outcome, not a
    permissive fallback. Observation age is checked on entry; the held lease,
    not a cached idle sample, guards construction and publication afterwards.
    """
    if acquire_window is None:
        return {"status": "DEFERRED", "executed": False,
                "reason": "exclusive_writer_coordinator_unavailable"}
    with acquire_window() as proof:
        reason = _blocked(proof, clock())
        if reason:
            return {"status": "DEFERRED", "executed": False, "reason": reason}
        artifact = build()
        if artifact.get("measurement_contract") != "S2.3-R5":
            raise ValueError("SNAPSHOT_CONTRACT_INVALID")
        # Never replace good data with a snapshot whose window was lost.
        if proof.still_owned() is not True:
            raise RuntimeError("SNAPSHOT_WINDOW_LOST")
        publish(artifact)
        return {"status": "SNAPSHOT_PUBLISHED", "executed": True,
                "measurement_contract": "S2.3-R5"}
