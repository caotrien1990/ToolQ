"""Trusted in-process async ask adapter; HTTP payloads cannot install callbacks.

Two execution contracts (spec TOOLQ_P3_SEAM_CONVERGENCE_20261129):
- legacy (CLM_ASK_P3_CONTRACT off, the default): the original to_thread legs
  and remaining-based budget, byte-identical envelopes;
- owned (flag on): receipt-anchored absolute deadline (V1), dedicated
  per-request executor + TransportGuard (no default-executor wait at
  asyncio.run shutdown), exclusive local lease (V2), shared generation
  contract + shadow citation validation (V3). The flag is read PER CALL so a
  rollback needs no restart; an in-flight request keeps its snapshot until it
  drains (P3_ROLLBACK_DRAINING).
"""
from __future__ import annotations

import asyncio
import inspect
import json
import math
import os
import time
from dataclasses import dataclass
from typing import Any
from urllib import request as urlrequest

from clm_lib.p3_candidates import adaptive_stage, ask_background, owned_ask_background


@dataclass(frozen=True)
class AskAdapter:
    url: str
    steps: tuple
    stage: str = "S0"
    telemetry: Any = None
    p99_limits_ms: Any = None


def _contract_enabled() -> bool:
    # Same truthy/falsy sets as routes_read._env_flag (one policy, lazy import
    # to avoid the routes_read <-> adapter cycle). Read on EVERY call.
    from clm_lib.routes_read import _env_flag
    return _env_flag("CLM_ASK_P3_CONTRACT", False)


def _validate_adapter(adapter: AskAdapter) -> None:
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


def run(adapter: AskAdapter, body: dict[str, Any], admission, *, receipt: float | None = None,
        contract: bool | None = None):
    _validate_adapter(adapter)
    decision = adaptive_stage(adapter.stage, adapter.telemetry,
                              p99_limits_ms=adapter.p99_limits_ms)
    # R2-N03: the execution contract is an IMMUTABLE snapshot taken at handler
    # entry and passed down with the receipt. The adapter must NOT re-read the
    # flag mid-request: a flip OFF during pre-check would otherwise drop the
    # ON snapshot and run legacy on a fresh budget (half-seam). When the caller
    # does not pass a snapshot (direct/legacy callers) read once here.
    if contract is None:
        contract = _contract_enabled()
    if contract:
        return _run_owned(adapter, body, admission, decision, receipt)
    # F-04 (V4 rollback): flipping the flag OFF must not let a legacy request
    # bypass the fence while an old owned owner has not drained. The legacy
    # adapter targets the same single local slot; refuse fast instead of
    # posting a second concurrent generation.
    from clm_lib import p3_local_lease
    if p3_local_lease.busy(adapter.url):
        return {"ok": False, "state": "failed", "error_name": "ASK_LOCAL_BUSY",
                "error": "local generation lease held by another owner",
                "result": "p3_background", "adaptive": decision,
                "p3_rollback": "P3_ROLLBACK_DRAINING"}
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
        # R1-N06: a fence/rollback busy returned by the legacy llm leg must
        # surface as a TOP-LEVEL request failure (ok=false + ASK_LOCAL_BUSY),
        # not hide inside outputs.llm of a completed envelope. Other legacy
        # payloads are untouched.
        llm_out = (result.get("outputs") or {}).get("llm")
        if isinstance(llm_out, dict) and llm_out.get("error_name") == "ASK_LOCAL_BUSY":
            return {"ok": False, "state": "failed", "error_name": "ASK_LOCAL_BUSY",
                    "error": llm_out.get("error") or "local generation lease held by another owner",
                    "result": "p3_background", "adaptive": decision,
                    "p3_rollback": "P3_ROLLBACK_DRAINING"}
        return {**result, "result": "p3_background", "adaptive": decision}
    finally:
        ticket.release()


def _run_owned(adapter: AskAdapter, body: dict[str, Any], admission,
               decision: dict[str, Any], receipt: float | None):
    """Owned P3 request: ONE SeamRequest account, deferred admission release.

    D = receipt + min(stage_total_s, pool budget) (V1). Queue wait consumes D
    because acquire is given budget_sec = D - now; D exhausted before grant ->
    degraded WITHOUT acquiring. Release happens only after every submitted
    worker exited (INV-1); while residue lives the ticket keeps counting in
    the pool and the local lease keeps fencing cross-route POSTs (INV-2).
    """
    from clm_lib.p3_deadline import SeamRequest
    from clm_lib.stage_budget import get_budget
    stage = decision["stage"]
    budget = get_budget(stage)
    pool_budget = float(getattr(admission, "budget_sec", 600.0))
    rec = time.monotonic() if receipt is None else float(receipt)
    deadline = rec + min(budget.total_s, pool_budget)
    seam = SeamRequest(rec, deadline, budget.total_s)
    # R10-N05: attach THIS request's entry lease capability (set by the handler
    # via contextvar) to the seam account, so the generation worker reuses the
    # exact lease of this request -- never a registry holder by owner string.
    from clm_lib.p3_seam import ENTRY_LEASE as _el
    seam.entry_lease = _el.get()
    seam.stamp("request_receipt", rec)
    left = deadline - time.monotonic()
    if left <= 0:
        seam.shutdown()
        return {"ok": True, "state": "degraded", "reason": "admission_budget_exhausted",
                "result": "p3_background", "adaptive": decision,
                "admission_release": "not_acquired",
                "p3_cancellation": dict(seam.receipts)}
    ticket = admission.acquire("ask", budget_sec=left)
    seam.stamp("ticket_acquired")
    seam.receipts["ticket_id"] = ticket.request_id

    def _release_ticket():
        ticket.release()
        seam.stamp("admission_released")

    seam.on_quiescent(_release_ticket)
    try:
        result = asyncio.run(_owned_pipeline(adapter, body, seam, stage))
        # F-01: the pipeline is done submitting. Only NOW may quiescence fire
        # the final release; a fast pre_search exit alone must not release
        # while the llm worker is still going to submit/run.
        seam.close_submission()
        envelope = {**result, "result": "p3_background", "adaptive": decision}
        llm_out = (result.get("outputs") or {}).get("llm")
        if isinstance(llm_out, dict) and "answer" in llm_out:
            # Additive top-level keys so the JSON /ask UI renderer shows the
            # P3 answer; every legacy envelope key is preserved.
            for key in ("answer", "reasoning", "finish_reason", "answer_kind",
                        "model", "usage", "sources", "citation_validation"):
                if key in llm_out:
                    envelope[key] = llm_out[key]
        elif (isinstance(llm_out, dict) and llm_out.get("result") == "no_context"
                and all(envelope.get(k) is None for k in ("answer", "note"))):
            # S1 (gate 2c): the no-data refusal from ask_prepare passes through
            # seam_llm into outputs.llm ONLY (no "answer" key), so the hoist
            # above never fires and the grader reads a silent empty. Surface
            # the refusal label + note top-level; "no_context" is the only
            # ok=True refusal label ask_prepare emits. Answer-bearing and
            # degraded envelopes keep their exact legacy shape.
            envelope["result"] = llm_out["result"]
            if "note" in llm_out:
                envelope["note"] = llm_out["note"]
        # Generation residue after socket shutdown is ~one syscall; join a
        # short bounded window so the healthy/cancelled generation cases
        # release synchronously with a thread_stopped receipt (spec 3.2C).
        # Retrieval residue is larger and stays deferred (accounted).
        if result.get("cut_layer") == "llm" or result.get("state") == "completed":
            # Wait for the worker AND its lease idle-proof/release so the
            # receipt snapshot is complete (release >= thread_stopped).
            seam.wait_stopped(1.5)
            deadline = time.monotonic() + 1.0
            while seam.release_at is None and time.monotonic() < deadline:
                time.sleep(0.01)
        mode = seam.release("sync")
        envelope["admission_release"] = mode
        stopped = seam.thread_stopped_at()
        receipts = dict(seam.receipts)
        # F-01: report the TRUE release timestamp. With submission closed
        # before release, quiescence already implies every worker exited, so
        # release_at >= thread_stopped holds by construction -- no lifting.
        receipts["thread_stopped_at"] = stopped
        receipts["release_at"] = seam.release_at
        receipts["rollback_draining"] = (mode != "released" and not _contract_enabled())
        envelope["p3_cancellation"] = receipts
        if mode != "released":
            envelope["residual_bound_s"] = _residual_bound_s()
            if receipts["rollback_draining"]:
                envelope["p3_rollback"] = "P3_ROLLBACK_DRAINING"
        return envelope
    finally:
        # R1-N05: close submission and trigger release/defer on EVERY path
        # after a successful acquire -- including a pipeline validation raise
        # (e.g. P3_STAGE_INVALID) that never reaches the normal close. Without
        # this a zero-worker exception leaks the ticket forever. Idempotent:
        # close_submission + release are safe to call twice; a live worker is
        # never released early (quiescence requires all stops set).
        seam.close_submission()
        seam.release("sync")
        seam.shutdown()


def _residual_bound_s() -> float:
    """Quantified residual ceiling for a deferred release (spec 2c/3.4).

    Derived from the LANDED retrieval walls, not invented: each leg waits up
    to budget_seconds() for a capacity slot and then runs its own hard wall of
    budget_seconds() (retrieval_deadline R4d), two legs run in parallel, plus
    the fts fallback (4s) and graph presearch (0.5s) allowances. Generation
    residue after socket shutdown is ~one syscall and is dominated by this
    bound. Measured values are recorded at gate (iii); env overrides of
    CLM_QUERY_DEADLINE_MS move the bound with this formula.
    """
    from clm_lib.retrieval_deadline import budget_seconds
    return 2 * budget_seconds() + 4.0 + 0.5


async def _owned_pipeline(adapter: AskAdapter, body: dict[str, Any], seam, stage: str):
    from clm_lib.p3_seam import SeamFailure, seam_llm, seam_pre_search

    def _submit(fn):
        stopped, future = seam.submit(fn)
        return asyncio.wrap_future(future)

    async def pre_search_op(outputs, cap):
        return await _submit(lambda: seam_pre_search(seam, body))

    async def llm_op(outputs, cap):
        try:
            return await _submit(lambda: seam_llm(seam, body, outputs, cap))
        except SeamFailure as exc:
            # Structured fail-loud envelope (conflict/busy/citation); the
            # worker already exited, so release stays consistent.
            return exc.envelope(stage)

    steps = []
    for name, operation in adapter.steps:
        if name == "pre_search":
            steps.append((name, pre_search_op))
        elif name == "llm":
            steps.append((name, llm_op))
        else:
            def bind(op):
                async def call(outputs, cap):
                    return await op(dict(body), outputs, cap)
                return call
            steps.append((name, bind(operation)))
    return await owned_ask_background(adapter.url, steps,
                                      stage=stage, deadline=seam.deadline)


def install_trusted_p3_ask_adapter():
    """Flag-gated in-process factory. HTTP cannot assign this attribute."""
    if os.environ.get("CLM_P3_BACKGROUND", "0") != "1":
        return None
    from clm_lib.backend_guard import LOCAL_QWEN_URL

    async def pre_search(body, outputs, cap):
        from clm_lib import routes_read
        return await asyncio.to_thread(routes_read.ask_prepare, dict(body))

    async def llm(body, outputs, cap):
        prepared = outputs.get("pre_search") or {}
        if not isinstance(prepared, dict) or prepared.get("result") != "prepared":
            return prepared

        def _call():
            # F-04: even the LEGACY llm leg must hold the exclusive lease
            # across its POST while an old owned owner drains (flag flipped
            # OFF mid-flight). Acquire-or-refuse closes the check-then-POST
            # race; cloud is never fenced (this leg is local by contract).
            from clm_lib import p3_local_lease
            # R1-N03: on a clean OFF (epoch closed, no owner draining) the
            # legacy leg is byte-identical -- no lease, no idle probe. Only
            # participate while ON or while an old owner drains (F-04 fence).
            _status, _res = p3_local_lease.acquire_if_active(LOCAL_QWEN_URL, owner="p3_legacy")
            if _status == p3_local_lease.REFUSED:
                raise _LegacyLeaseBusy()
            lease = _res if isinstance(_res, p3_local_lease.LocalLease) else None
            _legacy_intent = _res if isinstance(_res, str) else None
            # R3-N02 (R5): INACTIVE token is a registered legacy intent;
            # revalidate under lock before POST, complete stale on epoch open.
            if _status == p3_local_lease.INACTIVE and _legacy_intent is not None:
                if not p3_local_lease.inactive_still_valid(_legacy_intent):
                    p3_local_lease.complete_legacy_intent(_legacy_intent)
                    _legacy_intent = None
                    _status, _res2 = p3_local_lease.acquire_if_active(LOCAL_QWEN_URL, owner="p3_legacy")
                    if _status == p3_local_lease.REFUSED:
                        raise _LegacyLeaseBusy()
                    # R6-N03: keep ALL THREE re-decide outcomes; an INACTIVE
                    # second token must be completed in the finally, never
                    # dropped (orphan intent pins DRAINING forever).
                    if _status == p3_local_lease.ACQUIRED:
                        lease = _res2 if isinstance(_res2, p3_local_lease.LocalLease) else None
                    elif _status == p3_local_lease.INACTIVE:
                        _legacy_intent = _res2 if isinstance(_res2, str) else None
                        lease = None
                    else:
                        lease = None
            if lease is not None:
                lease.mark_intent()
                lease.mark_post()
            try:
                payload = {
                    "model": "qwen-local",
                    "messages": [
                        {"role": "system", "content": prepared.get("sys_prompt") or ""},
                        {"role": "user", "content": prepared.get("user_prompt") or ""},
                    ],
                    "temperature": 0.3,
                    "max_tokens": 2048,
                    "chat_template_kwargs": {"enable_thinking": True},
                }
                timeout = max(1.0, min(float(cap or 0), 180.0))
                req = urlrequest.Request(
                    LOCAL_QWEN_URL,
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlrequest.urlopen(req, timeout=timeout) as fh:
                    resp = json.loads(fh.read().decode("utf-8"))
                choice = ((resp.get("choices") or [{}])[0]) or {}
                msg = choice.get("message") or {}
                return (msg.get("content") or "").strip()
            finally:
                if _legacy_intent is not None:
                    p3_local_lease.complete_legacy_intent(_legacy_intent)
                if lease is not None:
                    lease.note_transport_closed()
                    # R1-N04: short bounded inline wait; reaper takes over the
                    # fence so the worker thread is not parked for 30s.
                    if lease.wait_idle(timeout=0.5):
                        lease.release()
                    else:
                        from clm_lib.p3_seam import _schedule_lease_reaper
                        from clm_lib.p3_deadline import SeamRequest as _SR
                        _sink = _SR(time.monotonic(), time.monotonic(), 0.0)
                        _sink.shutdown()
                        _schedule_lease_reaper(lease, _sink)

        try:
            return await asyncio.to_thread(_call)
        except _LegacyLeaseBusy:
            return {"ok": False, "state": "failed", "cut_layer": "llm",
                    "error_name": "ASK_LOCAL_BUSY",
                    "error": "local generation lease held by another owner"}

    return AskAdapter(LOCAL_QWEN_URL, (("pre_search", pre_search), ("llm", llm)))


class _LegacyLeaseBusy(Exception):
    """F-04: legacy llm leg refused because the local lease is held."""
