"""Owned P3 generation seam (plan A, flag CLM_ASK_P3_CONTRACT, default OFF).

seam_llm replaces the legacy adapter llm leg ONLY under the contract flag:
- same resolve_backend("ask") decision point as /ask (cloud signals now fail
  closed instead of POSTing straight to :8088 -- deliberate ON behavior);
- same build_local_payload + post_and_parse contract as /ask (env token clamp,
  reasoning labels, finish_reason, error mapping);
- TransportGuard absolute deadline from the request receipt (V1);
- exclusive local lease acquired BEFORE the POST, intent marked before GO,
  held until transport-closed + explicit /slots idle (V2);
- citation validation over a SHADOW dense mapping of prepared["sources"]
  (V3): public numbering (numeric AND G<n>) is never renumbered; the shadow
  ids exist only so AnswerService.validate_citations can check membership.
  Scope is marker_membership_only -- NOT semantic faithfulness (that gate is
  a separate later task). Invalid citations fail loud (ASK_CITATION_INVALID)
  unless the model explicitly declared the context insufficient.

seam_pre_search runs the UNCHANGED routes_read.ask_prepare on the owned
executor; retrieval keeps its own landed per-leg walls (A3 policy -- the P3
stage budget must not shrink them), so a cancelled pre_search leaves bounded,
accounted residue instead of a killed retrieval tree.

Lazy imports only inside functions: importing this module spawns no thread,
opens no socket and does not import q_agent (gate G).
"""
from __future__ import annotations

import os
import re
import sys
import time
from pathlib import Path
from typing import Any

from clm_lib.ask_generation import ask_max_tokens, build_local_payload, post_and_parse
from clm_lib.p3_deadline import SeamRequest, TransportGuard, wait_for_local_lease

# R9 GRANT-AT-ENTRY: the handler grants the ON lease at entry and publishes it
# here (contextvar) so the generation leg REUSES it instead of acquiring late.
import contextvars
ENTRY_LEASE: contextvars.ContextVar[Any] = contextvars.ContextVar("p3_entry_lease", default=None)

# Wide marker scan (V3): catches unknown [100] and [G99] that the validator's
# 1-2 digit numeric regex would silently ignore.
_MARKER_WIDE = re.compile(r"\[(G\d+|\d+)\]")
_MAX_SOURCES = 99


class SeamFailure(Exception):
    """Structured failed-envelope carrier for the seam llm leg."""

    def __init__(self, error_name: str, error: str, **extra: Any):
        super().__init__(error)
        self.error_name = error_name
        self.error = error
        self.extra = extra

    def envelope(self, stage: str) -> dict[str, Any]:
        return {"ok": False, "state": "failed", "stage": stage,
                "cut_layer": "llm", "error_name": self.error_name,
                "error": self.error, **self.extra}


def _answer_service():
    """Lazy q_agent import from bin (production sys.path has only bin).

    Precedent: q_agent/fallback.py and q_agent/retrieval.py insert the other
    root the same way. q_agent/__init__ is a docstring; answer.py imports are
    stdlib+local, no network or thread at import time (asserted by gate G).
    """
    root = str(Path(__file__).resolve().parents[2])
    if root not in sys.path:
        sys.path.insert(0, root)
    from q_agent.answer import AnswerService
    return AnswerService


def validate_ask_citations(answer: str, sources: list[dict[str, Any]]) -> dict[str, Any]:
    """Shadow-map citation validation (V3). Returns a validation receipt.

    - public n stays EXACTLY as prepared["sources"] produced it (S15 rank
      numbering, S12 chunk_id None/0 semantics, graph G1..G8); no renumber,
      no build_evidence (that one re-sorts and renumbers).
    - each entry gets a dense shadow id 1..N for the validator only; used
      shadow ids are remapped back to the PUBLIC labels in the receipt.
    - duplicate label with a different identity -> ASK_CITATION_CONTEXT_INVALID
      (the CONTEXT itself is ambiguous; no answer can be validated against it).
    - N > 99 -> ASK_CITATION_CONTEXT_INVALID (fail loud, never truncate).
    - unknown markers ([100], [G99]) are invalid even though the validator
      regex alone would miss them.
    - status != ok and not declared_no_answer -> ASK_CITATION_INVALID.
      "khong du [999]" still fails: the no-answer exception does not launder
      an invalid marker.
    """
    entries = [s for s in (sources or []) if isinstance(s, dict)]
    if len(entries) > _MAX_SOURCES:
        raise SeamFailure("ASK_CITATION_CONTEXT_INVALID",
                          "sources exceed the 99-entry citation bound",
                          citation_validation={"status": "context_invalid",
                                               "source_count": len(entries)})
    shadow: list[dict[str, Any]] = []
    label_to_shadow: dict[str, int] = {}
    shadow_to_label: dict[int, str] = {}
    identities: dict[str, tuple] = {}
    for i, s in enumerate(entries, 1):
        label = str(s.get("n"))
        ident = (s.get("raw_turn_id"), s.get("chunk_id"), s.get("source_ref"),
                 s.get("source_path"), s.get("source_line_start"))
        if label in identities and identities[label] != ident:
            raise SeamFailure("ASK_CITATION_CONTEXT_INVALID",
                              "duplicate citation label with different identity: [%s]" % label,
                              citation_validation={"status": "context_invalid",
                                                   "duplicate_label": label})
        identities[label] = ident
        label_to_shadow[label] = i
        shadow_to_label[i] = label
        shadow.append({"n": i,
                       "source_id": s.get("raw_turn_id"),
                       "chunk_id": s.get("chunk_id"),
                       "source_ref": s.get("source_ref") or "",
                       "quote": s.get("snippet") or "",
                       "score": s.get("score") if s.get("score") is not None else 0.0})
    answer = answer or ""
    markers = _MARKER_WIDE.findall(answer)
    unknown = sorted({m for m in markers if m not in label_to_shadow})
    translated = _MARKER_WIDE.sub(
        lambda m: "[%d]" % label_to_shadow.get(m.group(1), 0), answer)
    validation = _answer_service().validate_citations(translated, shadow)
    used_labels = [shadow_to_label[n] for n in validation["used"] if n in shadow_to_label]
    invalid_labels = sorted(set(unknown) | {shadow_to_label[n] for n in validation["invalid"]
                                            if n in shadow_to_label})
    citations = []
    for n in validation["used"]:
        if n not in shadow_to_label:
            continue
        item = shadow[n - 1]
        citations.append({"n": shadow_to_label[n],
                          "source_id": item["source_id"],
                          "chunk_id": item["chunk_id"],
                          "source_ref": item["source_ref"],
                          "quote": item["quote"],
                          "score": item["score"]})
    status = validation["status"]
    if unknown and status == "ok":
        status = "invalid_markers"
    receipt = {"status": status,
               "used": used_labels,
               "invalid": invalid_labels,
               "citations": citations,
               "declared_no_answer": validation["declared_no_answer"],
               "scope": "marker_membership_only"}
    # Spec V3: the no-answer exception never launders an INVALID marker
    # ("khong du [999]" still fails); it only excuses an uncited answer.
    if invalid_labels or (status != "ok" and not validation["declared_no_answer"]):
        raise SeamFailure("ASK_CITATION_INVALID",
                          "citation validation failed: %s (invalid markers: %s)"
                          % (status, invalid_labels),
                          citation_validation=receipt)
    return receipt


def _schedule_lease_reaper(lease, seam) -> None:
    """F-02: bounded reaper for a lease whose first idle probe failed.

    Keeps the fence while polling with a finite budget (default 30s more).
    Releases only on a TRUE idle proof; on exhaustion the fence stays and the
    receipt records lease_reaper_exhausted -- the next request stays refused
    (fail-closed), never a fake release.
    """
    import threading

    def _reap():
        if lease.wait_idle():
            lease.release()
            seam.stamp("lease_released")
            seam.receipts["lease"] = lease.receipt()
        else:
            seam.receipts["lease_reaper_exhausted"] = True

    t = threading.Thread(target=_reap, daemon=True, name="p3-lease-reaper")
    t.start()


def seam_pre_search(seam: SeamRequest, body: dict[str, Any]):
    """Sync pre_search worker for the owned executor. ask_prepare unchanged."""
    from clm_lib import routes_read
    seam.stamp("pre_search_started")
    try:
        return routes_read.ask_prepare(dict(body))
    finally:
        seam.stamp("pre_search_stopped")


def seam_llm(seam: SeamRequest, body: dict[str, Any], outputs: dict[str, Any],
             cap: float) -> dict[str, Any]:
    """Sync llm worker for the owned executor (runs under TransportGuard).

    cap is the stage cap; EVERY layer additionally caps at seam.deadline - now
    (V1: the receipt deadline is never reset by a later layer).
    """
    prepared = outputs.get("pre_search") or {}
    if not isinstance(prepared, dict) or prepared.get("result") != "prepared":
        # Preserve the legacy passthrough for no_context / not-prepared; an
        # upstream error dict becomes a structured fail-loud envelope.
        if isinstance(prepared, dict) and prepared.get("ok") is False:
            return {"ok": False, "state": "failed", "cut_layer": "llm",
                    "error_name": prepared.get("error_name") or "PRE_SEARCH_ERROR",
                    "error": prepared.get("error") or "pre_search failed"}
        return prepared
    from clm_lib import routes_read
    from clm_lib.backend_guard import (BackendConflictError,
                                       CloudNotAllowedForPipeline,
                                       resolve_backend)
    try:
        dec = resolve_backend("ask", target="qnight", backend_override="local")
    except BackendConflictError as exc:
        raise SeamFailure(exc.error_name, str(exc)) from exc
    except CloudNotAllowedForPipeline as exc:
        raise SeamFailure(exc.error_name, str(exc)) from exc
    url = dec["url"]
    headers = {"Content-Type": "application/json"}
    headers.update(dec["headers"])
    max_tokens = ask_max_tokens(os.environ.get("CLM_ASK_MAX_TOKENS"))
    payload = build_local_payload(prepared.get("sys_prompt") or "",
                                  prepared.get("user_prompt") or "", max_tokens)
    # V2 fence: consult the lease even when the R4 sampling gate is OFF.
    from clm_lib import p3_local_lease
    # R9: our OWN entry lease (p3_owned holder) must not refuse itself.
    _own_entry = p3_local_lease.holder(url)
    _is_own = _own_entry is not None and _own_entry.owner == "p3_owned"
    if p3_local_lease.busy(url) and not _is_own:
        raise SeamFailure("ASK_LOCAL_BUSY",
                          "local generation lease held by another owner")
    # R5-pattern pre-POST re-check (does not modify the landed /ask R5).
    if routes_read._env_flag("CLM_ASK_SLOTS_GATE", True) and routes_read._local_slots_busy(url):
        raise SeamFailure("ASK_LOCAL_BUSY",
                          "local slot busy (/slots re-check before POST)")
    # R10-N05 + R11-N01/N02: reuse ONLY a lease capability attached to THIS
    # request (seam.entry_lease, set explicitly by the handler at submit). The
    # worker NEVER reads the ambient contextvar (it leaked across requests on
    # the same thread) and NEVER aliases a registry holder by owner string.
    # No capability -> go through the SAME grant protocol as a public ON entry
    # (grant_at_entry opens/drains the epoch + acquires atomically, or refuses
    # while an OFF-era intent is still draining) -- not a bare acquire that
    # bypasses legacy intents.
    from clm_lib import p3_local_lease as _ll
    _entry = getattr(seam, "entry_lease", None)
    lease = None
    if _entry is not None and not _entry.released:
        lease = _entry
    else:
        _budget = max(0.0, min(float(cap or 0), seam.remaining()))
        _end = time.monotonic() + _budget
        while True:
            _gst, _gpay = _ll.grant_at_entry(url, "p3_owned", want_on=True)
            if _gst == _ll.ACQUIRED and isinstance(_gpay, _ll.LocalLease):
                lease = _gpay
                break
            if time.monotonic() >= _end:
                break
            time.sleep(0.02)
    if lease is None or not isinstance(lease, _ll.LocalLease):
        if seam.remaining() <= 0:
            raise TimeoutError("P3_DEADLINE_EXCEEDED")
        raise SeamFailure("ASK_LOCAL_BUSY",
                          "local generation lease wait exceeded the deadline")
    lease.mark_intent()
    seam.stamp("post_intent")
    guard = TransportGuard(seam.deadline)
    try:
        if seam.remaining() <= 0:
            guard.mark_expired()
            ok, ans, mu, en, er, usage, akind, rc, finish = (
                False, "", "", "P3_DEADLINE_EXCEEDED",
                "absolute deadline reached before POST", None, None, "", None)
        else:
            lease.mark_post()
            seam.stamp("generation_post")
            ok, ans, mu, en, er, usage, akind, rc, finish = post_and_parse(
                url, headers, payload,
                timeout=min(180.0, max(0.05, seam.remaining())),
                guard=guard, backend_label="local", owned=seam)
    finally:
        # Transport is closed by post_and_parse's finally (guard.close) on
        # every path; record it and hold the fence until EXPLICIT idle.
        receipt = guard.receipt()
        lease.note_transport_closed(receipt["closed_at"])
        seam.stamp("transport_closed", receipt["closed_at"])
        # F-02: release ONLY on a positive idle proof. A failed/timed-out
        # probe keeps the fence (bounded reaper below); never stamp a fake
        # slot_idle and never release on uncertainty.
        # R1-N04: short bounded inline wait; the bounded reaper takes over
        # the fence so the seam worker is not parked for the full 30s window.
        idle = lease.wait_idle(timeout=0.5)
        if idle:
            seam.stamp("slot_idle")
            lease.release()
            seam.stamp("lease_released")
        else:
            seam.receipts["idle_proof_failed"] = True
            _schedule_lease_reaper(lease, seam)
        seam.receipts["lease"] = lease.receipt()
        seam.receipts["transport"] = receipt
    if not ok:
        if en == "P3_DEADLINE_EXCEEDED":
            # Let run_local's wait_for produce the canonical degraded envelope
            # at the cap; the receipts ride on the seam account.
            raise TimeoutError("P3_DEADLINE_EXCEEDED")
        raise SeamFailure(en or "QWEN_UNAVAILABLE", er or "generation failed")
    validation = validate_ask_citations(ans, prepared.get("sources") or [])
    return {"answer": ans, "reasoning": rc, "finish_reason": finish,
            "answer_kind": akind, "model": mu, "usage": usage,
            "sources": prepared.get("sources") or [],
            "citation_validation": validation}
