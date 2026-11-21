"""Retrieval + evidence packet (spec 8).

Phase 2 staging sources candidates from the mature legacy engine on 8082
(POST /query: RRF over schema-hint, FTS, vector, semantic — including zone
filters and gates). Q Agent adds deduplication and a token-bounded evidence
packet. This client is an interface: after cutover the same protocol is
implemented by an in-process adapter over the shared core, so retrieval
logic is never duplicated.
"""
from __future__ import annotations

import json
import urllib.request
from typing import Any, Callable

from .errors import QAgentError, VALIDATION_FAILED

# transport: (url, payload, timeout) -> parsed json
def _urllib_json_post(url: str, payload: dict[str, Any], timeout: float) -> Any:
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


class RetrievalUnavailable(QAgentError):
    def __init__(self, message: str):
        super().__init__("PROVIDER_UNAVAILABLE", message, http_status=503)


class HTTPLegacyRetrieval:
    """Evidence source over the legacy /query contract (read-only)."""

    def __init__(self, base_url: str = "http://127.0.0.1:8082", *,
                 transport: Callable[[str, dict[str, Any], float], Any] | None = None,
                 timeout: float = 60.0):
        self.base_url = base_url.rstrip("/")
        self.transport = transport or _urllib_json_post
        self.timeout = float(timeout)

    def search(self, question: str, *, top_k: int = 8,
               zones: list[str] | None = None) -> dict[str, Any]:
        question = (question or "").strip()
        if not question:
            raise QAgentError(VALIDATION_FAILED, "question is required")
        payload: dict[str, Any] = {"q": question, "top_k": max(1, min(int(top_k), 10)),
                                   "agent_id": "q_agent_v2"}
        if zones:
            payload["zones"] = zones
        try:
            data = self.transport(self.base_url + "/query", payload, self.timeout)
        except Exception as exc:
            raise RetrievalUnavailable(f"legacy retrieval unreachable: {exc}") from exc
        if not isinstance(data, dict) or not data.get("ok", False):
            raise RetrievalUnavailable(
                f"legacy retrieval error: {str(data)[:200] if data else 'empty response'}")
        hits = []
        for h in data.get("hits") or []:
            try:
                hits.append({
                    "chunk_id": int(h["id"]),
                    "raw_turn_id": int(h.get("raw_turn_id") or 0),
                    "subject": str(h.get("subject") or ""),
                    "snippet": str(h.get("snippet") or "").strip(),
                    "source_ref": str(h.get("source_ref") or ""),
                    "score": float(h.get("score") or 0.0),
                })
            except (KeyError, TypeError, ValueError):
                continue
        return {"hits": hits, "result": data.get("result"),
                "candidates": len(data.get("hits") or [])}


def truncate_snippet(text: Any, limit: int) -> str:
    """S06: lazy shim to the single choke-point in clm_lib.ask_planner.

    q_agent must not import clm_lib at module level (python -m q_agent runs
    with only the repo root on sys.path); the bin/ import is resolved lazily
    here, mirroring q_agent/fallback.py. The truncation RULE lives only in
    ask_planner.truncate_excerpt; this is import plumbing.
    """
    import sys
    from pathlib import Path

    bin_dir = str(Path(__file__).resolve().parents[1] / "bin")
    if bin_dir not in sys.path:
        sys.path.insert(0, bin_dir)
    from clm_lib.ask_planner import truncate_excerpt

    return truncate_excerpt(text, limit)


def build_evidence(hits: list[dict[str, Any]], *, max_items: int = 8,
                   budget_chars: int = 6000) -> list[dict[str, Any]]:
    """Dedupe by chunk, keep best-scored, respect a character budget.

    Items are 1-indexed for citation markers [n]."""
    seen: set[int] = set()
    packet: list[dict[str, Any]] = []
    used = 0
    for hit in sorted(hits, key=lambda h: h.get("score", 0.0), reverse=True):
        cid = hit["chunk_id"]
        if cid in seen or not hit.get("snippet"):
            continue
        snippet = truncate_snippet(hit["snippet"], 1200)
        if used + len(snippet) > budget_chars and packet:
            break
        seen.add(cid)
        used += len(snippet)
        packet.append({
            "n": len(packet) + 1,
            "chunk_id": cid,
            "source_id": hit.get("raw_turn_id") or None,
            "subject": hit.get("subject", ""),
            "quote": snippet,
            "source_ref": hit.get("source_ref", ""),
            "score": round(float(hit.get("score", 0.0)), 4),
        })
        if len(packet) >= max_items:
            break
    return packet
