"""Phase 1.5 B3 A_Q plan - Graph Bridge.

Thin stdlib-only HTTP bridge from ToolQ to the Orchestrator ([A]) graph
REST endpoints (/api/graph/query and /api/graph/context).

Fail-open contract: every public function returns a safe empty value
([] for graph_query, a degraded dict for graph_context_for_council) and
NEVER raises - regardless of whether the orchestrator is unreachable,
times out, returns non-JSON, returns an HTTP error, or returns a
malformed payload. Callers can rely on this contract to degrade
gracefully without try/except wrappers.

Intended to be used by Step 20 /pre_search later to enrich Q memory
context with lightweight graph hits before falling back to legacy scan.
"""

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

A_BASE = os.environ.get("ORCHESTRATOR_BASE_URL", "http://localhost:8083")
GRAPH_BRIDGE_TIMEOUT_S = float(os.environ.get("GRAPH_BRIDGE_TIMEOUT_S", "2.0"))
GRAPH_BRIDGE_COOLDOWN_S = max(
    0.0, float(os.environ.get("GRAPH_BRIDGE_COOLDOWN_S", "30.0"))
)
_CIRCUIT_LOCK = threading.Lock()
_CIRCUIT_OPEN_UNTIL = 0.0
_PROBE_ACTIVE = False
__all__ = ["graph_query", "graph_context_for_council"]


def _begin_probe():
    global _PROBE_ACTIVE
    now = time.monotonic()
    with _CIRCUIT_LOCK:
        if now < _CIRCUIT_OPEN_UNTIL or _PROBE_ACTIVE:
            return False
        _PROBE_ACTIVE = True
        return True


def _finish_probe(success):
    global _CIRCUIT_OPEN_UNTIL, _PROBE_ACTIVE
    with _CIRCUIT_LOCK:
        _PROBE_ACTIVE = False
        _CIRCUIT_OPEN_UNTIL = (
            0.0 if success else time.monotonic() + GRAPH_BRIDGE_COOLDOWN_S
        )


def _post(path, payload, timeout):
    """POST JSON to A_BASE + path. Return parsed dict or None on ANY error.

    The graph is advisory. A single in-flight probe plus a cooldown after
    failures prevents an unavailable graph endpoint from causing a burst of
    identical socket timeouts. One warning is emitted per failed probe window.
    """
    if not _begin_probe():
        return None
    success = False
    try:
        url = A_BASE + path
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json; charset=utf-8"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
        if not raw:
            sys.stderr.write(f"[graph_bridge] WARN empty body path={path}\n")
            return None
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            sys.stderr.write(f"[graph_bridge] WARN non-dict payload path={path}\n")
            return None
        success = True
        return parsed
    except Exception as exc:
        sys.stderr.write(
            f"[graph_bridge] WARN request failed path={path} "
            f"error={type(exc).__name__}: {exc}\n"
        )
        return None
    finally:
        _finish_probe(success)


def _norm(project_path):
    """Normalize backslashes to forward slashes for cross-platform paths."""
    if project_path is None:
        return project_path
    return project_path.replace("\\", "/")


def graph_query(project_path, query, limit=20, timeout=None, return_status=False):
    """Query the orchestrator graph endpoint for symbol hits.

    Returns a list of formatted hits, each shaped as:
        {id, kind, name, qualified_name, file_path, start_line}

    timeout: per-call socket timeout override in seconds (defaults to
    GRAPH_BRIDGE_TIMEOUT_S). return_status=True wraps the result as
    {hits, graph_status, graph_degraded_reason} for callers that need
    degraded-reason metadata (Step 20 /pre_search).

    Fail-open: returns [] (or a degraded status dict) when the orchestrator
    is unreachable, times out, returns an error, returns no results, or
    returns a malformed payload. Never raises.
    """
    def _result(hits, status, reason=None):
        if return_status:
            # P4 hunt KiloC7 BUG-1: canonicalize to the plan enum
            # disabled|missing|stale|timeout|error|ok. graph_used added for
            # contract parity with graph_context_for_council (SUSPECT-2).
            canonical = {"timeout_or_unreachable": "timeout"}.get(status, status)
            return {"hits": hits, "graph_status": canonical,
                    "graph_degraded_reason": reason,
                    "graph_used": bool(hits)}
        return hits

    project_path = _norm(project_path)
    if not project_path or not query:
        return _result([], "error", "missing_required_args")
    payload = {
        "project_path": project_path,
        "query": query,
        "limit": limit,
    }
    result = _post("/api/graph/query", payload, timeout or GRAPH_BRIDGE_TIMEOUT_S)
    if result is None:
        return _result([], "timeout_or_unreachable",
                       "orchestrator unreachable or timeout")
    raw_hits = result.get("results")
    if not isinstance(raw_hits, list):
        raw_hits = result.get("hits")
    if not isinstance(raw_hits, list):
        raw_hits = result.get("symbols")
    if not isinstance(raw_hits, list):
        return _result([], str(result.get("graph_status") or "error"),
                       result.get("error") or "malformed_payload")
    formatted = []
    for h in raw_hits:
        if not isinstance(h, dict):
            continue
        formatted.append({
            "id": h.get("id"),
            "kind": h.get("kind"),
            "name": h.get("name"),
            "qualified_name": h.get("qualified_name"),
            "file_path": h.get("file_path"),
            "start_line": h.get("start_line"),
        })
    return _result(formatted, str(result.get("graph_status") or "ok"),
                   result.get("error"))


def graph_context_for_council(project_path, name, direction="out", depth=2):
    """Fetch graph context (symbols + edges) for a symbol for council use.

    Returns a dict with keys:
        graph_status, graph_used, graph_degraded_reason,
        symbols, edges, truncated, elapsed_ms

    Fail-open: when the orchestrator is unreachable or times out
    (_post returns None), returns:
        {graph_status: "timeout_or_unreachable",
         graph_used: False,
         graph_degraded_reason: "orchestrator unreachable or timeout",
         symbols: [], edges: [], truncated: False, elapsed_ms: 0}

    Never raises.
    """
    degraded = {
        "graph_status": "timeout_or_unreachable",
        "graph_used": False,
        "graph_degraded_reason": "orchestrator unreachable or timeout",
        "symbols": [],
        "edges": [],
        "truncated": False,
        "elapsed_ms": 0,
    }
    project_path = _norm(project_path)
    if not project_path or not name:
        degraded["graph_degraded_reason"] = "missing_required_args"
        return degraded
    payload = {
        "project_path": project_path,
        "name": name,
        "direction": direction,
        "depth": depth,
    }
    result = _post("/api/graph/context", payload, GRAPH_BRIDGE_TIMEOUT_S)
    if result is None:
        return degraded
    symbols = result.get("symbols", [])
    edges = result.get("edges", [])
    if not isinstance(symbols, list):
        symbols = []
    if not isinstance(edges, list):
        edges = []
    return {
        "graph_status": result.get("graph_status", "ok"),
        "graph_used": bool(result.get("graph_used", False)),
        "graph_degraded_reason": (result.get("graph_degraded_reason")
                                  or result.get("error")),
        "symbols": symbols,
        "edges": edges,
        "truncated": bool(result.get("truncated", False)),
        "elapsed_ms": result.get("elapsed_ms", 0),
    }
