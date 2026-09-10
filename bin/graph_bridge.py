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
import math
import os
import sys
import threading
import time
import urllib.error
import urllib.request

def _finite_number(value, default, minimum=0.0):
    try:
        number = float(value)
        return number if math.isfinite(number) and number >= minimum else default
    except (TypeError, ValueError, OverflowError):
        return default


A_BASE = os.environ.get("ORCHESTRATOR_BASE_URL", "http://localhost:8083").rstrip("/")
GRAPH_BRIDGE_TIMEOUT_S = _finite_number(os.environ.get("GRAPH_BRIDGE_TIMEOUT_S"), 2.0, 0.001)
GRAPH_BRIDGE_COOLDOWN_S = _finite_number(os.environ.get("GRAPH_BRIDGE_COOLDOWN_S"), 30.0)
_MAX_RESPONSE_BYTES = 4 * 1024 * 1024
_CIRCUIT_LOCK = threading.Lock()
_CIRCUIT_OPEN_UNTIL = 0.0
_CIRCUIT_GENERATION = 0
_PROBE_ACTIVE = False
_REQUEST_STATE = threading.local()
__all__ = ["graph_query", "graph_context_for_council"]


def _begin_probe():
    global _PROBE_ACTIVE
    with _CIRCUIT_LOCK:
        if _CIRCUIT_OPEN_UNTIL == 0.0:
            return _CIRCUIT_GENERATION, False
        if time.monotonic() < _CIRCUIT_OPEN_UNTIL or _PROBE_ACTIVE:
            return None
        _PROBE_ACTIVE = True
        return _CIRCUIT_GENERATION, True


def _finish_probe(success, ticket):
    global _CIRCUIT_OPEN_UNTIL, _CIRCUIT_GENERATION, _PROBE_ACTIVE
    with _CIRCUIT_LOCK:
        if ticket[0] != _CIRCUIT_GENERATION:
            return  # A late healthy response cannot close a newer failed circuit.
        if success:
            if ticket[1]:
                _PROBE_ACTIVE = False
                _CIRCUIT_OPEN_UNTIL = 0.0
        else:
            _CIRCUIT_GENERATION += 1
            _PROBE_ACTIVE = False
            _CIRCUIT_OPEN_UNTIL = time.monotonic() + GRAPH_BRIDGE_COOLDOWN_S


def _canonical_status(status):
    if status == "timeout_or_unreachable":
        return "timeout"
    return status if isinstance(status, str) and status in (
        "disabled", "missing", "stale", "timeout", "error", "ok") else "error"


def _post(path, payload, timeout):
    """Bounded JSON POST; healthy requests overlap, recovery probes are single-flight."""
    _REQUEST_STATE.reason = None
    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(A_BASE + path, data=data,
            headers={"Content-Type": "application/json; charset=utf-8"}, method="POST")
    except Exception as exc:
        _REQUEST_STATE.reason = f"invalid_request:{type(exc).__name__}"
        return None
    ticket = _begin_probe()
    if ticket is None:
        _REQUEST_STATE.reason = "circuit_open"
        return None
    reachable = False
    try:
        try:
            response = urllib.request.urlopen(
                req, timeout=_finite_number(timeout, GRAPH_BRIDGE_TIMEOUT_S, 0.001))
        except urllib.error.HTTPError as exc:
            response = exc
            reachable = 400 <= exc.code < 500 and exc.code != 429
        else:
            reachable = True
        with response as resp:
            raw = resp.read(_MAX_RESPONSE_BYTES + 1)
        if len(raw) > _MAX_RESPONSE_BYTES:
            raise ValueError("response_too_large")
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("non_dict_payload")
        return parsed
    except Exception as exc:
        _REQUEST_STATE.reason = (
            f"invalid_response:{type(exc).__name__}" if reachable else "timeout_or_unreachable")
        try:
            sys.stderr.write(f"[graph_bridge] WARN request failed path={path} "
                             f"error={type(exc).__name__}: {exc}\n")
        except Exception:
            pass  # Diagnostics must not violate the fail-open contract.
        return None
    finally:
        _finish_probe(reachable, ticket)


def _norm(project_path):
    """Accept lexical string/PathLike paths; reject invalid inputs without I/O."""
    try:
        value = os.fspath(project_path)
        return value.replace("\\", "/").strip() if isinstance(value, str) else None
    except (TypeError, ValueError):
        return None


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
            canonical = _canonical_status(status)
            return {"hits": hits, "graph_status": canonical,
                    "graph_degraded_reason": reason,
                    "graph_used": bool(hits)}
        return hits

    project_path = _norm(project_path)
    if not project_path or not isinstance(query, str) or not query.strip():
        return _result([], "error", "missing_required_args")
    payload = {
        "project_path": project_path,
        "query": query,
        "limit": limit,
    }
    result = _post("/api/graph/query", payload,
                   GRAPH_BRIDGE_TIMEOUT_S if timeout is None else timeout)
    if result is None:
        reason = getattr(_REQUEST_STATE, "reason", None) or "timeout_or_unreachable"
        status = "error" if reason.startswith("invalid_") else "timeout"
        return _result([], status, reason)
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
        "graph_status": "timeout",
        "graph_used": False,
        "graph_degraded_reason": "orchestrator unreachable or timeout",
        "symbols": [],
        "edges": [],
        "truncated": False,
        "elapsed_ms": 0,
    }
    project_path = _norm(project_path)
    if not project_path or not isinstance(name, str) or not name.strip():
        degraded["graph_status"] = "error"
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
        "graph_status": _canonical_status(result.get("graph_status", "ok")),
        "graph_used": result.get("graph_used") is True and bool(symbols or edges),
        "graph_degraded_reason": (result.get("graph_degraded_reason")
                                  or result.get("error")),
        "symbols": [s for s in symbols if isinstance(s, dict)],
        "edges": [e for e in edges if isinstance(e, dict)],
        "truncated": result.get("truncated") is True,
        "elapsed_ms": _finite_number(result.get("elapsed_ms"), 0.0),
    }
