"""Online reranker client for ToolQ (clau-mem retrieval layer).

Talks to a local llama.cpp reranker server (Qwen3-Reranker-0.6B) exposed at
http://127.0.0.1:8091/v1/rerank and returns documents re-scored by relevance.

FAIL-OPEN by design: reranking is a *quality* enhancement layered on top of an
existing ranking, never a correctness dependency. If the reranker is down, slow,
misconfigured, or returns garbage, every entry point returns None (it never
raises) so the caller simply keeps its own upstream ordering instead of breaking
the whole retrieval path. A thread-safe circuit breaker additionally
short-circuits calls after repeated failures, so a dead server costs microseconds
instead of a full per-call timeout until it recovers.

Standard library only (urllib / json / threading / time) so it can be imported
from any ToolQ process without pulling in extra dependencies.
"""

import json
import threading
import time
import urllib.error
import urllib.request

# --- Service coordinates -------------------------------------------------------
RERANK_HOST = "127.0.0.1"
RERANK_PORT = 8091
RERANK_MODEL_ID = "qwen3-reranker-0.6b-q8_0.gguf"

_RERANK_URL = "http://%s:%d/v1/rerank" % (RERANK_HOST, RERANK_PORT)
_MODELS_URL = "http://%s:%d/v1/models" % (RERANK_HOST, RERANK_PORT)

# --- Circuit breaker (module-level, thread-safe) -------------------------------
# After _FAILURE_THRESHOLD consecutive failures the circuit OPENS for
# _COOLDOWN_SECONDS: rerank() then returns None immediately without touching the
# network. Once the cooldown elapses a single half-open probe is allowed through;
# success closes the circuit and resets the counter, failure re-opens it.
_FAILURE_THRESHOLD = 3
_COOLDOWN_SECONDS = 60.0

_lock = threading.Lock()
_consecutive_failures = 0
_open_until = 0.0  # time.monotonic() deadline; while now < _open_until the circuit is OPEN


def _admit():
    """Return True if a network request may proceed under the circuit breaker.

    When the circuit is tripped but the cooldown has elapsed, this re-arms the
    cooldown timer before returning True so that only the first caller in the
    half-open window actually probes the network; a concurrent caller is blocked
    until that probe resolves (success resets the timer via _record_success).
    """
    global _open_until
    with _lock:
        if _consecutive_failures >= _FAILURE_THRESHOLD:
            now = time.monotonic()
            if now < _open_until:
                return False
            # Half-open probe: re-arm so concurrent callers wait for the result.
            _open_until = now + _COOLDOWN_SECONDS
        return True


def _record_success():
    global _consecutive_failures, _open_until
    with _lock:
        _consecutive_failures = 0
        _open_until = 0.0


def _record_failure():
    global _consecutive_failures, _open_until
    with _lock:
        _consecutive_failures += 1
        if _consecutive_failures >= _FAILURE_THRESHOLD:
            _open_until = time.monotonic() + _COOLDOWN_SECONDS


def rerank(query, documents, top_n=None, timeout=2.0):
    """Re-score ``documents`` against ``query`` using the local reranker.

    Returns a list of ``(index, relevance_score)`` tuples sorted by score
    descending (truncated to ``top_n`` when given), where ``index`` refers to the
    position of the document in the input ``documents`` list.

    Returns None on ANY error (circuit open, timeout, connection refused, non-200
    response, malformed JSON, ...). This function never raises: callers are
    expected to fall back to their existing ordering when None is returned.
    """
    global _last_error
    if not documents:
        return []
    if not _admit():
        _last_error = "circuit_open"
        return None

    payload = {
        "model": RERANK_MODEL_ID,
        "query": query,
        "documents": list(documents),
    }
    if top_n is not None:
        payload["top_n"] = top_n
    data = json.dumps(payload).encode("utf-8")

    try:
        req = urllib.request.Request(
            _RERANK_URL,
            data=data,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = getattr(resp, "status", 200)
            raw = resp.read()
        if status != 200:
            _last_error = f"http_{status}"
            _record_failure()
            return None
        parsed = json.loads(raw.decode("utf-8"))
        results = parsed.get("results")
        if not isinstance(results, list):
            _last_error = "results_not_list"
            _record_failure()
            return None
        ranked = []
        for item in results:
            if not isinstance(item, dict):
                continue
            idx = item.get("index")
            score = item.get("relevance_score")
            if idx is None or score is None:
                continue
            ranked.append((int(idx), float(score)))
        ranked.sort(key=lambda pair: pair[1], reverse=True)
        if top_n is not None:
            ranked = ranked[:top_n]
        _record_success()
        _last_error = None
        return ranked
    except Exception as exc:
        _last_error = f"{type(exc).__name__}: {exc}"[:200]
        _record_failure()
        return None


def rerank_healthcheck(timeout=3.0):
    """GET /v1/models and report reranker availability.

    Returns ``{"ok": bool, "model_present": bool, "error": str | None}``. Does not
    affect the circuit breaker: it is a diagnostic probe, not a rerank call.
    """
    try:
        req = urllib.request.Request(_MODELS_URL, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
        parsed = json.loads(raw.decode("utf-8"))
        model_present = False
        for entry in parsed.get("data", []) or []:
            if isinstance(entry, dict) and str(entry.get("id")) == RERANK_MODEL_ID:
                model_present = True
                break
        return {"ok": True, "model_present": model_present, "error": None}
    except Exception as exc:
        return {"ok": False, "model_present": False, "error": str(exc)}