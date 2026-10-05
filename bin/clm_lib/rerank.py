"""Online reranker client for ToolQ (clau-mem retrieval layer).

Talks to the local BGE reranker server (BAAI/bge-reranker-v2-m3) exposed at
http://127.0.0.1:8093/v1/rerank and returns documents re-scored by relevance.

FAIL-OPEN by design: reranking is a *quality* enhancement layered on top of an
existing ranking, never a correctness dependency. If the reranker is down, slow,
misconfigured, or returns garbage, every entry point returns None (it never
raises) so the caller simply keeps its own upstream ordering instead of breaking
the whole retrieval path. A thread-safe circuit breaker additionally
short-circuits calls after repeated failures, so a dead server costs microseconds
instead of a full per-call timeout until it recovers.

Standard library only (urllib / json / math / threading / time) so it can be
imported from any ToolQ process without pulling in extra dependencies.

2026-09-05 W2-A: `_last_error` is thread-local (PEP 562 `__getattr__`) and reset
at the start of every `rerank()` so ThreadingHTTPServer cannot leak A timeout
into B's TRACE. Payload build is inside the fail-open try (RR-03). Index /
NaN / HTTPError classified. Circuit thresholds unchanged (RR-04 deferred).
"""

from __future__ import annotations

import json
import math
import threading
import time
import urllib.error
import urllib.request
from clm_lib.error_format import err_type_and_tail

# --- Service coordinates -------------------------------------------------------
RERANK_HOST = "127.0.0.1"
RERANK_PORT = 8093
RERANK_MODEL_ID = "BAAI/bge-reranker-v2-m3"

_RERANK_URL = "http://%s:%d/v1/rerank" % (RERANK_HOST, RERANK_PORT)

# --- Circuit breaker (module-level, thread-safe) -------------------------------
# After _FAILURE_THRESHOLD consecutive failures the circuit OPENS for
# _COOLDOWN_SECONDS: rerank() then returns None immediately without touching the
# network. Once the cooldown elapses a single half-open probe is allowed through;
# success closes the circuit and resets the counter, failure re-opens it.
_FAILURE_THRESHOLD = 3
_COOLDOWN_SECONDS = 60.0
# Timeouts below this are leftover-budget by design (hybrid leftover 0.5–5s).
# They fail-open for this call but must not open the 60s circuit (RR-04).
_MIN_TRUSTED_TIMEOUT = 5.0

_lock = threading.Lock()
_consecutive_failures = 0
_open_until = 0.0  # time.monotonic() deadline; while now < _open_until the circuit is OPEN

# Per-request error side-channel. MUST NOT be a module global: routes_read reads
# getattr(mod, "_last_error") after return on the same request thread. A process-
# wide name lets ThreadingHTTPServer overwrite A with B (P2-#3 / RR-01).
_tls = threading.local()


def __getattr__(name):
    """PEP 562: `getattr(mod, "_last_error")` → this thread's last error."""
    if name == "_last_error":
        return getattr(_tls, "last_error", None)
    raise AttributeError("module %r has no attribute %r" % (__name__, name))


def _set_last_error(value):
    _tls.last_error = value


def _admit():
    """Return True if a network request may proceed under the circuit breaker.

    When the circuit is tripped but the cooldown has elapsed, this re-arms the
    cooldown timer before returning True so that only the first caller in the
    half-open window actually probes the network. Concurrent callers fail-fast
    with None (they are not blocked until the probe resolves).
    """
    global _open_until
    with _lock:
        if _consecutive_failures >= _FAILURE_THRESHOLD:
            now = time.monotonic()
            if now < _open_until:
                return False
            # Half-open probe: re-arm so later callers fail-fast until result.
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


def rerank(query, documents, top_n=None, timeout=30.0):
    """Re-score ``documents`` against ``query`` using the local reranker.

    Returns a list of ``(index, relevance_score)`` tuples sorted by score
    descending (truncated to ``top_n`` when given), where ``index`` refers to the
    position of the document in the input ``documents`` list.

    Returns None on ANY error (circuit open, timeout, connection refused, non-200
    response, malformed JSON, ...). This function never raises: callers are
    expected to fall back to their existing ordering when None is returned.
    """
    # Reset first so a reused HTTP thread cannot inherit a prior timeout
    # (RR-02) and so two sequential getattr reads see this call only (RR-01).
    _set_last_error(None)
    try:
        if not documents:
            return []
        if not _admit():
            _set_last_error("circuit_open")
            return None

        payload = {
            "model": RERANK_MODEL_ID,
            "query": query,
            "documents": list(documents),
        }
        if top_n is not None:
            payload["top_n"] = top_n
        data = json.dumps(payload).encode("utf-8")

        req = urllib.request.Request(
            _RERANK_URL,
            data=data,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = getattr(resp, "status", 200)
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            # urlopen raises HTTPError for non-2xx; surface as http_{code}.
            _set_last_error("http_%s" % getattr(exc, "code", "error"))
            _record_failure()
            return None
        if status != 200:
            _set_last_error("http_%s" % status)
            _record_failure()
            return None
        parsed = json.loads(raw.decode("utf-8"))
        results = parsed.get("results")
        if not isinstance(results, list):
            _set_last_error("results_not_list")
            _record_failure()
            return None
        ranked = []
        seen = set()
        n_docs = len(payload["documents"])
        for item in results:
            if not isinstance(item, dict):
                continue
            idx = item.get("index")
            score = item.get("relevance_score")
            if idx is None or score is None:
                continue
            try:
                idx_i = int(idx)
                score_f = float(score)
            except (TypeError, ValueError):
                continue
            if idx_i < 0 or idx_i >= n_docs or idx_i in seen:
                continue
            if not math.isfinite(score_f):
                continue
            seen.add(idx_i)
            ranked.append((idx_i, score_f))
        ranked.sort(key=lambda pair: pair[1], reverse=True)
        if top_n is not None:
            ranked = ranked[:top_n]
        _record_success()
        _set_last_error(None)
        return ranked
    except Exception as exc:
        # Client-side bad input is not a server fault — do not trip the circuit.
        if type(exc) in (TypeError, ValueError):
            _set_last_error(("bad_input: %s: %s" % (type(exc).__name__, exc))[:200])
            return None
        _set_last_error(err_type_and_tail(exc, 200))
        # RR-04: short leftover budgets time out by design; do not open the
        # circuit for 60s after 3 tight-budget timeouts. HTTP / refused / parse
        # and trusted timeouts (>= _MIN_TRUSTED_TIMEOUT) still count.
        _exc_name = type(exc).__name__.lower()
        _exc_msg = str(exc).lower()
        _is_timeout = "timeout" in _exc_name or "timed out" in _exc_msg
        try:
            _to = float(timeout)
        except (TypeError, ValueError):
            _to = _MIN_TRUSTED_TIMEOUT
        if not (_is_timeout and _to < _MIN_TRUSTED_TIMEOUT):
            _record_failure()
        return None
