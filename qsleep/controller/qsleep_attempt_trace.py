"""Producer-owned QSleep attribution, separate from authorization and replay IDs."""
from __future__ import annotations

from contextvars import ContextVar
from functools import wraps
import inspect
import os
import secrets
from typing import Any, Callable
from urllib.parse import urlsplit, urlunsplit

_STATE: ContextVar[dict[str, Any] | None] = ContextVar("qsleep_attempt_trace", default=None)


def _endpoint(value) -> str | None:
    """Endpoint provenance never persists credentials, query values or fragments."""
    try:
        parts = urlsplit(str(value or ""))
        if parts.scheme not in ("http", "https") or not parts.hostname:
            return None
        host = parts.hostname
        if ":" in host:
            host = "[" + host + "]"
        if parts.port is not None:
            host += ":" + str(parts.port)
        return urlunsplit((parts.scheme, host, parts.path or "/", "", ""))
    except ValueError:
        return None


def attempt_scope(fn: Callable[..., Any]) -> Callable[..., Any]:
    @wraps(fn)
    def run(*args, **kwargs) -> Any:
        state = {
            "run_id": os.environ.get("QSLEEP_WORKFLOW_RUN_ID") or None,
            "attempt_id": os.environ.get("QSLEEP_ATTEMPT_ID") or secrets.token_hex(16),
            "current": None, "failure": None,
        }
        token = _STATE.set(state)
        try:
            value = fn(*args, **kwargs)
            if isinstance(value, dict) and value.get("attempted") is not False:
                context = state["failure"] or {
                    "stage": "qsleep.cluster", "endpoint": None,
                    "request_id": None, "request_attempt": None,
                }
                value["provenance"] = {
                    "run_id": state["run_id"], "attempt_id": state["attempt_id"], **context,
                }
            return value
        finally:
            _STATE.reset(token)
    return run


def trace_stage(stage: str | Callable[..., str], *, endpoint=None, failed_result=None):
    """Decorate the producer boundary once, rather than each error-return branch."""
    def decorate(fn: Callable[..., Any]):
        signature = inspect.signature(fn)

        @wraps(fn)
        def run(*args, **kwargs):
            state = _STATE.get()
            if state is None:
                return fn(*args, **kwargs)
            bound = signature.bind(*args, **kwargs)
            bound.apply_defaults()
            current = {
                "stage": stage(bound.arguments) if callable(stage) else stage,
                "endpoint": _endpoint(endpoint(bound.arguments)) if callable(endpoint) else _endpoint(endpoint),
                "request_id": None, "request_attempt": None,
            }
            previous = state["current"]
            state["current"] = current
            state["failure"] = None
            try:
                value = fn(*args, **kwargs)
                if failed_result is not None:
                    if failed_result(value):
                        if state["failure"] is None:
                            state["failure"] = dict(current)
                    else:
                        state["failure"] = None
                return value
            except Exception:
                # Preserve the inner producer when a surrounding stage catches
                # the same exception and returns a structured stop instead.
                if state["failure"] is None:
                    state["failure"] = dict(current)
                raise
            finally:
                state["current"] = previous
        return run
    return decorate


def trace_headers(*, attempt: int = 1) -> dict[str, str]:
    state = _STATE.get()
    if state is None or state["current"] is None:
        return {}
    request_id = secrets.token_hex(16)
    state["current"].update(request_id=request_id, request_attempt=attempt)
    return {"X-Request-ID": request_id, "X-QSleep-Attempt-ID": str(state["attempt_id"])}
