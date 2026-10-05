"""Error codes and response envelopes (spec section 13.3).

Every non-2xx or application failure surfaced by API v2 uses one envelope:

    {"ok": false,
     "error": {"code": "...", "message": "...", "retryable": bool, "details": {...}},
     "request_id": "...", "state_version": N}

Upstream provider bodies/headers must be redacted before entering any
envelope, log line, or exception message.
"""
from __future__ import annotations

import re
from typing import Any

# Stable error codes. Do not rename casually: API v2 contract tests pin them.
PROVIDER_AUTH_FAILED = "PROVIDER_AUTH_FAILED"
PROVIDER_RATE_LIMITED = "PROVIDER_RATE_LIMITED"
PROVIDER_UNAVAILABLE = "PROVIDER_UNAVAILABLE"
PROVIDER_MODEL_MISSING = "PROVIDER_MODEL_MISSING"
PROVIDER_BAD_OUTPUT = "PROVIDER_BAD_OUTPUT"
PROVIDER_TIMEOUT = "PROVIDER_TIMEOUT"
CIRCUIT_OPEN = "CIRCUIT_OPEN"
SECRET_NOT_CONFIGURED = "SECRET_NOT_CONFIGURED"
SECRET_UNDECRYPTABLE = "SECRET_UNDECRYPTABLE"
CONFIG_INVALID = "CONFIG_INVALID"
STATE_CONFLICT = "STATE_CONFLICT"
GUARD_TOKEN_INVALID = "GUARD_TOKEN_INVALID"
GUARD_TOKEN_EXPIRED = "GUARD_TOKEN_EXPIRED"
NOT_FOUND = "NOT_FOUND"
BAD_REQUEST = "BAD_REQUEST"
VALIDATION_FAILED = "VALIDATION_FAILED"
GENERATION_UNAVAILABLE = "GENERATION_UNAVAILABLE"
BGE_UNAVAILABLE = "BGE_UNAVAILABLE"
NOT_IMPLEMENTED = "NOT_IMPLEMENTED"
INTERNAL = "INTERNAL"

# code -> (http_status, retryable-by-default)
_CODE_HTTP = {
    PROVIDER_AUTH_FAILED: (502, False),
    PROVIDER_RATE_LIMITED: (503, True),
    PROVIDER_UNAVAILABLE: (502, True),
    PROVIDER_MODEL_MISSING: (502, False),
    PROVIDER_BAD_OUTPUT: (422, False),
    PROVIDER_TIMEOUT: (504, True),
    CIRCUIT_OPEN: (503, True),
    SECRET_NOT_CONFIGURED: (409, False),
    SECRET_UNDECRYPTABLE: (409, False),
    CONFIG_INVALID: (422, False),
    STATE_CONFLICT: (409, False),
    GUARD_TOKEN_INVALID: (409, False),
    GUARD_TOKEN_EXPIRED: (409, False),
    NOT_FOUND: (404, False),
    BAD_REQUEST: (400, False),
    VALIDATION_FAILED: (422, False),
    GENERATION_UNAVAILABLE: (503, True),
    BGE_UNAVAILABLE: (503, True),
    NOT_IMPLEMENTED: (501, False),
    INTERNAL: (500, False),
}

_CREDENTIAL_VALUE = r"""(?:"(?:\\.|[^"\\])*(?:"|$)|'(?:\\.|[^'\\])*(?:'|$)|[^\s,;'"}\]]+)"""
_REDACT_PATTERNS = [
    # Consume the scheme before an unquoted credential; quoted values may
    # contain spaces or be cut short by an upstream error-body size limit.
    re.compile(
        r"""(?i)(\bauthorization['"]?\s*[:=]\s*(?:(?:bearer|basic)\s+)?)("""
        + _CREDENTIAL_VALUE + ")"
    ),
    re.compile(r"(?i)(\bbearer\s+)(" + _CREDENTIAL_VALUE + ")"),
    re.compile(r"""(?i)(\bapi[_-]?key['"]?\s*[:=]\s*)(""" + _CREDENTIAL_VALUE + ")"),
    re.compile(r"\bsk-[A-Za-z0-9._\-]+"),
]


def redact(text: str, limit: int = 400) -> str:
    """Strip credential-shaped substrings and bound the length."""
    if not text:
        return ""

    def mask(match):
        if not match.lastindex:
            return "***"
        value = match.group(2)
        if value[0] in ("'", '"'):
            closing = value[0] if len(value) > 1 and value[-1] == value[0] else ""
            return match.group(1) + value[0] + "***" + closing
        return match.group(1) + "***"

    out = str(text)
    for pat in _REDACT_PATTERNS:
        out = pat.sub(mask, out)
    return out[:limit]


class QAgentError(Exception):
    """Application error carrying a stable code for the v2 envelope."""

    def __init__(self, code: str, message: str, *, retryable: bool | None = None,
                 http_status: int | None = None, details: dict[str, Any] | None = None):
        super().__init__(message)
        default_http, default_retry = _CODE_HTTP.get(code, (500, False))
        self.code = code
        self.message = redact(message)
        self.retryable = default_retry if retryable is None else bool(retryable)
        self.http_status = default_http if http_status is None else int(http_status)
        self.details = details or {}


def error_envelope(err: QAgentError, request_id: str, state_version: int) -> dict[str, Any]:
    return {
        "ok": False,
        "error": {
            "code": err.code,
            "message": err.message,
            "retryable": err.retryable,
            "details": err.details,
        },
        "request_id": request_id,
        "state_version": state_version,
    }


def ok_envelope(payload: dict[str, Any], request_id: str, state_version: int) -> dict[str, Any]:
    out = {"ok": True, "request_id": request_id, "state_version": state_version}
    out.update(payload)
    return out
