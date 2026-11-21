"""Operation guard: dry-run plans + short-lived confirmation tokens (spec 10).

A dangerous action executes only with a token bound to (plan hash, action,
expected state version). Tokens are HMAC-signed with a per-process random
key, expire quickly, and are single-use. A changed plan changes the hash and
invalidates the token; a stale state version is rejected before execution.
"""
from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import os
import threading
import time
from typing import Any

from .errors import GUARD_TOKEN_EXPIRED, GUARD_TOKEN_INVALID, QAgentError

DEFAULT_TTL_SEC = 300


def _utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def plan_hash(plan: dict[str, Any]) -> str:
    canonical = json.dumps(plan, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class OperationGuard:
    def __init__(self, ttl_sec: int = DEFAULT_TTL_SEC):
        self._key = os.urandom(32)  # per-process: restart invalidates outstanding tokens
        self.ttl_sec = int(ttl_sec)
        self._lock = threading.RLock()
        self._issued: dict[str, dict[str, Any]] = {}  # token_hash -> record

    def _sign(self, payload: str) -> str:
        return hmac.new(self._key, payload.encode("utf-8"), hashlib.sha256).hexdigest()

    def dry_run(self, action: str, scope: dict[str, Any],
                expected_state_version: int, impact: dict[str, Any]) -> dict[str, Any]:
        """Produce the plan, its hash, and a confirmation token bound to it."""
        plan = {
            "action": action,
            "scope": scope,
            "expected_state_version": int(expected_state_version),
            "impact": impact,
        }
        ph = plan_hash(plan)
        expires_mono = time.monotonic() + self.ttl_sec
        expires = _utc_now() + datetime.timedelta(seconds=self.ttl_sec)
        exp_iso = expires.isoformat(timespec="seconds")
        # A plan may be requested again within one second. Its old confirmation
        # must stay consumed/expired; each issuance needs an independent identity.
        nonce = os.urandom(16).hex()
        token = self._sign(f"{ph}|{action}|{expected_state_version}|{exp_iso}|{nonce}")
        with self._lock:
            self._issued[hashlib.sha256(token.encode()).hexdigest()] = {
                "plan_hash": ph, "action": action,
                "expected_state_version": int(expected_state_version),
                "expires": expires, "expires_mono": expires_mono, "used": False,
            }
        return {"plan": plan, "plan_hash": ph,
                "confirmation_token": token, "expires_at": exp_iso}

    def validate_and_consume(self, *, token: str, action: str,
                             plan: dict[str, Any],
                             current_state_version: int) -> dict[str, Any]:
        """Single-use validation. Raises on any mismatch; consumes on success."""
        if not token:
            raise QAgentError(GUARD_TOKEN_INVALID, "confirmation_token is required")
        th = hashlib.sha256(token.encode()).hexdigest()
        with self._lock:
            rec = self._issued.get(th)
            if not rec:
                raise QAgentError(GUARD_TOKEN_INVALID,
                                  "unknown confirmation token (restart or never issued)")
            if rec["used"]:
                raise QAgentError(GUARD_TOKEN_INVALID, "confirmation token already used")
            if time.monotonic() > rec["expires_mono"]:
                raise QAgentError(GUARD_TOKEN_EXPIRED, "confirmation token expired")
            if rec["action"] != action:
                raise QAgentError(GUARD_TOKEN_INVALID,
                                  f"token bound to action '{rec['action']}', not '{action}'")
            ph = plan_hash(plan)
            if ph != rec["plan_hash"]:
                raise QAgentError(GUARD_TOKEN_INVALID,
                                  "plan changed since dry-run; request a new dry-run")
            if int(current_state_version) != rec["expected_state_version"]:
                raise QAgentError(GUARD_TOKEN_INVALID,
                                  f"state_version moved ({rec['expected_state_version']} -> "
                                  f"{current_state_version}); request a new dry-run")
            rec["used"] = True
            return {"validated": True, "plan_hash": ph, "action": action}

    def sweep_expired(self) -> int:
        now = time.monotonic()
        with self._lock:
            stale = [k for k, v in self._issued.items() if v["expires_mono"] < now or v["used"]]
            for k in stale:
                self._issued.pop(k, None)
        return len(stale)
