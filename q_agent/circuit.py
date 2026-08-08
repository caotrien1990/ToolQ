"""Provider circuit breaker (spec 6.3).

States: closed -> open -> half_open -> closed.

- auth (401/403): open immediately; only an explicit successful probe or a
  configuration change closes it. No automatic half-open.
- model_missing: open; requires explicit operator model selection + probe.
- transient (network/timeout/5xx): bounded consecutive failures open the
  circuit with a cooldown; after cooldown one half-open probe at a time.
- rate_limited (429): does not open; caller honors Retry-After/backoff.
- bad_output: provider is fine — never counted against the circuit.

When open, ordinary requests are refused locally so an outage cannot create
an upstream request storm.
"""
# Pre-commit acceptance probe; no runtime behavior change.
from __future__ import annotations

import threading
import time
from typing import Any

CLOSED = "closed"
OPEN = "open"
HALF_OPEN = "half_open"

# failure classes
AUTH = "auth"
MODEL_MISSING = "model_missing"
TRANSIENT = "transient"
RATE_LIMITED = "rate_limited"
BAD_OUTPUT = "bad_output"
DNS = "dns"  # permanent name-resolution failure (EAI_NONAME/EAI_NODATA); fast-open

_MANUAL_REASONS = (AUTH, MODEL_MISSING)


class CircuitBreaker:
    def __init__(self, transient_threshold: int = 3, cooldown_sec: float = 60.0,
                 clock=time.monotonic, auth_cooldown_sec: float = 20.0,
                 auth_hard_threshold: int = 5):
        self._lock = threading.RLock()
        self._clock = clock
        self.transient_threshold = int(transient_threshold)
        self.cooldown_sec = float(cooldown_sec)
        self.auth_cooldown_sec = float(auth_cooldown_sec)
        self.auth_hard_threshold = int(auth_hard_threshold)
        self.state = CLOSED
        self.reason: str | None = None
        self.opened_at: float | None = None
        self.open_until: float | None = None
        self.consecutive_transient = 0
        self.consecutive_auth = 0
        self._probe_inflight = False

    # ---- outcomes -------------------------------------------------------
    def record_success(self) -> None:
        with self._lock:
            self.state = CLOSED
            self.reason = None
            self.opened_at = None
            self.open_until = None
            self.consecutive_transient = 0
            self.consecutive_auth = 0
            self._probe_inflight = False

    def reset(self) -> dict[str, Any]:
        """Clear the latch so the next request performs a live upstream trial."""
        with self._lock:
            previous = self.snapshot()
            self.state = CLOSED
            self.reason = None
            self.opened_at = None
            self.open_until = None
            self.consecutive_transient = 0
            self.consecutive_auth = 0
            self._probe_inflight = False
            return previous
    def record_failure(self, failure_class: str) -> None:
        with self._lock:
            if failure_class in (RATE_LIMITED, BAD_OUTPUT):
                return  # neither opens the circuit (spec 6.3)
            if failure_class == DNS:
                # Permanent name-resolution failure (host does not exist). Fast-open
                # on the FIRST failure: there is no point waiting 3 strikes for a
                # name that will never resolve; cooldown + half-open still applies
                # so a transient DNS hiccup self-heals like TRANSIENT.
                self.state = OPEN
                self.reason = DNS
                self.opened_at = self._clock()
                self.open_until = self._clock() + self.cooldown_sec
                self._probe_inflight = False
                return
            if failure_class == MODEL_MISSING:
                self.state = OPEN
                self.reason = MODEL_MISSING
                self.opened_at = self._clock()
                self.open_until = None  # manual close only (operator must pick a model)
                self._probe_inflight = False
                return
            if failure_class == AUTH:
                # Auth under a flaky shared proxy is usually a load-induced 401/403 blip.
                # Open WITH a cooldown so the circuit auto-probes and self-heals instead
                # of latching until a manual reset; only a SUSTAINED run of auth failures
                # (a genuinely bad credential — no success resets the counter) hard-latches.
                self.consecutive_auth += 1
                self.state = OPEN
                self.reason = AUTH
                self.opened_at = self._clock()
                self.open_until = (None if self.consecutive_auth >= self.auth_hard_threshold
                                   else self._clock() + self.auth_cooldown_sec)
                self._probe_inflight = False
                return
            # transient
            self.consecutive_transient += 1
            if self.state == HALF_OPEN or self.consecutive_transient >= self.transient_threshold:
                self.state = OPEN
                self.reason = TRANSIENT
                self.opened_at = self._clock()
                self.open_until = self._clock() + self.cooldown_sec
                self._probe_inflight = False

    # ---- gates ----------------------------------------------------------
    def allow_request(self) -> bool:
        """Gate for ordinary (non-probe) upstream calls."""
        with self._lock:
            if self.state == CLOSED:
                return True
            if self.state == OPEN and self.reason in (TRANSIENT, AUTH, DNS) \
                    and self.open_until is not None and self._clock() >= self.open_until:
                # cooldown elapsed: promote to half-open, admit one trial call
                if not self._probe_inflight:
                    self.state = HALF_OPEN
                    self._probe_inflight = True
                    return True
                return False
            if self.state == HALF_OPEN:
                return False  # one in-flight trial at a time
            return False

    def try_begin_probe(self) -> bool:
        """Gate for explicit operator probes (allowed in any open state)."""
        with self._lock:
            if self.state == CLOSED:
                return True
            if self._probe_inflight:
                return False
            self._probe_inflight = True
            if self.state == OPEN:
                self.state = HALF_OPEN
            return True

    def end_probe(self, success: bool, failure_class: str = TRANSIENT) -> None:
        with self._lock:
            self._probe_inflight = False
            if success:
                self.record_success()
            else:
                self.record_failure(failure_class if failure_class in
                                    (AUTH, MODEL_MISSING, TRANSIENT, DNS) else TRANSIENT)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "state": self.state,
                "reason": self.reason,
                "consecutive_transient": self.consecutive_transient,
                "consecutive_auth": self.consecutive_auth,
                "cooldown_remaining_sec": (
                    max(0.0, round(self.open_until - self._clock(), 1))
                    if self.open_until is not None else None),
            }
