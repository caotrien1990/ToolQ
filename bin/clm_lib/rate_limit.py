"""Token-bucket rate limiter for HTTP ingest endpoints (defense-in-depth).

Why this exists: the ingest routes (/capture, /ingest_path, /review_ingest)
had no per-client throttle, so a runaway loop could flood the writer
pipeline. The API only listens on loopback, so this is NOT a security
boundary -- it is flood protection for the ingest path.

Design notes:
- Key is (client_ip, canonical_route); "/api/x" and "/x" share one bucket.
- Defaults are deliberately generous (120 req/min with a 120 burst) so
  normal localhost traffic never trips it; every knob is env-configurable.
- In-memory only: buckets die with the process. That is intentional -- a
  restart must not inherit a penalty box.
- check_ingest_limit() is the only entry point the HTTP layer needs.
"""
from __future__ import annotations

import os
import threading
import time

#: Routes whose handlers write to the ingest pipeline. Read routes are
#: intentionally untouched by this limiter.
INGEST_ROUTES = frozenset({
    "/capture",
    "/ingest_path",
    "/review_ingest",
})

ERROR_NAME = "RATE_LIMITED"


def _env_int(name: str, default: int) -> int:
    try:
        value = int(str(os.environ.get(name, "") or "").strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def _config() -> tuple[bool, float, float]:
    """Return (disabled, rate_per_second, burst_tokens).

    Read from env on every call: cheap, and lets operators tune without a
    code change. Buckets created under an older config keep working; only
    new buckets pick up the new numbers, which is fine for a loopback
    flood guard.
    """
    if str(os.environ.get("CLM_RL_INGEST_DISABLE", "")).strip() == "1":
        return True, 0.0, 0.0
    per_min = _env_int("CLM_RL_INGEST_PER_MIN", 120)
    burst = _env_int("CLM_RL_INGEST_BURST", per_min)
    return False, per_min / 60.0, float(burst)


def canonical_route(path: str) -> str | None:
    """Map a request path to its bucket route, or None if not limited."""
    p = (path or "").split("?", 1)[0]
    if p.startswith("/api/"):
        p = p[4:]
    return p if p in INGEST_ROUTES else None


class TokenBucket:
    """Single-key token bucket with an injectable clock (for tests)."""

    def __init__(self, rate_per_sec: float, capacity: float, *, clock=time.monotonic):
        self._rate = max(rate_per_sec, 1e-9)
        self._capacity = max(capacity, 1.0)
        self._clock = clock
        self._tokens = self._capacity
        self._updated = self._clock()

    def take(self, now: float | None = None) -> tuple[bool, float]:
        """Consume one token.

        Returns (allowed, retry_after_seconds). retry_after_seconds is 0.0
        when allowed, otherwise the seconds until the next token refills.
        """
        at = self._clock() if now is None else now
        elapsed = max(0.0, at - self._updated)
        self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
        self._updated = at
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True, 0.0
        return False, (1.0 - self._tokens) / self._rate


_lock = threading.Lock()
_buckets: dict[tuple[str, str], TokenBucket] = {}


def _reset_for_tests() -> None:
    with _lock:
        _buckets.clear()



def check_ingest_limit(client_ip: str, path: str, *, now: float | None = None) -> tuple[bool, float]:
    """Rate-limit gate for ingest routes.

    Returns (allowed, retry_after_seconds). Non-ingest routes and disabled
    config always allow. Apart from the in-memory bucket table this is a
    pure function of (client_ip, route, time).

    Note: the bucket table only ever holds loopback clients (the API
    refuses non-loopback hosts before this runs), so no eviction policy
    is needed.
    """
    route = canonical_route(path)
    if route is None:
        return True, 0.0
    disabled, rate, burst = _config()
    if disabled:
        return True, 0.0
    key = (client_ip or "", route)
    with _lock:
        bucket = _buckets.get(key)
        if bucket is None:
            bucket = _buckets[key] = TokenBucket(rate, burst)
        return bucket.take(now)
