"""Bounded process-local observations; health checks never launch retrieval or write DB."""
from collections import deque
import math
import threading
import time


class RetrievalHealth:
    WINDOW_S = 300.
    MAX_SAMPLES = 128
    MIN_SAMPLES = 5
    DEGRADED_RATE = 0.5
    SLOW_BUDGET_FRACTION = 0.9

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._samples = deque(maxlen=self.MAX_SAMPLES)
        self._lock = threading.Lock()

    def record(self, result, *, elapsed_ms, budget_s):
        elapsed = max(0., float(elapsed_ms))
        budget = max(0., float(budget_s))
        if not math.isfinite(elapsed) or not math.isfinite(budget):
            return
        sample = (elapsed, bool(result.get("degraded") or result.get("partial")),
                  result.get("ok") is False, elapsed >= budget * 1000 * self.SLOW_BUDGET_FRACTION)
        with self._lock:
            self._samples.append((self._clock(), *sample))

    def snapshot(self):
        with self._lock:
            now = self._clock()
            while self._samples and now - self._samples[0][0] > self.WINDOW_S:
                self._samples.popleft()
            samples = tuple(self._samples)
        n = len(samples)
        elapsed = sorted(s[1] for s in samples)
        degraded = sum(s[2] for s in samples)
        failed = sum(s[3] for s in samples)
        slow = sum(s[4] for s in samples)
        bad = sum(any(s[2:]) for s in samples)
        status = "unknown" if n < self.MIN_SAMPLES else (
            "degraded" if bad / n >= self.DEGRADED_RATE else "healthy")
        return {
            "status": status, "scope": "process_read_routes", "passive": True,
            "window_s": self.WINDOW_S, "max_samples": self.MAX_SAMPLES,
            "min_samples": self.MIN_SAMPLES, "bad_rate_threshold": self.DEGRADED_RATE,
            "slow_budget_fraction": self.SLOW_BUDGET_FRACTION, "samples": n,
            "degraded_rate": degraded / n if n else None,
            "failed_rate": failed / n if n else None,
            "slow_rate": slow / n if n else None,
            "p50_ms": elapsed[max(0, math.ceil(n * .5) - 1)] if n else None,
            "p95_ms": elapsed[max(0, math.ceil(n * .95) - 1)] if n else None,
            "last_sample_age_s": round(now - samples[-1][0], 3) if n else None,
        }


_RECENT = RetrievalHealth()


def record(result, *, elapsed_ms, budget_s):
    _RECENT.record(result, elapsed_ms=elapsed_ms, budget_s=budget_s)


def snapshot():
    return _RECENT.snapshot()
