"""Passive handler-error observations; health never launches handlers or writes DB.

QSAVE M15 recorder (draft-v36 §10.1 + plan S8(A)1-7). Shaped after
bin/clm_lib/retrieval_health.py but NOT mirroring it exactly - the divergences
are deliberate: dispatcher-known record fields (no elapsed/budget), TWO bounded
stores (counted errors vs designed-degraded packets), MAX_SAMPLES 1000 per
bucket, NO rate rule, working-copy window pruning, never-raise entry points
with a deep-copied last-good pair. Stdlib-only; no I/O, no probe, no query.
"""
from collections import deque
import copy
import threading
import time


class HandlerHealth:
    WINDOW_S = 300.
    MAX_SAMPLES = 1000
    MIN_SAMPLES = 5

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._counted = deque(maxlen=self.MAX_SAMPLES)
        self._degraded = deque(maxlen=self.MAX_SAMPLES)
        self._lock = threading.Lock()
        self._dropped = 0
        self._evicted = 0
        self._snapshot_failures = 0
        self._last_good = None  # (deep-copied aggregates, computed_at) - success-only

    def record(self, path, error_name, *, degraded=False, committed=False):
        # NEVER-RAISE (§10.1(g)): observability never fails a request.
        try:
            if not isinstance(path, str) or not isinstance(error_name, str):
                # Non-string DROP + lifetime count; coercion is FORBIDDEN (§10.1(c)).
                with self._lock:
                    self._dropped += 1
                return
            store = self._degraded if degraded else self._counted
            with self._lock:
                if len(store) == store.maxlen:
                    self._evicted += 1  # oldest-eviction AT INSERT, per bucket (§10.1(e))
                store.append((self._clock(), path, error_name,
                              bool(degraded), bool(committed)))
        except Exception:
            try:
                with self._lock:
                    self._dropped += 1
            except Exception:
                pass

    def _aggregate(self, now):
        # Working-copy pruning (§10.1(f)): strictly-older-than '>' expires; an
        # exactly-WINDOW_S-old sample is kept. The stores are NEVER pruned here.
        counted = [s for s in self._counted if now - s[0] <= self.WINDOW_S]
        degraded = [s for s in self._degraded if now - s[0] <= self.WINDOW_S]
        by_path = {}
        for sample in counted:
            by_path[sample[1]] = by_path.get(sample[1], 0) + 1
        return {
            "status": "degraded" if len(counted) >= self.MIN_SAMPLES else "unknown",
            "scope": "handler",
            "passive": True,
            "window_s": self.WINDOW_S,
            "max_samples": self.MAX_SAMPLES,
            "min_samples": self.MIN_SAMPLES,
            "samples": len(counted),
            "degraded_packets": len(degraded),
            "by_path": by_path,
            "dropped": self._dropped,
            "evicted": self._evicted,
            "snapshot_failures": self._snapshot_failures,
        }

    def _failed_serve(self):
        # §10.1(g): in-age last-good pair serves WITH ITS STORED STATUS (count
        # rule suspended), deep-copied, live lifetime counters patched in. The
        # stored pair is never mutated. NO-PAIR / expired: fresh empty-shape
        # dict, window aggregates zeroed, lifetime counters CURRENT (including
        # this failure's increment), status unknown. Fresh dict per serve (A390).
        try:
            pair = self._last_good
            if pair is not None and self._clock() - pair[1] <= self.WINDOW_S:
                served = copy.deepcopy(pair[0])
                served["dropped"] = self._dropped
                served["evicted"] = self._evicted
                served["snapshot_failures"] = self._snapshot_failures
                return served
        except Exception:
            pass
        return {
            "status": "unknown", "scope": "handler", "passive": True,
            "window_s": self.WINDOW_S, "max_samples": self.MAX_SAMPLES,
            "min_samples": self.MIN_SAMPLES, "samples": 0,
            "degraded_packets": 0, "by_path": {},
            "dropped": self._dropped, "evicted": self._evicted,
            "snapshot_failures": self._snapshot_failures,
        }

    def snapshot(self):
        # NEVER-RAISE (§10.1(g)); one shared lock with record() (§10.1(g)).
        with self._lock:
            try:
                now = self._clock()
                aggregates = self._aggregate(now)
                # Stored ONLY on a successful computation; a failed serve never
                # re-stamps computed_at (D11-B). Deep copy: stored pair and
                # returned dict are never the same object (D15-D).
                self._last_good = (copy.deepcopy(aggregates), now)
                return aggregates
            except Exception:
                self._snapshot_failures += 1
                return self._failed_serve()


_RECENT = HandlerHealth()


def record(path, error_name, *, degraded=False, committed=False):
    _RECENT.record(path, error_name, degraded=degraded, committed=committed)


def snapshot():
    return _RECENT.snapshot()
