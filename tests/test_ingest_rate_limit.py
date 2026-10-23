"""Rate limiting for ingest endpoints (defense-in-depth on a loopback API).

Why these tests exist: /capture, /ingest_path and /review_ingest had no
per-client throttle, so a runaway loop could flood the writer pipeline.
The limiter is a token bucket keyed by (client_ip, canonical_route) with
generous defaults, so normal localhost traffic never trips it.
"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib import rate_limit as rl  # noqa: E402


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    rl._reset_for_tests()
    monkeypatch.delenv("CLM_RL_INGEST_DISABLE", raising=False)
    monkeypatch.delenv("CLM_RL_INGEST_PER_MIN", raising=False)
    monkeypatch.delenv("CLM_RL_INGEST_BURST", raising=False)
    yield
    rl._reset_for_tests()


class _Clock:
    """Injectable clock: deterministic time, no real sleeps in tests."""

    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


def test_bucket_allows_burst_then_rejects_with_retry_after():
    # WHY: a short flood must be absorbed up to the burst, then shed with a
    # structured signal (retry_after) -- not a hang and not a 500.
    clock = _Clock()
    bucket = rl.TokenBucket(rate_per_sec=1.0, capacity=3.0, clock=clock)
    assert [bucket.take()[0] for _ in range(3)] == [True, True, True]
    allowed, retry_after = bucket.take()
    assert allowed is False
    assert retry_after > 0


def test_bucket_refills_over_time_without_operator_action():
    # WHY: the limiter must recover on its own; a client that backs off
    # gets service again without anyone clearing state.
    clock = _Clock()
    bucket = rl.TokenBucket(rate_per_sec=2.0, capacity=2.0, clock=clock)
    bucket.take()
    bucket.take()
    assert bucket.take()[0] is False
    clock.advance(0.6)  # refills ~1.2 tokens at 2/s
    assert bucket.take()[0] is True
    assert bucket.take()[0] is False


def test_api_prefix_shares_one_bucket():
    # WHY: /capture and /api/capture are the same logical route; separate
    # buckets would silently double the effective limit.
    assert rl.canonical_route("/api/capture") == "/capture"
    assert rl.canonical_route("/capture") == "/capture"
    assert rl.canonical_route("/api/ingest_path") == "/ingest_path"
    assert rl.canonical_route("/api/review_ingest") == "/review_ingest"


def test_non_ingest_routes_are_never_limited(monkeypatch):
    # WHY: read routes must be untouched by the ingest limiter -- a throttle
    # here must not degrade /ask, /pre_search or /observability.
    monkeypatch.setenv("CLM_RL_INGEST_PER_MIN", "1")
    monkeypatch.setenv("CLM_RL_INGEST_BURST", "1")
    now = 1000.0
    for _ in range(5):
        assert rl.check_ingest_limit("127.0.0.1", "/api/pre_search", now=now) == (True, 0.0)
    assert rl.canonical_route("/api/ask") is None


def test_limit_is_per_client_ip(monkeypatch):
    # WHY: one abusive client must not starve a different client.
    monkeypatch.setenv("CLM_RL_INGEST_BURST", "1")
    now = 2000.0
    assert rl.check_ingest_limit("127.0.0.1", "/capture", now=now)[0] is True
    assert rl.check_ingest_limit("127.0.0.1", "/capture", now=now)[0] is False
    assert rl.check_ingest_limit("127.0.0.2", "/capture", now=now)[0] is True


def test_limit_is_per_route(monkeypatch):
    # WHY: a /capture flood must not block /ingest_path for the same client.
    monkeypatch.setenv("CLM_RL_INGEST_BURST", "1")
    now = 3000.0
    assert rl.check_ingest_limit("127.0.0.1", "/capture", now=now)[0] is True
    assert rl.check_ingest_limit("127.0.0.1", "/capture", now=now)[0] is False
    assert rl.check_ingest_limit("127.0.0.1", "/ingest_path", now=now)[0] is True


def test_env_tuning_takes_effect_without_code_change(monkeypatch):
    # WHY: the generous default ships in prod, but tests (and operators)
    # need a tight limit without editing code.
    monkeypatch.setenv("CLM_RL_INGEST_PER_MIN", "60")
    monkeypatch.setenv("CLM_RL_INGEST_BURST", "2")
    now = 4000.0
    assert rl.check_ingest_limit("127.0.0.1", "/capture", now=now) == (True, 0.0)
    assert rl.check_ingest_limit("127.0.0.1", "/capture", now=now)[0] is True
    allowed, retry_after = rl.check_ingest_limit("127.0.0.1", "/capture", now=now)
    assert allowed is False
    assert retry_after > 0


def test_disable_env_switch_turns_limiter_off(monkeypatch):
    # WHY: if the limiter ever misfires in production, an operator must be
    # able to turn it off via env without a redeploy.
    monkeypatch.setenv("CLM_RL_INGEST_DISABLE", "1")
    monkeypatch.setenv("CLM_RL_INGEST_BURST", "1")
    now = 5000.0
    assert all(
        rl.check_ingest_limit("127.0.0.1", "/capture", now=now)[0]
        for _ in range(10)
    )


def test_rejected_shape_carries_rate_limited_error_name(monkeypatch):
    # WHY: callers (and the 429 path in do_POST) rely on the contract
    # {ok:false, error_name:"RATE_LIMITED"} -- assert the constant the
    # handler sends, not a hardcoded duplicate.
    assert rl.ERROR_NAME == "RATE_LIMITED"
    monkeypatch.setenv("CLM_RL_INGEST_BURST", "1")
    now = 6000.0
    rl.check_ingest_limit("127.0.0.1", "/review_ingest", now=now)
    allowed, retry_after = rl.check_ingest_limit("127.0.0.1", "/review_ingest", now=now)
    assert allowed is False
    assert isinstance(retry_after, float) and retry_after > 0
