"""Test that provider.generate() timeout is handled gracefully."""
from __future__ import annotations

import time
from unittest.mock import MagicMock, patch

import pytest

from .errors import PROVIDER_TIMEOUT, QAgentError
from .pipeline import PROVIDER_TIMEOUT_SEC, DistillPipeline


@pytest.fixture
def slow_provider():
    """Provider that blocks for 10s on generate()."""
    prov = MagicMock()
    prov.generate.side_effect = lambda *a, **kw: (time.sleep(10) or {"content": "ok"})
    return prov


@pytest.fixture
def fast_provider():
    """Provider that returns immediately."""
    prov = MagicMock()
    prov.generate.return_value = {"content": '{"points":[]}'}
    return prov


class TestGenerateWithTimeout:
    def test_fast_provider_succeeds(self, fast_provider):
        """Normal call completes within timeout."""
        pipeline = DistillPipeline.__new__(DistillPipeline)
        pipeline.provider = fast_provider
        result = pipeline._generate_with_timeout(
            [{"role": "user", "content": "test"}], max_tokens=100)
        assert result["content"] == '{"points":[]}'
        fast_provider.generate.assert_called_once()

    def test_slow_provider_raises_timeout(self):
        """Slow provider triggers PROVIDER_TIMEOUT error."""
        def slow_gen(*a, **kw):
            time.sleep(5)
            return {"content": "never"}

        prov = MagicMock()
        prov.generate.side_effect = slow_gen

        pipeline = DistillPipeline.__new__(DistillPipeline)
        pipeline.provider = prov

        with patch("q_agent.pipeline.PROVIDER_TIMEOUT_SEC", 1):
            with pytest.raises(QAgentError) as exc_info:
                pipeline._generate_with_timeout(
                    [{"role": "user", "content": "test"}], max_tokens=100)
            assert exc_info.value.code == PROVIDER_TIMEOUT
            assert "1s" in exc_info.value.message

    def test_timeout_constant_default(self):
        """Default timeout is 120 seconds."""
        assert PROVIDER_TIMEOUT_SEC == 120

    def test_timeout_error_is_retryable(self):
        """PROVIDER_TIMEOUT is marked retryable."""
        err = QAgentError(PROVIDER_TIMEOUT, "timed out")
        assert err.retryable is True
        assert err.http_status == 504

    def test_three_timeouts_leave_at_most_one_named_thread(self):
        """Sequential timeouts must not stack leftover prov-gen threads.

        ThreadPoolExecutor cannot hard-cancel a running future. The residual
        fix reuses ONE class-level executor so leftover work is bounded to
        1 named thread, not N.
        """
        import threading

        release = threading.Event()

        def slow_gen(*a, **kw):
            release.wait(timeout=30)
            return {"content": "never"}

        prov = MagicMock()
        prov.generate.side_effect = slow_gen
        pipeline = DistillPipeline.__new__(DistillPipeline)
        pipeline.provider = prov

        def _named_leftover() -> list[threading.Thread]:
            return [t for t in threading.enumerate()
                    if t.is_alive() and t.name.startswith("prov-gen")]

        with patch("q_agent.pipeline.PROVIDER_TIMEOUT_SEC", 0.05):
            for _ in range(3):
                with pytest.raises(QAgentError) as exc_info:
                    pipeline._generate_with_timeout(
                        [{"role": "user", "content": "test"}], max_tokens=100)
                assert exc_info.value.code == PROVIDER_TIMEOUT

        leftover = _named_leftover()
        assert len(leftover) <= 1, (
            f"expected <=1 leftover prov-gen thread, got {len(leftover)}: "
            f"{[t.name for t in leftover]}"
        )
        release.set()
