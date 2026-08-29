"""P2A residual: timed-out generate is cancelled; busy slot refuses, does not clear."""
from __future__ import annotations

import sys
import threading
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from q_agent.errors import PROVIDER_TIMEOUT, QAgentError
from q_agent.pipeline import DistillPipeline


@pytest.fixture(autouse=True)
def _reset_provider_slot():
    DistillPipeline._provider_busy = False
    DistillPipeline._provider_cancel.clear()
    yield
    DistillPipeline._provider_busy = False
    DistillPipeline._provider_cancel.set()
    DistillPipeline._provider_busy = False
    DistillPipeline._provider_cancel.clear()


def _pipe(generate):
    pipeline = DistillPipeline.__new__(DistillPipeline)
    prov = MagicMock()
    prov.generate.side_effect = generate
    pipeline.provider = prov
    return pipeline


def test_busy_flag_refuses_rather_than_queue():
    DistillPipeline._provider_busy = True
    pipeline = _pipe(lambda *a, **k: {"content": "nope"})
    with pytest.raises(QAgentError) as exc:
        pipeline._generate_with_timeout([{"role": "user", "content": "t"}])
    assert exc.value.code == PROVIDER_TIMEOUT
    assert "refuse rather than queue" in exc.value.message
    assert DistillPipeline._provider_busy is True
    pipeline.provider.generate.assert_not_called()


def test_timeout_calls_future_cancel(monkeypatch):
    cancelled = {"n": 0}
    release = threading.Event()

    def slow(*a, **k):
        release.wait(timeout=30)
        return {"content": "late"}

    orig = DistillPipeline._shared_provider_executor

    class Wrapped:
        def submit(self, fn):
            inner = orig().submit(fn)

            class Track:
                def result(self, timeout=None):
                    return inner.result(timeout=timeout)

                def cancel(self):
                    cancelled["n"] += 1
                    return inner.cancel()

            return Track()

    pipeline = _pipe(slow)
    monkeypatch.setattr(DistillPipeline, "_shared_provider_executor", lambda self=None: Wrapped())
    monkeypatch.setattr("q_agent.pipeline.PROVIDER_TIMEOUT_SEC", 0.15)
    with pytest.raises(QAgentError) as exc:
        pipeline._generate_with_timeout([{"role": "user", "content": "t"}])
    assert exc.value.code == PROVIDER_TIMEOUT
    assert cancelled["n"] == 1
    release.set()
    time.sleep(0.2)


def test_second_call_does_not_clear_cancel_while_leftover_runs(monkeypatch):
    release = threading.Event()

    def slow(*a, **k):
        release.wait(timeout=30)
        return {"content": "late"}

    pipeline = _pipe(slow)
    monkeypatch.setattr("q_agent.pipeline.PROVIDER_TIMEOUT_SEC", 0.15)
    with pytest.raises(QAgentError):
        pipeline._generate_with_timeout([{"role": "user", "content": "t"}])
    assert DistillPipeline._provider_busy is True
    assert DistillPipeline._provider_cancel.is_set()
    with pytest.raises(QAgentError) as exc:
        pipeline._generate_with_timeout([{"role": "user", "content": "t"}])
    assert "refuse rather than queue" in exc.value.message
    assert DistillPipeline._provider_cancel.is_set()
    release.set()
    deadline = time.time() + 2
    while DistillPipeline._provider_busy and time.time() < deadline:
        time.sleep(0.05)
