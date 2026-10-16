"""A failed queue ingest must not be reported as an apply_all timeout."""
import json

import pytest

from test_qnight_runner_p5_regressions import runner


@pytest.mark.parametrize("failed_stage", ["review_ingest", "redistill_apply"])
def test_queue_drain_attributes_deadline_to_actual_endpoint(monkeypatch, tmp_path, failed_stage):
    calls = []
    def post(url, body, timeout):
        stage = "review_ingest" if url.endswith("/review_ingest") else "redistill_apply"
        calls.append(stage)
        if stage == failed_stage:
            raise TimeoutError("HTTP_REQUEST_DEADLINE")
        return json.dumps({"ok": True}).encode()
    monkeypatch.setattr(runner, "_ka_post", post)
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "isolated-test")
    monkeypatch.setattr(runner, "qpause_requested", lambda: False)
    monkeypatch.setattr(runner, "LEDGER", tmp_path / "ledger")
    review, apply, paused, error = runner._drain_published_queues(tmp_path)
    failed = review if failed_stage == "review_ingest" else apply
    assert failed["ok"] is False and failed["stage"] == failed_stage
    assert failed["error_name"] == "TimeoutError"
    assert "HTTP_REQUEST_DEADLINE" in failed["error"] and error
    assert not paused and calls.count(failed_stage) == 1
    if failed_stage == "review_ingest":
        assert calls == ["review_ingest"]
        assert apply["skipped"] == "review_ingest_failed"
    else:
        assert review["ok"] is True


@pytest.mark.parametrize("payload", [[], None, 42, "not-a-result"])
@pytest.mark.parametrize("stage", ["review_ingest", "redistill_apply"])
def test_queue_drain_invalid_response_still_returns_structured_failure(monkeypatch, tmp_path, payload, stage):
    def post(url, body, timeout):
        current = "review_ingest" if url.endswith("/review_ingest") else "redistill_apply"
        return json.dumps(payload if current == stage else {"ok": True}).encode()
    monkeypatch.setattr(runner, "_ka_post", post)
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "isolated-test")
    monkeypatch.setattr(runner, "qpause_requested", lambda: False)
    monkeypatch.setattr(runner, "LEDGER", tmp_path / "ledger")
    review, apply, paused, error = runner._drain_published_queues(tmp_path)
    failed = review if stage == "review_ingest" else apply
    assert failed["ok"] is False and failed["stage"] == stage and error
