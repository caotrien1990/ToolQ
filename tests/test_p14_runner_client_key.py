"""WHY: a missing POST response must still leave a client-known recovery handle."""
import json
import time
from urllib.parse import parse_qs, urlparse

import pytest

from clm_lib.qnight_pass import Frame
from test_qnight_runner_p5_regressions import runner


_WAIT_CAP_SEC = 2.0


@pytest.fixture
def prepared_frame(monkeypatch, tmp_path):
    """Run the drain against a prepared pass frame instead of ambient state.

    A drain POST goes through _admitted_post, whose admission wait reads the
    module-global _PASS_FRAME: with no frame there is no wait, but a frame
    leaked by an earlier main() test arms the production writer cap against
    the live ledger. Prepare the frame the way the runner's own suites do
    (pass_runner / _small_cap): a real Frame with both wait metrics shrunk
    to _WAIT_CAP_SEC, the ledger and state redirected to the test sandbox,
    and the pause channel closed.
    """
    frame = Frame({}, time.time(), time.monotonic())
    frame.metrics["inprocess_wait_s"] = _WAIT_CAP_SEC
    frame.metrics["writer_wait_s"] = _WAIT_CAP_SEC
    monkeypatch.setattr(runner, "_PASS_FRAME", frame)
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    monkeypatch.setattr(runner, "LEDGER", ledger)
    monkeypatch.setattr(runner, "STATE", ledger / "qnight_state.json")
    monkeypatch.setattr(runner, "qpause_requested", lambda: False)
    return frame


def test_runner_keeps_client_key_before_send_even_when_response_lost(monkeypatch, tmp_path, prepared_frame):
    sent = []
    def post(url, body, timeout):
        assert url.endswith("/review_ingest")
        sent.append(json.loads(body))
        raise TimeoutError("HTTP_REQUEST_DEADLINE")
    monkeypatch.setattr(runner, "_ka_post", post)
    reply, apply, _, error = runner._drain_published_queues(tmp_path)
    assert len(sent) == 1 and error
    assert reply["client_key"] == sent[0]["client_key"]
    assert reply["client_key"].startswith("ck_")
    assert parse_qs(urlparse(reply["outcome_url"]).query)["client_key"] == [reply["client_key"]]
    assert reply["retryable"] is False and reply["poll_required"] is True
    assert apply["skipped"] == "review_ingest_failed"


def test_distinct_drains_are_distinct_intents_without_post_retry(monkeypatch, tmp_path, prepared_frame):
    keys = []
    def post(url, body, timeout):
        keys.append(json.loads(body)["client_key"])
        raise ConnectionResetError("response lost")
    monkeypatch.setattr(runner, "_ka_post", post)
    for _ in range(2):
        runner._drain_published_queues(tmp_path)
    assert len(set(keys)) == 2
