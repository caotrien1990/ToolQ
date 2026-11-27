# -*- coding: utf-8 -*-
"""WHY: QNIGHT_QREMER400 transport regression (2026-11-27).

The landed capacity tests (test_qremer400_capacity_fixes.py) monkeypatch
hd.urlopen_deadline with a fake that raises HTTPError carrying an OPEN
BytesIO, so they never exercised the real transport handler. The real
handler called _close_quiet(exc) BEFORE re-raising, closing exc.fp;
loop_orchestrator's exc.read(2048) then hit ValueError, the capacity body
was lost, and a deterministic 400 was retried blindly and classified
json_corrupt (canary k1-k4b FAIL, probe read_bytes=0).

Every test here goes through the REAL urlopen_deadline:
  transport layer: stub urlopen= keyword raising a real HTTPError, with the
  original fp tracked so socket release is asserted, not assumed;
  full chain: monkeypatch urllib.request.urlopen (which urlopen_deadline
  resolves at call time) so _run_api_model runs the real transport AND the
  real classification/retry logic end to end.
"""
from __future__ import annotations

import io
import json
import sys
import time
import http.client
import urllib.error
import urllib.request
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT / "qsleep" / "controller", ROOT / "qsleep" / "schema",
           ROOT / "qsleep" / "ledger", ROOT / "qsleep", ROOT / "qsleep" / "bin"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import loop_orchestrator as lo  # noqa: E402
import _http_deadline as hd  # noqa: E402

CAPACITY_BODY = json.dumps({"error": {
    "code": 400,
    "message": "request (2875 tokens) exceeds the available context size (2048 tokens), try increasing it",
    "type": "exceed_context_size_error", "n_prompt_tokens": 2875, "n_ctx": 2048}})


def _raise_via_real_transport(code=400, body=None, fp=None, deadline_left=30.0):
    """Run the REAL hd.urlopen_deadline against a stub opener; return (exc, fp)."""
    payload = CAPACITY_BODY.encode("utf-8") if body is None else body
    orig_fp = fp if fp is not None else io.BytesIO(payload)
    hdrs = http.client.HTTPMessage()
    hdrs["Content-Type"] = "application/json"

    def stub(req, timeout=None):
        raise urllib.error.HTTPError("http://x/api", code, "Bad Request", hdrs, orig_fp)

    req = urllib.request.Request("http://x/api", data=b"{}", method="POST")
    with pytest.raises(urllib.error.HTTPError) as ei:
        hd.urlopen_deadline(req, time.monotonic() + deadline_left, urlopen=stub)
    return ei.value, orig_fp


# -- transport layer: the closed-fp regression itself ------------------

def test_real_transport_keeps_error_body_readable():
    exc, orig_fp = _raise_via_real_transport()
    got = exc.read(2048)  # exactly what loop_orchestrator:550 does
    assert got == CAPACITY_BODY.encode("utf-8"), "capacity body must survive the handler"
    assert orig_fp.closed, "the original socket fp must still be released"


def test_real_transport_preserves_exception_fields():
    exc, _ = _raise_via_real_transport(code=400)
    assert exc.code == 400
    assert exc.msg == "Bad Request"
    assert exc.filename == "http://x/api"
    assert exc.headers.get("Content-Type") == "application/json"
    assert str(exc) == "HTTP Error 400: Bad Request"
    assert hd.transient_transport_kind(exc) is None, "4xx classification unchanged"
    exc5, _ = _raise_via_real_transport(code=500)
    assert hd.transient_transport_kind(exc5) == "unavailable", "5xx classification unchanged"


def test_real_transport_close_after_reraise_is_safe():
    # clm_qnight_runner.py:62-66 closes the caught HTTPError then re-raises;
    # that close must not raise on the re-attached body.
    exc, orig_fp = _raise_via_real_transport()
    exc.close()
    assert orig_fp.closed


def test_real_transport_buffers_bounded_by_limit():
    big = b"x" * (hd.DEFAULT_BODY_LIMIT + 100)
    exc, orig_fp = _raise_via_real_transport(body=big)
    got = exc.read(hd.DEFAULT_BODY_LIMIT + 1000)
    assert len(got) == hd.DEFAULT_BODY_LIMIT, "buffer must respect DEFAULT_BODY_LIMIT"
    assert orig_fp.closed


def test_real_transport_body_read_failure_degrades_to_original():
    class BadFP(io.BytesIO):
        def read(self, *a):
            raise OSError("wire died mid-body")

    fp = BadFP(CAPACITY_BODY.encode("utf-8"))
    exc, orig_fp = _raise_via_real_transport(fp=fp)
    assert exc.code == 400, "handler must not crash when the body cannot be buffered"
    assert orig_fp.closed, "socket released even on the degraded path"


def test_real_transport_expired_deadline_still_timeout():
    req = urllib.request.Request("http://x/api", data=b"{}", method="POST")
    with pytest.raises(TimeoutError) as ei:
        hd.urlopen_deadline(req, time.monotonic() - 1, urlopen=lambda *a, **k: None)
    assert "HTTP_REQUEST_DEADLINE" in str(ei.value)


# -- full chain: real transport inside _run_api_model ------------------

def _patch_api_env(monkeypatch, tmp_path):
    monkeypatch.setenv("QSLEEP_API_ATTEMPTS", "3")
    monkeypatch.setenv("QSLEEP_DISTILL_MODEL", "test-model")
    monkeypatch.setattr(lo, "_extract_task_from_prompt", lambda p: {})
    monkeypatch.setattr(lo, "_api_capacity_props", lambda url, rd, ph: None)
    events = []
    monkeypatch.setattr(lo, "_log_event", lambda rd, ev, **kw: events.append((ev, kw)))
    return events


def test_full_chain_capacity_400_bails_after_one_post(tmp_path, monkeypatch):
    events = _patch_api_env(monkeypatch, tmp_path)
    calls = []

    def stub_urlopen(req, timeout=None):
        calls.append(1)
        raise urllib.error.HTTPError("http://x", 400, "Bad Request", http.client.HTTPMessage(),
                                     io.BytesIO(CAPACITY_BODY.encode("utf-8")))

    # NOT hd.urlopen_deadline: the real transport must run over this stub.
    monkeypatch.setattr(urllib.request, "urlopen", stub_urlopen)
    with pytest.raises(lo.BackendCapacityError):
        lo._run_api_model("short prompt", tmp_path, 60, "qremer")
    assert len(calls) == 1, "deterministic capacity 400 must never be retried"
    retry_events = [kw for ev, kw in events if ev == "api_retry"]
    assert retry_events and "exceed_context_size_error" in retry_events[0].get("error_body", ""), \
        "the 400 body must reach the log through the REAL transport"


def test_full_chain_non_capacity_400_retries_with_body(tmp_path, monkeypatch):
    events = _patch_api_env(monkeypatch, tmp_path)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    calls = []
    body = json.dumps({"error": {"type": "invalid_request_error", "message": "bad field"}})

    def stub_urlopen(req, timeout=None):
        calls.append(1)
        raise urllib.error.HTTPError("http://x", 400, "Bad Request", http.client.HTTPMessage(),
                                     io.BytesIO(body.encode("utf-8")))

    monkeypatch.setattr(urllib.request, "urlopen", stub_urlopen)
    with pytest.raises(urllib.error.HTTPError):
        lo._run_api_model("short prompt", tmp_path, 60, "qremer")
    assert len(calls) == 3, "non-capacity faults keep the bounded retry"
    retry_events = [kw for ev, kw in events if ev == "api_retry"]
    assert len(retry_events) == 3
    assert all("invalid_request_error" in kw.get("error_body", "") for kw in retry_events)
