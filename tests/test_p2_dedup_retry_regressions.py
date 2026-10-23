"""P2 dedup retry regression tests for bounded 429/5xx retry.

Tests verify that llm_same() retries transient HTTP errors (429/5xx)
up to 5 attempts, honors Retry-After headers (clamped 0-60s), and fails
immediately on non-retryable 4xx (400/401/403).
"""
from __future__ import annotations

import email.message
import io
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

# Import the dedup module
ROOT = Path(__file__).resolve().parents[1]
DEDUP_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_dedup.py"

if str(DEDUP_PATH.parent) not in sys.path:
    sys.path.insert(0, str(DEDUP_PATH.parent))

import clm_qtask_dedup as dedup

# Retry tests mock HTTP but retain the real local-only guard.
LOCAL_URL = "http://127.0.0.1:8088"

def _hdrs(values=None):
    headers = email.message.Message()
    for key, value in (values or {}).items():
        headers[key] = value
    return headers


def _make_yes_response():
    """Create a fake YES response for llm_same."""
    payload = {
        "choices": [{
            "message": {
                "content": "YES"
            }
        }]
    }
    return io.BytesIO(json.dumps(payload).encode("utf-8"))


def _make_no_response():
    """Create a fake NO response for llm_same."""
    payload = {
        "choices": [{
            "message": {
                "content": "NO"
            }
        }]
    }
    return io.BytesIO(json.dumps(payload).encode("utf-8"))


@pytest.mark.parametrize("status", [429, 500, 503])
def test_llm_same_retries_transient_http_then_succeeds(monkeypatch, status):
    """Transient 429/5xx should retry and succeed when a later attempt works."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise urllib.error.HTTPError(
                url="http://test",
                code=status,
                msg="transient",
                hdrs=_hdrs(),
                fp=None
            )
        return _make_yes_response()

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", lambda x: None)

    result = dedup.llm_same(
        url=LOCAL_URL,
        pa="first note",
        pb="second note"
    )

    assert result is True
    assert len(calls) == 3


@pytest.mark.parametrize("status", [400, 401, 403])
def test_llm_same_does_not_retry_client_errors(monkeypatch, status):
    """4xx client/auth errors except 429 must fail immediately without retry."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        raise urllib.error.HTTPError(
            url="http://test",
            code=status,
            msg="client error",
            hdrs=_hdrs(),
            fp=None
        )

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)

    with pytest.raises(urllib.error.HTTPError) as exc_info:
        dedup.llm_same(
            url=LOCAL_URL,
            pa="first note",
            pb="second note"
        )

    assert exc_info.value.code == status
    assert len(calls) == 1


def test_llm_same_persistent_401_fails_without_retry(monkeypatch):
    """Identical credentials cannot recover from 401; do not burn the call budget."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        raise urllib.error.HTTPError(
            url="http://test",
            code=401,
            msg="unauthorized",
            hdrs=_hdrs(),
            fp=None
        )

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", lambda x: None)

    with pytest.raises(urllib.error.HTTPError) as exc_info:
        dedup.llm_same(
            url=LOCAL_URL,
            pa="first note",
            pb="second note"
        )

    assert exc_info.value.code == 401
    assert len(calls) == 1


def test_llm_same_respects_retry_after_header(monkeypatch):
    """Retry-After header should be respected (clamped to 0-60 seconds)."""
    calls = []
    sleeps = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 2:
            raise urllib.error.HTTPError(
                url="http://test",
                code=429,
                msg="rate limited",
                hdrs=_hdrs({"Retry-After": "7"}),
                fp=None
            )
        return _make_yes_response()

    def mock_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", mock_sleep)

    result = dedup.llm_same(
        url=LOCAL_URL,
        pa="first note",
        pb="second note"
    )

    assert result is True
    assert len(calls) == 2
    assert len(sleeps) == 1
    assert sleeps[0] == 7.0


def test_llm_same_retry_after_clamped_to_60(monkeypatch):
    """Retry-After values > 60 should be clamped to 60 seconds."""
    calls = []
    sleeps = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 2:
            raise urllib.error.HTTPError(
                url="http://test",
                code=429,
                msg="rate limited",
                hdrs=_hdrs({"Retry-After": "120"}),
                fp=None
            )
        return _make_yes_response()

    def mock_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", mock_sleep)

    result = dedup.llm_same(
        url=LOCAL_URL,
        pa="first note",
        pb="second note"
    )

    assert result is True
    assert len(sleeps) == 1
    assert sleeps[0] == 60.0


def test_llm_same_retry_after_invalid_falls_back(monkeypatch):
    """Invalid Retry-After (non-numeric) should fall back to exponential backoff."""
    calls = []
    sleeps = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 2:
            raise urllib.error.HTTPError(
                url="http://test",
                code=429,
                msg="rate limited",
                hdrs=_hdrs({"Retry-After": "invalid"}),
                fp=None
            )
        return _make_yes_response()

    def mock_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", mock_sleep)

    result = dedup.llm_same(
        url=LOCAL_URL,
        pa="first note",
        pb="second note"
    )

    assert result is True
    assert len(sleeps) == 1
    # First retry uses min(12, 3 * (0 + 1)) = 3.0
    assert sleeps[0] == 3.0


@pytest.mark.parametrize("url", ["http://test", "http://127.0.0.1:8090"])
def test_b20_dedup_guard_rejects_cloud_before_http(monkeypatch, url):
    """Loopback retry fixtures coexist with the unchanged production guard."""
    calls = []
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: calls.append(a))
    with pytest.raises(RuntimeError, match="CLOUD_NOT_ALLOWED_FOR_PIPELINE"):
        dedup.llm_same(url=url, pa="first", pb="second")
    assert calls == []
