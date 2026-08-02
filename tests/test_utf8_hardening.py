"""Focused tests for B2 (stdio reconfigure) and B3 (error body decode).

These tests verify UTF-8 hardening for Q Agent without requiring live services.
"""
from __future__ import annotations

import sys
from unittest.mock import MagicMock

import pytest


def test_configure_stdio_sets_utf8_encoding(monkeypatch) -> None:
    """B2: _configure_stdio() reconfigures stdout and stderr to UTF-8."""
    from q_agent.__main__ import _configure_stdio

    fake_stdout = MagicMock()
    fake_stderr = MagicMock()
    monkeypatch.setattr(sys, "stdout", fake_stdout)
    monkeypatch.setattr(sys, "stderr", fake_stderr)

    _configure_stdio()

    fake_stdout.reconfigure.assert_called_once_with(
        encoding="utf-8", errors="replace", line_buffering=True
    )
    fake_stderr.reconfigure.assert_called_once_with(
        encoding="utf-8", errors="replace", line_buffering=True
    )


def test_configure_stdio_handles_missing_reconfigure(monkeypatch) -> None:
    """B2: _configure_stdio() tolerates streams without reconfigure attribute."""
    from q_agent.__main__ import _configure_stdio

    class StreamWithoutReconfigure:
        pass

    monkeypatch.setattr(sys, "stdout", StreamWithoutReconfigure())
    monkeypatch.setattr(sys, "stderr", StreamWithoutReconfigure())

    # Should not raise
    _configure_stdio()


def test_decode_error_body_valid_utf8() -> None:
    """B3: valid UTF-8 Vietnamese text round-trips exactly."""
    from q_agent.provider import _decode_error_body

    raw = "Lỗi: tham số không hợp lệ".encode("utf-8")
    result = _decode_error_body(raw)
    assert result == "Lỗi: tham số không hợp lệ"
    assert isinstance(result, str)


def test_decode_error_body_invalid_utf8_falls_back_to_latin1() -> None:
    """B3: invalid UTF-8 bytes fall back to latin-1 and produce encodable str."""
    from q_agent.provider import _decode_error_body

    raw = b"provider: \xe3\x80"  # Truncated UTF-8 sequence
    result = _decode_error_body(raw)
    assert isinstance(result, str)
    assert "\ufffd" not in result  # No replacement char
    result.encode("utf-8")  # Must be UTF-8 encodable


def test_decode_error_body_latin1_maps_all_bytes() -> None:
    """B3: latin-1 fallback maps every byte without raising."""
    from q_agent.provider import _decode_error_body

    raw = bytes(range(256))
    result = _decode_error_body(raw)
    assert isinstance(result, str)
    assert len(result) == 256


def test_provider_error_body_uses_decode_helper(monkeypatch) -> None:
    """B3: provider error path uses _decode_error_body and produces UTF-8 str."""
    from q_agent.provider import LTNAIClient, ProviderResult

    def fake_transport(method, url, headers, body, timeout):
        # Return a 500 error with invalid UTF-8 byte
        return 500, {}, b"Internal Server Error: \xe3"

    client = LTNAIClient(
        base_url="http://test",
        key="test-key",
        transport=fake_transport,
        timeout=1.0,
        max_retries=0,
    )
    result = client._request("GET", "/test")

    assert not result.ok
    assert result.kind == "transient"
    assert isinstance(result.error, str)
    # Error text must be UTF-8 encodable (via latin-1 fallback)
    result.error.encode("utf-8")


def test_configure_stdio_tolerates_pythonw_none_streams(monkeypatch) -> None:
    from q_agent.__main__ import _configure_stdio

    monkeypatch.setattr(sys, "stdout", None)
    monkeypatch.setattr(sys, "stderr", None)
    _configure_stdio()


def test_qagent_launcher_sets_utf8_before_pythonw_launch() -> None:
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    launcher = (root / "qsleep" / "bin" / "start_qagent.bat").read_text(encoding="utf-8")
    utf8_mode = 'set "PYTHONUTF8=1"'
    io_encoding = 'set "PYTHONIOENCODING=utf-8"'
    launch = 'start "q-agent" /b'

    assert launcher.index(utf8_mode) < launcher.index(launch)
    assert launcher.index(io_encoding) < launcher.index(launch)


def test_provider_error_truncates_after_utf8_decode() -> None:
    from q_agent.provider import LTNAIClient

    raw = "Lỗi: ".encode("utf-8") + b"a" * 391 + "€".encode("utf-8") + b"tail"

    def fake_transport(method, url, headers, body, timeout):
        return 500, {}, raw

    client = LTNAIClient(
        base_url="http://test", key="test-key", transport=fake_transport,
        timeout=1.0, max_retries=0,
    )
    result = client._request("GET", "/test")

    assert not result.ok
    assert result.kind == "transient"
    assert result.error.startswith("Lỗi: ")
    assert result.error[:5] == "Lỗi: "
    assert len(result.error) == 400
