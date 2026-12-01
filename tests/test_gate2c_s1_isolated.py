"""Isolated S1 label-contract harness (gate 2c, C2 / addendum §6 S1).

WHY: S1 requires 100% labeled/refusal, 0 silent empty answers on EVERY generation
leg. Production cannot be forced to return content-empty on demand without changing
flags (forbidden), so this harness imports ask_generation.post_and_parse AS A LIBRARY
and fakes the HTTP response (monkeypatched urlopen) to exercise the exact label
branches at ask_generation.py:386-399:
  - content="" + reasoning present  -> answer_kind="reasoning_fallback" (labeled)
  - content present + finish=length -> answer_kind="truncated" (labeled)
  - content="" + reasoning=""        -> ASK_EMPTY_ANSWER fail-loud (never silent)
  - content present + finish=stop    -> answer_kind="final"
This is harness-isolated evidence the LABEL MECHANISM exists and is correct; it is
NOT a production measurement. It touches no production process, port, or flag.
"""
from __future__ import annotations

import io
import json

import pytest

from clm_lib import ask_generation
from clm_lib.ask_generation import post_and_parse


class _FakeResp(io.BytesIO):
    status = 200


def _resp(obj):
    return _FakeResp(json.dumps(obj).encode("utf-8"))


def _answer(content="Tra loi [1].", reasoning="", finish="stop", model="qwen-local"):
    return {"model": model,
            "choices": [{"message": {"content": content, "reasoning_content": reasoning},
                         "finish_reason": finish}],
            "usage": {"total_tokens": 7}}


_URL = "http://127.0.0.1:9/v1/chat/completions"


def _call(monkeypatch, obj):
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen", lambda *a, **k: _resp(obj))
    return post_and_parse(_URL, {}, {}, 5, backend_label="local")


def test_content_empty_with_reasoning_is_reasoning_fallback(monkeypatch):
    """WHY: content="" + reasoning must surface as a LABELED reasoning_fallback,
    never a silent empty answer (ask_generation:390-393)."""
    ok, ans, mu, en, er, usage, kind, rc, finish = _call(
        monkeypatch, _answer(content="", reasoning="some reasoning"))
    assert ok is True
    assert kind == "reasoning_fallback"
    assert en is None
    assert ans  # non-empty: the reasoning fallback prefix + tail
    assert ans.startswith("(model chua chot cau tra loi cuoi - phan suy luan):")


def test_content_present_finish_length_is_truncated(monkeypatch):
    """WHY: a cut answer (finish=length) must be LABELED truncated, not passed off
    as a complete final answer (ask_generation:394-395)."""
    ok, ans, mu, en, er, usage, kind, rc, finish = _call(
        monkeypatch, _answer(content="partial answer", finish="length"))
    assert ok is True
    assert kind == "truncated"
    assert finish == "length"
    assert en is None


def test_both_empty_is_ask_empty_answer_fail_loud(monkeypatch):
    """WHY: content="" AND reasoning="" must FAIL LOUD with ASK_EMPTY_ANSWER,
    never return a silent empty success (ask_generation:397-398)."""
    ok, ans, mu, en, er, usage, kind, rc, finish = _call(
        monkeypatch, _answer(content="", reasoning=""))
    assert ok is False
    assert en == "ASK_EMPTY_ANSWER"
    assert ans == ""


def test_normal_content_is_final(monkeypatch):
    """WHY: a normal completed answer is labeled final (the happy path baseline)."""
    ok, ans, mu, en, er, usage, kind, rc, finish = _call(
        monkeypatch, _answer(content="Tra loi [1].", finish="stop"))
    assert ok is True
    assert kind == "final"
    assert finish == "stop"
    assert en is None


def test_no_silent_empty_across_all_branches(monkeypatch):
    """WHY: S1 core invariant -- across every content/finish combination, the
    response is EITHER a labeled answer (final/truncated/reasoning_fallback) OR a
    named error. There is NO branch that yields ok=True with an empty answer and no
    label/error. This is the 0-silent-substitute contract."""
    cases = [
        _answer(content="", reasoning="r"),
        _answer(content="", reasoning=""),
        _answer(content="x", finish="length"),
        _answer(content="x", finish="stop"),
    ]
    for obj in cases:
        ok, ans, mu, en, er, usage, kind, rc, finish = _call(monkeypatch, obj)
        if ok:
            assert ans.strip(), "ok=True must carry a non-empty answer"
            assert kind in ("final", "truncated", "reasoning_fallback")
        else:
            assert en, "ok=False must carry a named error (never silent)"
