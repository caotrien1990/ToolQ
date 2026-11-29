"""WHY (C3, R2 2026-11-28): the local /ask leg must fail fast when the :8088
generation slot is busy, instead of parking on the 180s backstop while
qnight/qsleep holds the single slot (measured /ask 244-285s vs ~6s api).

Test levels:
- unit: _local_slots_busy fail-closed semantics against mocked /slots bodies;
- integration: handle_ask with the repo isolated_ask-style fixture (synthetic
  retrieval/admission, no live server), asserting the busy tuple shape, the
  ASK_LOCAL_BUSY / QWEN_UNAVAILABLE split, the auto-chain fallback, the
  CLM_ASK_SLOTS_GATE=0 rollback and the api-leg bypass.
No existing test is modified; no live :8088/:8090 request is made.
"""
from __future__ import annotations

import io
import json
import socket
import time
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest
from clm_lib import backend_guard as guard
from clm_lib import routes_read as read
from clm_lib import admission, ask_planner

ROOT = Path(__file__).resolve().parents[1]
LOCAL_URL = guard.LOCAL_QWEN_URL


def _slots_response(body, status=200):
    """Context-manager response mock: the helper uses `with urlopen(...) as resp`."""
    class _Resp:
        def __init__(self):
            self.status = status
            self._body = body.encode("utf-8") if isinstance(body, str) else body
        def read(self):
            return self._body
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False
    return _Resp()


@pytest.mark.parametrize("payload,expected", [
    ([{"is_processing": False}], False),          # idle slot -> proceed
    ([{"is_processing": True}], True),            # all processing -> busy
    ([{"is_processing": True}, {"is_processing": False}], False),
    ([], True),                                   # empty list -> no idle slot
    ({"is_processing": False}, True),             # dict, not list -> busy
    ([{"is_processing": "false"}], True),         # string, not bool False -> busy
    ([{"is_processing": 0}], True),               # 0 is not False -> busy
    ([None, 3, "x"], True),                       # non-dict entries -> busy
    ("not json", True),                           # unparseable -> busy
])
def test_helper_fail_closed_matrix(monkeypatch, payload, expected):
    body = payload if isinstance(payload, str) else json.dumps(payload)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: _slots_response(body))
    assert read._local_slots_busy(LOCAL_URL) is expected


@pytest.mark.parametrize("exc", [
    socket.timeout("synthetic timeout"),
    urllib.error.URLError("synthetic refusal"),
    OSError("synthetic os error"),
])
def test_helper_transport_errors_read_busy(monkeypatch, exc):
    def fail(*a, **k):
        raise exc
    monkeypatch.setattr(urllib.request, "urlopen", fail)
    assert read._local_slots_busy(LOCAL_URL) is True


def test_helper_non_2xx_reads_busy(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen",
                        lambda *a, **k: _slots_response('[{"is_processing": false}]', status=503))
    assert read._local_slots_busy(LOCAL_URL) is True


def test_helper_url_base_and_single_check(monkeypatch):
    seen = []
    def fake(url, timeout=None, **k):
        seen.append((url, timeout))
        return _slots_response('[{"is_processing": false}]')
    monkeypatch.setattr(urllib.request, "urlopen", fake)
    assert read._local_slots_busy(LOCAL_URL) is False
    assert seen == [("http://127.0.0.1:8088/slots", 0.6)]
    seen.clear()
    read._local_slots_busy("http://127.0.0.1:8088/v1")
    read._local_slots_busy("http://127.0.0.1:8088/")
    assert [u for u, _ in seen] == ["http://127.0.0.1:8088/slots"] * 2


@pytest.fixture
def isolated_ask(tmp_path, monkeypatch):
    """Same isolation pattern as tests/test_ask_conflict_surfacing.py."""
    monkeypatch.delenv("CLM_P3_BACKGROUND", raising=False)
    monkeypatch.delenv("CLM_ASK_SLOTS_GATE", raising=False)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for name in (*guard.BACKEND_ENV_NAMES, *guard.URL_ENV_NAMES):
        monkeypatch.delenv(name, raising=False)
    events = []
    for name, value in {
        "_bind_api_globals": lambda: None, "HOME": tmp_path, "time": time,
        "clean_space": lambda v: " ".join(str(v or "").split()),
        "clamp_int": lambda v, d, lo, hi: d, "log_event": lambda e: events.append(e),
    }.items():
        monkeypatch.setattr(read, name, value, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] synthetic"]})
    monkeypatch.setattr(read, "_ask_fields", lambda *a: {})
    releases = []
    monkeypatch.setattr(admission, "get_pool", lambda: SimpleNamespace(
        acquire=lambda kind: SimpleNamespace(remaining=lambda: 120,
                                             release=lambda: releases.append(kind))))
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text('{"backend":"local","model":"test"}')
    return SimpleNamespace(releases=releases, events=events)


def _no_local_post(monkeypatch):
    """Any chat/completions POST reaching urlopen is a gate failure."""
    def fail(req, *a, **k):
        url = getattr(req, "full_url", req if isinstance(req, str) else "")
        raise AssertionError("local POST must not fire when slot busy: %s" % url)
    monkeypatch.setattr(urllib.request, "urlopen", fail)


def _cloud_answer(monkeypatch):
    def ok(req, *a, **k):
        url = getattr(req, "full_url", req if isinstance(req, str) else "")
        if "/slots" in url:
            return _slots_response('[{"is_processing": true}]')
        return io.BytesIO(json.dumps(
            {"model": "test", "choices": [{"message": {"content": "answer"}}]}).encode())
    monkeypatch.setattr(urllib.request, "urlopen", ok)


def test_explicit_local_busy_returns_ask_local_busy(isolated_ask, monkeypatch):
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: True)
    _no_local_post(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "local"})
    assert reply["ok"] is False and reply["result"] == "error"
    assert reply["error_name"] == "ASK_LOCAL_BUSY"
    assert reply["error"] == "local slot busy (/slots pre-check): no idle generation slot"
    assert reply["auto_chain"] == ["local"] and reply["backend"] == "local"
    assert isolated_ask.releases == ["ask"]
    skips = [e for e in isolated_ask.events if e.get("kind") == "ask_local_busy_skip"]
    assert len(skips) == 1
    assert skips[0]["backend"] == "local" and skips[0]["url_host"] == "127.0.0.1"
    assert "question" not in skips[0] and "user_prompt" not in skips[0]


def test_auto_busy_local_falls_back_to_api(isolated_ask, monkeypatch):
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: True)
    _cloud_answer(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "auto"})
    assert reply["ok"] is True and reply["backend"] == "api"
    assert reply["auto_chain"] == ["local", "api"]
    assert isolated_ask.releases == ["ask"]


def test_auto_all_legs_busy_last_error_wins(isolated_ask, monkeypatch):
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: True)
    def unavailable(req, *a, **k):
        raise OSError("fixture cloud unavailable")
    monkeypatch.setattr(urllib.request, "urlopen", unavailable)
    reply = read.handle_ask({"question": "synthetic", "backend": "auto"})
    assert reply["ok"] is False
    assert reply["error_name"] == "ASK_CLI_ERROR"
    assert reply["auto_chain"] == ["local", "api", "cli"]


def test_flag_off_restores_legacy_wait(isolated_ask, monkeypatch):
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    def boom(url):
        raise AssertionError("pre-check must be skipped when flag off")
    monkeypatch.setattr(read, "_local_slots_busy", boom)
    _cloud_answer(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "local"})
    assert reply["ok"] is True and reply["backend"] == "local"
    assert isolated_ask.releases == ["ask"]


def test_idle_slot_proceeds_to_local_post(isolated_ask, monkeypatch):
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: False)
    _cloud_answer(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "local"})
    assert reply["ok"] is True and reply["backend"] == "local"


def test_api_leg_never_calls_slots_gate(isolated_ask, monkeypatch):
    monkeypatch.setenv("QBACKEND", "api")
    def boom(url):
        raise AssertionError("api/cli legs must not run the local slots pre-check")
    monkeypatch.setattr(read, "_local_slots_busy", boom)
    _cloud_answer(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "api"})
    assert reply["ok"] is True and reply["backend"] == "api"


# --- P3 R4 (2026-11-29): the P3 background branch must honor the same gate ---
# WHY: CLM_P3_BACKGROUND=1 + backend=local + model_target=qnight used to return
# from the P3 branch BEFORE retrieval/_ask_once, so the R2 pre-check could never
# fire and a busy slot produced a ~53s degraded p3_background instead of a fast
# ASK_LOCAL_BUSY (muse MUSE1 A1 local-busy check). Spec: backend=local explicit
# must report busy clearly. Idle slot must keep the P3 path unchanged.


def _p3_env(monkeypatch, adapter):
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setattr(read, "_active_api_module",
                        lambda: SimpleNamespace(P3_ASK_ADAPTER=adapter))


def _p3_adapter():
    from clm_lib import p3_ask_adapter as p3
    async def step(*args):
        return {}
    return p3.AskAdapter(LOCAL_URL, (("llm", step),))


def test_p3_busy_returns_ask_local_busy_before_p3(isolated_ask, monkeypatch):
    from clm_lib import p3_ask_adapter as p3
    adapter = _p3_adapter()
    _p3_env(monkeypatch, adapter)
    seen_urls = []
    monkeypatch.setattr(read, "_local_slots_busy",
                        lambda url: seen_urls.append(url) or True)
    def boom(*a, **k):
        raise AssertionError("run_p3_ask must not fire when slot busy")
    monkeypatch.setattr(p3, "run", boom)
    _no_local_post(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "local",
                             "model_target": "qnight"})
    assert reply["ok"] is False and reply["result"] == "error"
    assert reply["error_name"] == "ASK_LOCAL_BUSY"
    assert reply["error"] == "local slot busy (/slots pre-check): no idle generation slot"
    assert reply["backend"] == "local" and reply["model_target"] == "qnight"
    assert isinstance(reply["elapsed_ms"], int)
    assert seen_urls == [LOCAL_URL]
    # P3 returns before the admission ticket: nothing acquired, nothing released.
    assert isolated_ask.releases == []
    skips = [e for e in isolated_ask.events if e.get("kind") == "ask_local_busy_skip"]
    assert len(skips) == 1 and skips[0]["route"] == "p3_background"


def test_p3_idle_slot_keeps_p3_path(isolated_ask, monkeypatch):
    from clm_lib import p3_ask_adapter as p3
    adapter = _p3_adapter()
    _p3_env(monkeypatch, adapter)
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: False)
    calls = []
    def fake_run(*a, **k):
        calls.append(a)
        return {"ok": True, "result": "p3_background", "state": "ok"}
    monkeypatch.setattr(p3, "run", fake_run)
    reply = read.handle_ask({"question": "synthetic", "backend": "local",
                             "model_target": "qnight"})
    assert reply["result"] == "p3_background" and reply["ok"] is True
    assert len(calls) == 1 and calls[0][0] is adapter
    assert isolated_ask.releases == []


def test_p3_gate_off_restores_legacy_p3_bypass(isolated_ask, monkeypatch):
    from clm_lib import p3_ask_adapter as p3
    adapter = _p3_adapter()
    _p3_env(monkeypatch, adapter)
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    def boom(url):
        raise AssertionError("pre-check must be skipped when flag off")
    monkeypatch.setattr(read, "_local_slots_busy", boom)
    monkeypatch.setattr(p3, "run", lambda *a, **k: {
        "ok": True, "result": "p3_background"})
    reply = read.handle_ask({"question": "synthetic", "backend": "local",
                             "model_target": "qnight"})
    assert reply["result"] == "p3_background"


def test_p3_busy_checked_before_adapter_availability(isolated_ask, monkeypatch):
    # No trusted adapter installed: busy must still win over the DEFERRED reply.
    _p3_env(monkeypatch, None)
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: True)
    _no_local_post(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "local",
                             "model_target": "qnight"})
    assert reply["error_name"] == "ASK_LOCAL_BUSY"


def test_p3_qsleep_target_does_not_take_p3_branch(isolated_ask, monkeypatch):
    # model_target=qsleep never enters P3; the R2 _ask_once gate owns it.
    from clm_lib import p3_ask_adapter as p3
    _p3_env(monkeypatch, _p3_adapter())
    def boom(*a, **k):
        raise AssertionError("qsleep must not run the P3 adapter")
    monkeypatch.setattr(p3, "run", boom)
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: True)
    _no_local_post(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "local",
                             "model_target": "qsleep"})
    assert reply["error_name"] == "ASK_LOCAL_BUSY"
    assert reply.get("auto_chain") == ["local"]


# --- R5 (2026-11-29): bound the check-then-POST race damage ---
# WHY: real-check run3 measured P08 auto at 266s -- the local leg waited the
# FULL 180s backstop because qnight reclaimed the slot between the R2 gate
# check (idle) and the POST. R5 caps that wait at 45s (+120s/image) once the
# gate saw idle, and re-checks /slots ~ms before the POST. Gate OFF keeps the
# legacy 180s (rollback semantics unchanged).


def _r5_long_ticket(monkeypatch, releases):
    """Fixture ticket is 120s; raise it so the formula cap is what we observe."""
    monkeypatch.setattr(admission, "get_pool", lambda: SimpleNamespace(
        acquire=lambda kind: SimpleNamespace(remaining=lambda: 600,
                                             release=lambda: releases.append(kind))))


def _r5_capture_timeouts(monkeypatch, seen):
    def timeout_post(req, timeout=None, **k):
        seen.append(timeout)
        raise TimeoutError("synthetic model timeout")
    monkeypatch.setattr(urllib.request, "urlopen", timeout_post)


def test_r5_recheck_busy_returns_error_without_post(isolated_ask, monkeypatch):
    calls = []
    states = iter([False, True])  # gate idle, qnight grabs the slot before POST
    def gate(url):
        calls.append(url)
        return next(states)
    monkeypatch.setattr(read, "_local_slots_busy", gate)
    _no_local_post(monkeypatch)
    reply = read.handle_ask({"question": "synthetic", "backend": "local"})
    assert reply["ok"] is False and reply["result"] == "error"
    assert reply["error_name"] == "ASK_LOCAL_BUSY"
    assert reply["error"] == "local slot busy (/slots re-check before POST)"
    assert len(calls) == 2
    skips = [e for e in isolated_ask.events if e.get("kind") == "ask_local_busy_skip"]
    assert len(skips) == 1 and skips[0]["route"] == "local_recheck"
    assert isolated_ask.releases == ["ask"]


def test_r5_gate_idle_caps_model_wait_at_45s(isolated_ask, monkeypatch):
    _r5_long_ticket(monkeypatch, isolated_ask.releases)
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: False)
    seen = []
    _r5_capture_timeouts(monkeypatch, seen)
    reply = read.handle_ask({"question": "synthetic", "backend": "local"})
    assert reply["ok"] is False and reply["error_name"] == "QWEN_UNAVAILABLE"
    assert seen == [45] and seen[0] <= 45


def test_r5_gate_off_keeps_legacy_180s(isolated_ask, monkeypatch):
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    _r5_long_ticket(monkeypatch, isolated_ask.releases)
    def boom(url):
        raise AssertionError("gate off: no pre-check and no re-check")
    monkeypatch.setattr(read, "_local_slots_busy", boom)
    seen = []
    _r5_capture_timeouts(monkeypatch, seen)
    reply = read.handle_ask({"question": "synthetic", "backend": "local"})
    assert reply["ok"] is False and reply["error_name"] == "QWEN_UNAVAILABLE"
    assert seen == [180]


@pytest.mark.parametrize("n", [1, 2, 4])
def test_r5_images_extend_cap_by_120s_each(isolated_ask, monkeypatch, n):
    _r5_long_ticket(monkeypatch, isolated_ask.releases)
    monkeypatch.setattr(read, "_local_slots_busy", lambda url: False)
    seen = []
    _r5_capture_timeouts(monkeypatch, seen)
    imgs = ["data:image/png;base64,c3ludA=="] * n
    reply = read.handle_ask({"question": "synthetic", "backend": "local", "images": imgs})
    assert reply["ok"] is False and reply["error_name"] == "QWEN_UNAVAILABLE"
    assert seen == [45 + 120 * n]
