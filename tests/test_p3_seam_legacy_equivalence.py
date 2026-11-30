"""OFF-state legacy equivalence gates (spec §5 D, V4 matrix).

WHY: CLM_ASK_P3_CONTRACT defaults OFF; with it OFF the P3 envelope, the /ask
JSON wire bytes and the call order must be byte-identical to the pre-seam
behavior (golden, frozen clock/id). The flag matrix is pinned:
  BACKGROUND=0 -> JSON legacy regardless of the contract flag;
  BACKGROUND=1 + CONTRACT=0 -> P3 legacy unchanged;
  BACKGROUND=1 + CONTRACT=1 -> owned P3 (covered by the cancellation gates).
No stale fix277 fixture is used: the golden is computed from the legacy code
path itself under a frozen clock and a deterministic request id.
"""
from __future__ import annotations

import json
import os
import time
from types import SimpleNamespace
from typing import Any

import pytest

from clm_lib import admission, ask_generation, backend_guard, p3_ask_adapter
from clm_lib import p3_local_lease, routes_read


class _FrozenClock:
    def __init__(self):
        self.now = 1000.0
    def monotonic(self):
        return self.now
    def perf_counter(self):
        return self.now
    def sleep(self, s):
        self.now += s


@pytest.fixture
def legacy_env(monkeypatch, tmp_path):
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.delenv("CLM_ASK_P3_CONTRACT", raising=False)
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for name in (*backend_guard.BACKEND_ENV_NAMES, *backend_guard.URL_ENV_NAMES):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(routes_read, "_bind_api_globals", lambda: None)
    events = []
    monkeypatch.setattr(routes_read, "log_event", lambda e: events.append(e), raising=False)
    monkeypatch.setattr(routes_read, "clean_space", lambda v: " ".join(str(v or "").split()), raising=False)
    monkeypatch.setattr(routes_read, "clamp_int", lambda v, d, lo, hi: d, raising=False)
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {}, raising=False)
    monkeypatch.setattr(routes_read, "HOME", tmp_path, raising=False)
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()
    # F-08: a FROZEN clock actually used by the handler (perf_counter) and a
    # deterministic request id so the golden is byte-stable across runs.
    clock = _FrozenClock()
    monkeypatch.setattr(routes_read, "time", clock, raising=False)
    import uuid as _uuid
    monkeypatch.setattr(_uuid, "uuid4", lambda: SimpleNamespace(hex="frozen0000000000"))
    pool = admission.AdmissionPool(max_active=2, budget_sec=600.0, clock=clock.monotonic)
    calls = []

    def fake_urlopen(req: Any, timeout=None, **k):
        url = getattr(req, "full_url", "")
        data = getattr(req, "data", None)
        body = json.loads(data.decode("utf-8")) if data else None
        _method = getattr(req, "get_method", lambda: "GET")()
        calls.append({"url": url, "timeout": timeout, "payload": body,
                      "raw": data,
                      "method": _method,
                      "headers": dict(req.header_items()) if hasattr(req, "header_items") else {}})
        if _method == "POST" and "/v1/chat/completions" in url:
            events.append({"kind": "generation_post"})
        import io
        resp: Any = io.BytesIO(json.dumps({"model": "qwen-local",
            "choices": [{"message": {"content": "Legacy [1].", "reasoning_content": ""},
                         "finish_reason": "stop"}], "usage": {"total_tokens": 5}}).encode())
        resp.status = 200
        return resp

    monkeypatch.setattr(ask_generation.urlrequest, "urlopen", fake_urlopen)
    from clm_lib import p3_ask_adapter as p3mod
    monkeypatch.setattr(p3mod.urlrequest, "urlopen", fake_urlopen)
    # The ON-path rollback test runs the owned seam, whose lease idle-probe
    # uses p3_local_lease.urlrequest (a different module ref). Stub it too so
    # no background worker connects to live :8088 after the test ends.
    monkeypatch.setattr(p3_local_lease.urlrequest, "urlopen", fake_urlopen)
    monkeypatch.setattr(p3_local_lease, "slots_idle", lambda url, deadline=None: True)
    # R2-N02: bounded_urlopen builds its own opener; stub it so the ON-path
    # rollback test never connects to live :8088 in a background worker.
    def _fake_bounded(req, deadline, owned=None):
        # F-08: accept the owned param; return a valid response so the ON
        # matrix gets ok=true/answer (not QWEN_UNAVAILABLE).
        return fake_urlopen(req)
    monkeypatch.setattr(p3_local_lease, "bounded_urlopen", _fake_bounded)
    from clm_lib import p3_seam as p3seam_mod
    monkeypatch.setattr(p3seam_mod, "wait_for_local_lease",
                        lambda url, timeout: p3_local_lease.acquire(url))
    from p3_seam_support import prepared_fixture
    def _prep(body):
        events.append({"kind": "pre_search"})
        return prepared_fixture()
    monkeypatch.setattr(routes_read, "ask_prepare", _prep)
    yield SimpleNamespace(pool=pool, calls=calls, events=events)
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()


def test_flag_matrix_background_zero_is_json_legacy(legacy_env, monkeypatch):
    """BACKGROUND=0 -> the P3 branch is never taken, contract flag irrelevant."""
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    from clm_lib import ask_planner
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"],
        "sources": [{"n": 1}]})
    reply = routes_read.handle_ask({"question": "q", "backend": "local"})
    assert reply.get("result") != "p3_background"


def test_p3_off_envelope_golden(legacy_env, monkeypatch):
    """WHY: with CONTRACT off the P3 envelope must equal the legacy shape
    exactly -- no p3_cancellation, no admission_release, no top-level answer;
    the llm leg keeps the legacy raw-content output and 2048 hardcode."""
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    assert adapter is not None
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, legacy_env.pool)
    assert reply["result"] == "p3_background"
    assert reply["state"] == "completed"
    assert set(reply.keys()) == {"ok", "state", "stage", "outputs", "trace",
                                 "result", "adaptive"}
    assert reply["outputs"]["llm"] == "Legacy [1]."
    assert "p3_cancellation" not in reply and "admission_release" not in reply
    assert "answer" not in reply
    assert legacy_env.pool.snapshot()["active_generations"] == 0
    # legacy wire: hardcoded 2048, thinking on, temperature 0.3
    gen = [c for c in legacy_env.calls if "/v1/chat/completions" in c["url"]]
    assert len(gen) == 1
    assert gen[0]["payload"]["max_tokens"] == 2048
    assert gen[0]["payload"]["chat_template_kwargs"] == {"enable_thinking": True}
    assert gen[0]["payload"]["temperature"] == 0.3


def test_p3_off_wire_bytes_and_call_order_golden(legacy_env, monkeypatch):
    """F-08: compare RAW req.data bytes (NOT a re-serialized dict), the header
    set, the pre_search->llm call ORDER, and the legacy timeout formula. The
    clock and request id are frozen so the golden is byte-stable."""
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    p3_ask_adapter.run(adapter, {"question": "q"}, legacy_env.pool)
    gen = [c for c in legacy_env.calls if "/v1/chat/completions" in c["url"]]
    assert len(gen) == 1
    # RAW wire bytes captured from req.data -- no decode/re-serialize.
    raw = gen[0]["raw"]
    assert isinstance(raw, bytes)
    expected = json.dumps({
        "model": "qwen-local",
        "messages": [
            {"role": "system", "content": "second brain test"},
            {"role": "user", "content": "CONTEXT:" + chr(10) + "[1] su kien A" + chr(10)*2 + "CAU HOI: q?"},
        ],
        "temperature": 0.3,
        "max_tokens": 2048,
        "chat_template_kwargs": {"enable_thinking": True},
    }).encode("utf-8")
    assert raw == expected, (raw, expected)
    assert gen[0]["timeout"] == 15.0  # S0 llm cap, legacy min(cap,180)
    assert gen[0]["headers"].get("Content-type") == "application/json"
    # F-08: call ORDER -- record the pre_search event and the POST event and
    # assert pre_search precedes the llm POST (real event sequence, not just
    # method/count).
    events = legacy_env.events
    prep_idx = next((i for i, e in enumerate(events) if e.get("kind") == "pre_search"), None)
    post_idx = next((i for i, e in enumerate(events) if e.get("kind") == "generation_post"), None)
    assert gen[0]["method"] == "POST"
    assert len([c for c in legacy_env.calls if c["method"] == "POST"]) == 1
    # F-08: UNCONDITIONAL order -- both events must exist and pre_search precedes
    # generation_post. A missing event is a FAIL, not a skip.
    assert prep_idx is not None, ("pre_search event missing", events)
    assert post_idx is not None, ("generation_post event missing", events)
    assert prep_idx < post_idx, (prep_idx, post_idx)


def test_flag_matrix_four_combinations(legacy_env, monkeypatch):
    """F-08 (V4): execute ALL FOUR BACKGROUND x CONTRACT combinations through
    the PUBLIC handle_ask entry (instrumented), not the adapter directly.
    0/0 and 0/1 -> JSON legacy (no p3_background); 1/0 -> P3 legacy envelope;
    1/1 -> owned P3 (p3_cancellation present)."""
    from clm_lib import ask_planner
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] x"],
        "sources": [{"n": 1}]})
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    monkeypatch.setattr(routes_read, "_active_api_module",
                        lambda: SimpleNamespace(P3_ASK_ADAPTER=adapter))
    public_calls = []
    orig_handle = routes_read.handle_ask
    def counting_handle(body):
        public_calls.append((os.environ.get("CLM_P3_BACKGROUND"),
                             os.environ.get("CLM_ASK_P3_CONTRACT")))
        return orig_handle(body)
    monkeypatch.setattr(routes_read, "handle_ask", counting_handle)
    import os
    # 0/0 -> JSON legacy
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    r00 = counting_handle({"question": "q", "backend": "local"})
    assert r00.get("result") != "p3_background"
    # 0/1 -> JSON legacy
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    r01 = counting_handle({"question": "q", "backend": "local"})
    assert r01.get("result") != "p3_background"
    # 1/0 -> P3 legacy
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    r10 = counting_handle({"question": "q", "backend": "local"})
    assert r10.get("result") == "p3_background" and "p3_cancellation" not in r10
    # F-08 (c): semantic outcome -- legacy 1/0 completes with an answer.
    assert r10.get("ok") is True and r10.get("state") == "completed", r10
    # 1/1 -> owned P3
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    r11 = counting_handle({"question": "q", "backend": "local"})
    assert r11.get("result") == "p3_background" and "p3_cancellation" in r11
    # F-08 (c): ON 1/1 must yield a REAL answer (ok=true), not QWEN_UNAVAILABLE.
    assert r11.get("ok") is True, r11
    assert r11.get("state") == "completed", r11
    assert r11.get("answer"), r11
    # instrument proves all 4 public combinations executed
    assert len(public_calls) == 4, public_calls
    assert set(public_calls) == {("0", "0"), ("0", "1"), ("1", "0"), ("1", "1")}


def test_flip_off_in_flight_keeps_fence(monkeypatch, tmp_path):
    """F-08/F-04: flipping CONTRACT OFF while an owned request is in flight
    must NOT let the next legacy request bypass the fence (no half-seam).
    IN-FLIGHT (threaded). The legacy B is refused at the run() fence (busy)
    before any POST; max concurrency over the window stays 1."""
    import threading
    from p3_seam_support import FakeLocalServer, prepared_fixture
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    for n in (*backend_guard.BACKEND_ENV_NAMES, *backend_guard.URL_ENV_NAMES):
        monkeypatch.delenv(n, raising=False)
    monkeypatch.setattr(routes_read, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes_read, "ask_prepare", lambda b: prepared_fixture())
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()
    pool = admission.AdmissionPool(max_active=2, budget_sec=600.0)
    srv = FakeLocalServer()
    srv.force_idle = True
    srv.url += "?mode=delayed&delay=1.5"
    # Build the adapter targeting the fake endpoint so the run() fence and the
    # llm leg reservation share the SAME normalized endpoint as owner A.
    async def _pre(body, outputs, cap):
        return prepared_fixture()
    async def _llm(body, outputs, cap):
        from clm_lib import p3_local_lease
        _status, lease = p3_local_lease.acquire_if_active(srv.url, owner="p3_legacy")
        if _status == p3_local_lease.REFUSED:
            return {"ok": False, "state": "failed", "cut_layer": "llm",
                    "error_name": "ASK_LOCAL_BUSY",
                    "error": "local generation lease held by another owner"}
        if lease is not None:
            lease.mark_intent(); lease.mark_post()
        try:
            return "Legacy [1]."
        finally:
            if lease is not None:
                lease.note_transport_closed()
                lease.idle_proof = True
                lease.release()
    adapter = p3_ask_adapter.AskAdapter(srv.url, (("pre_search", _pre), ("llm", _llm)))
    monkeypatch.setattr(backend_guard, "resolve_backend",
                        lambda *a, **k: {"backend": "local", "url": srv.url,
                                         "cloud": False, "headers": {}})
    # Stub the idle probe so no live :8088 connection leaks after the test.
    monkeypatch.setattr(p3_local_lease, "slots_idle", lambda url, deadline=None: True)
    replies = {}
    ta = threading.Thread(target=lambda: replies.__setitem__(
        "a", p3_ask_adapter.run(adapter, {"question": "a"}, pool,
                                receipt=time.monotonic(), contract=True)))
    ta.start()
    end = time.monotonic() + 3.0
    while not srv.posts and time.monotonic() < end:
        time.sleep(0.01)
    assert srv.posts, "owned A must POST"
    assert p3_local_lease.busy(srv.url), "A holds the fence"
    # Flip OFF; B (legacy) must be refused at the run() fence, no second POST.
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    b = p3_ask_adapter.run(adapter, {"question": "b"}, pool, contract=False)
    assert b.get("error_name") == "ASK_LOCAL_BUSY", b
    ta.join(8)
    assert srv.max_inflight == 1, srv.max_inflight
    srv.stop()
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()


def test_contract_flag_read_per_call_rollback(legacy_env, monkeypatch):
    """WHY (V4): the flag is read on EVERY call, so flipping it OFF needs no
    restart; the next request is legacy again (no half-seam)."""
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    on = p3_ask_adapter.run(adapter, {"question": "q"}, legacy_env.pool,
                            receipt=time.monotonic())
    assert "p3_cancellation" in on
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    off = p3_ask_adapter.run(adapter, {"question": "q"}, legacy_env.pool)
    assert "p3_cancellation" not in off
    assert off["state"] == "completed"
    assert legacy_env.pool.snapshot()["active_generations"] == 0

def test_head_pinned_off_byte_parity(legacy_env, monkeypatch):
    """F-08 (d): HEAD-pinned dual-run oracle STORED IN THE FILE. Compile the
    HEAD handle_ask (git show pin) and the working-tree handle_ask under the
    same isolation; assert raw request bytes / headers / timeout / serialized
    response / events are byte-identical for the local OFF path. This is the
    golden oracle living in the diff, not an external auditor probe."""
    import ast
    import subprocess
    import io
    from clm_lib import ask_planner
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] synthetic"],
        "sources": [{"n": 1}]})
    monkeypatch.setattr(backend_guard, "resolve_backend",
                        lambda *a, **k: {"backend": "local",
                                         "url": "http://127.0.0.1:9/v1/chat/completions",
                                         "headers": {}, "cloud": False})
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False)
    monkeypatch.setenv("CLM_P3_BACKGROUND", "0")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "0")
    wire = []
    logs = []
    order = []
    def fake(req, timeout=None, **k):
        wire.append((req.full_url, req.data, list(req.header_items()), timeout))
        order.append("POST")
        return io.BytesIO(json.dumps({"model": "qwen-local",
            "choices": [{"message": {"content": "Dung [1].", "reasoning_content": ""},
                         "finish_reason": "stop"}], "usage": {"tokens": 7}}).encode())
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen", fake)
    monkeypatch.setattr(routes_read, "log_event", logs.append, raising=False)
    original = subprocess.check_output(
        ["git", "show", "7ff7f43c181184c678188061163cbb955e50ff6a:bin/clm_lib/routes_read.py"],
        text=True, encoding="utf-8")
    node = next(n for n in ast.parse(original).body
                if isinstance(n, ast.FunctionDef) and n.name == "handle_ask")
    ns = dict(routes_read.__dict__)
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<HEAD-handle_ask>", "exec"), ns)
    outs = []
    for fn in (ns["handle_ask"], routes_read.handle_ask):
        wire.clear(); order.clear(); logs.clear()
        p3_local_lease.reset_for_tests()
        reply = fn({"question": "synthetic", "backend": "local"})
        outs.append((list(wire), list(order),
                     json.dumps(reply, ensure_ascii=False, separators=(",", ":")).encode(),
                     json.dumps(logs, ensure_ascii=False, separators=(",", ":")).encode()))
    assert outs[0] == outs[1], (outs[0], outs[1])
