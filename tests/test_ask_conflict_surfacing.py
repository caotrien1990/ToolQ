"""WHY: explicit local must never silently route cloud or hide conflicts behind generic 500."""
import ast
import io
import json
import time
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from clm_lib import backend_guard as guard
from clm_lib import routes_read as read
from clm_lib import admission, ask_planner
from test_qagent_control_issuance import http_methods, request

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("context", ["ask", "pre_search", "query", "distill"])
def test_local_override_conflict_is_distinct_from_pipeline_policy(tmp_path, context):
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text('{"backend":"api","model":"test"}')
    with pytest.raises(guard.BackendConflictError if context != "distill" else guard.CloudNotAllowedForPipeline) as caught:
        guard.resolve_backend(context, backend_override="local", ledger=ledger,
                              env={"QBACKEND": "api", "QGEN_MODEL_URL": "https://example.invalid/v1"})
    packet = guard.backend_error_packet(caught.value)
    assert packet["call_context"] == context
    assert len(packet["cloud_signals"]) == 3
    for name in ("QBACKEND", "qnight_backend.json", "QGEN_MODEL_URL"):
        assert name in packet["error"] and name in packet["hint"]
    if context != "distill":
        assert packet["backend_override"] == "local"


@pytest.mark.parametrize("backend", ["api", "cli"])
def test_explicit_cloud_remains_allowed(tmp_path, backend):
    decision = guard.resolve_backend("ask", backend_override=backend, ledger=tmp_path / "qsleep" / "ledger", env={"QBACKEND": "api"})
    assert decision["backend"] == backend and decision["cloud"]


def test_pipeline_override_hint_names_argument_and_all_clearing_actions():
    exc = guard.CloudNotAllowedForPipeline("distill", ["V2/V3/V4:backend_override=api", "resolved_cloud"])
    hint = guard.backend_error_packet(exc)["hint"]
    assert "backend_override=api" in hint
    assert "mode" in hint and "QBACKEND" in hint and "X-QGen-Backend" in hint
    assert "resolved_cloud" in hint


@pytest.fixture
def isolated_ask(tmp_path, monkeypatch):
    monkeypatch.delenv("CLM_P3_BACKGROUND", raising=False)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for name in (*guard.BACKEND_ENV_NAMES, *guard.URL_ENV_NAMES):
        monkeypatch.delenv(name, raising=False)
    for name, value in {
        "_bind_api_globals": lambda: None, "HOME": tmp_path, "time": time,
        "clean_space": lambda v: " ".join(str(v or "").split()),
        "clamp_int": lambda v,d,lo,hi: d, "log_event": lambda e: None,
    }.items():
        monkeypatch.setattr(read, name, value, raising=False)
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] synthetic"]})
    monkeypatch.setattr(read, "_ask_fields", lambda *a: {})
    releases = []
    monkeypatch.setattr(admission, "get_pool", lambda: SimpleNamespace(acquire=lambda kind: SimpleNamespace(remaining=lambda: 120, release=lambda: releases.append(kind))))
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text('{"backend":"local","model":"test"}')
    return releases


@pytest.mark.parametrize("backend", ["local", "auto"])
def test_ask_rethrows_conflict_instance_and_releases_ticket(isolated_ask, monkeypatch, backend):
    conflict = guard.BackendConflictError("ask", ["V3:QBACKEND=api"], "qnight")
    original = guard.resolve_backend
    def resolve(*a, **k):
        if k.get("backend_override") == "local":
            raise conflict
        return original(*a, **k)
    monkeypatch.setattr(guard, "resolve_backend", resolve)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: (_ for _ in ()).throw(OSError("synthetic failure")))
    with pytest.raises(guard.BackendConflictError) as caught:
        read.handle_ask({"question": "synthetic", "backend": backend})
    assert caught.value is conflict and isolated_ask == ["ask"]


def test_auto_continues_after_local_conflict(isolated_ask, monkeypatch):
    original = guard.resolve_backend
    def resolve(*a, **k):
        if k.get("backend_override") == "local":
            raise guard.BackendConflictError("ask", ["V3:QBACKEND=api"], "qnight")
        return original(*a, **k)
    monkeypatch.setattr(guard, "resolve_backend", resolve)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: io.BytesIO(json.dumps(
        {"model": "test", "choices": [{"message": {"content": "answer"}}]}).encode()))
    reply = read.handle_ask({"question": "synthetic", "backend": "auto"})
    assert reply["ok"] and reply["backend"] == "api"
    assert reply["auto_chain"] == ["local", "api"] and isolated_ask == ["ask"]


@pytest.mark.parametrize("value", [[], None, {"choices": []}, {"choices": [None]}, {"choices": [{"message": {"content": []}}]}])
def test_bad_provider_shape_fails_loud_without_type_crash(isolated_ask, monkeypatch, value):
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: io.BytesIO(json.dumps(value).encode()))
    reply = read.handle_ask({"question": "synthetic", "backend": "api"})
    assert reply["error_name"] == "ASK_BAD_RESPONSE" and isolated_ask == ["ask"]


@pytest.mark.parametrize("kind", ["conflict", "pipeline"])
def test_json_surfacing_keeps_structured_409(kind):
    ns = http_methods()
    exc = (guard.BackendConflictError("ask", ["V3:QBACKEND=api"], "qnight") if kind == "conflict"
           else guard.CloudNotAllowedForPipeline("distill", ["V3:QBACKEND=api"], "qnight"))
    def fail(*a, **k):
        raise exc
    ns["handle_qagent_status"] = fail
    obj, sent = request(ns, [], "/qagent_status")
    ns["do_POST"](obj)
    assert sent == [(409, guard.backend_error_packet(exc))]


def test_stream_emits_one_structured_error_then_matching_done(monkeypatch):
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    fn = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "_ask_stream_local")
    ns: dict[str, Any] = {}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<real stream>", "exec"), ns)
    exc = guard.BackendConflictError("ask", ["V1:qbackend_cloud.flag", "V3:QBACKEND=api"], "qnight")
    def fail(*a, **k):
        raise exc
    monkeypatch.setattr(guard, "resolve_backend", fail)
    obj = SimpleNamespace(wfile=io.BytesIO(), send_response=lambda *a: None,
        send_header=lambda *a: None, end_headers=lambda: None)
    ns["_ask_stream_local"](obj, {}, from_ask=True)
    events = obj.wfile.getvalue().decode().strip().split("\n\n")
    assert len(events) == 2
    name, data = events[0].split("\n", 1)
    assert name == "event: error" and json.loads(data[6:]) == guard.backend_error_packet(exc)
    assert events[1].startswith("event: done\n")
    assert json.loads(events[1].split("\n", 1)[1][6:]) == {"ok": False, "result": "error", "error_name": "BACKEND_CONFLICT"}


def test_auto_exhaustion_returns_http_409_with_all_cloud_signals(isolated_ask, tmp_path, monkeypatch):
    from contextlib import nullcontext
    from clm_lib import interactive_hold

    monkeypatch.setenv("QBACKEND", "api")
    monkeypatch.setenv("QGEN_MODEL_URL", "https://example.invalid/v1")
    safe = SimpleNamespace(wait_for_writer_yield=lambda: {"safe": True}, check_lease=lambda: {"safe": True})
    monkeypatch.setattr(interactive_hold, "InteractiveHold", lambda *a, **k: nullcontext(safe))
    calls = []
    def unavailable(req, **kwargs):
        calls.append(req.get_header("X-qgen-backend"))
        raise OSError("fixture cloud unavailable")
    monkeypatch.setattr(urllib.request, "urlopen", unavailable)
    ns = http_methods()
    ns.update(handle_ask=read.handle_ask, DB_PATH=tmp_path/"fixture.db")
    obj, sent = request(ns, [], "/ask")
    obj._read_json = lambda *a: {"backend": "auto", "question": "synthetic"}
    ns["do_POST"](obj)
    assert calls == ["api", "cli"] and isolated_ask == ["ask"]
    assert len(sent) == 1
    status, packet = sent[0]
    assert status == 409 and packet["ok"] is False
    assert packet["error_name"] == "BACKEND_CONFLICT" and packet["backend_override"] == "local"
    assert packet["call_context"] == "ask" and packet["target"] == "qnight"
    assert set(packet["cloud_signals"]) == {"V3:QBACKEND=api", "V7:QGEN_MODEL_URL"}
    for signal in ("QBACKEND", "QGEN_MODEL_URL"):
        assert signal in packet["error"] and signal in packet["hint"]


def test_ask_body_cannot_supply_provider_credentials(isolated_ask, monkeypatch):
    calls = []
    def answer(req, **kwargs):
        calls.append((req.full_url, req.header_items(), req.data))
        return io.BytesIO(b'{"choices":[{"message":{"content":"ok"}}]}')
    monkeypatch.setattr(urllib.request, "urlopen", answer)
    reply = read.handle_ask({"question":"synthetic", "backend":"api", "api_key":"dummy-ask-field",
                             "base_url":"https://unused.invalid"})
    assert reply["ok"] and len(calls) == 1
    assert "dummy-ask-field" not in repr(calls) and "unused.invalid" not in repr(calls)


@pytest.mark.parametrize("signal,step", [
    ("V1:qbackend_cloud.flag", "Tắt cờ qbackend_cloud.flag"),
    ("V5:qsleep_backend.json=cli", "Đặt backend trong qsleep_backend.json về local"),
    ("V3:QBACKEND=api", "QBACKEND trong môi trường"),
    ("V7:QSLEEP_MODEL_URL", "QSLEEP_MODEL_URL trong môi trường"),
    ("V7:url_override", "Bỏ URL chỉ định"),
    ("V2/V3/V4:backend_override=api", "Bỏ backend_override=api"),
    ("resolved_cloud", "resolved_cloud: kiểm tra nguồn backend"),
])
def test_clearing_map_gives_an_action_for_each_signal(signal, step):
    packet = guard.backend_error_packet(guard.BackendConflictError("ask", [signal], "qnight"))
    assert packet["cloud_signals"] == [signal]
    assert signal in packet["error"] and step in packet["hint"]
