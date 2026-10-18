"""WHY: long Ask generation must expose progress without changing JSON or token policy."""
import ast
import io
import json
import threading
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest

from test_room_0309_sse_ingest import stream, packets  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]


def dispatch(monkeypatch, tmp_path, body, path="/ask", safe=True):
    from clm_lib import interactive_hold
    calls = []
    class Hold:
        def __init__(self, *_a, **_kw):
            calls.append("hold")
        def __enter__(self):
            return self
        def __exit__(self, *_a):
            calls.append("released")
        def wait_for_writer_yield(self):
            return {"safe": safe, "reason": "fixture"}
        def check_lease(self):
            return {"safe": True}
    monkeypatch.setattr(interactive_hold, "InteractiveHold", Hold)
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    node = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "do_POST")
    ns = {
        "uuid": __import__("uuid"), "urlparse": urlparse, "MAX_ASK_BODY_BYTES": 10000, "MAX_BODY_BYTES": 100,
        "DB_PATH": tmp_path / "librarian.db",
        "PayloadTooLargeError": type("PayloadTooLargeError", (ValueError,), {}),
        "UnsupportedMediaTypeError": type("UnsupportedMediaTypeError", (ValueError,), {}),
        "_log_event_with_timeout": lambda *_a, **_k: None,
        "log_event": lambda *_a, **_k: None,
        "exception_event": lambda *_a, **_k: {},
        "handle_ask": lambda b: calls.append(("json", b)) or {"ok": True, "result": "answer"},
    }
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<ask-dispatch>", "exec"), ns)
    handler = SimpleNamespace(
        path=path, headers={}, _host_ok=lambda: True,
        _read_json=lambda cap: body,
        _send=lambda code, data: calls.append(("response", code, data)),
        _ask_stream_local=lambda b, **kw: calls.append(("sse", b, kw)),
        _log_client_disconnect=lambda exc: None,
    )
    ns["do_POST"](handler)
    return calls


@pytest.mark.parametrize("path", ["/ask", "/api/ask"])
def test_ask_explicit_stream_reaches_sse_not_blocking_json(monkeypatch, tmp_path, path):
    body = {"question": "q", "backend": "local", "stream": True}
    calls = dispatch(monkeypatch, tmp_path, body, path)
    assert ("sse", body, {"from_ask": True}) in calls
    assert not any(isinstance(c, tuple) and c[0] == "json" for c in calls)
    assert calls[-1] == "released"


@pytest.mark.parametrize("value", [False, None, "true", 1])
def test_nonboolean_optin_preserves_json_contract(monkeypatch, tmp_path, value):
    body = {"question": "q", "backend": "local", "stream": value}
    calls = dispatch(monkeypatch, tmp_path, body)
    assert ("json", body) in calls
    assert not any(isinstance(c, tuple) and c[0] == "sse" for c in calls)


@pytest.mark.parametrize("backend", ["auto", "api", "cli", "bad", None])
def test_stream_never_silently_changes_selected_backend(monkeypatch, tmp_path, backend):
    calls = dispatch(monkeypatch, tmp_path, {"question": "q", "backend": backend, "stream": True})
    assert calls == [("response", 400, {
        "ok": False, "error_name": "ASK_STREAM_REQUIRES_LOCAL",
        "error": "stream=true requires backend=local; api/cli/auto streaming is not supported",
    })]


def test_stream_alias_keeps_writer_yield_refusal(monkeypatch, tmp_path):
    calls = dispatch(monkeypatch, tmp_path, {"question": "q", "backend": "local", "stream": True}, safe=False)
    assert not any(isinstance(c, tuple) and c[0] in ("json", "sse") for c in calls)
    assert any(isinstance(c, tuple) and c[0] == "response" and c[1] == 503 for c in calls)


def test_sse_announces_retrieval_before_prep_and_catches_prep_failure(stream, monkeypatch):
    from clm_lib import routes_read
    seen = []
    def prepare(_body):
        seen.append(stream.obj.wfile.getvalue())
        raise RuntimeError("retrieval fixture failed")
    monkeypatch.setattr(routes_read, "ask_prepare", prepare)
    stream.run(stream.obj, {"question": "q"})
    assert b"event: status" in seen[0] and b"retrieval" in seen[0]
    assert packets(stream)[-1]["ok"] is False
    assert not stream.calls and not stream.released


def test_disconnected_status_never_runs_retrieval(stream, monkeypatch):
    from clm_lib import routes_read
    calls = []
    monkeypatch.setattr(routes_read, "ask_prepare", lambda b: calls.append(True) or stream.prep)
    class Broken:
        def write(self, data):
            raise BrokenPipeError()
    stream.obj.wfile = Broken()
    stream.run(stream.obj, {"question": "q"})
    assert not calls and not stream.calls


@pytest.mark.parametrize("configured, expected", [(None, 2048), ("4096", 4096), ("bad", 2048)])
def test_stream_alias_preserves_ask_token_limit(stream, monkeypatch, configured, expected):
    from clm_lib import backend_guard
    monkeypatch.setattr(backend_guard, "resolve_backend", lambda *a, **kw: {
        "url": "http://127.0.0.1:8088/v1/chat/completions", "headers": {}, "cloud": False})
    monkeypatch.delenv("CLM_ASK_MAX_TOKENS", raising=False)
    monkeypatch.setenv("CLM_ASK_LOCAL_MAX_TOKENS", "99")
    if configured is not None:
        monkeypatch.setenv("CLM_ASK_MAX_TOKENS", configured)
    stream.run(stream.obj, {"question": "q", "backend": "local"}, from_ask=True)
    payload = json.loads(stream.calls[0][0].data)
    assert payload["max_tokens"] == expected and payload["stream"] is True
    assert packets(stream)[-1]["ok"] is True


def test_stream_alias_does_not_bypass_cloud_policy(stream, monkeypatch):
    from clm_lib import backend_guard
    monkeypatch.setattr(backend_guard, "resolve_backend", lambda *a, **kw: {
        "url": "http://gateway.invalid/v1/chat/completions", "headers": {}, "cloud": True})
    stream.run(stream.obj, {"question": "q", "backend": "local"}, from_ask=True)
    assert not stream.calls
    assert packets(stream)[-1]["error_name"] == "ASK_STREAM_REQUIRES_LOCAL"


def test_stream_token_is_flushed_before_upstream_finishes(stream, monkeypatch):
    import urllib.request
    released = threading.Event()
    token_seen = threading.Event()
    failures = []
    class Upstream(io.BytesIO):
        def readline(self, size: int | None = -1):
            if self.tell() > 0:
                assert released.wait(2), "WHY: test must release upstream, never leave an orphan"
            return super().readline(size)
    response = Upstream(b'data: {"choices":[{"delta":{"content":"first"}}]}\n\ndata: [DONE]\n\n')
    class Sink(io.BytesIO):
        def flush(self):
            if b"event: answer" in self.getvalue():
                token_seen.set()
    stream.obj.wfile = Sink()
    monkeypatch.setattr(urllib.request, "urlopen", lambda *_a, **_k: response)
    def run():
        try:
            stream.run(stream.obj, {"question": "q"})
        except BaseException as exc:
            failures.append(exc)
    thread = threading.Thread(target=run)
    thread.start()
    try:
        assert token_seen.wait(1), "WHY: first answer must arrive while generation is still running"
        assert thread.is_alive() and b"event: done" not in stream.obj.wfile.getvalue()
    finally:
        released.set()
        thread.join(3)
    assert not failures and not thread.is_alive()
    assert packets(stream)[-1]["ok"] is True and response.closed
