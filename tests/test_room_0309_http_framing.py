"""HTTP framing rejects unsafe reuse and reports server failures accurately."""
from __future__ import annotations
import ast
import io
import json
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest


def methods():
    from clm_text_integrity import utf8_roundtrip_ok
    from clm_lib.backend_guard import (
        BackendConflictError, CloudNotAllowedForPipeline, backend_error_packet,
    )
    path = Path(__file__).resolve().parents[1] / "bin" / "clm_librarian_api.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    selected: list[ast.stmt] = [n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name in {"_read_json", "do_POST", "do_GET"}]
    ns = {"Any": object, "json": json, "urlparse": urlparse, "MAX_BODY_BYTES": 100,
          "MAX_ASK_BODY_BYTES": 1000, "clean_space": lambda s: s.strip(),
          "PayloadTooLargeError": type("PayloadTooLargeError", (ValueError,), {}),
          "UnsupportedMediaTypeError": type("UnsupportedMediaTypeError", (ValueError,), {}),
          "exception_event": lambda *a, **kw: {}, "log_event": lambda e: None,
          "_log_event_with_timeout": lambda *a, **kw: "saved",
          "_record_handler_error": lambda *a, **kw: None,
          "utf8_roundtrip_ok": utf8_roundtrip_ok,
          "BackendConflictError": BackendConflictError,
          "CloudNotAllowedForPipeline": CloudNotAllowedForPipeline,
          "backend_error_packet": backend_error_packet}
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), ns)
    return ns


def handler(raw=b'{}', headers=None):
    message = Message()
    for key, value in headers or [("Content-Length", str(len(raw)))]:
        message[key] = value
    return SimpleNamespace(headers=message, rfile=io.BytesIO(raw), close_connection=False)


@pytest.mark.parametrize("raw, headers", [
    (b'{}', [("Content-Length", "101")]),
    (b'{}', [("Content-Length", "2"), ("Content-Type", "text/html")]),
    (b'{}', [("Content-Length", "-1")]),
    (b'{}', [("Content-Length", "invalid")]),
    (b'[]', [("Content-Length", "2")]),
    (b'{}', [("Content-Length", "2"), ("Transfer-Encoding", "chunked")]),
    (b'{}', [("Content-Length", "2"), ("Content-Length", "8")]),
    (b'{}', [("Content-Length", "3")]),
    (b'{"x":"\xff"}', [("Content-Length", "9")]),
    (b'{"x":NaN}', [("Content-Length", "9")]),
    (b'{}', [("Content-Length", "2"), ("Content-Type", "text/notjson")]),
])
def test_bad_body_cannot_leave_connection_reusable(raw, headers):
    obj = handler(raw, headers)
    with pytest.raises(ValueError):
        methods()["_read_json"](obj)
    assert obj.close_connection


@pytest.mark.parametrize("ctype", ["application/json", "application/problem+json; charset=utf-8", ""])
def test_valid_body_preserves_keepalive(ctype):
    obj = handler(headers=[("Content-Length", "2"), ("Content-Type", ctype)])
    assert methods()["_read_json"](obj) == {}
    assert not obj.close_connection


def test_forbidden_post_closes_unread_body():
    ns = methods()
    obj = handler()
    sent = []
    obj.path = "/x"
    obj._host_ok = lambda: False
    obj._send = lambda *a: sent.append(a)
    ns["do_POST"](obj)
    assert sent[0][0] == 403 and obj.close_connection


@pytest.mark.parametrize("exc", [KeyError("internal-key"), TypeError("internal-type")])
def test_post_internal_bug_is_500_not_bad_request(exc):
    ns = methods()
    ns["handle_qwen_feedback"] = lambda b: (_ for _ in ()).throw(exc)
    obj = handler()
    sent = []
    obj.path = "/qwen_feedback"
    obj._host_ok = lambda: True
    obj._read_json = lambda *a: {}
    obj._send = lambda *a: sent.append(a)
    ns["do_POST"](obj)
    assert sent[-1][0] == 500 and sent[-1][1]["error"] == "internal_server_error"


def test_get_handler_fault_returns_structured_500():
    ns = methods()
    ns["handle_health"] = lambda: (_ for _ in ()).throw(RuntimeError("private DB detail"))
    obj = handler()
    sent = []
    obj.path = "/health"
    obj._host_ok = lambda: True
    obj._send = lambda *a: sent.append(a)
    ns["do_GET"](obj)
    assert sent[-1][0] == 500 and sent[-1][1]["error"] == "internal_server_error"


@pytest.mark.parametrize("was_closing", [False, True], ids=["keepalive", "closing"])
@pytest.mark.parametrize("raw,expected", [
    (br'{"value":"a\ud800b\udfff\ud83dc"}', {"value": "a\ufffdb\ufffd\ufffdc"}),
    (br'{"\ud800":"value"}', {"\ufffd": "value"}),
    (br'{"outer":[{"\udfff":["x\ud800",{"deep":"\udc00"}]}]}',
     {"outer": [{"\ufffd": ["x\ufffd", {"deep": "\ufffd"}]}]}),
    (br'{"value":"\ud800\udbff"}', {"value": "\ufffd\ufffd"}),
    (br'{"value":"\udc00\udfff"}', {"value": "\ufffd\ufffd"}),
    (br'{"\ud800":"first","\udfff":"last"}', {"\ufffd": "last"}),
    (br'{"\ud800":{"bad":"\udfff"},"\ufffd":{"last":"\ud800"}}',
     {"\ufffd": {"last": "\ufffd"}}),
    (br'{"value":"\ud83d\ude00\ud83d"}', {"value": "\U0001f600\ufffd"}),
], ids=["value-count", "key", "nested", "two-high", "two-low", "key-collision", "literal-key-collision", "pair-and-lone"])
def test_read_json_replaces_surrogates_without_losing_positions(raw, expected, was_closing):
    obj = handler(raw)
    obj.close_connection = was_closing
    result = methods()["_read_json"](obj, len(raw))
    assert result == expected
    assert obj.close_connection is was_closing


@pytest.mark.parametrize("raw,expected", [
    (br'{"value":"\ud83d\ude00","text":"Ti\u1ebfng Vi\u1ec7t"}',
     {"value": "\U0001f600", "text": "Tiếng Việt"}),
    (br'{"value":"\\ud83d"}', {"value": r"\ud83d"}),
    ('{"value":"Tiếng Việt 😀","items":[true,false,null,42,1.5]}'.encode("utf-8"),
     {"value": "Tiếng Việt 😀", "items": [True, False, None, 42, 1.5]}),
], ids=["valid-pair", "literal-backslash", "unicode-and-scalars"])
def test_read_json_keeps_valid_unicode_and_literal_escape(raw, expected):
    obj = handler(raw)
    assert methods()["_read_json"](obj, len(raw)) == expected
    assert obj.close_connection is False


def test_read_json_every_output_string_binds_to_sqlite():
    import sqlite3

    body = {"session_id": "s\ud800", "project": "\udfff", "items": [
        {chr(cp): ["prefix" + chr(cp) + "suffix", {"nested": chr(cp)}]}
        for cp in range(0xD800, 0xE000)
    ], "valid": ["Tiếng Việt 😀", r"\ud83d", None, True, 1, 1.5]}
    raw = json.dumps(body).encode("utf-8")
    obj = handler(raw)
    result = methods()["_read_json"](obj, len(raw))
    assert result["session_id"] == "s\ufffd" and result["project"] == "\ufffd"
    assert result["valid"] == body["valid"]
    assert len(result["items"]) == 2048
    pending = [result]
    connection = sqlite3.connect(":memory:")
    try:
        while pending:
            value = pending.pop()
            if isinstance(value, str):
                assert connection.execute("SELECT ?", (value,)).fetchone() == (value,)
            elif isinstance(value, dict):
                pending.extend(value.keys())
                pending.extend(value.values())
            elif isinstance(value, list):
                pending.extend(value)
    finally:
        connection.close()
    assert obj.close_connection is False


@pytest.mark.parametrize("was_closing", [False, True], ids=["keepalive", "closing"])
@pytest.mark.parametrize("depth", [1, 200, 950, 1500, 5000])
def test_read_json_depth_returns_clean_body_or_value_error(depth, was_closing):
    raw = b'{"nested":' + b'[' * depth + br'"\ud800"' + b']' * depth + b'}'
    obj = handler(raw)
    obj.close_connection = was_closing
    try:
        result = methods()["_read_json"](obj, len(raw))
    except ValueError as exc:
        assert depth > 200, "supported shallow JSON must be sanitized"
        assert str(exc) == "JSON body nested too deeply"
        assert isinstance(exc.__cause__, RecursionError)
        assert obj.close_connection is True
    else:
        assert set(result) == {"nested"}
        value = result["nested"]
        for _ in range(depth):
            assert isinstance(value, list) and len(value) == 1
            value = value[0]
        assert value == "\ufffd"
        assert obj.close_connection is was_closing


def _api_module():
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))
    import clm_librarian_api
    return clm_librarian_api


def test_ingest_rate_limit_stops_before_body_read(monkeypatch):
    api = _api_module()
    from clm_lib import rate_limit
    monkeypatch.setattr(rate_limit, "check_ingest_limit", lambda ip, path: (False, 0.25))

    obj = object.__new__(api.Handler)
    obj.path = "/capture"
    obj.client_address = ("127.0.0.1", 1234)
    obj.headers = Message()
    obj.close_connection = False
    sent = []
    obj._host_ok = lambda: True
    obj._send = lambda status, payload: sent.append((status, payload))

    class BodyReadReached(BaseException):
        pass

    def forbidden_read(*args):
        raise BodyReadReached()

    obj._read_json = forbidden_read
    try:
        api.Handler.do_POST(obj)
    except BodyReadReached:
        pytest.fail("rate-limited POST read its body after sending 429")
    assert sent[0][0] == 429 and sent[0][1]["error_name"] == "RATE_LIMITED"


def test_post_backend_conflict_uses_hoisted_import(monkeypatch):
    import builtins

    api = _api_module()
    from clm_lib.backend_guard import (
        BackendConflictError, CloudNotAllowedForPipeline, backend_error_packet,
    )
    assert api.BackendConflictError is BackendConflictError
    assert api.CloudNotAllowedForPipeline is CloudNotAllowedForPipeline
    assert api.backend_error_packet is backend_error_packet

    exc = BackendConflictError("ask", ["V3:QBACKEND=cloud"], "ask")
    expected = backend_error_packet(exc)
    monkeypatch.setattr(api, "_log_event_with_timeout", lambda *args, **kwargs: "saved")
    monkeypatch.setattr(api, "handle_qwen_feedback",
                        lambda body: (_ for _ in ()).throw(exc))
    obj = object.__new__(api.Handler)
    obj.path = "/qwen_feedback"
    obj.client_address = ("127.0.0.1", 1234)
    obj.headers = Message()
    obj.close_connection = False
    obj._host_ok = lambda: True
    obj._read_json = lambda *args: {}
    sent = []
    obj._send = lambda status, payload: sent.append((status, payload))

    real_import = builtins.__import__
    def forbid_lazy_backend_guard(name, *args, **kwargs):
        if name == "clm_lib.backend_guard":
            raise ImportError("backend_guard import attempted inside exception handler")
        return real_import(name, *args, **kwargs)
    monkeypatch.setattr(builtins, "__import__", forbid_lazy_backend_guard)

    api.Handler.do_POST(obj)
    assert sent[-1] == (409, expected)
