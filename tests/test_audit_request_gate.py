# pyright: reportArgumentType=false, reportIncompatibleMethodOverride=false
"""Bound audit latency; refuse POST only on a confirmed audit failure."""
import ast
import json
import os
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def audit(tmp_path):
    source = ROOT / "bin/clm_librarian_api.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    handler = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef)
             and n.name in {"log_event", "_log_event_with_timeout"}]
    nodes += [n for n in handler.body if isinstance(n, ast.FunctionDef) and n.name == "do_POST"]
    errors = []
    ns = {"json": json, "os": os, "threading": threading, "uuid": uuid, "sys": sys,
          "Any": object, "urlparse": urlparse, "LOG_PATH": tmp_path / "audit.jsonl",
          "LOG_EVENT_TIMEOUT_MS": 1000,
          "_LOG_WRITE_LOCK": threading.RLock(), "LOG_POLLING_ROUTES": ["/health"],
          "utc_now": lambda: "fixed", "rotate_log_if_needed": lambda: None,
          "record_log_event_failure": errors.append, "MAX_BODY_BYTES": 100000,
          "MAX_ASK_BODY_BYTES": 100000, "PayloadTooLargeError": type("PayloadTooLargeError",(Exception,),{}),
          "UnsupportedMediaTypeError": type("UnsupportedMediaTypeError",(Exception,),{}),
          "exception_event": lambda *a, **kw: {"kind": "error"}}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec"), ns)
    return ns, errors


def request(ns, body=None, path="/capture"):
    calls, replies = [], []
    ns["handle_capture"] = lambda payload: calls.append(payload) or {"ok": True}
    ns["handle_filter_purge"] = ns["handle_capture"]
    handler = SimpleNamespace(path=path, _host_ok=lambda: True,
                              _read_json=lambda limit: body or {},
                              _send=lambda *args: replies.append(args), headers={})
    ns["do_POST"](handler)
    return calls, replies


@pytest.mark.parametrize("failure", ["open", "rotate", "write", "flush", "fsync"])
def test_audit_failure_blocks_post_before_handler(audit, monkeypatch, failure):
    ns, errors = audit
    if failure == "rotate":
        def fail():
            raise OSError("rotation denied")
        ns["rotate_log_if_needed"] = fail
    elif failure == "fsync":
        monkeypatch.setattr(os, "fsync", lambda fd: (_ for _ in ()).throw(OSError("fsync denied")))
    else:
        original = Path.open

        class FailedStream:
            def __init__(self, real):
                self.real = real

            def __enter__(self):
                return self

            def __exit__(self, *args):
                self.real.close()

            def write(self, data):
                if failure == "write":
                    raise OSError("write denied")
                return self.real.write(data)

            def flush(self):
                if failure == "flush":
                    raise OSError("flush denied")
                self.real.flush()

            def fileno(self):
                return self.real.fileno()

        def opened(path, *args, **kwargs):
            if path == ns["LOG_PATH"]:
                if failure == "open":
                    raise OSError("open denied")
                return FailedStream(original(path, *args, **kwargs))
            return original(path, *args, **kwargs)
        monkeypatch.setattr(Path, "open", opened)
    calls, replies = request(ns, {"key": "synthetic-sensitive", "text": "payload"})
    assert not calls
    assert len(replies) == 1 and replies[0][0] == 503, replies
    assert replies[0][1]["error_name"] == "AUDIT_UNAVAILABLE"
    assert errors


@pytest.mark.parametrize("path", ["/capture", "/api/capture", "/filter_purge", "/api/filter_purge"])
def test_handler_runs_only_after_durable_intent_and_no_raw_body_in_log(audit, monkeypatch, path):
    ns, _ = audit
    synced = []
    monkeypatch.setattr(os, "fsync", lambda fd: synced.append(fd))
    calls, replies = request(ns, {"key": "synthetic-sensitive", "confirm": "PURGE_ALL"}, path)
    assert len(calls) == 1 and replies[0][0] == 200, replies
    assert len(synced) == 1
    text = ns["LOG_PATH"].read_text(encoding="utf-8")
    records = [json.loads(line) for line in text.splitlines()]
    assert records[0]["kind"] == "request_intent"
    assert records[0]["path"] == path
    assert records[0]["method"] == "POST"
    assert "synthetic-sensitive" not in text
    assert "confirm" not in text


def test_logging_reports_failure_without_raising_after_commit(audit):
    ns, errors = audit
    def fail():
        raise OSError("disk unavailable")
    ns["rotate_log_if_needed"] = fail
    assert ns["log_event"]({"kind": "completed"}) is False
    assert len(errors) == 1


def test_suppressed_access_is_success_but_never_suppresses_durable_audit(audit):
    ns, _ = audit
    event = {"kind": "access", "message": "/health"}
    assert ns["log_event"](event) is True
    assert not ns["LOG_PATH"].exists()
    assert ns["log_event"](event, durable=True) is True
    assert ns["LOG_PATH"].exists()


def test_parallel_audit_lines_are_complete_and_unique(audit):
    ns, _ = audit
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda n: ns["log_event"](
            {"kind": "request_intent", "sequence": n}, durable=True), range(40)))
    assert all(results)
    rows = [json.loads(line) for line in ns["LOG_PATH"].read_text(encoding="utf-8").splitlines()]
    assert sorted(r["sequence"] for r in rows) == list(range(40))


def test_real_http_refuses_then_recovers_without_restarting(audit):
    from http.client import HTTPConnection
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    ns, errors = audit
    writes = []
    ns["handle_capture"] = lambda payload: writes.append(payload) or {"ok": True}

    class WireHandler(BaseHTTPRequestHandler):
        do_POST = ns["do_POST"]
        protocol_version = "HTTP/1.1"

        def _host_ok(self):
            return True

        def _read_json(self, limit):
            return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

        def _send(self, status, payload):
            data = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), WireHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    conn = HTTPConnection(*server.server_address, timeout=5)
    try:
        def fail():
            raise PermissionError("audit denied")
        ns["rotate_log_if_needed"] = fail
        conn.request("POST", "/capture", '{"payload":"first"}', {"Content-Type": "application/json"})
        denied = conn.getresponse()
        assert denied.status == 503
        assert json.loads(denied.read())["error_name"] == "AUDIT_UNAVAILABLE"
        assert writes == []
        ns["rotate_log_if_needed"] = lambda: None
        conn.request("POST", "/capture", '{"payload":"second"}', {"Content-Type": "application/json"})
        accepted = conn.getresponse()
        assert accepted.status == 200
        assert json.loads(accepted.read())["ok"]
        assert writes == [{"payload": "second"}]
        assert len(errors) == 1
        assert len(ns["LOG_PATH"].read_text(encoding="utf-8").splitlines()) == 1
    finally:
        conn.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert not thread.is_alive()


def test_fsync_finishes_before_handler_runs(audit, monkeypatch):
    ns, _ = audit
    order = []
    monkeypatch.setattr(os, "fsync", lambda fd: order.append("fsync"))
    ns["handle_capture"] = lambda payload: order.append("handler") or {"ok": True}
    replies = []
    handler = SimpleNamespace(path="/capture", _host_ok=lambda: True,
                              _read_json=lambda limit: {},
                              _send=lambda *args: replies.append(args), headers={})
    ns["do_POST"](handler)
    assert order == ["fsync", "handler"]
    assert replies[0][0] == 200


def test_unserializable_diagnostic_is_reported_as_failure(audit):
    ns, errors = audit
    assert ns["log_event"]({"kind": "diagnostic", "value": object()}) is False
    assert len(errors) == 1
    assert not ns["LOG_PATH"].exists()


@pytest.mark.parametrize("late_result", [True, False])
def test_audit_timeout_warns_and_dispatches_once(audit, capsys, late_result):
    """WHY: Sprint 2 bounds audit latency; late audit results cannot replay a mutation."""
    import time
    ns, _ = audit
    release, finished = threading.Event(), threading.Event()
    def slow_log(event, *, durable=False):
        assert durable
        release.wait(2)
        finished.set()
        return late_result
    ns["log_event"] = slow_log
    ns["LOG_EVENT_TIMEOUT_MS"] = 20
    started = time.monotonic()
    try:
        calls, replies = request(ns)
        assert time.monotonic() - started < 0.5
        assert not finished.is_set()
        assert calls == [{}]
        assert len(replies) == 1 and replies[0][0] == 200
        assert "proceeding fail-open" in capsys.readouterr().err
    finally:
        release.set()
        assert finished.wait(2)
    assert calls == [{}]  # neither late success nor late failure replays the handler
