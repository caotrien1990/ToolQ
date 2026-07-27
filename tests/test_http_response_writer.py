from __future__ import annotations

import http.client
import importlib.util
import sys
import threading
from io import BytesIO
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def load_api():
    sys.path.insert(0, str(BIN))
    spec = importlib.util.spec_from_file_location(
        "http_response_writer_test_api", BIN / "clm_librarian_api.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_http11_get_head_and_keep_alive_are_framed_consistently():
    api = load_api()
    server = api.ToolQHTTPServer(("127.0.0.1", 0), api.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
    try:
        connection.request("GET", "/missing-one")
        first = connection.getresponse()
        first_socket = connection.sock
        assert first.version == 11
        assert first.getheader("Content-Length") == str(len(first.read()))

        connection.request("HEAD", "/missing-two")
        head = connection.getresponse()
        assert head.version == 11
        assert head.status == 404
        assert int(head.getheader("Content-Length")) > 0
        assert head.read() == b""
        assert connection.sock is first_socket

        connection.request("GET", "/zones")
        redirect = connection.getresponse()
        assert redirect.version == 11
        assert redirect.status == 302
        assert redirect.getheader("Location") == "/"
        assert redirect.getheader("Content-Length") == "0"
        assert redirect.read() == b""
        assert connection.sock is first_socket
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_response_writer_flushes_successful_body():
    api = load_api()

    class FlushBuffer(BytesIO):
        flushed = False

        def flush(self):
            self.flushed = True
            super().flush()

    handler = api.Handler.__new__(api.Handler)
    handler.send_response = lambda _status: None
    handler.send_header = lambda _name, _value: None
    handler.end_headers = lambda: None
    handler.wfile = FlushBuffer()

    assert handler._write_response(200, b"ready", "text/plain") is True
    assert handler.wfile.getvalue() == b"ready"
    assert handler.wfile.flushed is True


def test_response_writer_logs_disconnect_during_flush():
    api = load_api()
    events = []

    class DisconnectedBuffer:
        def write(self, _raw):
            return None

        def flush(self):
            raise ConnectionResetError("client closed")

    handler = api.Handler.__new__(api.Handler)
    handler.path = "/health"
    handler.command = "GET"
    handler.send_response = lambda _status: None
    handler.send_header = lambda _name, _value: None
    handler.end_headers = lambda: None
    handler.wfile = DisconnectedBuffer()
    original_log = api.log_event
    api.log_event = lambda event: events.append(event)
    try:
        assert handler._write_response(200, b"ready", "text/plain") is False
    finally:
        api.log_event = original_log

    assert events == [
        {
            "kind": "client_disconnect",
            "path": "/health",
            "method": "GET",
            "error_name": "ConnectionResetError",
        }
    ]
