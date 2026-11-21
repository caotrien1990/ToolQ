# -*- coding: utf-8 -*-
"""QSAVE S10 - minimal HTTP stub upstream for the provider forward.

WHY (plan S10(A): "S10 also authors tests/qsave_stub_upstream.py"): the M14
forward-split legs need an upstream that returns status 200 with an UNDECODABLE
body on PUT /api/v2/provider/config (plan check 7: a non-2xx status would route to
the HTTPError branch, never the success-path decode split).

Scope: the in-process urllib stub is for unit tests and binds no port.
The HTTP loopback entrypoint is for DOM audit and subprocess regression.
Importing the module does not start the server. It never touches live state.
The stub itself is not pytest-collected and is excluded from the seed proof.
"""
import http.client
import io
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import cast


class StubUpstream:
    """Dispatch stub: reply per (method, path) from an explicit table."""

    def __init__(self, replies=None):
        # replies: {(method, path): (status, body_bytes, reason)}
        self.replies = dict(replies or {})
        self.calls = []

    def install(self, monkeypatch, urlopen=None):
        """Replace urllib.request.urlopen (and the alias routes_write imports)."""
        fn = urlopen if urlopen is not None else self.urlopen
        import clm_lib.routes_write as rw
        monkeypatch.setattr(rw, "_ur", urllib.request, raising=False)
        monkeypatch.setattr(urllib.request, "urlopen", fn)
        return self

    def urlopen(self, req, timeout=None, **kwargs):
        method = (req.get_method() if hasattr(req, "get_method") else "GET") or "GET"
        url = req.full_url if hasattr(req, "full_url") else str(req)
        path = url.split(":", 1)[-1] if url.startswith("http://127.0.0.1:8092") else url
        self.calls.append((method, path, timeout))
        for (m, p), (status, body, reason) in self.replies.items():
            if m != method or p not in path:
                continue
            if status != 200:
                raise urllib.error.HTTPError(url, status, reason or "stub", http.client.HTTPMessage(), _Reader(body))
            return _Response(body)
        raise urllib.error.URLError("stub upstream: no reply for %s %s" % (method, path))


class _Reader(io.BytesIO):
    """In-memory byte stream for HTTPError.read()."""

    def __init__(self, body):
        super().__init__(body if isinstance(body, bytes) else str(body).encode("utf-8"))


class _Response:
    """Context-manager response: read() returns raw bytes, close() is a no-op."""

    def __init__(self, body):
        self._body = body if isinstance(body, bytes) else str(body).encode("utf-8")

    def read(self):
        return self._body

    def close(self):
        return None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


DEFUNDABLE = b"\x00\xff this is not utf-8 and not json"
UNPARSEABLE = b"<html>not json</html>"
NON_OBJECT = b"[1, 2, 3]"
EMPTY_OK = b'{"ok": true}'


def undecodable_body_replies(path="/api/v2/provider/config"):
    """200 + a body that fails the strict utf-8 decode (8.1 success-path split)."""
    return {("PUT", path): (200, DEFUNDABLE, "OK"), ("GET", path): (200, DEFUNDABLE, "OK")}


def unparseable_json_replies(path="/api/v2/provider/config"):
    """200 + decodable bytes that json.loads rejects -> same QAGENT_BAD_RESPONSE arm."""
    return {("PUT", path): (200, UNPARSEABLE, "OK"), ("GET", path): (200, UNPARSEABLE, "OK")}


def non_object_replies(path="/api/v2/provider/config"):
    """200 + a JSON ARRAY: decodes fine, fails the envelope is-a-dict check (8.3)."""
    return {("PUT", path): (200, NON_OBJECT, "OK"), ("GET", path): (200, NON_OBJECT, "OK")}


def health_checks(stub, path="/api/v2/provider/config", hits=1):
    return [c for c in stub.calls if c[0] == "GET" and path in c[1]][:hits]


def provider_puts(stub, path="/api/v2/provider/config"):
    return [c for c in stub.calls if c[0] == "PUT" and path in c[1]]


class _HTTPStubServer(ThreadingHTTPServer):
    replies: dict[tuple[str, str], tuple[int, bytes, str]]


class _HTTPStubHandler(BaseHTTPRequestHandler):
    """Serve the same reply table over a loopback HTTP connection."""

    def _serve_request(self):
        length = int(self.headers.get("Content-Length", "0") or 0)
        self.rfile.read(length)
        reply = cast(_HTTPStubServer, self.server).replies.get((self.command, self.path))
        if reply is None:
            body = ("stub upstream: no reply for %s %s" % (self.command, self.path)).encode("utf-8")
            status, reason = 404, "Not Found"
        else:
            status, body, reason = reply
            reason = reason or "OK"
        content_type = "text/plain" if reply is None else "application/octet-stream"
        self.send_response(status, reason)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Type", content_type)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self._serve_request()

    def do_PUT(self):
        self._serve_request()

    def log_message(self, format, *args):
        return None


def serve(host="127.0.0.1", port=8092, replies=None):
    """Serve reply-table responses until SIGTERM or SIGINT."""
    if host != "127.0.0.1":
        raise ValueError("the QSAVE upstream stub only binds 127.0.0.1")

    import signal
    import threading

    selected = undecodable_body_replies() if replies is None else dict(replies)
    server = _HTTPStubServer((host, port), _HTTPStubHandler)
    server.replies = selected

    def stop_server(signum, frame):
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop_server)
    signal.signal(signal.SIGINT, stop_server)
    bound_host, bound_port = server.server_address[:2]
    print(f"SERVING {bound_host}:{bound_port}", flush=True)
    try:
        server.serve_forever(poll_interval=0.1)
    finally:
        server.server_close()


def _main():
    import argparse

    parser = argparse.ArgumentParser(description="Serve the QSAVE upstream stub on loopback.")
    parser.add_argument("--host", choices=("127.0.0.1",), default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8092)
    parser.add_argument(
        "--replies",
        choices=("undecodable", "unparseable", "non_object"),
        default="undecodable",
    )
    args = parser.parse_args()
    factories = {
        "undecodable": undecodable_body_replies,
        "unparseable": unparseable_json_replies,
        "non_object": non_object_replies,
    }
    serve(args.host, args.port, factories[args.replies]())


if __name__ == "__main__":
    _main()
