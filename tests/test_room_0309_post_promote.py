"""Post-promotion dedup: real HTTP framing must bound the whole model request."""
from __future__ import annotations
import hashlib
import http.client
import importlib.util
import io
import json
import os
from pathlib import Path
import socket
import sys
import threading
import time
import urllib.error
import pytest

REPO = next(p for p in Path(__file__).resolve().parents if (p / "pyproject.toml").exists())
SOURCE = Path(os.environ.get("TOOLQ_POST_PROMOTE_SOURCE", str(REPO)))

def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.__file__ is not None and Path(module.__file__).resolve() == path.resolve()
    print("LOAD", module.__file__, hashlib.sha256(path.read_bytes()).hexdigest())
    return module

@pytest.fixture
def dedup(monkeypatch, tmp_path):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for rel in ("bin", "qsleep", "qsleep/bin"):
        monkeypatch.syspath_prepend(str(REPO / rel))
    monkeypatch.setattr(sys.stdout, "reconfigure", lambda **kw: None, raising=False)
    helper = load("post_promote_http", SOURCE / "qsleep/bin/_http_deadline.py")
    monkeypatch.setitem(sys.modules, "_http_deadline", helper)
    module = load("post_promote_dedup", SOURCE / "qsleep/bin/clm_qtask_dedup.py")
    monkeypatch.setattr(module, "require_local", lambda *a, **kw: None)
    yield module
    assert not helper.begin_is_wrapped()
    assert not any(t.name in {"http-deadline", "http-body-deadline", "dedup-deadline"}
                   for t in threading.enumerate())

@pytest.mark.parametrize("answer", ["YES", "NO"])
@pytest.mark.parametrize("kind", ["keepalive", "trickle", "headers", "truncated",
                                  "chunked", "missing_terminal", "eof_stall"])
def test_full_request_framing(dedup, monkeypatch, answer, kind):
    client, peer = socket.socketpair()
    stop = threading.Event()
    response = http.client.HTTPResponse(client)
    body = json.dumps({"choices":[{"message":{"content":answer}}]}).encode()
    def produce():
        try:
            if kind == "headers":
                for byte in b"HTTP/1.1 200 OK\r\nContent-Length: 90\r\n\r\n":
                    peer.sendall(bytes([byte]))
                    if stop.wait(.025): return
            elif kind in {"chunked", "missing_terminal"}:
                peer.sendall(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" +
                             format(len(body), "x").encode()+b"\r\n"+body+b"\r\n")
                if kind == "chunked": peer.sendall(b"0\r\n\r\n")
            elif kind == "eof_stall":
                peer.sendall(b"HTTP/1.1 200 OK\r\n\r\n"+body)
            else:
                n = len(body) + (8 if kind == "truncated" else 0)
                peer.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: "+str(n).encode()+b"\r\n\r\n")
                if kind == "trickle":
                    for byte in body:
                        peer.sendall(bytes([byte]))
                        if stop.wait(.025): return
                else: peer.sendall(body)
                if kind == "truncated": peer.shutdown(socket.SHUT_WR)
            stop.wait(2)
        except OSError:
            pass
    worker = threading.Thread(target=produce)
    worker.start()
    calls = []
    def opener(*a, **kw):
        calls.append(kw)
        response.begin()
        return response
    monkeypatch.setattr(dedup._u, "urlopen", opener)
    start = time.monotonic()
    try:
        if kind in {"keepalive", "chunked"}:
            assert dedup.llm_same("http://unused", "a", "b", .2) is (answer == "YES")
            assert time.monotonic() - start < .15
        else:
            expected = ValueError if kind == "truncated" else TimeoutError
            message = "DEDUP_RESPONSE_INVALID" if kind == "truncated" else "DEDUP_REQUEST_DEADLINE"
            with pytest.raises(expected, match=message):
                dedup.llm_same("http://unused", "a", "b", .2)
            assert time.monotonic() - start <= .45
        assert len(calls) == 1
    finally:
        print("ELAPSED", kind, answer, time.monotonic()-start)
        stop.set()
        response.close()
        client.close()
        peer.close()
        worker.join(1)
    assert not worker.is_alive()
    assert response.isclosed()

@pytest.mark.parametrize("answer", ["YES", "NO"])
def test_429_retry_and_bytesio(dedup, monkeypatch, answer):
    from email.message import Message
    headers = Message()
    headers["Retry-After"] = "0"
    error = urllib.error.HTTPError("http://unused", 429, "busy", headers, io.BytesIO())
    reply = io.BytesIO(json.dumps({"choices":[{"message":{"content":answer}}]}).encode())
    replies = iter([error, reply])
    def opener(*a, **kw):
        value = next(replies)
        if isinstance(value, Exception): raise value
        return value
    monkeypatch.setattr(dedup._u, "urlopen", opener)
    assert dedup.llm_same("http://unused", "a", "b", .2) is (answer == "YES")
    assert reply.closed
    assert error.fp is not None and error.fp.closed
    assert dedup._llm_failure_retryable(error)

@pytest.mark.parametrize("timeout", [True, False, 0, -1, float("nan"), float("inf"), "bad"])
def test_invalid_timeout_never_opens_network(dedup, monkeypatch, timeout):
    monkeypatch.setattr(dedup._u, "urlopen", lambda *a, **kw: pytest.fail("network called"))
    with pytest.raises(ValueError, match="DEDUP_TIMEOUT_INVALID"):
        dedup.llm_same("http://unused", "a", "b", timeout)

def test_malformed_chunk_is_retryable(dedup, monkeypatch):
    class Broken(io.BytesIO):
        def read(self, *a):
            raise http.client.IncompleteRead(b"partial")
    monkeypatch.setattr(dedup._u, "urlopen", lambda *a, **kw: Broken())
    with pytest.raises(ValueError, match="DEDUP_RESPONSE_INVALID") as caught:
        dedup.llm_same("http://unused", "a", "b", .2)
    assert dedup._llm_failure_retryable(caught.value)
