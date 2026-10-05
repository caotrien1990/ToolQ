# pyright: reportArgumentType=false
"""SSE transport and ingest source ranges, without starting the live API."""
from __future__ import annotations

import ast
import io
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load_functions():
    path = ROOT / "bin" / "clm_librarian_api.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    names = {"_chunk_text_for_ingest", "_walk_allowed_files"}
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    nodes += [n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "_ask_stream_local"]
    ns = {"Any": object, "Path": Path, "os": os, "math": __import__("math"),
          "_TEXT_EXT_ALLOWLIST": {".txt"}, "_EXCLUDE_SUFFIXES": set(), "_SKIP_DIRS": set()}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), ns)
    return ns


@pytest.fixture
def stream(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    from clm_lib import admission, routes_read
    import urllib.request
    calls, released, headers = [], [], {}
    resp = io.BytesIO(b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\ndata: [DONE]\n\n')
    ticket = SimpleNamespace(remaining=lambda: 60.0, release=lambda: released.append(True))
    pool = SimpleNamespace(acquire=lambda kind: ticket)
    prep = {"ok": True, "result": "prepared", "sys_prompt": "system", "user_prompt": "user", "sources": []}
    monkeypatch.setattr(routes_read, "ask_prepare", lambda b: prep)
    monkeypatch.setattr(admission, "get_pool", lambda: pool)
    def fetch(req, timeout):
        calls.append((req, timeout))
        return resp
    monkeypatch.setattr(urllib.request, "urlopen", fetch)
    obj = SimpleNamespace(wfile=io.BytesIO(), close_connection=False,
                          send_response=lambda s: None,
                          send_header=lambda k, v: headers.__setitem__(k, v),
                          end_headers=lambda: None)
    return SimpleNamespace(run=load_functions()["_ask_stream_local"], obj=obj, resp=resp,
                           ticket=ticket, pool=pool, prep=prep, calls=calls,
                           released=released, headers=headers)


def packets(stream):
    return [json.loads(line[6:]) for line in stream.obj.wfile.getvalue().decode().splitlines() if line.startswith("data: ")]


def test_sse_completes_with_connection_close_and_releases_ticket(stream):
    stream.run(stream.obj, {"question": "q"})
    assert stream.headers.get("Connection") == "close" and stream.obj.close_connection
    assert packets(stream)[-1]["ok"] is True
    assert stream.released == [True] and stream.resp.closed


def test_sse_no_context_also_closes_without_admission(stream):
    stream.prep["result"] = "no_context"
    stream.run(stream.obj, {"question": "q"})
    assert stream.obj.close_connection and not stream.calls and not stream.released


def test_sse_admission_fault_stays_inside_sse_response(stream):
    stream.pool.acquire = lambda kind: (_ for _ in ()).throw(RuntimeError("pool unavailable"))
    stream.run(stream.obj, {"question": "q"})
    assert packets(stream)[-1]["ok"] is False
    assert not stream.calls


@pytest.mark.parametrize("raw", [
    b'data: []\n\n', b'data: {"choices":[null]}\n\n',
    b'data: {"error":{"message":"upstream"}}\n\n',
    b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n',
    b'data: [DONE]\n\n',
])
def test_stream_invalid_or_incomplete_response_is_not_success(stream, raw):
    stream.resp.seek(0); stream.resp.truncate(); stream.resp.write(raw); stream.resp.seek(0)
    stream.run(stream.obj, {"question": "q"})
    assert packets(stream)[-1]["ok"] is False
    assert stream.released == [True] and stream.resp.closed


def test_expired_ticket_never_dispatches_model(stream):
    stream.ticket.remaining = lambda: 0.0
    stream.run(stream.obj, {"question": "q"})
    assert not stream.calls
    assert packets(stream)[-1]["ok"] is False and stream.released == [True]


def test_stream_lines_have_a_size_bound(stream, monkeypatch):
    calls = []
    original = stream.resp.readline
    def bounded(size=-1):
        calls.append(size)
        assert 0 < size <= 262145
        return original(size)
    monkeypatch.setattr(stream.resp, "readline", bounded)
    stream.run(stream.obj, {"question": "q"})
    assert calls and all(0 < n <= 262145 for n in calls)
    assert packets(stream)[-1]["ok"] is True


def test_disconnected_sources_does_not_start_generation(stream):
    class Broken:
        def write(self, data):
            raise BrokenPipeError()
    stream.obj.wfile = Broken()
    stream.run(stream.obj, {"question": "q"})
    assert not stream.calls and not stream.released


def test_images_follow_existing_four_image_contract(stream):
    stream.run(stream.obj, {"question": "q", "images": ["data:image/png;base64,YQ=="] * 8})
    payload = json.loads(stream.calls[0][0].data)
    images = [p for p in payload["messages"][1]["content"] if p["type"] == "image_url"]
    assert len(images) == 4


@pytest.mark.parametrize("text, chunk_size", [("abcdefgh", 3), ("a\nb\nc\n", 2), ("a\n\nbbb\n\ncccc", 5)])
def test_ingest_chunk_source_lines_match_original_offsets(text, chunk_size):
    chunks = load_functions()["_chunk_text_for_ingest"](text, max_chars=1, chunk_chars=chunk_size)
    assert "".join(c["content"] for c in chunks) == text
    pos = 0
    for chunk in chunks:
        end = pos + len(chunk["content"])
        assert chunk["line_start"] == 1 + text[:pos].count("\n")
        assert chunk["line_end"] == 1 + text[:max(pos, end - 1)].count("\n")
        pos = end


def test_single_chunk_trailing_newline_has_no_phantom_line():
    chunk = load_functions()["_chunk_text_for_ingest"]("a\n")[0]
    assert chunk["line_end"] == 1


@pytest.mark.parametrize("size", [0, -1, True, 1.5])
def test_ingest_chunk_size_is_positive_integer(size):
    # Short input exercises validation without risking the old infinite loop.
    with pytest.raises(ValueError):
        load_functions()["_chunk_text_for_ingest"]("x", chunk_chars=size)


def test_nonrecursive_walk_does_not_accept_directory_with_text_extension(tmp_path):
    (tmp_path / "directory.txt").mkdir()
    (tmp_path / "file.txt").write_text("ok")
    files, skipped = load_functions()["_walk_allowed_files"](tmp_path, False)
    assert files == [tmp_path / "file.txt"]


def test_walk_stops_after_file_budget(tmp_path):
    for i in range(20):
        (tmp_path / f"{i:02d}.txt").write_text("ok")
    files, skipped = load_functions()["_walk_allowed_files"](tmp_path, False, max_files=1)
    assert len(files) == 1 and len(skipped) <= 1


def test_real_socket_deadline_interrupts_trickled_unterminated_line(stream, monkeypatch):
    import http.client
    import socket
    import threading
    import time
    import urllib.request
    client, peer = socket.socketpair()
    stopped = threading.Event()
    peer.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n")
    response = http.client.HTTPResponse(client)
    response.begin()
    deadline = time.monotonic() + 0.3
    stream.ticket.remaining = lambda: max(0.0, deadline - time.monotonic())
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **kw: response)
    def trickle():
        try:
            while not stopped.wait(0.02):
                peer.sendall(b"x")
        except OSError:
            pass
    writer = threading.Thread(target=trickle, daemon=True)
    writer.start()
    start = time.monotonic()
    try:
        stream.run(stream.obj, {"question": "q"})
        assert time.monotonic() - start < 1.5
        assert packets(stream)[-1]["error_name"] == "ASK_LOCAL_BUDGET_EXCEEDED"
        assert not packets(stream)[-1]["ok"] and stream.released == [True]
        assert response.isclosed()
    finally:
        stopped.set()
        peer.close()
        writer.join(1)
        response.close()
        client.close()
