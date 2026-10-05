"""ST11-25 production entrypoints: bounded HTTP, safe retries and shared wrappers."""
from __future__ import annotations
import ast
import gzip
import hashlib
import http.client
import importlib.util
import io
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path
from types import SimpleNamespace
import pytest

REPO = Path(__file__).resolve().parents[1]
SOURCE = Path(os.environ.get("TOOLQ_PROMOTION_SOURCE", str(REPO)))
PATHS = {
    "helper": "qsleep/bin/_http_deadline.py",
    "adj": "qsleep/controller/adjudication_client.py",
    "cluster": "qsleep/controller/cluster_runner.py",
    "loop": "qsleep/controller/loop_orchestrator.py",
    "core": "qsleep/controller/qsleep_core.py",
    "queue": "qsleep/controller/queue_builder.py",
    "runner": "qsleep/bin/clm_qnight_runner.py",
    "resident": "qsleep/bin/clm_qnight_resident.py",
    "bench": "qsleep/bin/clm_qsleep_small_benchmark.py",
    "wedge": "qsleep/bin/clm_wedge_watchdog.py",
    "idle": "qsleep/bin/idle_watcher.py",
    "vram": "qsleep/bin/measure_vram.py",
}

def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.__file__ is not None
    assert Path(mod.__file__).resolve() == path.resolve()
    print("LOAD", mod.__file__, hashlib.sha256(path.read_bytes()).hexdigest())
    return mod

@pytest.fixture
def modules(monkeypatch, tmp_path):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for p in [REPO / "qsleep", REPO / "qsleep/schema", REPO / "qsleep/ledger", REPO / "bin", REPO / "qsleep/bin", REPO / "qsleep/controller",
              SOURCE / "qsleep/bin", SOURCE / "qsleep/controller"]:
        monkeypatch.syspath_prepend(str(p))
    def blocked(*a, **kw):
        raise AssertionError("live network forbidden")
    monkeypatch.setattr(urllib.request, "urlopen", blocked)
    monkeypatch.setattr(sys.stdout, "reconfigure", lambda **kw: None, raising=False)
    helper = load("promote_helper", SOURCE / PATHS["helper"])
    monkeypatch.setitem(sys.modules, "_http_deadline", helper)
    result = {"helper": helper}
    for key, path in PATHS.items():
        if key != "helper":
            result[key] = load("promote_" + key, SOURCE / path)
    yield result
    assert not helper.begin_is_wrapped()
    assert not any(t.name in {"http-deadline", "http-body-deadline"} for t in threading.enumerate())

@pytest.mark.parametrize("kind", ["keepalive", "trickle", "header", "truncated", "chunked", "missing_terminal", "eof_stall"])
def test_socket_deadline_and_framing(modules, kind):
    h = modules["helper"]
    client, peer = socket.socketpair()
    stop = threading.Event()
    response = http.client.HTTPResponse(client)
    def producer():
        try:
            body = b'{"ok":true}'
            if kind == "header":
                for byte in b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n":
                    peer.sendall(bytes([byte]))
                    if stop.wait(.025): return
            elif kind in ("chunked", "missing_terminal"):
                peer.sendall(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" + format(len(body), "x").encode() + b"\r\n" + body + b"\r\n")
                if kind == "chunked": peer.sendall(b"0\r\n\r\n")
            elif kind == "eof_stall":
                peer.sendall(b"HTTP/1.1 200 OK\r\n\r\n" + body)
            else:
                n = len(body) + (8 if kind == "truncated" else 0)
                peer.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: " + str(n).encode() + b"\r\n\r\n")
                if kind == "trickle":
                    for byte in body:
                        peer.sendall(bytes([byte]))
                        if stop.wait(.04): return
                else: peer.sendall(body)
                if kind == "truncated":
                    peer.shutdown(socket.SHUT_WR)
            stop.wait(2)
        except OSError:
            pass
    worker = threading.Thread(target=producer)
    worker.start()
    started = time.monotonic()
    deadline = started + .2
    prev = h.install_begin_deadline(deadline)
    try:
        if kind in {"keepalive", "chunked"}:
            response.begin()
            assert h.read_bounded(response, deadline) == b'{"ok":true}'
            assert time.monotonic() - started < .15
        else:
            expected = ValueError if kind == "truncated" else TimeoutError
            with pytest.raises(expected):
                response.begin()
                h.read_bounded(response, deadline)
            assert time.monotonic() - started <= .5
    finally:
        h.restore_begin_deadline(prev)
        stop.set()
        response.close()
        client.close()
        peer.close()
        worker.join(1)
    assert not worker.is_alive()

def test_alias_nested_scope_preserves_outer_deadline(modules):
    a = modules["helper"]
    saved = http.client.HTTPResponse.begin
    outer = time.monotonic() + 1
    token = a.install_begin_deadline(outer)
    b = load("promote_alias", SOURCE / "qsleep/controller/_http_deadline.py")
    inner = b.install_begin_deadline(outer + 10)
    assert b._TLS.deadline == outer
    b.restore_begin_deadline(inner)
    assert a.begin_is_wrapped()
    a.restore_begin_deadline(token)
    assert http.client.HTTPResponse.begin is saved

def test_gzip_expansion_and_unknown_length_errors(modules):
    h = modules["helper"]
    class Response(io.BytesIO):
        headers = {"Content-Encoding": "gzip"}
    with pytest.raises(ValueError, match="exceeds"):
        h.read_bounded(Response(gzip.compress(b"x" * 10000)), time.monotonic() + 1, limit=64)
    class Broken:
        length = None
        def read(self, n): raise ConnectionResetError("response lost")
    with pytest.raises(ConnectionResetError):
        h.read_bounded(Broken(), time.monotonic() + 1)

class Reply(io.BytesIO):
    status, reason, headers = 200, "OK", {}
    def getheader(self, key, default=""): return default

@pytest.mark.parametrize("key", ["runner", "adj"])
def test_post_loss_never_replays(modules, monkeypatch, key):
    module = modules[key]
    calls = []
    class Connection:
        sock = SimpleNamespace(settimeout=lambda n: None)
        def request(self, *a, **kw): calls.append(a)
        def getresponse(self): raise ConnectionResetError("accepted, response lost")
        def close(self): pass
    conn = Connection()
    if key == "runner":
        monkeypatch.setattr(module, "_KA_CONN", conn)
        monkeypatch.setattr(module, "_KEEPALIVE_AVAILABLE", True)
        call = module._ka_post
    else:
        monkeypatch.setattr(module, "_KA_POOL", {"127.0.0.1:8082": conn})
        call = module._ka_post_json
    with pytest.raises(ConnectionResetError):
        call("http://127.0.0.1:8082/apply", b"{}", .2)
    assert len(calls) == 1

def test_adjudication_lock_budget_and_install_failure_release(modules, monkeypatch):
    adj = modules["adj"]
    adj._KA_LOCK.acquire()
    try:
        start = time.monotonic()
        with pytest.raises(TimeoutError):
            adj._ka_post_json("http://127.0.0.1:8082/x", b"{}", .03)
        assert time.monotonic() - start < .15
    finally: adj._KA_LOCK.release()
    def expired(*a): raise TimeoutError("expired just after acquire")
    monkeypatch.setattr(adj, "install_begin_deadline", expired)
    with pytest.raises(TimeoutError):
        adj._ka_post_json("http://127.0.0.1:8082/x", b"{}", .2)
    assert not adj._KA_LOCK.locked()

@pytest.mark.parametrize("key", ["cluster", "queue", "core", "bench", "resident", "wedge", "idle", "vram"])
def test_production_callers_close_bounded_responses(modules, monkeypatch, key):
    module = modules[key]
    body = b'{"result":"machine_cluster_report","ok":true,"generation":"test-gen"}'
    response = Reply(body)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **kw: response)
    if key == "cluster": module.call_machine_cluster_report("q", timeout=.2)
    elif key == "queue": module.preview([], timeout=.2)
    elif key == "core":
        response.read = lambda *a: pytest.fail("status-only must not read body")
        assert module.check_model_alive(timeout=.2)[0]
    elif key == "bench": module.post_query("q", 2, timeout=.2)
    elif key == "resident": assert module._live_apply_generation() == "test-gen"
    elif key == "wedge":
        monkeypatch.setattr(module, "require_local", lambda *a, **kw: None)
        assert module.ping(timeout=.2)
    elif key == "idle":
        monkeypatch.setattr(module.mm, "llama_alive", lambda: True)
        monkeypatch.setattr(module, "require_local", lambda *a, **kw: None)
        assert not module._llama_inference_hung(timeout=.2)
    elif key == "vram": assert module.wait_healthy(1, timeout=1)
    assert response.closed

@pytest.mark.parametrize("key", ["core", "queue"])
def test_gate_and_preview_fail_closed_on_bad_http(modules, monkeypatch, key):
    def bad(*a, **kw):
        raise http.client.BadStatusLine("malformed header")
    monkeypatch.setattr(urllib.request, "urlopen", bad)
    if key == "core":
        assert modules[key].check_model_alive(timeout=.2)[0] is False
    else:
        assert modules[key].preview([], timeout=.2)["ok"] is False

def test_truncated_gzip_is_invalid(modules):
    class Response(io.BytesIO):
        headers = {"Content-Encoding": "gzip"}
    with pytest.raises(ValueError, match="GZIP_NOT_DECODED"):
        modules["helper"].read_bounded(
            Response(gzip.compress(b"valid")[:-6]), time.monotonic() + 1)


def test_controller_alias_runs_the_bin_code():
    # ONE implementation (FIX_TOOLQ_1809 #44): qsleep/controller/_http_deadline.py
    # was a byte-copy of the bin helper, transient_transport_kind landed in one copy
    # only, and which copy `import _http_deadline` found depended on sys.path order.
    # Each order runs in a fresh interpreter so no earlier test's sys.modules answers.
    sot = (SOURCE / PATHS["helper"]).resolve()
    alias = SOURCE / "qsleep/controller/_http_deadline.py"
    defs = [n.name for n in ast.parse(alias.read_text(encoding="utf-8")).body
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))]
    assert defs == ["_load_sot"], defs
    names = sorted(n.name for n in ast.parse(sot.read_text(encoding="utf-8")).body
                   if isinstance(n, ast.FunctionDef) and not n.name.startswith("_"))
    probe = ("import json, sys\n"
             "sys.path.insert(0, sys.argv[1])\n"
             "import _http_deadline as h\n"
             "fns = {n: getattr(h, n, None) for n in sys.argv[2:]}\n"
             "print(json.dumps({n: f and f.__code__.co_filename for n, f in fns.items()}))\n")
    for first in ("qsleep/controller", "qsleep/bin"):
        run = subprocess.run([sys.executable, "-c", probe, str(SOURCE / first), *names],
                             capture_output=True, text=True, timeout=60)
        assert run.returncode == 0, (first, run.stderr[-2000:])
        where = json.loads(run.stdout.strip().splitlines()[-1])
        got = {n: where.get(n) and Path(where[n]).resolve() for n in names}
        assert got == dict.fromkeys(names, sot), first
