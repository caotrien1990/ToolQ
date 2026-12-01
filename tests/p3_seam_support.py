"""Isolated fake local-server harness for the P3 seam gates (spec §5).

WHY raw sockets instead of http.server: the cancellation cases must control
EXACTLY when headers arrive and how slowly body bytes drip, and must record
the client disconnect and a post-EOF inference linger. A ThreadingHTTPServer
cannot drip bytes on a schedule nor keep "generating" after EOF.

Safety: binds 127.0.0.1 port 0 ONLY (ephemeral). The suite conftest blocks the
real service ports; this harness never touches :8088/:8082. Every server is
stopped and joined in teardown; no test leaves an orphan listener.

Accounting recorded per server:
- posts: generation POST receipts (t, mode, payload)
- max_inflight / inflight_now: generation concurrency (INV-2, max must be 1)
- disconnects: client transport closed before the response completed
- inference_done: when the fake model REALLY stopped (may linger after EOF)
- slots_calls: explicit /slots probes (the lease idle proof)
"""
from __future__ import annotations

import json
import socket
import threading
import time
from typing import Any


def _read_headers(conn: socket.socket) -> tuple[str, dict[str, str], bytes]:
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(4096)
        if not chunk:
            break
        data += chunk
        if len(data) > 1_000_000:
            break
    head, _, rest = data.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    request_line = lines[0] if lines else ""
    headers = {}
    for line in lines[1:]:
        k, _, v = line.partition(":")
        headers[k.strip().lower()] = v.strip()
    return request_line, headers, rest


class FakeLocalServer:
    """One-shot-per-connection fake :8088 with selectable generation modes.

    mode=normal: immediate JSON answer.
    mode=delayed: receive POST, stay silent `delay` seconds BEFORE headers.
    mode=drip: headers immediately, then one body byte every `drip_interval`
      seconds forever (until the client shuts the socket down).
    mode=body_silence: headers immediately (Content-Length framing), then NO
      body byte for `delay` seconds -- the body-silent-after-headers variant
      that exposes the Py3.11 SocketIO poison (P2-N01). Polls the peer while
      silent so a client shutdown is recorded promptly. After the silence the
      full JSON answer is sent (a client that survived the cut would read it).
    linger: after the client disconnects (or the response ends), the fake
      inference keeps running `linger` seconds; /slots reports busy until it
      finishes. EOF is deliberately NOT inference-stop.
    """

    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.url = "http://127.0.0.1:%d/v1/chat/completions" % self.port
        self.base = "http://127.0.0.1:%d" % self.port
        self.lock = threading.Lock()
        self.posts: list[dict[str, Any]] = []
        self.slots_calls: list[float] = []
        self.disconnects: list[float] = []
        self.inflight_now = 0
        self.max_inflight = 0
        self.inference_done: list[float] = []
        self._inference_busy_until = 0.0
        # When True, /slots reports busy until stop() even with no in-flight
        # connection: models a server still generating after client EOF.
        self.mode_busy_until_stop = False
        # Test hook: model a server that finished inference and reports idle.
        self.force_idle = False
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._accept = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept.start()

    def _accept_loop(self):
        self.sock.settimeout(0.2)
        while not self._stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            t = threading.Thread(target=self._handle, args=(conn,), daemon=True)
            self._threads.append(t)
            t.start()

    def _slots_busy(self) -> bool:
        with self.lock:
            return (self.inflight_now > 0
                    or time.monotonic() < self._inference_busy_until)

    def _handle(self, conn: socket.socket):
        try:
            conn.settimeout(30)
            request_line, headers, rest = _read_headers(conn)
            parts = request_line.split(" ")
            path = parts[1] if len(parts) > 1 else "/"
            length = int(headers.get("content-length", "0") or 0)
            body = rest
            while len(body) < length:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                body += chunk
            if path.startswith("/slots"):
                with self.lock:
                    self.slots_calls.append(time.monotonic())
                # Drip mode models a server that KEEPS GENERATING after the
                # client disconnects until its own stop event: /slots stays
                # busy until then (EOF is not inference-stop, spec risk 3).
                busy = (self._slots_busy() or (self.mode_busy_until_stop and not self._stop.is_set())) and not self.force_idle
                payload = json.dumps([{"id": 0, "is_processing": busy}]).encode()
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                             b"Content-Length: " + str(len(payload)).encode() +
                             b"\r\nConnection: close\r\n\r\n" + payload)
                return
            if not path.startswith("/v1/chat/completions"):
                conn.sendall(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                return
            try:
                req_payload = json.loads(body.decode("utf-8"))
            except Exception:
                req_payload = {}
            query = path.partition("?")[2]
            params = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
            mode = params.get("mode", "normal")
            delay = float(params.get("delay", "3"))
            interval = float(params.get("interval", "0.05"))
            linger = float(params.get("linger", "0"))
            with self.lock:
                self.posts.append({"t": time.monotonic(), "mode": mode,
                                   "payload": req_payload})
                self.inflight_now += 1
                self.max_inflight = max(self.max_inflight, self.inflight_now)
            try:
                self._generate(conn, mode, delay, interval, linger, req_payload)
            finally:
                with self.lock:
                    self.inflight_now -= 1
        except Exception:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _generate(self, conn, mode, delay, interval, linger, req_payload):
        content = str(req_payload.get("_test_content") or "Tra loi [1] tu context.")
        answer = {"model": "qwen-local",
                  "choices": [{"message": {"content": content,
                                           "reasoning_content": ""},
                               "finish_reason": "stop"}],
                  "usage": {"total_tokens": 10}}
        raw = json.dumps(answer).encode("utf-8")
        if mode == "delayed":
            # Silent BEFORE headers: only a deadline-anchored connect/header
            # timeout can cut this; a per-op body timeout never even starts.
            # Poll the peer while waiting so a client shutdown is recorded
            # promptly (a plain sleep would not notice the cut until sendall).
            end = time.monotonic() + delay
            cut = False
            while time.monotonic() < end and not self._stop.is_set():
                conn.settimeout(0.05)
                try:
                    probe = conn.recv(1)
                    if not probe:
                        cut = True
                        break
                except socket.timeout:
                    continue
                except OSError:
                    cut = True
                    break
            if cut:
                with self.lock:
                    self.disconnects.append(time.monotonic())
                return
            try:
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                             b"Content-Length: " + str(len(raw)).encode() +
                             b"\r\nConnection: close\r\n\r\n" + raw)
            except OSError:
                with self.lock:
                    self.disconnects.append(time.monotonic())
            return
        if mode == "body_silence":
            # P2-N01: headers arrive ON TIME, then the body goes SILENT for
            # `delay` seconds (no byte at all). This is the variant the old
            # buffered read(1) loop could not survive: a per-read socket.timeout
            # poisons the Py3.11 SocketIO and the next read raises OSError
            # immediately, cutting BEFORE the absolute deadline with the wrong
            # error layer. Poll the peer while silent so a client shutdown is
            # recorded promptly (same mechanism as mode=delayed).
            try:
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                             b"Content-Length: " + str(len(raw)).encode() +
                             b"\r\nConnection: close\r\n\r\n")
            except OSError:
                with self.lock:
                    self.disconnects.append(time.monotonic())
                return
            end = time.monotonic() + delay
            cut = False
            while time.monotonic() < end and not self._stop.is_set():
                conn.settimeout(0.05)
                try:
                    probe = conn.recv(1)
                    if not probe:
                        cut = True
                        break
                except socket.timeout:
                    continue
                except OSError:
                    cut = True
                    break
            if cut:
                with self.lock:
                    self.disconnects.append(time.monotonic())
                return
            try:
                conn.sendall(raw)
            except OSError:
                with self.lock:
                    self.disconnects.append(time.monotonic())
            return
        if mode == "drip":
            try:
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                             b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
                # Drip one byte per interval inside chunked framing forever:
                # every client read stays under any per-op timeout. Only an
                # absolute socket shutdown can stop the reader.
                # preamble byte immediately so the client read has data even
                # if the deadline is shorter than the first drip interval
                conn.sendall(b"1\r\nx\r\n")
                while not self._stop.is_set():
                    conn.sendall(b"1\r\nx\r\n")
                    if self._stop.wait(interval):
                        break
                try:
                    conn.sendall(b"0\r\n\r\n")
                except OSError:
                    pass
            except OSError:
                with self.lock:
                    self.disconnects.append(time.monotonic())
            if linger > 0:
                with self.lock:
                    self._inference_busy_until = time.monotonic() + linger
                self._stop.wait(linger)
                with self.lock:
                    self.inference_done.append(time.monotonic())
            return
        # normal
        if linger > 0:
            with self.lock:
                self._inference_busy_until = time.monotonic() + linger
        try:
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                         b"Content-Length: " + str(len(raw)).encode() +
                         b"\r\nConnection: close\r\n\r\n" + raw)
        except OSError:
            with self.lock:
                self.disconnects.append(time.monotonic())
        if linger > 0:
            self._stop.wait(linger)
            with self.lock:
                self.inference_done.append(time.monotonic())

    def stop(self):
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass
        self._accept.join(2)
        for t in self._threads:
            t.join(2)


def seam_threads() -> list[str]:
    """Names of owned-executor threads still RUNNING a GENERATION worker.

    R6 (audit R5 F-07): a ThreadPoolExecutor worker idle in
    concurrent.futures.thread._worker (blocked on work_queue.get) ALSO has a
    live Python frame -- counting it made wait_no_seam_threads flaky-false
    and made the timer-only mutant print a fake verdict. Only threads whose
    stack contains a SeamRequest.submit wrapper frame (actually executing or
    finishing a worker) count as residue; an idle executor thread is NOT work.

    R6 flake fix: a lease idle-probe/reaper helper (bounded_urlopen /
    slots_idle) runs on the lease's OWN owned_account SeamRequest, not the
    generation seam. It is accounted separately (release defers until it
    stops) and is NOT generation residue. A wrapper whose stack is inside
    bounded_urlopen/slots_idle/_open is an idle probe, so it is excluded --
    otherwise a reaper from a previous test connecting to a real port would
    make the next test's wait_no_seam_threads flaky-false.
    """
    frames = __import__("sys")._current_frames()
    out = []
    for t in threading.enumerate():
        if t.name.startswith("p3-seam") and t.ident in frames:
            f = frames[t.ident]
            executing = False
            idle_probe = False
            while f is not None:
                name = f.f_code.co_name
                fn = f.f_code.co_filename.replace("\\", "/")
                if name in ("bounded_urlopen", "slots_idle", "_open", "wait_idle", "_reap"):
                    idle_probe = True
                if name == "wrapper" and fn.endswith("clm_lib/p3_deadline.py"):
                    executing = True
                f = f.f_back
            if executing and not idle_probe:
                out.append(t.name)
    return out


def wait_no_seam_threads(timeout: float = 3.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if not seam_threads():
            return True
        time.sleep(0.02)
    return not seam_threads()


def prepared_fixture(sources=None, content="[1] dung"):
    """A prepared ask_prepare result with real-shaped sources (S12/S15/graph)."""
    if sources is None:
        sources = [{"n": 1, "raw_turn_id": 11, "chunk_id": 101, "zone": "work",
                    "score": 0.9, "source_ref": "note.md:3", "source_path": "note.md",
                    "source_line_start": 3, "writer": "user", "snippet": "su kien A"}]
    return {"ok": True, "result": "prepared", "question": "q?",
            "sources": sources,
            "sys_prompt": "second brain test",
            "user_prompt": "CONTEXT:" + chr(10) + "[1] su kien A" + chr(10)*2 + "CAU HOI: q?",
            "model_target": "qnight", "graph_status": None,
            "plan": None, "plan_source": None}
