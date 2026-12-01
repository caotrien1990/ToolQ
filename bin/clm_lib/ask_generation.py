"""Shared local-generation contract for /ask JSON and the P3 seam (plan A).

Extracted BEHAVIOR-PRESERVING from routes_read.handle_ask._ask_once (legacy
lines 3673-3677 payload and 3702-3746 POST+parse) at HEAD 7ff7f43c. The /ask
JSON route calls these helpers with guard=None and route_log=log_event, which
keeps its wire payload, error names, labels and 9-tuple byte-identical.

WHY a shared module: the P3 adapter used to fork its own payload (hardcoded
max_tokens=2048, no reasoning/finish labels, no validation). One contract means
one payload, one parser, one label policy for every local generation leg.

guard=None -> the exact legacy urlopen/read path (no timer, no shutdown).
guard=<TransportGuard> -> the P3 seam path: per-op timeout anchored to the
absolute deadline, chunked reads with deadline checks and an 8 MiB body bound,
and the guard socket-shutdown timer as the only mechanism that can interrupt
a slow-drip peer mid-read (pattern proven live in the SSE handler,
clm_librarian_api.py _ask_stream_local).
"""
from __future__ import annotations

import json
import os
import socket
import time
from typing import Any, Callable
from urllib import request as urlrequest
from urllib import error as _urlerror

# Chunk slice and total body bound mirror the SSE wire budget (8 MiB).
_READ_CHUNK = 65536
_BODY_BOUND = 8 * 1024 * 1024
# Per-read idle slice for the guarded path; every read also caps at the
# remaining absolute budget, so this never extends the deadline.
_IDLE_SLICE = 1.0


def _env_flag(name: str, default: bool = False) -> bool:
    """Byte-identical local copy of routes_read._env_flag (routes_read.py:48-54).

    WHY a local copy: ask_generation is a leaf module; importing routes_read
    (or clm_librarian_api) here would drag the whole API surface into every
    consumer -- the same reason ask_max_tokens below keeps a local clamp.
    Contract tests pin parity against the REAL routes_read._env_flag.
    """
    raw = str(os.environ.get(name, "1" if default else "0") or "").strip().lower()
    if raw in ("1", "true", "on", "yes"):
        return True
    if raw in ("0", "false", "off", "no", ""):
        return False
    return default


def build_local_payload(sys_prompt: str, user_content: Any, max_tokens: int) -> dict[str, Any]:
    """The local :8088 wire payload, verbatim from routes_read.py:3673-3677.

    enable_thinking MUST stay True BY DEFAULT: without it the think block eats
    the whole token budget and message.content comes back EMPTY (observed live
    11-07; the /no_think soft switch is NOT honored by this template, the
    chat_template_kwargs flag is, verified against llama-server 8088).

    P1c (2026-12-01, Anh approved): CLM_ASK_ENABLE_THINKING can turn thinking
    OFF on the measurement API process only, because 128 max_tokens + thinking
    measured finish_reason=length with EMPTY content (reasoning ate the whole
    budget -> reasoning_fallback uncited -> ASK_CITATION_INVALID, no
    answer-level happy path for the host gate). Default True keeps production
    behavior byte-identical; unset reads as True via _env_flag(default=True),
    the same convention as CLM_ASK_SLOTS_GATE (routes_read.py:3632). Turning
    thinking off = set the env to 0 in the runner + restart the API.
    user_content is str, or OpenAI typed parts when images ride along.
    """
    return {"model": "qwen-local",
            "messages": [{"role": "system", "content": sys_prompt},
                         {"role": "user", "content": user_content}],
            "temperature": 0.3, "max_tokens": max_tokens,
            "chat_template_kwargs": {"enable_thinking": _env_flag("CLM_ASK_ENABLE_THINKING", True)}}


def ask_max_tokens(env_value: Any) -> int:
    """Same clamp as routes_read.py:3619 + clamp_int (clm_librarian_api.py:347).

    Local copy of the three-line int clamp on purpose: importing clamp_int from
    clm_librarian_api would drag the whole API module into every consumer of
    this leaf module. Contract tests pin the parity (default 2048, 128..8192).
    """
    try:
        parsed = int(env_value)
    except Exception:
        parsed = 2048
    return max(128, min(8192, parsed))


def _read_guarded_body(fh: Any, guard: Any) -> dict[str, Any]:
    """Read one guarded HTTP body via the RAW socket and parse it to JSON.

    WHY raw recv instead of HTTPResponse.read(1) (P2-N01, 2026-12-01): on
    CPython 3.11 a per-read socket.timeout POISONS the SocketIO reader -- the
    next read on the same buffered reader raises OSError("cannot read from
    timed out object") immediately (measured independently: socketpair first
    timeout 0.219s, second read OSError 0.000s; a fresh SocketIO over the same
    socket fails WinError 10038, and BufferedReader.detach/peek lose the
    partial chunk-size line). Raw sock.recv does NOT poison, so a body that
    goes SILENT after headers is cut by the ABSOLUTE deadline (guard timer
    shutdown + the between-recv check), never by an escaped per-read OSError.

    Framing is parsed here from the accumulated buffer: Content-Length reads
    exactly `length` decoded bytes; chunked reads size-line / data / CRLF
    frames until the 0-size terminal chunk. The buffer is SEEDED with the
    bytes the header parse already read ahead into fh.fp (BufferedReader.peek)
    so no body byte is lost. Every recv is bounded by min(_IDLE_SLICE, left)
    and the absolute deadline is checked before each recv and after the loop;
    a per-read timeout only ends the idle slice, it never extends D. The
    8 MiB body bound and guard.note_bytes accounting match the old loop.
    """
    sock = getattr(getattr(getattr(fh, "fp", None), "raw", None), "_sock", None)
    if sock is None:
        # No real socket chain (e.g. a test fake response or a future urllib
        # change): fall back to the buffered read so the body is still consumed
        # and the guard deadline checked. A real urllib response ALWAYS has the
        # chain (guard.arm fails loud otherwise); this path only serves fakes.
        guard.check()
        data = fh.read()
        guard.check()
        guard.note_bytes(len(data))
        if len(data) > _BODY_BOUND:
            raise ValueError("upstream response exceeds size budget")
        return json.loads(data.decode("utf-8"))
    chunked = bool(getattr(fh, "chunked", False))
    length = getattr(fh, "length", None)
    try:
        buf = fh.fp.peek(_READ_CHUNK)
    except (OSError, ValueError):
        buf = b""
    body = bytearray()
    total = 0
    chunk_left: int | None = None
    done = False
    eof = False

    def _parse_buffer() -> None:
        # Parse as many complete frames as the buffer holds into `body`.
        nonlocal buf, chunk_left, done
        while True:
            if not chunked:
                if length is None:
                    body.extend(buf)
                    buf = b""
                    return
                need = int(length) - len(body)
                take = buf[:need]
                body.extend(take)
                buf = buf[len(take):]
                if len(body) >= int(length):
                    done = True
                return
            if chunk_left is None:
                idx = buf.find(b"\n")
                if idx < 0:
                    return
                line = buf[:idx + 1]
                buf = buf[idx + 1:]
                size_str = line.strip().split(b";")[0]
                try:
                    chunk_left = int(size_str, 16)
                except ValueError:
                    raise ValueError("upstream chunked framing: bad chunk size")
                if chunk_left == 0:
                    done = True
                    return
            else:
                take = buf[:chunk_left]
                body.extend(take)
                buf = buf[len(take):]
                chunk_left -= len(take)
                if chunk_left == 0:
                    if len(buf) >= 2:
                        buf = buf[2:]  # discard the chunk-terminating CRLF
                        chunk_left = None
                    else:
                        return  # need the rest of the CRLF
                else:
                    return

    # Fast path: the header parse already read the WHOLE body into the buffered
    # reader (normal small JSON answer, or a chunked body with its terminal
    # chunk). Parse it from the peeked buffer WITHOUT a recv -- a recv on a
    # Connection:close socket whose body is fully buffered can hit a peer RST
    # (Windows loopback race) and lose the answer. Only recv when incomplete.
    _parse_buffer()
    while not done and not eof:
        guard.check()
        left = float(guard.deadline) - time.monotonic()
        if left <= 0:
            guard.mark_expired()
            raise TimeoutError("P3_DEADLINE_EXCEEDED")
        guard.set_read_timeout(min(_IDLE_SLICE, left))
        timed_out = False
        try:
            data = sock.recv(_READ_CHUNK)
        except (socket.timeout, TimeoutError):
            # A per-read timeout is NOT EOF: the peer may still send after the
            # idle slice (slow drip). Keep looping under the absolute deadline.
            data = b""
            timed_out = True
        if not data and not timed_out:
            eof = True
        elif data:
            total += len(data)
            if total > _BODY_BOUND:
                raise ValueError("upstream response exceeds size budget")
            guard.note_bytes(len(data))
        buf += data
        _parse_buffer()
    guard.check()
    return json.loads(bytes(body).decode("utf-8"))


def post_and_parse(url: str, headers: dict[str, Any], payload: dict[str, Any],
                   timeout: float, *, guard: Any = None, backend_label: str,
                   route_log: Callable[[dict[str, Any]], Any] | None = None,
                   log_meta: dict[str, Any] | None = None,
                   owned: Any = None) -> tuple:
    """POST one generation request and parse it into the shared 9-tuple
    (ok, answer, model_used, error_name, error, usage, answer_kind, reasoning,
    finish_reason). Error mapping, labels and the reasoning-fallback prefix are
    the extracted routes_read.py:3702-3746 behavior; do not fork them.

    guard=None keeps the legacy single read byte-identical. With a guard the
    response is registered (socket + absolute-deadline timer) the moment
    headers arrive, and the body is read in bounded chunks so a peer trickling
    bytes cannot refresh the deadline.
    """
    _ur = urlrequest
    if guard is not None:
        remaining = float(guard.deadline) - time.monotonic()
        if remaining <= 0:
            guard.mark_expired()
            return (False, "", "", "P3_DEADLINE_EXCEEDED",
                    "absolute deadline reached before POST", None, None, "", None)
        timeout = max(0.05, min(float(timeout), remaining))
    _req = _ur.Request(url, data=json.dumps(payload).encode("utf-8"),
                       headers=headers, method="POST")
    try:
        if guard is None:
            _fh_ctx = _ur.urlopen(_req, timeout=timeout)
        else:
            # R2-N02: bound the CONNECT/HEADER phase too, not just the body
            # after urlopen returns. bounded_urlopen arms a watchdog BEFORE
            # urlopen and shuts the socket at the absolute deadline so a
            # header slow-drip cannot park past D.
            from clm_lib.p3_local_lease import bounded_urlopen
            try:
                # R3-N01: pass the owned account so the opener helper is
                # tracked as owned work; release defers until it stops.
                _fh_ctx = bounded_urlopen(_req, float(guard.deadline), owned=owned)
            except TimeoutError:
                # header/connect phase hit the absolute deadline before the
                # guard could arm on a response; record the expiry so the
                # except path reports P3_DEADLINE_EXCEEDED (not QWEN_UNAVAILABLE).
                guard.mark_expired()
                raise
            except (_urlerror.URLError, OSError) as _ue:
                # R2-N02 (R6): the watchdog shutdown(SHUT_RDWR) at D makes the
                # opener raise URLError or a bare OSError (ConnectionAbortedError
                # /ConnectionResetError) rather than TimeoutError. If the absolute
                # deadline has passed, this is a deadline cut, not a backend
                # outage -- mark expired so the receipt is P3_DEADLINE_EXCEEDED.
                # A genuine pre-deadline connection refusal stays QWEN_UNAVAILABLE.
                if time.monotonic() >= float(guard.deadline):
                    guard.mark_expired()
                    raise TimeoutError("P3_DEADLINE_EXCEEDED") from _ue
                raise
        with _fh_ctx as _fh:
            if guard is None:
                _resp = json.loads(_fh.read().decode("utf-8"))
            else:
                guard.arm(_fh)
                # P2-N01 (2026-12-01): read the body through the RAW socket,
                # not the buffered HTTPResponse.read(1) loop. On CPython 3.11
                # a per-read socket.timeout POISONS the SocketIO reader: the
                # next read raises OSError("cannot read from timed out object")
                # IMMEDIATELY (measured: first timeout 0.219s, second OSError
                # 0.000s). That OSError escaped the old (socket.timeout,
                # TimeoutError) catch, so a body SILENT after headers cut at
                # ~one idle slice BEFORE D with expired=False and the wrong
                # error layer (QWEN_UNAVAILABLE instead of P3_DEADLINE_EXCEEDED).
                # Raw sock.recv never poisons; framing (Content-Length / chunked)
                # is parsed here from the accumulated buffer, seeded with the
                # bytes the header parse already read ahead into the buffered
                # reader. The absolute deadline is enforced between every recv
                # and by the guard timer shutdown; a per-read timeout only
                # bounds the idle slice, never extends D. Fast path (full body
                # already buffered) and the drip path stay byte-identical.
                _resp = _read_guarded_body(_fh, guard)
    except Exception as _exc:
        if guard is not None and guard.expired.is_set():
            # The absolute deadline fired (timer shutdown or check): this is a
            # cancellation receipt, not a backend outage. No ask_leg_failed log
            # -- the seam envelope carries the transport receipt instead.
            return (False, "", "", "P3_DEADLINE_EXCEEDED",
                    "%s: %s" % (type(_exc).__name__, _exc), None, None, "", None)
        _en = {"api": "ASK_API_ERROR", "cli": "ASK_CLI_ERROR"}.get(backend_label, "QWEN_UNAVAILABLE")
        _detail = "%s: %s" % (type(_exc).__name__, _exc)
        if isinstance(_exc, _ur.HTTPError):
            if guard is None:
                # Legacy path: byte-identical error-body read (300 bytes).
                try:
                    _detail = "HTTP %s: %s" % (_exc.code, _exc.read(300).decode("utf-8", "replace"))
                except OSError:
                    pass
                finally:
                    _exc.close()
            else:
                # F-05: an HTTPError arrives BEFORE guard.arm() ran on the
                # success response; its body read must obey the SAME absolute
                # deadline. Arm the guard on the error response socket so the
                # absolute Timer shutdown(SHUT_RDWR) interrupts a trickling
                # 500 body at D; read the 300-byte detail in bounded chunks
                # with a deadline check between reads.
                try:
                    guard.arm(_exc)
                    if not guard.armed:
                        # HTTPError.fp is an http.client.HTTPResponse whose
                        # socket lives at fp.fp.raw._sock (one level deeper
                        # than a success addinfourl). Reach it so the absolute
                        # Timer can still shutdown the trickling 500 body.
                        fp = getattr(_exc, "fp", None)
                        inner = getattr(fp, "fp", None)
                        raw = getattr(inner, "raw", None)
                        sock = getattr(raw, "_sock", None)
                        if sock is not None:
                            guard._sock = sock
                            guard.armed = True
                            from threading import Timer as _Timer
                            delay = max(0.0, guard.deadline - time.monotonic())
                            guard._timer = _Timer(delay, guard._expire)
                            guard._timer.daemon = True
                            guard._timer.start()
                    parts = []
                    got = 0
                    while got < 300:
                        guard.check()
                        left = float(guard.deadline) - time.monotonic()
                        if left <= 0:
                            guard.mark_expired()
                            break
                        guard.set_read_timeout(min(_IDLE_SLICE, left))
                        chunk = _exc.read(min(64, 300 - got))
                        if not chunk:
                            break
                        parts.append(chunk)
                        got += len(chunk)
                    guard.note_bytes(got)
                    if parts:
                        _detail = "HTTP %s: %s" % (_exc.code, b"".join(parts).decode("utf-8", "replace"))
                except (OSError, TimeoutError):
                    pass
                finally:
                    _exc.close()
                if guard.expired.is_set():
                    return (False, "", "", "P3_DEADLINE_EXCEEDED",
                            "%s: %s" % (type(_exc).__name__, _exc), None, None, "", None)
        # Record routing metadata only. Even a malformed URL must preserve the leg error.
        from urllib.parse import urlsplit
        try:
            selected = urlsplit(url)
            host, port = selected.hostname, selected.port
        except ValueError:
            host, port = None, None
        if route_log is not None:
            event: dict[str, Any] = {"kind": "ask_leg_failed", "backend": backend_label,
                                     "error_name": _en, "host": host, "port": port}
            event.update(log_meta or {})
            event.update({"exception_type": type(_exc).__name__,
                          "http_status": getattr(_exc, "code", None)})
            route_log(event)
        return False, "", "", _en, _detail, None, None, "", None
    finally:
        if guard is not None:
            guard.close()
    choices = _resp.get("choices") if isinstance(_resp, dict) else None
    _choice = choices[0] if isinstance(choices, list) and choices else None
    _m = _choice.get("message") if isinstance(_choice, dict) else None
    if (not isinstance(_choice, dict) or not isinstance(_m, dict) or any(_m.get(k) is not None and not isinstance(_m[k], str)
                                        for k in ("content", "reasoning_content"))):
        return False, "", "", "ASK_BAD_RESPONSE", "Invalid provider message", None, None, "", None
    _ans = (_m.get("content") or "").strip()
    _rc = (_m.get("reasoning_content") or "").strip()
    _finish = _choice.get("finish_reason")
    _akind = "final"
    if not _ans:
        if _rc:
            _ans = "(model chua chot cau tra loi cuoi - phan suy luan):" + chr(10) + _rc[-1200:]
            _akind = "reasoning_fallback"
    elif _finish == "length":
        _akind = "truncated"
    _mu = _resp.get("model") or ("qwen-local" if backend_label == "local" else "")
    if not _ans.strip():
        return False, "", _mu, "ASK_EMPTY_ANSWER", "backend tra loi rong", _resp.get("usage"), None, _rc, _finish
    return True, _ans.strip(), _mu, None, None, _resp.get("usage"), _akind, _rc, _finish
