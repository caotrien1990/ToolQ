"""Shared ST11-25 HTTP header/body deadlines, framing and size limits.

The ONE implementation. ``qsleep/controller/_http_deadline.py`` only re-exports
this file, so edit here: two byte-copies drifted once (FIX_TOOLQ_1809 #44).
"""
from __future__ import annotations

import gzip
import io
import math
import http.client
import socket
import threading
import time
import urllib.error
import urllib.request
from typing import Any, cast

# Both script entrypoints may load this helper under different module names.
# One state on http.client keeps nested/concurrent wrappers and TLS coherent.
_STATE: Any = cast(dict[str, Any], vars(http.client)).setdefault("_toolq_deadline_state", {
    "original": http.client.HTTPResponse.begin, "lock": threading.Lock(),
    "depth": 0, "tls": threading.local(),
})
UNPATCHED_BEGIN = _STATE["original"]
_LOCK = _STATE["lock"]
_TLS = _STATE["tls"]

DEFAULT_BODY_LIMIT = 8 * 1024 * 1024
_UNSUPPORTED_CE = ("deflate", "br", "brotli", "compress")
_READ_CHUNK = 8192


def _sock_of(response: Any):
    fp = getattr(response, "fp", None)
    if fp is None:
        return None
    raw = getattr(fp, "raw", None)
    for obj in (raw, fp, response):
        if obj is None:
            continue
        sock = getattr(obj, "_sock", None)
        if sock is not None and hasattr(sock, "settimeout"):
            return sock
    return None


def _close_quiet(response: Any) -> None:
    closer = getattr(response, "close", None)
    if callable(closer):
        try:
            closer()
        except Exception:
            pass


def _shutdown_sock(sock: Any) -> None:
    if sock is None:
        return
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        sock.close()
    except OSError:
        pass


def _call_real_begin(response: Any):
    orig = UNPATCHED_BEGIN
    if orig is _begin_with_deadline:
        raise RuntimeError("HTTP_BEGIN_WRAP_RECURSION")
    return orig(response)


def _begin_with_deadline(response: Any):
    deadline = getattr(_TLS, "deadline", None)
    if deadline is None:
        return _call_real_begin(response)
    sock = _sock_of(response)
    stop = threading.Event()

    def _watch() -> None:
        left = deadline - time.monotonic()
        while left > 0 and not stop.wait(min(0.01, left)):
            left = deadline - time.monotonic()
        if not stop.is_set():
            _shutdown_sock(sock)

    watcher = threading.Thread(target=_watch, name="http-deadline", daemon=True)
    watcher.start()
    try:
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("HTTP_REQUEST_DEADLINE")
        if sock is not None:
            try:
                sock.settimeout(left)
            except OSError:
                pass
        return _call_real_begin(response)
    except (socket.timeout, TimeoutError, OSError, http.client.HTTPException) as exc:
        _close_quiet(response)
        if deadline - time.monotonic() <= 0 or isinstance(exc, TimeoutError):
            raise TimeoutError("HTTP_REQUEST_DEADLINE") from exc
        raise
    finally:
        stop.set()
        watcher.join(timeout=0.2)


def install_begin_deadline(deadline: float):
    """Install once across callers; nested scopes cannot extend a deadline."""
    if not math.isfinite(deadline) or deadline <= time.monotonic():
        raise TimeoutError("HTTP_REQUEST_DEADLINE")
    prev = getattr(_TLS, "deadline", None)
    with _LOCK:
        if _STATE["depth"] == 0:
            _STATE["restore"] = http.client.HTTPResponse.begin
            http.client.HTTPResponse.begin = _STATE.setdefault("wrapper", _begin_with_deadline)
        _STATE["depth"] += 1
    _TLS.deadline = min(prev, deadline) if prev is not None else deadline
    return prev


def restore_begin_deadline(prev) -> None:
    _TLS.deadline = prev
    with _LOCK:
        _STATE["depth"] = max(0, _STATE["depth"] - 1)
        if _STATE["depth"] == 0 and http.client.HTTPResponse.begin is _STATE.get("wrapper"):
            http.client.HTTPResponse.begin = _STATE["restore"]


def begin_is_wrapped() -> bool:
    return http.client.HTTPResponse.begin is _STATE.get("wrapper")


def real_begin_identity():
    return UNPATCHED_BEGIN


def content_encoding_of(headers) -> str:
    if headers is None:
        return ""
    getter = getattr(headers, "get", None)
    raw = ""
    if callable(getter):
        raw = str(getter("Content-Encoding") or getter("content-encoding") or "")
    else:
        try:
            raw = str(headers.get("Content-Encoding", "") or "")
        except Exception:
            raw = ""
    return raw.lower().strip()


def resolve_encoding(headers) -> str:
    """Return 'identity' or 'gzip'. Unsupported encodings raise."""
    enc = content_encoding_of(headers)
    tokens = [part.strip() for part in enc.split(",") if part.strip()]
    tokens = [t for t in tokens if t != "identity"]
    if not tokens:
        return "identity"
    if tokens == ["gzip"]:
        return "gzip"
    for token in tokens:
        if token in _UNSUPPORTED_CE:
            raise ValueError(f"HTTP_RESPONSE_UNSUPPORTED_ENCODING:{token}")
    raise ValueError(f"HTTP_RESPONSE_UNSUPPORTED_ENCODING:{','.join(tokens)}")


def _maybe_gunzip(data: bytes, encoding: str, limit: int = DEFAULT_BODY_LIMIT) -> bytes:
    if encoding != "gzip":
        return data
    if not data.startswith(b"\x1f\x8b"):
        raise ValueError("HTTP_RESPONSE_GZIP_NOT_DECODED: missing gzip magic")
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as decoded:
            result = decoded.read(limit + 1)
        if len(result) > limit:
            raise ValueError("HTTP_RESPONSE_INVALID: decoded body too large (exceeds limit)")
        return result
    except (OSError, EOFError) as exc:
        raise ValueError("HTTP_RESPONSE_GZIP_NOT_DECODED") from exc


def read_bounded(
    response: Any,
    deadline: float,
    limit: int = DEFAULT_BODY_LIMIT,
    err: str = "HTTP_RESPONSE_INVALID",
) -> bytes:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("HTTP_REQUEST_DEADLINE")
    encoding = resolve_encoding(getattr(response, "headers", None))
    sock = _sock_of(response)
    stop = threading.Event()

    def _watch() -> None:
        left = deadline - time.monotonic()
        while left > 0 and not stop.wait(min(0.01, left)):
            left = deadline - time.monotonic()
        if not stop.is_set():
            _shutdown_sock(sock)

    watcher = threading.Thread(target=_watch, name="http-body-deadline", daemon=True)
    watcher.start()
    chunks: list[bytes] = []
    total = 0
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                leftover = getattr(response, "length", None)
                if leftover == 0 and not getattr(response, "chunked", False):
                    break
                raise TimeoutError("HTTP_REQUEST_DEADLINE")
            if sock is not None:
                try:
                    sock.settimeout(remaining)
                except OSError:
                    pass
            want = min(_READ_CHUNK, (limit + 1) - total)
            if want <= 0:
                raise ValueError(f"{err}: body too large (exceeds limit)")
            try:
                piece = response.read(want)
            except (socket.timeout, TimeoutError) as exc:
                leftover = getattr(response, "length", None)
                if leftover == 0 and not getattr(response, "chunked", False):
                    break
                raise TimeoutError("HTTP_REQUEST_DEADLINE") from exc
            except (OSError, http.client.HTTPException) as exc:
                leftover = getattr(response, "length", None)
                if leftover == 0 and not getattr(response, "chunked", False):
                    break
                if deadline - time.monotonic() <= 0:
                    raise TimeoutError("HTTP_REQUEST_DEADLINE") from exc
                raise
            if not piece:
                if time.monotonic() >= deadline and getattr(response, "length", None) != 0:
                    raise TimeoutError("HTTP_REQUEST_DEADLINE")
                break
            total += len(piece)
            if total > limit:
                raise ValueError(f"{err}: body too large (exceeds limit)")
            chunks.append(piece)
            if getattr(response, "length", None) == 0:
                break
        leftover = getattr(response, "length", None)
        if leftover not in (None, 0) and not getattr(response, "chunked", False):
            if deadline - time.monotonic() <= 0:
                raise TimeoutError("HTTP_REQUEST_DEADLINE")
            raise ValueError(f"{err}: truncated content-length body")
        if time.monotonic() >= deadline:
            raise TimeoutError("HTTP_REQUEST_DEADLINE")
        result = _maybe_gunzip(b"".join(chunks), encoding, limit)
        if time.monotonic() >= deadline:
            raise TimeoutError("HTTP_REQUEST_DEADLINE")
        return result
    finally:
        stop.set()
        watcher.join(timeout=0.2)


def urlopen_deadline(req, deadline: float, urlopen=None):
    opener = urlopen if urlopen is not None else urllib.request.urlopen
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("HTTP_REQUEST_DEADLINE")
    prev = install_begin_deadline(deadline)
    try:
        return opener(req, timeout=max(0.001, remaining))
    except urllib.error.HTTPError as exc:
        # QNIGHT_QREMER400 transport fix (2026-11-27): loop_orchestrator reads
        # exc.read(2048) AFTER this handler re-raises, to match the capacity
        # 400 body. _close_quiet used to close exc.fp first, so that read hit
        # ValueError, the body was lost, and a deterministic capacity 400 was
        # classified json_corrupt and retried blindly. Buffer the body (bounded
        # by the deadline and DEFAULT_BODY_LIMIT) BEFORE closing the socket,
        # then re-raise a fresh HTTPError carrying it. A NEW object is required:
        # urllib addbase caches method wrappers bound to the ORIGINAL fp, so
        # swapping .fp/.file on the closed exc would still read the dead socket.
        body = None
        try:
            chunks = []
            total = 0
            while total < DEFAULT_BODY_LIMIT and time.monotonic() < deadline:
                piece = exc.read(min(_READ_CHUNK, DEFAULT_BODY_LIMIT - total))
                if not piece:
                    break
                chunks.append(piece)
                total += len(piece)
            body = b"".join(chunks)
        except Exception:
            body = None
        _close_quiet(exc)
        if body is not None:
            raise urllib.error.HTTPError(
                exc.filename, exc.code, exc.msg, exc.hdrs, io.BytesIO(body)
            ) from exc
        raise
    except (socket.timeout, TimeoutError) as exc:
        raise TimeoutError("HTTP_REQUEST_DEADLINE") from exc
    finally:
        restore_begin_deadline(prev)


def transient_transport_kind(exc: BaseException) -> str | None:
    """Name the transport fault in ``exc``; None when the wire did not fail.

    ONE type-based answer to "did the transport fail, or the data?" (FIX_TOOLQ_1809
    #44). Callers used to stringify the exception and let a substring table guess:
    ``TimeoutError('HTTP_REQUEST_DEADLINE')`` matched no transient token there, so a
    proxy outage was recorded as a bad raw group and quarantined after 3 nights.
    HTTPError is checked first because it subclasses URLError and OSError, and only
    5xx/429 are the server's fault -- a 4xx is a request the same data repeats.
    """
    if isinstance(exc, urllib.error.HTTPError):
        code = getattr(exc, "code", None)
        if isinstance(code, int) and (code >= 500 or code == 429):
            return "unavailable"
        return None
    if isinstance(exc, TimeoutError):  # socket.timeout is this class since 3.10
        return "timeout"
    if isinstance(exc, urllib.error.URLError):
        return "timeout" if isinstance(exc.reason, TimeoutError) else "connection"
    if isinstance(exc, (ConnectionError, http.client.IncompleteRead)):
        return "connection"
    return None
