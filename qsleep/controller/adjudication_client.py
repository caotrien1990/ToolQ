"""Phase 7 P7-T1 — Adjudication client for the librarian gate.

POSTs a machine_report + qwen3_final candidate to the librarian
adjudication endpoint and returns top-level result fields.
Stdlib only.  No external HTTP library — uses ``urllib``.
"""

from __future__ import annotations

import json
import sys
import threading
import time
import math
import http.client
from http.client import HTTPConnection
from typing import Any, Dict
from urllib import request
from urllib.error import HTTPError, URLError
from qsleep_attempt_trace import trace_stage, trace_headers

from _http_deadline import (
    install_begin_deadline,  # pyright: ignore[reportAttributeAccessIssue]  # shim re-export gap
    read_bounded,
    restore_begin_deadline,  # pyright: ignore[reportAttributeAccessIssue]  # shim re-export gap
    transient_transport_kind,
    urlopen_deadline,
)

ADJ_BODY_LIMIT = 8 * 1024 * 1024


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)  # type: ignore[attr-defined]
    except Exception:
        pass


_configure_stdout()

@trace_stage("adjudication",
             endpoint=lambda args: args["base_url"].rstrip("/") + "/librarian_adjudication",
             failed_result=lambda result: result.get("ok") is not True)
def adjudicate(
    machine_report: dict,
    candidate: dict,
    base_url: str = "http://127.0.0.1:8082",
) -> Dict[str, Any]:
    """POST *machine_report* and *candidate* (as ``qwen3_final``) to the
    librarian adjudication endpoint.

    Reads **top-level** response fields only: ``hallucination_risk``,
    ``approved_candidates``, ``rejected_candidates``, ``improvement_candidates``,
    and any other top-level key the librarian returns.

    The ``result`` field (always ``\"librarian_adjudication\"``) is a label
    string — **not** a useful discriminator.

    Returns a dict with at minimum:
        {hallucination_risk, approved_candidates, rejected_candidates, ok}

    When *hallucination_risk* is ``\"high\"`` the caller is expected to
    bail — this function **does not raise**, it just returns the risk
    as-is.
    """
    body = json.dumps({
        "machine_report": machine_report,
        "qwen3_final": candidate,
    }).encode("utf-8")

    url = f"{base_url.rstrip('/')}/librarian_adjudication"

    raw: Dict[str, Any]
    try:
        raw = _ka_post_json(url, body, timeout=120)
    except (URLError, OSError, json.JSONDecodeError, HTTPError, TimeoutError, ValueError, http.client.HTTPException) as exc:
        return {
            "ok": False,
            "hallucination_risk": "unknown",
            "approved_candidates": [],
            "rejected_candidates": [],
            "note": str(exc),
            # Lets the caller tell a dead wire from a verdict on the data (#44).
            "transport_kind": transient_transport_kind(exc),
        }

    # R31-05: missing/malformed risk fail-closed even when librarian says ok:true.
    ALLOWED_RISK = {"low", "medium", "high"}
    raw_ok = raw.get("ok")
    raw_risk = raw.get("hallucination_risk")
    if isinstance(raw_risk, str):
        risk = raw_risk.strip().lower()
    else:
        risk = ""
    if risk not in ALLOWED_RISK:
        risk = "unknown"
    result: Dict[str, Any] = {
        "ok": False,
        "hallucination_risk": risk,
        "approved_candidates": raw.get("approved_candidates", []),
        "rejected_candidates": raw.get("rejected_candidates", []),
    }
    if raw_ok is not True:
        result["error_name"] = raw.get("error_name") or "ADJUDICATION_NOT_OK"
    elif risk == "unknown":
        result["error_name"] = "ADJUDICATION_RISK_UNKNOWN"
    else:
        result["ok"] = True

    improvement = raw.get("improvement_candidates")
    if improvement is not None:
        result["improvement_candidates"] = improvement

    note = raw.get("note")
    if note is not None:
        result["note"] = note

    return result


# ── keep-alive (CHURN2707 Q1) ────────────────────────────
# urllib builds a fresh TCP connection per call -> 12-18 NEW TCP/cycle.
# Reuse one HTTPConnection to 127.0.0.1:8082 across the lifetime of the
# process. Failed POSTs propagate without replay; non-loopback uses urllib.
_KA_LOCK = threading.Lock()
_KA_POOL: Dict[str, HTTPConnection] = {}


def _decode_json_body(data: bytes, status: int | None = None) -> Dict[str, Any]:
    if status is not None and not (200 <= int(status) < 300):
        raise HTTPError(
            "http://adjudication", status, f"HTTP {status}", hdrs=None, fp=None  # type: ignore[arg-type]
        )
    return json.loads(data.decode("utf-8", errors="replace"))


def _ka_post_json(url: str, body: bytes, timeout: float) -> Dict[str, Any]:
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("POST timeout must be finite and positive")
    deadline = time.monotonic() + float(timeout)
    if not url.startswith("http://127.0.0.1:") and not url.startswith("http://localhost:"):
        req = request.Request(url, data=body,
                             headers={"Content-Type": "application/json", **trace_headers()},
                             method="POST")
        with urlopen_deadline(req, deadline, urlopen=request.urlopen) as resp:
            data = read_bounded(resp, deadline, ADJ_BODY_LIMIT, "ADJ_RESPONSE_INVALID")
            return _decode_json_body(data, getattr(resp, "status", None))
    rest = url[len("http://"):]
    host_port, _, _path = rest.partition("/")
    host, _, port_s = host_port.partition(":")
    port = int(port_s) if port_s else 80
    path = "/" + _path
    key = f"{host}:{port}"
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("HTTP_REQUEST_DEADLINE")
    if not _KA_LOCK.acquire(timeout=remaining):
        raise TimeoutError("HTTP_REQUEST_DEADLINE")
    try:
        prev = install_begin_deadline(deadline)
    except BaseException:
        _KA_LOCK.release()
        raise
    try:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("HTTP_REQUEST_DEADLINE")
        conn = _KA_POOL.get(key)
        if conn is None or getattr(conn, "sock", None) is None:
            conn = HTTPConnection(host, port, timeout=remaining)
            _KA_POOL[key] = conn
        try:
            conn.timeout = remaining
            if conn.sock is not None:
                try:
                    conn.sock.settimeout(remaining)
                except OSError:
                    pass
            conn.request("POST", path, body=body,
                         headers={"Content-Type": "application/json",
                                  "Content-Length": str(len(body)),
                                  "Connection": "keep-alive", **trace_headers()})
            resp = conn.getresponse()
            try:
                data = read_bounded(resp, deadline, ADJ_BODY_LIMIT, "ADJ_RESPONSE_INVALID")
                status = int(resp.status)
                close_connection = (resp.getheader("Connection") or "").lower() == "close"
            finally:
                resp.close()
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            _KA_POOL.pop(key, None)
            # A missing response cannot prove the POST was not applied.
            raise
        if close_connection:
            try:
                conn.close()
            except Exception:
                pass
            _KA_POOL.pop(key, None)
        return _decode_json_body(data, status)
    finally:
        restore_begin_deadline(prev)
        _KA_LOCK.release()
