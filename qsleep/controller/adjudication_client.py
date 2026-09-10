"""Phase 7 P7-T1 — Adjudication client for the librarian gate.

POSTs a machine_report + qwen3_final candidate to the librarian
adjudication endpoint and returns top-level result fields.
Stdlib only.  No external HTTP library — uses ``urllib``.
"""

from __future__ import annotations

import json
import sys
import threading
from http.client import HTTPConnection
from typing import Any, Dict
from urllib import request
from urllib.error import HTTPError, URLError


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)  # type: ignore[attr-defined]
    except Exception:
        pass


_configure_stdout()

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

    The ``result`` field (always ``"librarian_adjudication"``) is a label
    string — **not** a useful discriminator.

    Returns a dict with at minimum:
        {hallucination_risk, approved_candidates, rejected_candidates, ok}

    When *hallucination_risk* is ``"high"`` the caller is expected to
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
    except (URLError, OSError, json.JSONDecodeError, HTTPError) as exc:
        return {
            "ok": False,
            "hallucination_risk": "unknown",
            "approved_candidates": [],
            "rejected_candidates": [],
            "note": str(exc),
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


# ── keep-alive (CHURN2707 Q1) ────────────────────────────────────────
# urllib builds a fresh TCP connection per call -> 12-18 NEW TCP/cycle.
# Reuse one HTTPConnection to 127.0.0.1:8082 across the lifetime of the
# process; fall back to a fresh urllib call if the server closes the
# socket or the host:port is not the loopback librarian.
_KA_LOCK = threading.Lock()
_KA_POOL: Dict[str, HTTPConnection] = {}


def _decode_json_body(data: bytes, status: int | None = None) -> Dict[str, Any]:
    if status is not None and not (200 <= int(status) < 300):
        raise HTTPError(
            "http://adjudication", status, f"HTTP {status}", hdrs=None, fp=None  # type: ignore[arg-type]
        )
    return json.loads(data.decode("utf-8", errors="replace"))


def _ka_post_json(url: str, body: bytes, timeout: float) -> Dict[str, Any]:
    if not url.startswith("http://127.0.0.1:") and not url.startswith("http://localhost:"):
        req = request.Request(url, data=body,
                             headers={"Content-Type": "application/json"},
                             method="POST")
        with request.urlopen(req, timeout=timeout) as resp:
            return _decode_json_body(resp.read(), getattr(resp, "status", None))
    # Parse http://host:port/path
    rest = url[len("http://"):]
    host_port, _, _path = rest.partition("/")
    host, _, port_s = host_port.partition(":")
    port = int(port_s) if port_s else 80
    path = "/" + _path
    with _KA_LOCK:
        conn = _KA_POOL.get(f"{host}:{port}")
        if conn is None or conn.sock is None:
            conn = HTTPConnection(host, port, timeout=timeout)
            _KA_POOL[f"{host}:{port}"] = conn
        try:
            conn.request("POST", path, body=body,
                         headers={"Content-Type": "application/json",
                                  "Content-Length": str(len(body)),
                                  "Connection": "keep-alive"})
            resp = conn.getresponse()
            try:
                data = resp.read()
                status = int(resp.status)
            finally:
                resp.close()
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            _KA_POOL.pop(f"{host}:{port}", None)
            req = request.Request(url, data=body,
                                 headers={"Content-Type": "application/json"},
                                 method="POST")
            with request.urlopen(req, timeout=timeout) as r:
                return _decode_json_body(r.read(), getattr(r, "status", None))
        if resp.getheader("Connection", "").lower() == "close":
            try:
                conn.close()
            except Exception:
                pass
            _KA_POOL.pop(f"{host}:{port}", None)
    return _decode_json_body(data, status)
