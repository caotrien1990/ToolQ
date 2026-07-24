"""Phase 7 P7-T1 — Adjudication client for the librarian gate.

POSTs a machine_report + qwen3_final candidate to the librarian
adjudication endpoint and returns top-level result fields.
Stdlib only.  No external HTTP library — uses ``urllib``.
"""

from __future__ import annotations

import json
import sys
from typing import Any, Dict
from urllib import request
from urllib.error import URLError


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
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

    try:
        req = request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with request.urlopen(req, timeout=120) as resp:
            raw: Dict[str, Any] = json.loads(resp.read().decode("utf-8", errors="replace"))
    except (URLError, OSError, json.JSONDecodeError) as exc:
        return {
            "ok": False,
            "hallucination_risk": "unknown",
            "approved_candidates": [],
            "rejected_candidates": [],
            "note": str(exc),
        }

    result: Dict[str, Any] = {
        "ok": True,
        "hallucination_risk": raw.get("hallucination_risk", "unknown"),
        "approved_candidates": raw.get("approved_candidates", []),
        "rejected_candidates": raw.get("rejected_candidates", []),
    }

    # Pass through any extra top-level keys the librarian may return
    improvement = raw.get("improvement_candidates")
    if improvement is not None:
        result["improvement_candidates"] = improvement

    note = raw.get("note")
    if note is not None:
        result["note"] = note

    return result
