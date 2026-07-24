"""QSleep Phase 3 — cluster report fetcher + scope runner.

Calls Q backend /machine_cluster_report, validates reply,
creates run scope + artifact folder, writes raw_packet.
"""

from __future__ import annotations

import json
import os
import secrets
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    except Exception:
        pass


_configure_stdout()
from artifact_schemas import validate_raw_packet


# ── Constants ──────────────────────────────────────────────────────────

Q_BACKEND_URL = "http://127.0.0.1:8082/machine_cluster_report"

# Expected top-level keys in the machine_cluster_report response
# 19 key THAT cua machine-cluster-report.1 (verified OpeC OPEC_Q_CONTEXT muc 3)
REQUIRED_REPORT_KEYS: List[str] = [
    "version", "generated_at", "cluster_id", "query",
    "raw_ids", "distilled_point_ids", "rag_chunk_ids", "vector_chunk_ids",
    "coverage", "retrieval_quality", "warnings", "selection_policy",
    "issue_class_coverage", "objects",
    "candidate_only", "apply_status", "read_only", "query_only", "schema_issues",
]
assert len(REQUIRED_REPORT_KEYS) == 19, f"Expected 19 keys, got {len(REQUIRED_REPORT_KEYS)}"


# ── HTTP call ──────────────────────────────────────────────────────────

def call_machine_cluster_report(query: str,
                                agent_id: str = "comc",
                                url: str = Q_BACKEND_URL) -> Dict[str, Any]:
    """POST /machine_cluster_report to Q backend and return top-level dict.

    Parameters
    ----------
    query : str
        Search/query string.
    agent_id : str
        Agent identifier sent to backend.
    url : str
        Full URL of the machine_cluster_report endpoint.

    Returns
    -------
    The top-level response dict.  Must contain 'result' == 'machine_cluster_report'.
    """
    import os as _os
    _pd = {"query": query, "agent_id": agent_id}
    _rids = _os.environ.get("QSLEEP_RAW_IDS")
    if _rids:
        try:
            _pd["raw_ids"] = [int(_x) for _x in _rids.split(",") if _x.strip()]
        except Exception:
            pass
    payload = json.dumps(_pd).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data: Dict[str, Any] = json.loads(resp.read().decode("utf-8", errors="replace"))

    # Verify result label
    actual_result = data.get("result")
    if actual_result != "machine_cluster_report":
        raise ValueError(
            f"Unexpected result field: expected 'machine_cluster_report', "
            f"got {actual_result!r}"
        )
    return data


# ── Validation ─────────────────────────────────────────────────────────

def validate_report_keys(report: Dict[str, Any]) -> List[str]:
    """Check that *report* contains all 19 required top-level keys.

    Returns list of missing key names (empty = valid).
    """
    return [k for k in REQUIRED_REPORT_KEYS if k not in report]


# ── Run ID and folder scope ────────────────────────────────────────────

def generate_run_id() -> str:
    """Generate a run ID: qs-YYYYMMDD-HHMMSS-hex4."""
    now = datetime.now()
    ts = now.strftime("%Y%m%d-%H%M%S")
    hex4 = secrets.token_hex(2)  # 4 hex chars
    return f"qs-{ts}-{hex4}"


def ensure_run_scope(runs_dir: str, run_id: str) -> Path:
    """Create runs/{run_id}/artifacts/ and return the artifacts path."""
    artifacts_dir = Path(runs_dir) / run_id / "artifacts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    return artifacts_dir


# ── Write raw_packet ───────────────────────────────────────────────────

# token_budget: cap so object/cum de prompt QRemer bounded (CPU-KV prompt-processing
# cham voi cum lon). source_ids van ⊆ grounded set day du cua machine_report.
MAX_RAW_TURNS = 5
MAX_DISTILLED = 8
MAX_RAG = 8

# token_budget (token cap layer): per-packet token cap env-gated
# QSLEEP_RAW_PACKET_MAX_TOKENS (default 3000) chong SINGLE-PACKET overflow khi goi
# Hermes (diagnostic 3Q.3: fail ~4864-5270 token tren 1 packet). Ap dung SAU
# _trim_objects (count caps 5/8/8 giu nguyen). Estimate = chars/4 heuristic
# (json-serialized packet) vi QSleep khong co token estimator chuan
# (rag.token_estimate la field Q-backend, khong unified). Drop lowest-priority object
# (rag_chunks -> distilled_points -> raw_turns) cho den khi packet <= cap;
# behavior identical khi packet da <= cap.
_DEFAULT_PACKET_MAX_TOKENS = 3000  # 3000 per SCAN_DATA_REPORT 4.2: observed failures 4864-5270 total, content ~3751; 5000 never trimmed


def _estimate_packet_tokens(objects: Any) -> int:
    # chars/4 heuristic: ~4 char/token, conservative cho text Anh/Viet mix.
    # QSleep khong co estimator chuan -> dung fallback nay (sanctioned by fix spec).
    try:
        text = json.dumps(objects, ensure_ascii=False)
    except Exception:
        text = str(objects)
    return max(1, len(text) // 4)


def _read_packet_max_tokens() -> int:
    raw = os.environ.get("QSLEEP_RAW_PACKET_MAX_TOKENS")
    if not raw:
        return _DEFAULT_PACKET_MAX_TOKENS
    try:
        val = int(raw)
    except (TypeError, ValueError):
        return _DEFAULT_PACKET_MAX_TOKENS
    return val if val > 0 else _DEFAULT_PACKET_MAX_TOKENS


def _enforce_token_cap(objects: Any, max_tokens: int) -> Any:
    """Drop lowest-priority objects (rag -> distilled -> raw) until packet <= cap.

    No-op (returns original objects) khi packet da <= cap -> behavior identical.
    Giu shape 3-key dict de validate_raw_packet van pass. Chi remove whole object;
    written packet van la subset cua grounded machine_report set (grounding khong hong).
    """
    if not isinstance(objects, dict) or max_tokens <= 0:
        return objects
    trimmed = {
        "raw_turns": list(objects.get("raw_turns") or []),
        "distilled_points": list(objects.get("distilled_points") or []),
        "rag_chunks": list(objects.get("rag_chunks") or []),
    }
    if _estimate_packet_tokens(trimmed) <= max_tokens:
        return objects
    for key in ("rag_chunks", "distilled_points", "raw_turns"):
        if _estimate_packet_tokens(trimmed) <= max_tokens:
            break
        while trimmed[key] and _estimate_packet_tokens(trimmed) > max_tokens:
            trimmed[key].pop()
    return trimmed


def _trim_objects(objects: Any) -> Any:
    if not isinstance(objects, dict):
        return objects
    return {
        "raw_turns": (objects.get("raw_turns") or [])[:MAX_RAW_TURNS],
        "distilled_points": (objects.get("distilled_points") or [])[:MAX_DISTILLED],
        "rag_chunks": (objects.get("rag_chunks") or [])[:MAX_RAG],
    }


def write_raw_packet(artifacts_dir: Path,
                     objects: Any) -> None:
    """Write machine_report.objects (trimmed to token_budget) as raw_packet.json.

    Raises ValueError if the packet fails schema validation.
    """
    objects = _trim_objects(objects)
    objects = _enforce_token_cap(objects, _read_packet_max_tokens())
    packet_path = artifacts_dir / "raw_packet.json"
    with open(packet_path, "w", encoding="utf-8") as f:
        json.dump(objects, f, ensure_ascii=False, indent=2)

    ok, errs = validate_raw_packet(objects)
    if not ok:
        raise ValueError(
            f"raw_packet.json validation failed ({len(errs)} errors): "
            f"{'; '.join(errs[:5])}"
        )


# ── Full pipeline ──────────────────────────────────────────────────────

def run_cluster_scope(query: str,
                      ledger_dir: str,
                      runs_dir: str,
                      agent_id: str = "comc") -> Dict[str, Any]:
    """Fetch machine report, validate, create scope, write raw_packet.

    Returns a result dict with keys: run_id, artifacts_dir, cluster_id,
    machine_report (full report), raw_ids, distilled_point_ids,
    rag_chunk_ids, vector_chunk_ids, objects.
    """
    # Fetch
    report = call_machine_cluster_report(query, agent_id)
    missing = validate_report_keys(report)
    if missing:
        raise ValueError(
            f"machine_report missing {len(missing)} required keys: {missing}"
        )

    # Scope
    run_id = generate_run_id()
    artifacts_dir = ensure_run_scope(runs_dir, run_id)

    # Write raw_packet
    objects = report.get("objects", {})
    write_raw_packet(artifacts_dir, objects)

    return {
        "run_id": run_id,
        "artifacts_dir": str(artifacts_dir),
        "cluster_id": report.get("cluster_id", ""),
        "machine_report": report,
        "raw_ids": report.get("raw_ids", []),
        "distilled_point_ids": report.get("distilled_point_ids", []),
        "rag_chunk_ids": report.get("rag_chunk_ids", []),
        "vector_chunk_ids": report.get("vector_chunk_ids", []),
        "objects": objects,
    }
