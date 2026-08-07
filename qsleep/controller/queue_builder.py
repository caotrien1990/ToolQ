"""Phase 7 P7-T2 — Queue item builder for the candidate hardening queue.

Converts adjudication-approved findings to ``candidate-queue.1``
JSONL items and writes them to the phase-5 candidate queue directory.
Stdlib only.
"""

from __future__ import annotations

import json
import secrets
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib import request
from urllib.error import URLError

# -- Canonical candidate-queue.1 SOT (bin/clm_candidate_queue.py) ----------
# Dung chung primitives voi Q backend de KHONG drift; validate moi item.
import sys as _sys


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        _configure_stdout_reconfigure()
    except Exception:
        pass


def _configure_stdout_reconfigure() -> None:
    # guard: stdout may be a plain TextIO (no reconfigure) or already closed
    fn = getattr(_sys.stdout, "reconfigure", None)
    if callable(fn):
        fn(encoding="utf-8", errors="replace", line_buffering=True)


_configure_stdout()
_QBACKEND_BIN = Path(__file__).resolve().parents[2] / "bin"
if str(_QBACKEND_BIN) not in _sys.path:
    _sys.path.insert(0, str(_QBACKEND_BIN))
try:
    from clm_candidate_queue import (
        normalize_refs as _canon_normalize_refs,
        stable_id as _canon_stable_id,
        validate_queue_item as _canon_validate,
        VERSION as _CANON_VERSION,
        QUEUE_STATUS as _CANON_STATUS,
        APPLY_STATUS_CANDIDATE_ONLY as _CANON_APPLY,
    )
except Exception:  # pragma: no cover - fallback neu khong tim thay SOT
    import hashlib as _hl
    _CANON_VERSION = "candidate-queue.1"
    _CANON_STATUS = "pending_review"
    _CANON_APPLY = "candidate_only"

    def _canon_normalize_refs(values, fallback):
        refs = []
        if isinstance(values, (str, int)):
            values = [values]
        if isinstance(values, list):
            for value in values:
                ref = str(value).strip()
                if ref and ref not in refs:
                    refs.append(ref)
        if not refs and fallback:
            refs.append(f"cluster:{fallback}")
        return refs

    def _canon_stable_id(payload):
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                         separators=(",", ":"))
        return "cq-" + _hl.sha256(raw.encode("utf-8")).hexdigest()[:16]

    def _canon_validate(item):
        required = {"queue_id", "cluster_id", "candidate_type", "source_refs",
                    "status", "candidate_only", "apply_status", "payload"}
        missing = sorted(k for k in required if k not in item)
        if missing:
            raise ValueError(f"missing queue item keys: {missing}")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ── public API ─────────────────────────────────────────────────────────

def build_queue_items(
    adjudication_result: dict,
    candidate: dict,
    cluster_id: str,
    candidate_type: str = "redistill_candidate",
) -> List[Dict[str, Any]]:
    """Build one ``candidate-queue.1`` item per approved finding.

    *adjudication_result* — return value of
    ``adjudication_client.adjudicate()`` (must contain
    ``approved_candidates`` list and ``hallucination_risk``).

    *candidate* — the ``qwen3_final`` dict that was sent to
    adjudication (must contain ``findings`` list).

    Each queue item maps:

    +------------------------+--------------------------------------+
    | queue field            | source                               |
    +------------------------+--------------------------------------+
    | payload.candidate_id   | finding index / id from candidate     |
    | payload.confidence     | finding.confidence                    |
    | payload.issue_type     | ``"memory_redistill"`` (constant)     |
    | payload.evidence_excerpt | finding.evidence_snippet            |
    | payload.source_ids     | finding.source_ids (passthrough)      |
    | payload.suggested_action | short description from metadata     |
    +------------------------+--------------------------------------+
    """
    findings: List[dict] = candidate.get("findings", [])
    approved = adjudication_result.get("approved_candidates", [])
    risk = adjudication_result.get("hallucination_risk", "unknown")

    # Adjudicator tra approved_candidates = CHINH cac finding da duyet
    # (khong co 'finding_index') -> iterate truc tiep tren approved.
    items: List[Dict[str, Any]] = []
    now_iso = _now_iso()

    for i, finding in enumerate(approved):
        if not isinstance(finding, dict):
            continue

        cid = finding.get("id", i)
        confidence = finding.get("confidence", 0.0)
        evidence = finding.get("evidence_snippet", "")
        source_ids = finding.get("source_ids", [])
        subject = finding.get("subject", "")

        point = str(finding.get("point") or "").strip()
        point_type = str(finding.get("point_type") or "").strip()
        if not point:
            raise ValueError(f"approved finding {cid} missing canonical point")
        if point_type not in {"extractive", "abstractive", "corrective"}:
            raise ValueError(f"approved finding {cid} has unknown point_type: {point_type!r}")

        suggested_action = (
            f"Redistill finding {cid} from cluster {cluster_id}: "
            f"\"{subject}\". "
            f"Confidence {confidence}. "
            f"Hallucination risk: {risk}."
        )

        source_refs = _canon_normalize_refs(source_ids, cluster_id)
        payload = {
            "candidate_id": str(cid), "confidence": confidence,
            "issue_type": "memory_redistill", "point": point,
            "point_type": point_type, "evidence_excerpt": evidence[:512],
            "source_ids": source_ids, "suggested_action": suggested_action[:512],
        }

        # queue_id DETERMINISTIC (idempotent) = canonical stable_id tren core.
        core = {
            "cluster_id": cluster_id,
            "candidate_type": candidate_type,
            "source_refs": source_refs,
            "payload": payload,
        }
        item = {
            "queue_version": _CANON_VERSION,
            "generated_at": now_iso,
            "queue_id": _canon_stable_id(core),
            "cluster_id": cluster_id,
            "candidate_type": candidate_type,
            "source_refs": source_refs,
            "payload": payload,
            "status": _CANON_STATUS,
            "candidate_only": True,
            "apply_status": _CANON_APPLY,
        }
        # Anti-drift: validate voi SOT (raise neu contract lech).
        _canon_validate(item)
        items.append(item)

    return items


def write_queue(
    items: List[Dict[str, Any]],
    queue_dir: str,
    cluster_id: str,
) -> str:
    """Write *items* as JSONL to ``{queue_dir}/{cluster_id}.queue.jsonl``
    and return the absolute path of the written file.

    Creates *queue_dir* if it does not exist.
    """
    target = Path(queue_dir).resolve()
    target.mkdir(parents=True, exist_ok=True)

    out_path = target / f"{cluster_id}.queue.jsonl"

    with open(out_path, "w", encoding="utf-8") as f:
        for item in items:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")

    return str(out_path)


def preview(
    items: List[Dict[str, Any]],
    base_url: str = "http://127.0.0.1:8082",
) -> Dict[str, Any]:
    """POST *items* to the ``/candidate_queue_preview`` endpoint for
    read-only verification.

    If the endpoint responds successfully, returns its full response dict.
    On any error (connection refused, timeout, HTTP error) returns
    ``{ok: False, note: <error string>}`` — does **not** raise.
    """
    body = json.dumps({"items": items}).encode("utf-8")
    url = f"{base_url.rstrip('/')}/candidate_queue_preview"

    try:
        req = request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with request.urlopen(req, timeout=30) as resp:
            raw: Dict[str, Any] = json.loads(resp.read().decode("utf-8", errors="replace"))
        raw["ok"] = True
        return raw
    except (URLError, OSError, json.JSONDecodeError) as exc:
        return {"ok": False, "note": str(exc)}
