"""Phase 7 P7-T2 — Queue item builder for the candidate hardening queue.

Converts adjudication-approved findings to ``candidate-queue.1``
JSONL items and writes them to the phase-5 candidate queue directory.
Stdlib only.
"""

from __future__ import annotations

import http.client
import json
import os
import re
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
        parse_source_ref as _canon_parse_ref,
        format_source_ref as _canon_format_ref,
    )
except Exception:  # pragma: no cover - fallback neu khong tim thay SOT
    import hashlib as _hl
    _CANON_VERSION = "candidate-queue.1"
    _CANON_STATUS = "pending_review"
    _CANON_APPLY = "candidate_only"

    def _canon_parse_ref(value):
        if isinstance(value, dict) and value.get("kind") and value.get("id") is not None:
            return dict(value)
        if isinstance(value, (str, int)):
            text = str(value).strip()
            if text:
                return {"kind": "", "id": text, "untyped": True}
        return None

    def _canon_format_ref(parsed):
        if not parsed:
            return ""
        if parsed.get("untyped") or parsed.get("kind") not in {"raw", "point", "chunk", "vector"}:
            return str(parsed.get("id") or "")
        out = {"kind": parsed["kind"], "id": parsed["id"]}
        for key in ("raw_turn_id", "source", "version", "hash"):
            if parsed.get(key) not in (None, ""):
                out[key] = parsed[key]
        return out

    def _canon_normalize_refs(values, fallback):
        refs = []
        seen = set()
        if isinstance(values, (str, int, dict)):
            values = [values]
        if isinstance(values, list):
            for value in values:
                parsed = _canon_parse_ref(value)
                if parsed is None:
                    continue
                canon = _canon_format_ref(parsed)
                key = json.dumps(canon, sort_keys=True) if isinstance(canon, dict) else str(canon)
                if key and key not in seen:
                    seen.add(key)
                    refs.append(canon)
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
        source_ids = finding.get("source_refs") or finding.get("source_ids") or []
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
            "source_ids": source_refs, "source_refs": source_refs,
            "suggested_action": suggested_action[:512],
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


def _canonical_queue_path(queue_dir: str, cluster_id: str) -> Path:
    if (not isinstance(cluster_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", cluster_id)
            or cluster_id.endswith((".", " "))):
        raise ValueError("cluster_id must be a safe filename identifier")
    return Path(queue_dir).resolve() / f"{cluster_id}.queue.jsonl"


def _staging_queue_path(
    queue_dir: str,
    cluster_id: str,
    run_id: Optional[str] = None,
    generation: Optional[str] = None,
) -> Path:
    """Owner-tagged staging path — never discoverable as canonical queue."""
    _canonical_queue_path(queue_dir, cluster_id)
    owner = re.sub(r"[^A-Za-z0-9_.-]", "_", str(run_id or "unowned"))[:40]
    gen = re.sub(r"[^A-Za-z0-9_.-]", "_", str(generation or "0"))[:40]
    nonce = secrets.token_hex(6)
    return Path(queue_dir).resolve() / f".{cluster_id}.{owner}.{gen}.{nonce}.queue.jsonl.staging"


def write_queue_staging(
    items: List[Dict[str, Any]],
    queue_dir: str,
    cluster_id: str,
    run_id: Optional[str] = None,
    generation: Optional[str] = None,
) -> str:
    """Write items to an owner-tagged staging file (not consumer-visible)."""
    target = Path(queue_dir).resolve()
    target.mkdir(parents=True, exist_ok=True)
    staging = _staging_queue_path(queue_dir, cluster_id, run_id, generation)
    tmp = staging.with_suffix(staging.suffix + ".tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            for item in items:
                f.write(json.dumps(item, ensure_ascii=False, allow_nan=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(str(tmp), str(staging))
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return str(staging)


def publish_staged_queue(staging_path: str, queue_dir: str, cluster_id: str) -> str:
    """Atomically rename staging -> canonical {cluster_id}.queue.jsonl."""
    dest = _canonical_queue_path(queue_dir, cluster_id)
    dest.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(staging_path).resolve()
    if staging.parent != dest.parent or not staging.name.startswith("." + cluster_id + ".") or not staging.name.endswith(".staging"):
        raise ValueError("staging file does not belong to this queue and cluster")
    # Atomic publication must not replace a competing canonical queue.
    try:
        os.link(str(staging), str(dest))
    except FileExistsError:
        # ST05: crash after link leaves dest.samefile(staging). Retry finishes unlink.
        # ST05c: crash after unlink leaves dest with our bytes, new staging.
        if dest.exists() and dest.samefile(staging):
            pass
        elif dest.exists() and dest.read_bytes() == staging.read_bytes():
            pass
        else:
            raise
    try:
        staging.unlink()
    except OSError:
        pass  # Canonical is committed; private staging residue is harmless.
    return str(dest)


def discard_staged_queue(staging_path: Optional[str]) -> None:
    """Best-effort unlink of a staging file after a failed ownership fence."""
    if not staging_path:
        return
    try:
        Path(staging_path).unlink(missing_ok=True)
    except OSError:
        pass


def write_queue(
    items: List[Dict[str, Any]],
    queue_dir: str,
    cluster_id: str,
) -> str:
    """Write *items* as JSONL to ``{queue_dir}/{cluster_id}.queue.jsonl``
    and return the absolute path of the written file.

    Creates *queue_dir* if it does not exist.
    Compatibility wrapper: stages then immediately publishes. Prefer
    ``write_queue_staging`` + ``publish_staged_queue`` when a release
    fence must complete before the canonical path becomes discoverable.
    """
    staging = write_queue_staging(items, queue_dir, cluster_id)
    return publish_staged_queue(staging, queue_dir, cluster_id)


def preview(
    items: List[Dict[str, Any]],
    base_url: str = "http://127.0.0.1:8082",
    timeout: float = 30,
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
        import time as _time
        from _http_deadline import read_bounded, urlopen_deadline
        req = request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        deadline = _time.monotonic() + float(timeout)
        with urlopen_deadline(req, deadline, urlopen=request.urlopen) as resp:
            payload = read_bounded(resp, deadline, 4 * 1024 * 1024, "PREVIEW_RESPONSE_INVALID")
            raw = json.loads(payload.decode("utf-8"))
        if not isinstance(raw, dict) or not isinstance(raw.get("ok"), bool):
            raise ValueError("invalid preview response")
        return raw
    except (URLError, OSError, ValueError, TimeoutError, http.client.HTTPException) as exc:
        close = getattr(exc, 'close', None)
        if callable(close):
            close()
        return {"ok": False, "note": str(exc)}
