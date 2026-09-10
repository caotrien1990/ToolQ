"""QSleep Phase 0 — artifact schemas and validators.

4 artifacts: raw_packet, candidate, audit, cluster_meta.
Stdlib only, type hints, docstrings.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple, Union


# ── Constants ──────────────────────────────────────────────────────────

CANDIDATE_POINT_TYPES = frozenset({"extractive", "abstractive", "corrective"})
CANDIDATE_CONFIDENCE_MIN = 0.0
CANDIDATE_CONFIDENCE_MAX = 1.0

CLUSTER_META_STATUSES = frozenset({
    "pending_processing", "leased", "audit_clean", "done", "failed",
    "interrupted",
})
AUDIT_FINDING_STATUSES = frozenset({"pass", "warn", "fail"})
AUDIT_OVERALL_STATUSES = frozenset({"pass", "needs_fix"})

# Expected fields per schema (name → runtime type for isinstance).
RAW_PACKET_SCHEMA: Dict[str, type] = {
    "raw_turns": list,
    "distilled_points": list,
    "rag_chunks": list,
}

CANDIDATE_SCHEMA: Dict[str, type] = {
    "findings": list,
    "version": str,
    "cluster_id": str,
    "generated_at": str,
}

CANDIDATE_FINDING_FIELDS: Dict[str, type] = {
    "source_ids": list,
    "subject": str,
    "point": str,
    "point_type": str,
    "confidence": float,  # checked after isinstance
    "evidence_snippet": str,
}

AUDIT_SCHEMA: Dict[str, type] = {
    "audit_version": str,
    "findings_audit": list,
    "overall": str,
    "candidate_version": str,
}

AUDIT_FINDING_FIELDS: Dict[str, type] = {
    "finding_index": int,
    "source_ids_grounded": bool,
    "evidence_matches": bool,
    "audit_status": str,
    "notes": str,
}

CLUSTER_META_SCHEMA: Dict[str, type] = {
    "cluster_id": str,
    "status": str,
    "latest_candidate": str,
    "latest_audit": str,
    "loop_count": int,
    "stopped_reason": object,  # str or None
}

# Typed citation prefixes from qremer/qdreamer skills. Grounded set is bare ids.
_TYPED_REF_PREFIXES = ("raw:", "point:", "chunk:")


def _grounding_keys(value: Any) -> Set[str]:
    """Keys that count as the same grounded id: raw form plus typed aliases."""
    text = str(value).strip()
    keys = {text}
    if not text:
        return keys
    if ":" in text:
        prefix, _, rest = text.partition(":")
        if prefix in ("raw", "point", "chunk") and rest:
            keys.add(rest)
            return keys
    for prefix in _TYPED_REF_PREFIXES:
        keys.add(f"{prefix}{text}")
    return keys


def _expand_grounded_ids(grounded_ids: Set[str]) -> Set[str]:
    expanded: Set[str] = set()
    for item in grounded_ids:
        expanded.update(_grounding_keys(item))
    return expanded


# ── Internal helpers ───────────────────────────────────────────────────
def _check_fields(obj: Any, schema: Dict[str, type], label: str) -> List[str]:
    """Verify *obj* is a dict with all *schema* keys and matching types.

    Returns a list of error strings (empty = valid).
    """
    errs: List[str] = []
    if not isinstance(obj, dict):
        return [f"{label}: expected dict, got {type(obj).__name__}"]
    for field, typ in schema.items():
        if field not in obj:
            errs.append(f"{label}: missing field '{field}'")
            continue
        val = obj[field]
        if typ is object:
            continue  # accept anything
        if isinstance(typ, tuple):
            if not isinstance(val, typ):
                errs.append(f"{label}.{field}: expected one of {typ}, got {type(val).__name__}")
        else:
            if not isinstance(val, typ):
                errs.append(f"{label}.{field}: expected {typ.__name__}, got {type(val).__name__}")
    return errs


def _check_finding_list(findings: List[Any],
                        label: str,
                        grounded_ids: Optional[Set[str]] = None) -> List[str]:
    """Validate each finding dict against CANDIDATE_FINDING_FIELDS.

    If *grounded_ids* is given, also assert source_ids ⊆ grounded_ids.
    """
    errs: List[str] = []
    for i, f in enumerate(findings):
        if not isinstance(f, dict):
            errs.append(f"{label}[{i}]: expected dict, got {type(f).__name__}")
            continue
        tag = f"{label}[{i}]"

        # Field presence + type
        for field, typ in CANDIDATE_FINDING_FIELDS.items():
            if field not in f:
                errs.append(f"{tag}: missing field '{field}'")
                continue
            val = f[field]
            if field == "confidence":
                if not isinstance(val, (int, float)):
                    errs.append(f"{tag}.confidence: expected int/float, got {type(val).__name__}")
                    continue
                if not (CANDIDATE_CONFIDENCE_MIN <= val <= CANDIDATE_CONFIDENCE_MAX):
                    errs.append(
                        f"{tag}.confidence: value {val} out of range "
                        f"[{CANDIDATE_CONFIDENCE_MIN}, {CANDIDATE_CONFIDENCE_MAX}]"
                    )
            elif field == "source_ids":
                if not isinstance(val, list):
                    errs.append(f"{tag}.source_ids: expected list, got {type(val).__name__}")
            elif field == "point_type":
                if val not in CANDIDATE_POINT_TYPES:
                    errs.append(
                        f"{tag}.point_type: '{val}' not in "
                        f"{sorted(CANDIDATE_POINT_TYPES)}"
                    )
            else:
                if not isinstance(val, typ):
                    errs.append(f"{tag}.{field}: expected {typ.__name__}, got {type(val).__name__}")

        # Grounding check: accept raw:N / point:N / chunk:N when N is grounded.
        if grounded_ids is not None:
            sids = f.get("source_ids", [])
            if isinstance(sids, list):
                gset = _expand_grounded_ids(set(str(g) for g in grounded_ids))
                missing = [s for s in sids if not (_grounding_keys(s) & gset)]
                if missing:
                    errs.append(
                        f"{tag}.source_ids: IDs not in grounded set: "
                        f"{sorted((str(x) for x in missing), key=str)}"
                    )
    return errs


def _check_audit_finding_list(items: List[Any], label: str) -> List[str]:
    """Validate each audit finding dict against AUDIT_FINDING_FIELDS."""
    errs: List[str] = []
    for i, fa in enumerate(items):
        if not isinstance(fa, dict):
            errs.append(f"{label}[{i}]: expected dict, got {type(fa).__name__}")
            continue
        tag = f"{label}[{i}]"
        for field, typ in AUDIT_FINDING_FIELDS.items():
            if field not in fa:
                errs.append(f"{tag}: missing field '{field}'")
                continue
            val = fa[field]
            if field == "audit_status" and val not in AUDIT_FINDING_STATUSES:
                errs.append(
                    f"{tag}.audit_status: '{val}' not in "
                    f"{sorted(AUDIT_FINDING_STATUSES)}"
                )
            elif not isinstance(val, typ):
                errs.append(f"{tag}.{field}: expected {typ.__name__}, got {type(val).__name__}")
    return errs


# ── Public validators ──────────────────────────────────────────────────

def validate_raw_packet(raw_packet: Any) -> Tuple[bool, List[str]]:
    """Validate raw_packet (machine_report.objects).

    Must contain keys: raw_turns (list), distilled_points (list), rag_chunks (list).
    Returns (ok, errors).
    """
    errs = _check_fields(raw_packet, RAW_PACKET_SCHEMA, "raw_packet")
    return (len(errs) == 0, errs)


def validate_candidate(candidate: Any,
                       grounded_ids: Set[Union[str, int]]) -> Tuple[bool, List[str]]:
    """Validate candidate (qwen3_final) and enforce source_id grounding.

    Every finding.source_ids must be a subset of *grounded_ids*.
    Caller provides the grounded set (typically raw_ids ∪ distilled_point_ids
    ∪ rag_chunk_ids ∪ vector_chunk_ids from machine_report).
    Returns (ok, errors).
    """
    errs = _check_fields(candidate, CANDIDATE_SCHEMA, "candidate")
    if errs:
        return (False, errs)

    findings = candidate.get("findings", [])
    if not isinstance(findings, list):
        errs.append("candidate.findings: expected list, got "
                     f"{type(findings).__name__}")
        return (False, errs)

    # Normalise grounded_ids to strings for comparison
    gset = set(str(g) for g in grounded_ids)
    errs.extend(_check_finding_list(findings, "candidate.findings",
                                     grounded_ids=gset))
    return (len(errs) == 0, errs)


def validate_audit(audit: Any) -> Tuple[bool, List[str]]:
    """Validate audit artifact.

    Checks AUDIT_SCHEMA fields, audit finding structure, and overall status.
    Returns (ok, errors).
    """
    errs = _check_fields(audit, AUDIT_SCHEMA, "audit")
    if errs:
        return (False, errs)

    items = audit.get("findings_audit", [])
    if not isinstance(items, list):
        errs.append("audit.findings_audit: expected list, got "
                     f"{type(items).__name__}")
        return (False, errs)

    errs.extend(_check_audit_finding_list(items, "audit.findings_audit"))

    overall = audit.get("overall", "")
    if overall not in AUDIT_OVERALL_STATUSES:
        errs.append(f"audit.overall: '{overall}' not in "
                     f"{sorted(AUDIT_OVERALL_STATUSES)}")

    return (len(errs) == 0, errs)


def validate_cluster_meta(meta: Any) -> Tuple[bool, List[str]]:
    """Validate cluster_meta artifact.

    Checks CLUSTER_META_SCHEMA fields and status enum.
    Returns (ok, errors).
    """
    errs = _check_fields(meta, CLUSTER_META_SCHEMA, "cluster_meta")
    if errs:
        return (False, errs)

    status = meta.get("status", "")
    if status not in CLUSTER_META_STATUSES:
        errs.append(f"cluster_meta.status: '{status}' not in "
                     f"{sorted(CLUSTER_META_STATUSES)}")

    sr = meta.get("stopped_reason")
    if sr is not None and not isinstance(sr, str):
        errs.append("cluster_meta.stopped_reason: expected str or None, got "
                     f"{type(sr).__name__}")

    return (len(errs) == 0, errs)


# ── Mock factories (for downstream testing / examples) ─────────────────

def make_mock_raw_packet() -> Dict[str, Any]:
    return {
        "raw_turns": [
            {"id": 1, "user_prompt": "test", "assistant_response": "ok"}
        ],
        "distilled_points": [],
        "rag_chunks": [],
    }


def make_mock_candidate(
    cluster_id: str = "raw-1-abc123def0",
    grounded_ids: Optional[Set[Union[str, int]]] = None,
) -> Dict[str, Any]:
    if grounded_ids is None:
        grounded_ids = {1}
    gids = [int(s) if str(s).isdigit() else s for s in grounded_ids]
    return {
        "findings": [
            {
                "source_ids": gids[:1],
                "subject": "test subject",
                "point": "test point",
                "point_type": "extractive",
                "confidence": 0.85,
                "evidence_snippet": "some evidence",
            }
        ],
        "version": "v001",
        "cluster_id": cluster_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


def make_mock_audit(candidate_version: str = "v001") -> Dict[str, Any]:
    return {
        "audit_version": "v001",
        "findings_audit": [
            {
                "finding_index": 0,
                "source_ids_grounded": True,
                "evidence_matches": True,
                "audit_status": "pass",
                "notes": "OK",
            }
        ],
        "overall": "pass",
        "candidate_version": candidate_version,
    }


def make_mock_cluster_meta(cluster_id: str = "raw-1-abc123def0") -> Dict[str, Any]:
    return {
        "cluster_id": cluster_id,
        "status": "pending_processing",
        "latest_candidate": "v001",
        "latest_audit": "v001",
        "loop_count": 0,
        "stopped_reason": None,
    }
