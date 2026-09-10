#!/usr/bin/env python3
"""Candidate-only librarian adjudication precheck for ToolQ.

Reads a machine_cluster_report and a local-LLM candidate final artifact
(Qwen3 by current default), validates source grounding, and emits a
candidate-only adjudication packet. It never writes DB/Chroma and never treats
local LLM output as authoritative.
"""

from __future__ import annotations

import argparse
import copy
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


VERSION = "librarian-adjudication.1"
APPLY_STATUS_CANDIDATE_ONLY = "candidate_only"
HALLUCINATED_SOURCE = "hallucinated_source_id"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_json(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError("input JSON must be an object")
    return data


def normalize_id(value: Any) -> str:
    return str(value).strip()


def normalize_ids(values: Any) -> list[str]:
    if values is None:
        return []
    if isinstance(values, (str, int)):
        values = [values]
    if not isinstance(values, list):
        return []
    out: list[str] = []
    for value in values:
        item = normalize_id(value)
        if item and item not in out:
            out.append(item)
    return out


def _row_kind(bucket: str, row: dict[str, Any]) -> str:
    explicit = str(row.get("kind") or row.get("type") or "").strip().lower()
    aliases = {
        "raw_turn": "raw",
        "raw_turns": "raw",
        "raw_turn_id": "raw",
        "distilled_point": "point",
        "distilled_points": "point",
        "point_id": "point",
        "rag_chunk": "chunk",
        "rag_chunks": "chunk",
        "chunk_id": "chunk",
        "vector_chunk": "vector",
        "vector_chunks": "vector",
    }
    if explicit in aliases:
        return aliases[explicit]
    if explicit in {"raw", "point", "chunk", "vector"}:
        return explicit
    bucket_l = str(bucket or "").strip().lower()
    if bucket_l in {"raw", "raw_turns", "raw_ids"}:
        return "raw"
    if bucket_l in {"point", "distilled_points", "distilled_point_ids", "points"}:
        return "point"
    if bucket_l in {"chunk", "rag_chunks", "rag_chunk_ids"}:
        return "chunk"
    if bucket_l in {"vector", "vector_chunks", "vector_chunk_ids"}:
        return "vector"
    return ""


def _typed_ref(
    kind: str,
    raw_id: Any,
    raw_turn_id: Any = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    sid = normalize_id(raw_id)
    if not sid:
        return None
    out: dict[str, Any] = {"kind": kind, "id": sid}
    if raw_turn_id is not None and str(raw_turn_id).strip() != "":
        try:
            out["raw_turn_id"] = int(raw_turn_id)
        except (TypeError, ValueError):
            return None
    extra = extra or {}
    for key in ("source", "version", "hash"):
        if extra.get(key) not in (None, ""):
            out[key] = extra[key]
    return out


def _ref_key(ref: dict[str, Any]) -> tuple[Any, ...]:
    return (
        str(ref.get("kind") or ""),
        str(ref.get("id") or ""),
        ref.get("raw_turn_id"),
        ref.get("source"),
        ref.get("version"),
        ref.get("hash"),
    )


def object_catalog(machine_report: dict[str, Any]) -> dict[str, Any]:
    """Namespaced object catalog. IDs from different kinds never share a set."""
    by_kind: dict[str, dict[str, list[dict[str, Any]]]] = {
        "raw": {},
        "point": {},
        "chunk": {},
        "vector": {},
    }
    refs: list[dict[str, Any]] = []

    def _add(ref: dict[str, Any] | None) -> None:
        if not ref or ref["kind"] not in by_kind:
            return
        bucket = by_kind[ref["kind"]].setdefault(ref["id"], [])
        if any(_ref_key(existing) == _ref_key(ref) for existing in bucket):
            return
        bucket.append(ref)
        refs.append(ref)

    for kind, key in (
        ("raw", "raw_ids"),
        ("point", "distilled_point_ids"),
        ("chunk", "rag_chunk_ids"),
        ("vector", "vector_chunk_ids"),
    ):
        for sid in normalize_ids(machine_report.get(key)):
            _add(_typed_ref(kind, sid))

    objects = machine_report.get("objects") or {}
    if isinstance(objects, dict):
        for bucket, rows in objects.items():
            if not isinstance(rows, list):
                continue
            default_kind = _row_kind(str(bucket), {})
            for row in rows:
                if not isinstance(row, dict):
                    continue
                kind = _row_kind(str(bucket), row) or default_kind
                if not kind:
                    continue
                row_id = row.get("id")
                if row_id is None:
                    if kind == "raw":
                        row_id = row.get("raw_turn_id")
                    elif kind == "point":
                        row_id = row.get("point_id")
                    elif kind in {"chunk", "vector"}:
                        row_id = row.get("chunk_id")
                _add(_typed_ref(kind, row_id, row.get("raw_turn_id"), row))

    return {"by_kind": by_kind, "refs": refs}


def object_ids(machine_report: dict[str, Any]) -> set[str]:
    """Legacy flattened ids. Do not use for approval; kept for callers/tests."""
    catalog = object_catalog(machine_report)
    ids: set[str] = set()
    for kind_map in catalog["by_kind"].values():
        ids.update(kind_map.keys())
    return ids


def _parse_finding_ref(value: Any) -> dict[str, Any] | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, dict):
        kind = str(value.get("kind") or value.get("type") or "").strip().lower()
        aliases = {
            "raw_turn": "raw",
            "raw_turns": "raw",
            "raw_turn_id": "raw",
            "distilled_point": "point",
            "distilled_points": "point",
            "point_id": "point",
            "rag_chunk": "chunk",
            "rag_chunks": "chunk",
            "chunk_id": "chunk",
            "vector_chunk": "vector",
            "vector_chunks": "vector",
        }
        kind = aliases.get(kind, kind)
        raw_id = value.get("id")
        if raw_id is None:
            if kind == "raw":
                raw_id = value.get("raw_turn_id")
            elif kind == "point":
                raw_id = value.get("point_id")
            elif kind in {"chunk", "vector"}:
                raw_id = value.get("chunk_id")
        return _typed_ref(kind, raw_id, value.get("raw_turn_id"), value)
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not value.is_integer():
            return None
        return {"kind": "", "id": str(int(value)), "untyped": True}
    text = str(value).strip()
    if not text:
        return None
    if text.startswith("{") and text.endswith("}"):
        try:
            loaded = json.loads(text)
        except Exception:
            loaded = None
        if isinstance(loaded, dict):
            return _parse_finding_ref(loaded)
    if ":" in text:
        parts = text.split(":")
        head = parts[0].strip().lower()
        aliases = {
            "raw_turn": "raw",
            "raw_turns": "raw",
            "distilled_point": "point",
            "rag_chunk": "chunk",
            "vector_chunk": "vector",
        }
        head = aliases.get(head, head)
        if head in {"raw", "point", "chunk", "vector"} and len(parts) >= 2:
            extra: dict[str, Any] = {}
            raw_turn_id = None
            for piece in parts[2:]:
                if "=" not in piece:
                    continue
                key, val = piece.split("=", 1)
                key, val = key.strip(), val.strip()
                if key == "raw_turn_id":
                    raw_turn_id = val
                elif key in {"source", "version", "hash"}:
                    extra[key] = val
            return _typed_ref(head, parts[1], raw_turn_id, extra)
    if text.isdigit() or (text.startswith("-") and text[1:].isdigit()):
        return {"kind": "", "id": str(int(text)), "untyped": True}
    return None


def resolve_finding_refs(
    source_ids: Any,
    catalog: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[str]]:
    """Resolve finding source_ids against the namespaced catalog.

    Untyped numeric refs fail closed. Only typed kind:id (plus optional lineage)
    may be approved; colliding integers must never be guessed.
    """
    by_kind = catalog["by_kind"]
    resolved: list[dict[str, Any]] = []
    missing: list[str] = []
    raw_values = source_ids
    if raw_values is None:
        raw_values = []
    elif isinstance(raw_values, (str, int, dict)):
        raw_values = [raw_values]
    if not isinstance(raw_values, list):
        return [], ["invalid_source_ids"]
    for value in raw_values:
        parsed = _parse_finding_ref(value)
        if parsed is None:
            missing.append(normalize_id(value) or "<invalid>")
            continue
        kind = parsed.get("kind") or ""
        sid = parsed["id"]
        if parsed.get("untyped") or kind not in by_kind:
            missing.append(sid)
            continue
        candidates = list(by_kind.get(kind, {}).get(sid) or [])
        if not candidates:
            missing.append(f"{kind}:{sid}")
            continue
        claimed_raw = parsed.get("raw_turn_id")
        if claimed_raw is not None:
            matched = [c for c in candidates if c.get("raw_turn_id") in (None, claimed_raw)]
            if not matched:
                missing.append(f"{kind}:{sid}")
                continue
            candidates = matched
        chosen = next((c for c in candidates if c.get("raw_turn_id") is not None), candidates[0])
        merged = dict(chosen)
        for key in ("source", "version", "hash"):
            if parsed.get(key) not in (None, ""):
                merged[key] = parsed[key]
        if claimed_raw is not None:
            merged["raw_turn_id"] = claimed_raw
        if not any(_ref_key(existing) == _ref_key(merged) for existing in resolved):
            resolved.append(merged)
    return resolved, missing


def machine_gaps(machine_report: dict[str, Any]) -> list[dict[str, Any]]:
    gaps: list[dict[str, Any]] = []
    for issue in machine_report.get("schema_issues") or []:
        gaps.append({"type": "schema_issue", "evidence": issue, "status": "machine_reported"})
    coverage = machine_report.get("coverage") or {}
    for key, issue_type in (
        ("missing_chunk_point_ids", "distilled_without_rag_chunk"),
        ("missing_vector_chunk_ids", "rag_without_vector"),
        ("orphan_chunk_ids", "orphan_rag_chunk"),
        ("orphan_vector_ids", "orphan_vector_chunk"),
    ):
        ids = normalize_ids(coverage.get(key))
        if ids:
            gaps.append({"type": issue_type, "ids": ids, "status": "machine_reported"})
    return gaps


def machine_improvements(machine_report: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    coverage = machine_report.get("coverage") or {}
    warnings = set(machine_report.get("warnings") or [])
    out = {
        "guardrails": [],
        "prompts": [],
        "harness_tests": [],
        "schema_hints": [],
        "canonical_memory": [],
        "unhandled_warning_types": [],
    }
    for point_id in normalize_ids(coverage.get("missing_chunk_point_ids")):
        out["canonical_memory"].append({
            "type": "reindex_candidate",
            "source_id": point_id,
            "reason": "distilled point has no RAG chunk",
            "candidate_only": True,
        })
    if "literal_error_or_schema_evidence" in warnings:
        out["schema_hints"].append({
            "type": "schema_hint_candidate",
            "reason": "machine report found literal schema/error evidence",
            "candidate_only": True,
        })
    if "negation_sensitive" in warnings:
        out["harness_tests"].append({
            "type": "negation_harness_candidate",
            "reason": "machine report found negation-sensitive text",
            "candidate_only": True,
        })
    handled = {"literal_error_or_schema_evidence", "negation_sensitive"}
    for warning in sorted(warnings - handled):
        out["unhandled_warning_types"].append({
            "type": "unhandled_machine_warning",
            "warning": warning,
            "candidate_only": True,
        })
    return out


def adjudicate(machine_report: dict[str, Any], local_llm_final: dict[str, Any]) -> dict[str, Any]:
    cluster_id = str(machine_report.get("cluster_id") or local_llm_final.get("cluster_id") or "")
    catalog = object_catalog(machine_report)
    approved: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    local_llm_gaps: list[dict[str, Any]] = []

    findings = local_llm_final.get("findings") or []
    if not isinstance(findings, list):
        raise ValueError("local_llm_final.findings must be a list")

    for finding in findings:
        if not isinstance(finding, dict):
            rejected.append({"finding": finding, "reason": "finding_not_object"})
            continue
        source_ids = finding.get("source_ids")
        if source_ids is None:
            source_ids = finding.get("source_refs") or []
        resolved, missing = resolve_finding_refs(source_ids, catalog)
        candidate = dict(finding)
        candidate["candidate_only"] = True
        candidate["apply_status"] = APPLY_STATUS_CANDIDATE_ONLY
        if missing:
            rejected.append({
                "finding": candidate,
                "reason": HALLUCINATED_SOURCE,
                "missing_source_ids": missing,
                "status": "unknown / not verified",
            })
            local_llm_gaps.append({
                "type": HALLUCINATED_SOURCE,
                "source_ids": missing,
                "status": "rejected",
            })
            continue
        candidate["source_refs"] = resolved
        candidate["source_ids"] = resolved
        approved.append(candidate)

    if not local_llm_final.get("candidate_only", False):
        local_llm_gaps.append({"type": "local_llm_final_not_candidate_only", "status": "rejected"})

    if local_llm_gaps:
        hallucination_risk = "high"
    elif approved and rejected:
        hallucination_risk = "medium"
    elif rejected:
        hallucination_risk = "high"
    else:
        hallucination_risk = "low"

    result = {
        "version": VERSION,
        "generated_at": utc_now(),
        "cluster_id": cluster_id,
        "adjudicator_mode": "deterministic_librarian_precheck",
        "raw_vs_machine_gaps": machine_gaps(machine_report),
        "raw_vs_local_llm_gaps": local_llm_gaps,
        "raw_vs_Qwen3_gaps": copy.deepcopy(local_llm_gaps),
        "hallucination_risk": hallucination_risk,
        "approved_candidates": approved,
        "rejected_candidates": rejected,
        "improvement_candidates": machine_improvements(machine_report),
        "candidate_only": True,
        "apply_status": APPLY_STATUS_CANDIDATE_ONLY,
        "read_only": True,
    }
    validate_adjudication(result)
    return result


def validate_adjudication(result: dict[str, Any]) -> None:
    required = {
        "cluster_id",
        "raw_vs_machine_gaps",
        "raw_vs_local_llm_gaps",
        "raw_vs_Qwen3_gaps",
        "hallucination_risk",
        "approved_candidates",
        "rejected_candidates",
        "improvement_candidates",
        "candidate_only",
    }
    missing = sorted(key for key in required if key not in result)
    if missing:
        raise ValueError(f"missing required adjudication keys: {missing}")
    if result.get("candidate_only") is not True:
        raise ValueError("adjudication must be candidate_only=true")
    if result.get("apply_status") != APPLY_STATUS_CANDIDATE_ONLY:
        raise ValueError("adjudication apply_status must be candidate_only")
    if result.get("hallucination_risk") not in {"low", "medium", "high"}:
        raise ValueError("hallucination_risk must be low|medium|high")
    improvements = result.get("improvement_candidates")
    if not isinstance(improvements, dict):
        raise ValueError("improvement_candidates must be an object")
    for key in ("guardrails", "prompts", "harness_tests", "schema_hints", "canonical_memory"):
        if not isinstance(improvements.get(key), list):
            raise ValueError(f"improvement_candidates.{key} must be a list")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build candidate-only ToolQ librarian adjudication artifact")
    parser.add_argument("--machine-report", required=True)
    parser.add_argument("--qwen-final", "--qwen3-final", "--local-llm-final", dest="local_llm_final", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)

    result = adjudicate(load_json(Path(args.machine_report)), load_json(Path(args.local_llm_final)))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"ok": True, "out": str(out), "candidate_only": True}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
