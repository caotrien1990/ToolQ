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


def object_ids(machine_report: dict[str, Any]) -> set[str]:
    ids: set[str] = set()
    for key in ("raw_ids", "distilled_point_ids", "rag_chunk_ids", "vector_chunk_ids"):
        ids.update(normalize_ids(machine_report.get(key)))
    objects = machine_report.get("objects") or {}
    if isinstance(objects, dict):
        for rows in objects.values():
            if isinstance(rows, list):
                for row in rows:
                    if isinstance(row, dict) and row.get("id") is not None:
                        ids.add(normalize_id(row.get("id")))
                    if isinstance(row, dict) and row.get("raw_turn_id") is not None:
                        ids.add(normalize_id(row.get("raw_turn_id")))
                    if isinstance(row, dict) and row.get("point_id") is not None:
                        ids.add(normalize_id(row.get("point_id")))
    return ids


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
    valid_ids = object_ids(machine_report)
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
        source_ids = normalize_ids(finding.get("source_ids"))
        missing = [source_id for source_id in source_ids if source_id not in valid_ids]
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
        else:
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
