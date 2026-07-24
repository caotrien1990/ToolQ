#!/usr/bin/env python3
"""Candidate-only queue writer for ToolQ adjudication artifacts."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


VERSION = "candidate-queue.1"
APPLY_STATUS_CANDIDATE_ONLY = "candidate_only"
QUEUE_STATUS = "pending_review"
QUEUE_TYPES = {
    "reindex_candidate",
    "redistill_candidate",
    "guardrail_candidate",
    "prompt_candidate",
    "harness_test_candidate",
    "schema_hint_candidate",
    "manual_capture_required",
}
ISSUE_TYPE_TO_QUEUE_TYPE = {
    "missing_context": "reindex_candidate",
    "wrong_distill": "redistill_candidate",
    "raw_vs_rag_mismatch": "reindex_candidate",
    "bad_behavior_guardrail": "guardrail_candidate",
    "encoding_or_command_corruption": "harness_test_candidate",
    "action_item": "manual_capture_required",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_json(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError("input JSON must be an object")
    return data


def stable_id(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return "cq-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def normalize_refs(values: Any, fallback: str) -> list[str]:
    refs: list[str] = []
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


def normalize_queue_type(value: Any) -> str:
    candidate_type = str(value or "").strip()
    if candidate_type in QUEUE_TYPES:
        return candidate_type
    if candidate_type.endswith("_harness_candidate"):
        return "harness_test_candidate"
    if candidate_type.endswith("_guardrail_candidate"):
        return "guardrail_candidate"
    if candidate_type.endswith("_prompt_candidate"):
        return "prompt_candidate"
    return "manual_capture_required"


def item_from_candidate(cluster_id: str, candidate: dict[str, Any]) -> dict[str, Any]:
    candidate_type = ISSUE_TYPE_TO_QUEUE_TYPE.get(str(candidate.get("issue_type") or ""), "manual_capture_required")
    source_refs = normalize_refs(candidate.get("source_ids") or candidate.get("source_refs"), cluster_id)
    payload = {
        "cluster_id": cluster_id,
        "candidate_type": candidate_type,
        "source_refs": source_refs,
        "payload": candidate,
    }
    return {
        "queue_version": VERSION,
        "generated_at": utc_now(),
        "queue_id": stable_id(payload),
        "cluster_id": cluster_id,
        "candidate_type": candidate_type,
        "source_refs": source_refs,
        "payload": candidate,
        "status": QUEUE_STATUS,
        "candidate_only": True,
        "apply_status": APPLY_STATUS_CANDIDATE_ONLY,
    }


def item_from_improvement(cluster_id: str, candidate: dict[str, Any], bucket: str) -> dict[str, Any]:
    candidate_type = normalize_queue_type(candidate.get("type"))
    source_refs = normalize_refs(candidate.get("source_refs") or candidate.get("source_id"), cluster_id)
    payload = {
        "cluster_id": cluster_id,
        "candidate_type": candidate_type,
        "source_refs": source_refs,
        "bucket": bucket,
        "payload": candidate,
    }
    return {
        "queue_version": VERSION,
        "generated_at": utc_now(),
        "queue_id": stable_id(payload),
        "cluster_id": cluster_id,
        "candidate_type": candidate_type,
        "source_refs": source_refs,
        "bucket": bucket,
        "payload": candidate,
        "status": QUEUE_STATUS,
        "candidate_only": True,
        "apply_status": APPLY_STATUS_CANDIDATE_ONLY,
    }


def build_queue_items(adjudication: dict[str, Any]) -> list[dict[str, Any]]:
    if adjudication.get("candidate_only") is not True:
        raise ValueError("adjudication must be candidate_only=true")
    cluster_id = str(adjudication.get("cluster_id") or "")
    items: list[dict[str, Any]] = []
    for candidate in adjudication.get("approved_candidates") or []:
        if isinstance(candidate, dict):
            items.append(item_from_candidate(cluster_id, candidate))
    improvements = adjudication.get("improvement_candidates") or {}
    if isinstance(improvements, dict):
        for bucket, candidates in improvements.items():
            if not isinstance(candidates, list):
                continue
            for candidate in candidates:
                if isinstance(candidate, dict):
                    items.append(item_from_improvement(cluster_id, candidate, str(bucket)))

    deduped: dict[str, dict[str, Any]] = {}
    for item in items:
        validate_queue_item(item)
        deduped[item["queue_id"]] = item
    return list(deduped.values())


def validate_queue_item(item: dict[str, Any]) -> None:
    required = {"queue_id", "cluster_id", "candidate_type", "source_refs", "status", "candidate_only", "apply_status", "payload"}
    missing = sorted(key for key in required if key not in item)
    if missing:
        raise ValueError(f"missing queue item keys: {missing}")
    if item.get("candidate_type") not in QUEUE_TYPES:
        raise ValueError(f"unsupported candidate_type: {item.get('candidate_type')}")
    if item.get("candidate_only") is not True or item.get("apply_status") != APPLY_STATUS_CANDIDATE_ONLY:
        raise ValueError("queue item must be candidate_only")
    if item.get("status") != QUEUE_STATUS:
        raise ValueError("queue item status must be pending_review")
    if not isinstance(item.get("source_refs"), list) or not item["source_refs"]:
        raise ValueError("queue item requires source_refs")


def write_queue(items: list[dict[str, Any]], out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for item in items:
            f.write(json.dumps(item, ensure_ascii=False, sort_keys=True) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build candidate-only ToolQ queue JSONL from adjudication")
    parser.add_argument("--adjudication", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    items = build_queue_items(load_json(Path(args.adjudication)))
    write_queue(items, Path(args.out))
    print(json.dumps({"ok": True, "out": args.out, "count": len(items), "candidate_only": True}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
