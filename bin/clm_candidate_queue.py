#!/usr/bin/env python3
"""Candidate-only queue writer for ToolQ adjudication artifacts."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import uuid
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
REF_KINDS = frozenset({"raw", "point", "chunk", "vector"})
_KIND_ALIASES = {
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


def parse_source_ref(value: Any) -> dict[str, Any] | None:
    """Parse losslessly; invalid explicit refs return None, bare IDs stay untyped."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, dict):
        kind_value = value.get("kind", value.get("type", ""))
        if not isinstance(kind_value, str):
            return None
        kind = _KIND_ALIASES.get(kind_value.strip().lower(), kind_value.strip().lower())
        if kind not in REF_KINDS | {"cluster", ""}:
            return None
        raw_id = value.get("id")
        if raw_id is None:
            field = {"raw": "raw_turn_id", "point": "point_id", "chunk": "chunk_id", "vector": "chunk_id"}.get(kind)
            raw_id = value.get(field) if field else None
        if isinstance(raw_id, bool) or not isinstance(raw_id, (str, int)):
            return None
        sid = str(raw_id).strip()
        if not sid:
            return None
        out: dict[str, Any] = {"kind": kind, "id": sid, "untyped": not bool(kind)}
        for key in ("raw_turn_id", "source", "version", "hash"):
            data = value.get(key)
            if data is None or data == "":
                continue
            if key == "raw_turn_id":
                if isinstance(data, bool) or not isinstance(data, (str, int)):
                    return None
                try:
                    out[key] = int(data)
                except (ValueError, OverflowError):
                    return None
                if out[key] <= 0:
                    return None
            elif isinstance(data, (str, int)) and not isinstance(data, bool):
                out[key] = data
            else:
                return None
        return out
    if isinstance(value, (int, float)):
        if isinstance(value, float) and (not math.isfinite(value) or not value.is_integer()):
            return None
        return {"kind": "", "id": str(int(value)), "untyped": True}
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.startswith("{"):
        try:
            loaded = json.loads(text)
        except (ValueError, TypeError):
            return None
        return parse_source_ref(loaded) if isinstance(loaded, dict) else None
    head, separator, rest = text.partition(":")
    head = _KIND_ALIASES.get(head.strip().lower(), head.strip().lower())
    if separator and head in REF_KINDS:
        # Only named metadata delimiters split a value: drive/hash/ISO colons stay.
        markers = list(re.finditer(r":(raw_turn_id|source|version|hash)=", rest))
        ident = rest[:markers[0].start()] if markers else rest
        data = {"kind": head, "id": ident.strip()}
        for index, marker in enumerate(markers):
            key = marker.group(1)
            if key in data:
                return None
            end = markers[index + 1].start() if index + 1 < len(markers) else len(rest)
            data[key] = rest[marker.end():end].strip()
            if not data[key]:
                return None
        return parse_source_ref(data)
    if separator and head == "cluster":
        return {"kind": "cluster", "id": rest.strip(), "untyped": False} if rest.strip() else None
    if re.fullmatch(r"-?[0-9]+", text):
        try:
            return {"kind": "", "id": str(int(text)), "untyped": True}
        except ValueError:
            return None
    return None


def format_source_ref(parsed: dict[str, Any]) -> Any:
    """JSON-serializable typed ref. Untyped numeric stays a bare id string."""
    if not parsed:
        return ""
    kind = parsed.get("kind") or ""
    if parsed.get("untyped") or kind not in REF_KINDS:
        if kind == "cluster":
            return f"cluster:{parsed.get('id', '')}"
        return str(parsed.get("id") or "")
    out: dict[str, Any] = {"kind": kind, "id": parsed["id"]}
    for key in ("raw_turn_id", "source", "version", "hash"):
        if parsed.get(key) not in (None, ""):
            out[key] = parsed[key]
    return out


def normalize_refs(values: Any, fallback: str) -> list[Any]:
    refs: list[Any] = []
    seen: set[str] = set()
    if values is None:
        values = []
    elif isinstance(values, (str, int, float, dict)):
        values = [values]
    if not isinstance(values, list):
        raise ValueError("source_refs must be a ref or list")
    for value in values:
        parsed = parse_source_ref(value)
        if parsed is None:
            # Legacy opaque strings are retained for the downstream apply gate;
            # malformed known syntax must not masquerade as an opaque ref.
            if not isinstance(value, str) or not value.strip():
                raise ValueError("invalid source_ref")
            text = value.strip()
            head = text.partition(":")[0].strip().lower()
            if head in REF_KINDS | {"cluster"} or head in _KIND_ALIASES or text.startswith("{"):
                raise ValueError("invalid typed source_ref")
            canon = text
        else:
            canon = format_source_ref(parsed)
        key = json.dumps(canon, sort_keys=True, ensure_ascii=False) if isinstance(canon, dict) else str(canon)
        if key and key not in seen:
            seen.add(key)
            refs.append(canon)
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
    source_refs = normalize_refs(candidate.get("source_ids", candidate.get("source_refs")), cluster_id)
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
    source_refs = normalize_refs(candidate.get("source_refs", candidate.get("source_id")), cluster_id)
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
    if not isinstance(adjudication, dict) or adjudication.get("candidate_only") is not True:
        raise ValueError("adjudication must be candidate_only=true")
    cluster_id = adjudication.get("cluster_id")
    if not isinstance(cluster_id, str) or not cluster_id.strip():
        raise ValueError("cluster_id must be a nonempty string")
    approved = adjudication.get("approved_candidates", [])
    improvements = adjudication.get("improvement_candidates", {})
    if not isinstance(approved, list) or any(not isinstance(item, dict) for item in approved):
        raise ValueError("approved_candidates must be a list of objects")
    if not isinstance(improvements, dict):
        raise ValueError("improvement_candidates must be an object")
    items = [item_from_candidate(cluster_id, candidate) for candidate in approved]
    for bucket, candidates in improvements.items():
        if not isinstance(candidates, list) or any(not isinstance(item, dict) for item in candidates):
            raise ValueError("improvement candidate bucket must be a list of objects")
        items.extend(item_from_improvement(cluster_id, candidate, str(bucket)) for candidate in candidates)
    deduped: dict[str, dict[str, Any]] = {}
    for item in items:
        validate_queue_item(item)
        deduped[item["queue_id"]] = item
    return list(deduped.values())


def validate_queue_item(item: dict[str, Any]) -> None:
    if not isinstance(item, dict):
        raise ValueError("queue item must be an object")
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
    normalize_refs(item["source_refs"], "")
    if not isinstance(item.get("cluster_id"), str) or not item["cluster_id"].strip():
        raise ValueError("queue item requires cluster_id")
    if not isinstance(item.get("payload"), dict):
        raise ValueError("queue item payload must be an object")


def write_queue(items: list[dict[str, Any]], out: Path) -> None:
    for item in items:
        validate_queue_item(item)
    out.parent.mkdir(parents=True, exist_ok=True)
    temporary = out.with_name("." + out.name + "." + uuid.uuid4().hex + ".tmp")
    try:
        with temporary.open("x", encoding="utf-8", newline="\n") as stream:
            for item in items:
                stream.write(json.dumps(item, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, out)
    finally:
        temporary.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build candidate-only ToolQ queue JSONL from adjudication")
    parser.add_argument("--adjudication", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    try:
        items = build_queue_items(load_json(Path(args.adjudication)))
        write_queue(items, Path(args.out))
    except (OSError, ValueError, TypeError) as exc:
        print(json.dumps({"ok": False, "error_name": "CANDIDATE_QUEUE_FAILED", "error": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps({"ok": True, "out": args.out, "count": len(items), "candidate_only": True}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
