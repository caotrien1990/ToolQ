#!/usr/bin/env python3
"""Read-only legacy heuristic audit worker for clau-mem librarian.db.

V1 never writes to the live DB. It creates a SQLite backup snapshot, reads that
snapshot read-only, and writes candidate-only reports under staging.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


HOME = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem")))
DEFAULT_CONFIG = HOME / "gemma-audit.json"
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_OUT = HOME / "staging" / "gemma-audit"
DEFAULT_LLAMA = Path(r"C:\Users\ADMIN\llama.cpp\bin\llama-cli.exe")
DEFAULT_MODEL = Path("__legacy_gemma_model_removed__.gguf")

ISSUE_TYPES = {
    "duplicate",
    "missing_or_weak_distill",
    "wrong_distill",
    "raw_rag_mismatch",
    "encoding_or_command_corruption",
    "low_signal_noise",
    "user_frustration_high",
    "stale_rule_or_policy",
    "orphan_vector_or_chunk",
    "action_item",
}

ANGER_PATTERNS = [
    r"\bbực\b",
    r"\bđiên\b",
    r"\bchửi\b",
    r"\bmẹ\b",
    r"\bfuck\b",
    r"\bshit\b",
    r"\bwtf\b",
    r"\bngu\b",
    r"\btức\b",
    r"\bpissed\b",
]


@dataclass
class Paths:
    live_db: Path
    output_root: Path
    llama_cli: Path
    model: Path
    pause_file: Path
    ngl: int
    timeout_sec: int
    max_vram_percent: int
    sleep_sec: float


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def run_id() -> str:
    return datetime.now().strftime("run-%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]


def load_config(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def paths_from_config(args: argparse.Namespace) -> Paths:
    cfg = load_config(Path(args.config))
    output_root = Path(args.output_root or cfg.get("output_root") or DEFAULT_OUT)
    pause_file = Path(cfg.get("pause_file") or output_root / "PAUSE")
    return Paths(
        live_db=Path(args.db or cfg.get("live_db") or DEFAULT_DB),
        output_root=output_root,
        llama_cli=Path(args.llama_cli or cfg.get("llama_cli") or DEFAULT_LLAMA),
        model=Path(args.model or cfg.get("model") or DEFAULT_MODEL),
        pause_file=pause_file,
        ngl=int(args.ngl if args.ngl is not None else cfg.get("ngl", 20)),
        timeout_sec=int(args.timeout_sec or cfg.get("timeout_sec", 600)),
        max_vram_percent=int(args.max_vram_percent or cfg.get("max_vram_percent", 85)),
        sleep_sec=float(args.sleep_sec if args.sleep_sec is not None else cfg.get("sleep_sec", 3)),
    )


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def connect_ro(path: Path) -> sqlite3.Connection:
    uri = f"file:{path.as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def create_snapshot(live_db: Path, run_dir: Path) -> Path:
    if not live_db.exists():
        raise FileNotFoundError(f"live DB not found: {live_db}")
    snapshot_dir = run_dir / "snapshot"
    ensure_dir(snapshot_dir)
    snapshot_db = snapshot_dir / "librarian.db"
    src = sqlite3.connect(f"file:{live_db.as_posix()}?mode=ro", uri=True)
    try:
        dst = sqlite3.connect(snapshot_db)
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()
    return snapshot_db


def db_counts(conn: sqlite3.Connection) -> dict[str, int | str]:
    out: dict[str, int | str] = {}
    for table in ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks", "memory_tags"):
        try:
            out[table] = int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
        except sqlite3.Error as exc:
            out[table] = f"error:{type(exc).__name__}"
    return out


def clean_space(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def excerpt(text: str, limit: int = 260) -> str:
    text = clean_space(text)
    if len(text) <= limit:
        return text
    return text[:limit].rsplit(" ", 1)[0] + " ..."


def detect_frustration(text: str) -> bool:
    lower = text.casefold()
    return any(re.search(pattern, lower) for pattern in ANGER_PATTERNS)


def normalize_for_dupe(text: str) -> str:
    text = clean_space(text).casefold()
    text = re.sub(r"\b(codo|anh|assistant|user|prompt|response)\b", "", text)
    return re.sub(r"[^0-9a-zA-ZÀ-ỹ]+", " ", text).strip()


def load_records(conn: sqlite3.Connection, limit: int, offset: int) -> list[dict[str, Any]]:
    sql = """
        SELECT
            rt.id AS raw_turn_id,
            rt.writer,
            rt.session_id,
            COALESCE(rt.project, '') AS project,
            rt.source_path,
            rt.source_line_start,
            rt.source_line_end,
            COALESCE(rt.turn_index, 0) AS turn_index,
            COALESCE(rt.user_timestamp, '') AS user_timestamp,
            COALESCE(rt.assistant_timestamp, '') AS assistant_timestamp,
            rt.user_prompt,
            rt.assistant_response,
            rt.prompt_sha256,
            rt.response_sha256,
            rt.content_hash,
            COALESCE(rt.status, '') AS raw_status,
            COUNT(DISTINCT dp.id) AS distill_count,
            COUNT(DISTINCT rc.id) AS rag_count,
            COUNT(DISTINCT vc.id) AS vector_count,
            GROUP_CONCAT(DISTINCT dp.id) AS point_ids,
            GROUP_CONCAT(DISTINCT dp.subject) AS subjects,
            GROUP_CONCAT(DISTINCT dp.verify_status) AS verify_statuses,
            GROUP_CONCAT(DISTINCT dp.mood) AS moods,
            GROUP_CONCAT(DISTINCT mt.tag) AS memory_tags,
            GROUP_CONCAT(DISTINCT substr(dp.point, 1, 220)) AS point_samples,
            GROUP_CONCAT(DISTINCT substr(rc.chunk_text, 1, 220)) AS rag_samples
        FROM raw_turns rt
        LEFT JOIN distilled_points dp ON dp.raw_turn_id = rt.id AND dp.deleted_at IS NULL
        LEFT JOIN rag_chunks rc ON rc.raw_turn_id = rt.id AND rc.deleted_at IS NULL
        LEFT JOIN vector_chunks vc ON vc.raw_turn_id = rt.id AND vc.deleted_at IS NULL
        LEFT JOIN memory_tags mt ON mt.raw_turn_id = rt.id
        WHERE rt.deleted_at IS NULL
        GROUP BY rt.id
        ORDER BY rt.id ASC
        LIMIT ? OFFSET ?
    """
    rows = conn.execute(sql, (limit, offset)).fetchall()
    records: list[dict[str, Any]] = []
    for row in rows:
        raw_text = f"{row['user_prompt']}\n{row['assistant_response']}"
        records.append(
            {
                "raw_turn_id": row["raw_turn_id"],
                "writer": row["writer"],
                "session_id": row["session_id"],
                "project": row["project"],
                "source_ref": f"{row['source_path']}:{row['source_line_start']}",
                "turn_index": row["turn_index"],
                "assistant_timestamp": row["assistant_timestamp"],
                "prompt_excerpt": excerpt(row["user_prompt"], 700),
                "response_excerpt": excerpt(row["assistant_response"], 700),
                "prompt_sha256": row["prompt_sha256"],
                "response_sha256": row["response_sha256"],
                "raw_status": row["raw_status"],
                "distill_count": row["distill_count"],
                "rag_count": row["rag_count"],
                "vector_count": row["vector_count"],
                "point_ids": split_csv(row["point_ids"]),
                "subjects": split_csv(row["subjects"]),
                "verify_statuses": split_csv(row["verify_statuses"]),
                "moods": split_csv(row["moods"]),
                "memory_tags": split_csv(row["memory_tags"]),
                "point_samples": split_csv(row["point_samples"], max_items=3),
                "rag_samples": split_csv(row["rag_samples"], max_items=3),
                "_raw_text": raw_text,
            }
        )
    return records


def split_csv(value: str | None, max_items: int = 20) -> list[str]:
    if not value:
        return []
    return [part for part in value.split(",")[:max_items] if part]


def make_candidate(
    *,
    run: str,
    record: dict[str, Any],
    issue_type: str,
    confidence: float,
    evidence: str,
    suggested_action: str,
    reason: str,
    severity: str = "medium",
) -> dict[str, Any]:
    return {
        "candidate_id": uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"{run}:{record['raw_turn_id']}:{issue_type}:{evidence[:80]}",
        ).hex,
        "run_id": run,
        "source_id": f"raw_turn:{record['raw_turn_id']}",
        "raw_turn_id": record["raw_turn_id"],
        "session_id": record["session_id"],
        "project": record["project"],
        "issue_type": issue_type,
        "severity": severity,
        "confidence": round(float(confidence), 3),
        "evidence_excerpt": excerpt(evidence),
        "reason": excerpt(reason, 300),
        "suggested_action": suggested_action,
        "apply_status": "candidate_only",
        "auditor": "legacy-heuristic-audit-v1",
    }


def heuristic_candidates(records: list[dict[str, Any]], run: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    seen: dict[str, int] = {}
    for record in records:
        raw_text = record["_raw_text"]
        norm = normalize_for_dupe(raw_text)
        norm_hash = hashlib.sha256(norm.encode("utf-8", errors="ignore")).hexdigest() if norm else ""
        if record["distill_count"] == 0:
            out.append(
                make_candidate(
                    run=run,
                    record=record,
                    issue_type="missing_or_weak_distill",
                    confidence=0.82,
                    evidence=record["prompt_excerpt"],
                    reason="Raw turn has no distilled_points in snapshot.",
                    suggested_action="redistill_candidate",
                )
            )
        if record["distill_count"] > 0 and record["rag_count"] == 0:
            out.append(
                make_candidate(
                    run=run,
                    record=record,
                    issue_type="raw_rag_mismatch",
                    confidence=0.78,
                    evidence="distilled_points exist but rag_chunks count is 0",
                    reason="Distilled memory is not mirrored into RAG chunks.",
                    suggested_action="review",
                )
            )
        if record["rag_count"] > 0 and record["vector_count"] == 0:
            out.append(
                make_candidate(
                    run=run,
                    record=record,
                    issue_type="orphan_vector_or_chunk",
                    confidence=0.75,
                    evidence="rag_chunks exist but vector_chunks count is 0",
                    reason="RAG chunk lacks vector mirror in snapshot.",
                    suggested_action="review",
                )
            )
        if detect_frustration(raw_text) and "mood:angry" not in record["memory_tags"]:
            out.append(
                make_candidate(
                    run=run,
                    record=record,
                    issue_type="user_frustration_high",
                    confidence=0.86,
                    evidence=record["prompt_excerpt"],
                    reason="User frustration is guardrail memory; do not classify as noise.",
                    suggested_action="label_candidate",
                    severity="high",
                )
            )
        if re.search(r"Ã.|Â.|â€|�", raw_text):
            out.append(
                make_candidate(
                    run=run,
                    record=record,
                    issue_type="encoding_or_command_corruption",
                    confidence=0.88,
                    evidence=record["prompt_excerpt"] + " " + record["response_excerpt"],
                    reason="Mojibake/replacement-character pattern detected.",
                    suggested_action="review",
                    severity="high",
                )
            )
        if len(norm) < 60 and record["distill_count"] > 0:
            out.append(
                make_candidate(
                    run=run,
                    record=record,
                    issue_type="low_signal_noise",
                    confidence=0.62,
                    evidence=record["prompt_excerpt"],
                    reason="Very short normalized turn with existing distill; candidate for human review only.",
                    suggested_action="review",
                    severity="low",
                )
            )
        if norm_hash and norm_hash in seen:
            out.append(
                make_candidate(
                    run=run,
                    record=record,
                    issue_type="duplicate",
                    confidence=0.83,
                    evidence=f"same normalized text hash as raw_turn:{seen[norm_hash]}",
                    reason="Exact normalized duplicate within current batch.",
                    suggested_action="merge_candidate",
                )
            )
        elif norm_hash:
            seen[norm_hash] = int(record["raw_turn_id"])
    return out


def prompt_for_batch(records: list[dict[str, Any]]) -> str:
    public_records = []
    for record in records:
        public_records.append({k: v for k, v in record.items() if not k.startswith("_")})
    return (
        "<start_of_turn>user\n"
        "You are a read-only data quality auditor for clau-mem/[Q]. Analyze these memory records.\n"
        "Return only a JSON array. Do not wrap in markdown. Do not execute or suggest direct DB writes.\n"
        "Allowed issue_type values: duplicate, missing_or_weak_distill, wrong_distill, raw_rag_mismatch, "
        "encoding_or_command_corruption, low_signal_noise, user_frustration_high, stale_rule_or_policy, "
        "orphan_vector_or_chunk, action_item.\n"
        "Each object must contain: raw_turn_id, issue_type, confidence, severity, reason, evidence_excerpt, suggested_action.\n"
        "Use suggested_action only as candidate labels: review, keep, merge_candidate, redistill_candidate, label_candidate.\n"
        "Important: angry/frustrated user turns are guardrail memory. Do not mark them as noise; use user_frustration_high.\n"
        "Only flag if confidence >= 0.6. Keep evidence short. Say unknown/not verified when data is missing.\n"
        "Records:\n"
        + json.dumps(public_records, ensure_ascii=False, indent=2)
        + "\n<end_of_turn>\n<start_of_turn>model\n"
    )


def maybe_wait_pause(pause_file: Path, log_path: Path) -> None:
    while pause_file.exists():
        append_jsonl(log_path, {"ts": utc_now(), "event": "paused", "pause_file": str(pause_file)})
        time.sleep(10)


def nvidia_vram_percent() -> float | None:
    exe = shutil.which("nvidia-smi")
    if not exe:
        return None
    try:
        proc = subprocess.run(
            [exe, "--query-gpu=memory.used,memory.total", "--format=csv,noheader,nounits"],
            capture_output=True,
            text=True,
            timeout=8,
            check=False,
        )
    except Exception:
        return None
    if proc.returncode != 0 or not proc.stdout.strip():
        return None
    percents = []
    for line in proc.stdout.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 2:
            try:
                used = float(parts[0])
                total = float(parts[1])
            except ValueError:
                continue
            if total:
                percents.append(used / total * 100)
    return max(percents) if percents else None


def run_gemma(paths: Paths, prompt: str, run_dir: Path, batch_index: int) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    prompt_path = run_dir / "prompts" / f"batch_{batch_index:04d}.prompt.txt"
    ensure_dir(prompt_path.parent)
    prompt_path.write_text(prompt, encoding="utf-8")
    output_path = run_dir / "model_outputs" / f"batch_{batch_index:04d}.txt"
    ensure_dir(output_path.parent)
    cmd = [
        str(paths.llama_cli),
        "-m",
        str(paths.model),
        "-f",
        str(prompt_path),
        "--temp",
        "0.1",
        "--top-p",
        "0.9",
        "--repeat-penalty",
        "1.1",
        "-n",
        "2048",
        "-ngl",
        str(paths.ngl),
        "--no-display-prompt",
        "--no-show-timings",
        "--simple-io",
    ]
    started = time.time()
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        creationflags=(getattr(subprocess, "CREATE_NO_WINDOW", 0) |
                       getattr(subprocess, "DETACHED_PROCESS", 0)),
    )
    raw_out, _ = proc.communicate(timeout=paths.timeout_sec)
    elapsed = round(time.time() - started, 3)
    combined = raw_out.decode("utf-8", errors="replace")
    output_path.write_text(combined, encoding="utf-8")
    meta = {
        "returncode": proc.returncode,
        "elapsed_sec": elapsed,
        "prompt_path": str(prompt_path),
        "output_path": str(output_path),
        "stdout_chars": len(combined),
    }
    if proc.returncode not in (0, 130):
        meta["error"] = "llama_cli_bad_rc"
        return [], meta
    try:
        return parse_model_json(combined), meta
    except Exception as exc:
        meta["error"] = f"llama_parse_fail:{type(exc).__name__}:{exc}"
        return [], meta


def parse_model_json(text: str) -> list[dict[str, Any]]:
    stripped = text.strip()
    # strip thinking block
    no_think = re.sub(r"(?s)\[Start thinking\].*?\[End thinking\]", "", stripped)
    # strip llama-cli interactive-mode artifacts (lines starting with >)
    clean = re.sub(r"(?m)^>\s*.*", "", no_think)
    # strip escape codes
    clean = re.sub(r"\x1b\[[0-9;]*m", "", clean)
    # strip known trailing markers
    clean = re.sub(r"(?s)\bExiting\.\.\..*", "", clean)
    # try markdown code block
    code_match = re.search(r"```(?:json)?\s*(\[[\s\S]*?\])\s*```", clean)
    if code_match:
        try:
            data = json.loads(code_match.group(1))
            if isinstance(data, list):
                return [item for item in data if isinstance(item, dict)]
        except json.JSONDecodeError:
            pass
    # bracket-counting: find outermost [...] from the right
    close_pos = clean.rfind("]")
    if close_pos == -1:
        raise ValueError("no JSON array found in model output")
    depth = 0
    in_str = False
    escape = False
    open_pos = -1
    for i in range(close_pos, -1, -1):
        ch = clean[i]
        if escape:
            escape = False
            continue
        if ch == "\\" and in_str:
            escape = True
            continue
        if ch == '"' and not escape:
            in_str = not in_str
            continue
        if in_str:
            continue
        if ch == "]":
            depth += 1
        elif ch == "[":
            depth -= 1
            if depth == 0:
                open_pos = i
                break
    if open_pos == -1:
        raise ValueError("no matching opening bracket found")
    chunk = clean[open_pos:close_pos + 1]
    if chunk == "[]":
        return []
    data = json.loads(chunk)
    if not isinstance(data, list):
        raise ValueError("model JSON was not an array")
    return [item for item in data if isinstance(item, dict)]


def sanitize_model_candidates(
    items: list[dict[str, Any]],
    records: list[dict[str, Any]],
    run: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    by_id = {int(r["raw_turn_id"]): r for r in records}
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for item in items:
        try:
            raw_turn_id = int(item.get("raw_turn_id"))
            confidence = float(item.get("confidence", 0))
        except Exception:
            rejected.append({"item": item, "reason": "bad_raw_turn_id_or_confidence"})
            continue
        issue_type = str(item.get("issue_type", "unknown"))
        if raw_turn_id not in by_id:
            rejected.append({"item": item, "reason": "raw_turn_id_not_in_batch"})
            continue
        if issue_type not in ISSUE_TYPES:
            rejected.append({"item": item, "reason": "unknown_issue_type"})
            continue
        if confidence < 0.6:
            continue
        record = by_id[raw_turn_id]
        accepted.append(
            make_candidate(
                run=run,
                record=record,
                issue_type=issue_type,
                confidence=confidence,
                severity=str(item.get("severity", "medium")),
                reason=str(item.get("reason", "")),
                evidence=str(item.get("evidence_excerpt", "")),
                suggested_action=str(item.get("suggested_action", "review")),
            )
        )
    return accepted, rejected


def append_jsonl(path: Path, obj: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(obj, ensure_ascii=False, sort_keys=True) + "\n")


def write_json(path: Path, obj: dict[str, Any]) -> None:
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")


def write_summary(path: Path, meta: dict[str, Any], counts: dict[str, int]) -> None:
    lines = [
        "# Gemma4 Night Audit V1",
        "",
        f"- run_id: `{meta['run_id']}`",
        f"- mode: `{meta['mode']}`",
        f"- snapshot: `{meta['snapshot_db']}`",
        f"- report: `{meta['report_path']}`",
        f"- batches_seen: `{meta['batches_seen']}`",
        f"- records_seen: `{meta['records_seen']}`",
        f"- accepted_candidates: `{meta['accepted_candidates']}`",
        f"- rejected_model_candidates: `{meta['rejected_model_candidates']}`",
        "",
        "## Candidate Counts",
        "",
    ]
    for key, value in sorted(counts.items()):
        lines.append(f"- `{key}`: {value}")
    lines.extend(
        [
            "",
            "All findings are `candidate_only`. This run did not write to live DB, Chroma, or RAG tables.",
        ]
    )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def preflight(paths: Paths) -> dict[str, Any]:
    result: dict[str, Any] = {
        "live_db_exists": paths.live_db.exists(),
        "llama_cli_exists": paths.llama_cli.exists(),
        "model_exists": paths.model.exists(),
        "nvidia_vram_percent": nvidia_vram_percent(),
    }
    if paths.llama_cli.exists():
        try:
            proc = subprocess.run(
                [str(paths.llama_cli), "--version"],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            result["llama_version_rc"] = proc.returncode
            result["llama_version"] = excerpt((proc.stdout or proc.stderr), 500)
        except Exception as exc:
            result["llama_version_error"] = f"{type(exc).__name__}: {exc}"
    return result


def audit(args: argparse.Namespace) -> int:
    paths = paths_from_config(args)
    rid = args.run_id or run_id()
    run_dir = Path(args.run_dir) if args.run_dir else paths.output_root / rid
    ensure_dir(run_dir)
    report_path = run_dir / f"report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl"
    reject_path = run_dir / "rejected_model_candidates.jsonl"
    log_path = run_dir / "audit_log.jsonl"

    meta: dict[str, Any] = {
        "run_id": rid,
        "started_at": utc_now(),
        "mode": "heuristic+llama" if not args.no_llama else "heuristic_only",
        "live_db": str(paths.live_db),
        "run_dir": str(run_dir),
        "report_path": str(report_path),
        "batches_seen": 0,
        "records_seen": 0,
        "accepted_candidates": 0,
        "rejected_model_candidates": 0,
        "errors": [],
    }

    pre = preflight(paths)
    meta["preflight"] = pre
    if not pre["live_db_exists"]:
        meta["errors"].append("live_db_missing")
        write_json(run_dir / "run_meta.json", meta)
        return 2
    if not args.no_llama and (not pre["llama_cli_exists"] or not pre["model_exists"]):
        meta["errors"].append("llama_or_model_missing")
        write_json(run_dir / "run_meta.json", meta)
        return 2
    vram = pre.get("nvidia_vram_percent")
    if not args.no_llama and isinstance(vram, (int, float)) and vram >= paths.max_vram_percent:
        meta["errors"].append(f"vram_busy:{vram:.1f}")
        write_json(run_dir / "run_meta.json", meta)
        return 3

    snapshot_db = create_snapshot(paths.live_db, run_dir)
    meta["snapshot_db"] = str(snapshot_db)
    meta["snapshot_sha256"] = sha256_file(snapshot_db)
    conn = connect_ro(snapshot_db)
    try:
        meta["snapshot_counts"] = db_counts(conn)
        offset = int(args.offset)
        remaining = int(args.max_records)
        batch_size = int(args.batch_size)
        issue_counts: dict[str, int] = {}
        while remaining > 0:
            maybe_wait_pause(paths.pause_file, log_path)
            current_limit = min(batch_size, remaining)
            records = load_records(conn, current_limit, offset)
            if not records:
                break
            append_jsonl(log_path, {"ts": utc_now(), "event": "batch_start", "offset": offset, "records": len(records)})
            meta["current_batch"] = {
                "batch_index": meta["batches_seen"],
                "offset": offset,
                "records": len(records),
                "started_at": utc_now(),
            }
            write_json(run_dir / "run_meta.json", meta)
            candidates = heuristic_candidates(records, rid)
            rejected: list[dict[str, Any]] = []
            model_meta: dict[str, Any] = {}
            if not args.no_llama:
                vram = nvidia_vram_percent()
                if isinstance(vram, (int, float)) and vram >= paths.max_vram_percent:
                    meta["errors"].append(f"vram_busy_midrun:{vram:.1f}")
                    break
                try:
                    model_items, model_meta = run_gemma(paths, prompt_for_batch(records), run_dir, meta["batches_seen"])
                    accepted_model, rejected = sanitize_model_candidates(model_items, records, rid)
                    candidates.extend(accepted_model)
                except subprocess.TimeoutExpired:
                    meta["errors"].append(f"llama_timeout_batch:{meta['batches_seen']}")
                    break
                except Exception as exc:
                    meta["errors"].append(f"llama_parse_or_run_error:{type(exc).__name__}:{exc}")
            for item in candidates:
                append_jsonl(report_path, item)
                issue_counts[item["issue_type"]] = issue_counts.get(item["issue_type"], 0) + 1
            for item in rejected:
                append_jsonl(reject_path, item)
            offset += len(records)
            remaining -= len(records)
            meta["batches_seen"] += 1
            meta["records_seen"] += len(records)
            meta["accepted_candidates"] += len(candidates)
            meta["rejected_model_candidates"] += len(rejected)
            meta["last_offset"] = offset
            meta["last_model_meta"] = model_meta
            write_json(run_dir / "run_meta.json", meta)
            append_jsonl(log_path, {"ts": utc_now(), "event": "batch_done", "offset": offset, "candidates": len(candidates)})
            if remaining > 0 and paths.sleep_sec > 0:
                time.sleep(paths.sleep_sec)
        meta["finished_at"] = utc_now()
        write_json(run_dir / "run_meta.json", meta)
        write_summary(run_dir / "summary.md", meta, issue_counts)
    finally:
        conn.close()
    print(json.dumps({"ok": True, "run_dir": str(run_dir), "report_path": str(report_path), "meta": meta}, ensure_ascii=False))
    return 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Read-only legacy heuristic audit for clau-mem/[Q].")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--db", default="")
    parser.add_argument("--output-root", default="")
    parser.add_argument("--run-dir", default="")
    parser.add_argument("--run-id", default="")
    parser.add_argument("--llama-cli", default="")
    parser.add_argument("--model", default="")
    parser.add_argument("--max-records", type=int, default=10)
    parser.add_argument("--batch-size", type=int, default=5)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--timeout-sec", type=int, default=0)
    parser.add_argument("--ngl", type=int, default=None)
    parser.add_argument("--max-vram-percent", type=int, default=0)
    parser.add_argument("--sleep-sec", type=float, default=None)
    parser.set_defaults(no_llama=True)
    parser.add_argument("--no-llama", dest="no_llama", action="store_true", help="Run snapshot/schema/heuristic audit only.")
    parser.add_argument("--with-llama", dest="no_llama", action="store_false", help="Opt in to llama-cli scoring with an explicit existing --model.")
    parser.add_argument("--preflight-only", action="store_true")
    args = parser.parse_args(argv)

    paths = paths_from_config(args)
    if args.preflight_only:
        print(json.dumps(preflight(paths), ensure_ascii=False, indent=2))
        return 0
    return audit(args)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
