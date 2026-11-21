#!/usr/bin/env python3
"""Capture Claude/Codex user+assistant turns into a sidecar librarian DB.

This intentionally does not modify claude-mem.db or claude-mem hooks. The
existing clau-mem worker can keep capturing tool use while this sidecar stores
assistant responses for later distill/RAG.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sqlite3
import sys
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Iterable

from clm_text_integrity import (
    CONTROL_CHARS,
    IntegrityFinding,
    SCAN_DEPTH_EXCEEDED,
    integrity_findings,
    string_leaves,
)
from clm_lib.schema import ensure_schema, soft_delete_subtree


DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1]) / "librarian.db"
DEFAULT_CLAUDE_ROOT = Path.home() / ".claude" / "projects"
DEFAULT_CODEX_ROOT = Path.home() / ".codex" / "sessions"
SCHEMA_VERSION = 1
ALLOWED_WRITERS = {"claude", "codex"}

SECRET_PATTERNS = [
    re.compile(r"\bsk-or-v1-[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"(?i)\b(api[_-]?key|token|secret|password)\b\s*[:=]\s*[^\s,;]+"),
    # Q2 gap found by tests/test_capture_route_redacts_secrets.py: an
    # "Authorization: Bearer <token>" header matched NONE of the rules above - the word
    # "token" never appears, and the value has no sk- prefix. Every ingest route shares
    # this list, so the header form was being stored in the clear and then embedded into
    # searchable memory by distill.
    re.compile(r"(?i)\bauthorization\b\s*[:=]\s*\S+(?:\s+\S+)?"),
    re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{12,}"),
    # Common provider key shapes that carry no "key=" label.
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"),          # GitHub
    re.compile(r"\bAKIA[0-9A-Z]{12,}\b"),                    # AWS access key id
    re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}\b"),         # Slack
    # JWT: three dot-separated base64url segments.
    re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b"),
]

# Q4 entropy second layer: any run of >= ENTROPY_MIN_LEN chars whose Shannon
# entropy exceeds ENTROPY_MIN_BITS, that sits within ENTROPY_PROXIMITY chars of
# a credential-ish word (key|token|secret|bearer|authorization|password|api),
# is redacted even when no explicit pattern matched. Required because the
# SECRET_PATTERNS list above is a deny-list: a vendor that issues a new token
# shape leaks in the clear until someone updates the list. The entropy layer
# catches the unknown shapes without us having to enumerate them.
ENTROPY_PATTERN_ID = "entropy_high"
ENTROPY_MIN_LEN = 20
ENTROPY_MIN_BITS = 3.5
ENTROPY_PROXIMITY = 40
ENTROPY_CRED_RE = re.compile(
    r"(?i)\b(api[_-]?key|token|secret|bearer|authorization|password|api)\b"
)
ENTROPY_RUN_RE = re.compile(r"[A-Za-z0-9._~+/=-]{" + str(ENTROPY_MIN_LEN) + r",}")


def _shannon_entropy(s: str) -> float:
    if not s:
        return 0.0
    counts: dict[str, int] = {}
    for ch in s:
        counts[ch] = counts.get(ch, 0) + 1
    n = len(s)
    return -sum((c / n) * math.log2(c / n) for c in counts.values())


def _redact_entropy_layer(text: str) -> tuple[str, bool]:
    """Entropy second layer: redact high-entropy runs near credential words.

    Returns (new_text, changed). Emits NO log here; callers own the audit log
    and pass back the matched pattern name. Never logs the matched value - only
    the pattern id - so coverage is measurable without leaking secrets.
    """
    cred_matches = list(ENTROPY_CRED_RE.finditer(text))
    if not cred_matches:
        return text, False

    # Iterate from the end so earlier offsets stay valid as we rewrite.
    spans: list[tuple[int, int]] = []
    for m in reversed(creds := cred_matches):
        ctx_start = max(0, m.start() - ENTROPY_PROXIMITY)
        ctx_end = min(len(text), m.end() + ENTROPY_PROXIMITY)
        for run in ENTROPY_RUN_RE.finditer(text, ctx_start, ctx_end):
            run_s, run_e = run.start(), run.end()
            # Skip if already inside a previously-collected span.
            if any(s <= run_s and run_e <= e for s, e in spans):
                continue
            value = run.group(0)
            if _shannon_entropy(value) > ENTROPY_MIN_BITS:
                spans.append((run_s, run_e))

    if not spans:
        return text, False

    # Apply spans right-to-left so byte offsets stay valid.
    out = text
    for run_s, run_e in reversed(spans):
        out = out[:run_s] + "[REDACTED_SECRET]" + out[run_e:]
    return out, True


@dataclass
class Turn:
    writer: str
    session_id: str
    project: str
    source_path: str
    source_line_start: int
    source_line_end: int
    source_user_id: str
    source_assistant_id: str
    turn_index: int
    user_timestamp: str
    assistant_timestamp: str
    user_prompt: str
    assistant_response: str


@dataclass
class DiscoveredFile:
    path: Path
    tail_window: bool = False


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="ignore")).hexdigest()


def redact(text: str) -> tuple[str, bool]:
    changed = False
    redacted = text
    for pattern in SECRET_PATTERNS:
        new_text = pattern.sub("[REDACTED_SECRET]", redacted)
        changed = changed or new_text != redacted
        redacted = new_text
    # Q4 entropy second layer (additive; patterns above are untouched).
    redacted, entropy_changed = _redact_entropy_layer(redacted)
    changed = changed or entropy_changed
    return redacted, changed


def redact_with_patterns(text: str) -> tuple[str, bool, list[str]]:
    """Redact and return the list of pattern names that matched.

    Audit log call sites use this variant so coverage is measurable. The list
    contains ONLY pattern names (e.g. "pattern_3", "entropy_high"); matched
    values are NEVER included, so logging this tuple can never leak a secret
    even if a downstream sink is over-shared.
    """
    matched: list[str] = []
    redacted = text
    for idx, pattern in enumerate(SECRET_PATTERNS):
        before = redacted
        redacted = pattern.sub("[REDACTED_SECRET]", redacted)
        if redacted != before:
            matched.append(f"pattern_{idx}")
    # Entropy layer pass - independent of whether patterns fired. The layer
    # runs on whatever survived the deny-list so an unknown token shape that
    # also slipped past every regex still gets caught.
    cred_matches = list(ENTROPY_CRED_RE.finditer(redacted))
    if cred_matches:
        spans: list[tuple[int, int]] = []
        for m in reversed(cred_matches):
            ctx_start = max(0, m.start() - ENTROPY_PROXIMITY)
            ctx_end = min(len(redacted), m.end() + ENTROPY_PROXIMITY)
            for run in ENTROPY_RUN_RE.finditer(redacted, ctx_start, ctx_end):
                rs, re_ = run.start(), run.end()
                if any(s <= rs and re_ <= e for s, e in spans):
                    continue
                if _shannon_entropy(run.group(0)) > ENTROPY_MIN_BITS:
                    spans.append((rs, re_))
        if spans:
            for rs, re_ in reversed(spans):
                redacted = redacted[:rs] + "[REDACTED_SECRET]" + redacted[re_:]
            matched.append(ENTROPY_PATTERN_ID)
    return redacted, bool(matched), matched


def cap_text(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    return text[:max_chars] + f"\n[TRUNCATED_TO_{max_chars}_CHARS]"


def normalize_text(text: str, max_chars: int) -> tuple[str, bool]:
    redacted, changed = redact(text.strip())
    capped = cap_text(redacted, max_chars)
    return capped, changed or capped != redacted


def extract_text(value: Any, *, ignore_types: set[str] | None = None) -> str:
    """Extract human text from common Claude/Codex content shapes."""
    ignore_types = ignore_types or set()
    parts: list[str] = []

    def walk(node: Any) -> None:
        if node is None:
            return
        if isinstance(node, str):
            parts.append(node)
            return
        if isinstance(node, list):
            for item in node:
                walk(item)
            return
        if isinstance(node, dict):
            node_type = str(node.get("type", ""))
            if node_type in ignore_types:
                return
            if "text" in node and isinstance(node["text"], str):
                parts.append(node["text"])
                return
            if "content" in node:
                walk(node["content"])
                return
            if "message" in node:
                walk(node["message"])

    walk(value)
    return "\n".join(part.strip() for part in parts if part and part.strip()).strip()


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode=WAL")
    ensure_schema(conn)
    conn.commit()

def max_file_bytes(max_file_mb: float) -> int:
    return int(max_file_mb * 1024 * 1024)


def discover_files(
    root: Path,
    since_days: int,
    limit_files: int,
    max_file_mb: float,
    oversize_policy: str = "skip",
    *,
    known_files: dict[str, tuple[int, float]] | None = None,
) -> tuple[list[DiscoveredFile], int]:
    if not root.exists():
        return [], 0
    cutoff = datetime.now(timezone.utc) - timedelta(days=since_days)
    found: list[tuple[float, DiscoveredFile]] = []
    skipped_oversize = 0
    max_bytes = max_file_bytes(max_file_mb)
    for path in root.rglob("*.jsonl"):
        try:
            stat = path.stat()
        except OSError:
            continue
        modified = datetime.fromtimestamp(stat.st_mtime, timezone.utc)
        if known_files is not None:
            if known_files.get(str(path)) == (stat.st_size, stat.st_mtime):
                continue
        elif modified < cutoff:
            continue
        tail_window = False
        if stat.st_size > max_bytes:
            if oversize_policy == "tail-window":
                tail_window = True
            else:
                skipped_oversize += 1
                continue
        found.append((stat.st_mtime, DiscoveredFile(path=path, tail_window=tail_window)))
    if known_files is None:
        found.sort(reverse=True, key=lambda item: item[0])
    else:
        # Partial tails cannot monopolize the cap ahead of complete pending files.
        found.sort(key=lambda item: (item[1].tail_window, item[0]))
    if limit_files > 0:
        found = found[:limit_files]
    return [item for _, item in found], skipped_oversize


def tail_start_offset(path: Path, max_file_mb: float) -> int:
    try:
        size = path.stat().st_size
    except OSError:
        return 0
    max_bytes = max_file_bytes(max_file_mb)
    if size <= max_bytes:
        return 0
    return max(0, size - max_bytes)


def decode_source_line(raw_line: bytes) -> tuple[str, list[dict[str, Any]]]:
    """Decode once for parsing while retaining explicit corruption findings."""
    try:
        text = raw_line.decode("utf-8", errors="strict")
        findings = integrity_findings(text, field="source_line")
    except UnicodeDecodeError as exc:
        text = raw_line.decode("utf-8", errors="replace")
        findings = integrity_findings(text, field="source_line")
        findings.append(
            IntegrityFinding(
                finding_type="encoding_integrity",
                severity="high",
                disposition="quarantine",
                reason_code="invalid_utf8_source_bytes",
                field="source_line",
                evidence=f"byte_offset={exc.start}",
            )
        )
    return text, [finding.to_dict() for finding in findings]


def _leaf_scan_reason_code(value: Any) -> str | None:
    """Single-slot reason code (DEC-B17) for a parsed JSON value's string leaves.

    Scans with S1's string_leaves (iterative, depth cap 100). Precedence:
    NUL present -> "nul_byte_present"; C0/DEL-only -> "control_char_present";
    depth exceedance with no definite corruption seen -> "scan_depth_exceeded".
    Returns None when the value is clean. A definite corruption code wins over
    exceedance: the sentinel means the scan stopped early, and a NUL/control
    leaf already observed is the stronger evidence.
    """
    seen_control = False
    for _path, leaf in string_leaves(value):
        if leaf is SCAN_DEPTH_EXCEEDED:
            return "control_char_present" if seen_control else "scan_depth_exceeded"
        if "\x00" in leaf:
            return "nul_byte_present"
        if any(ch in CONTROL_CHARS for ch in leaf):
            seen_control = True
    return "control_char_present" if seen_control else None


def parse_jsonl(
    path: Path,
    start_offset: int = 0,
    findings: list[dict[str, Any]] | None = None,
) -> Iterable[tuple[int, dict[str, Any]]]:
    with path.open("rb") as handle:
        if start_offset > 0:
            handle.seek(start_offset)
            handle.readline()
        for line_no, raw_line in enumerate(handle, start=1):
            line, line_findings = decode_source_line(raw_line)
            if findings is not None:
                for finding in line_findings:
                    findings.append(finding | {"source_path": str(path), "source_line": line_no})
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if findings is not None:
                reason_code = _leaf_scan_reason_code(event)
                if reason_code is not None:
                    findings.append(
                        IntegrityFinding(
                            finding_type="encoding_integrity",
                            severity="high",
                            disposition="quarantine",
                            reason_code=reason_code,
                            field="source_line",
                        ).to_dict()
                        | {"source_path": str(path), "source_line": line_no}
                    )
            yield line_no, event


def parse_claude(
    path: Path,
    max_chars: int,
    start_offset: int = 0,
    findings: list[dict[str, Any]] | None = None,
) -> tuple[list[Turn], int]:
    turns: list[Turn] = []
    last_user: dict[str, Any] | None = None
    turn_index = 0
    parse_errors = 0
    project_hint = path.parent.name

    for line_no, event in parse_jsonl(path, start_offset=start_offset, findings=findings):
        try:
            if not isinstance(event, dict):
                parse_errors += 1
                continue
            event_type = event.get("type")
            raw_message = event.get("message")
            message: dict[str, Any] = raw_message if isinstance(raw_message, dict) else {}
            role = message.get("role")
            session_id = str(event.get("sessionId") or message.get("sessionId") or path.stem)
            timestamp = str(event.get("timestamp") or message.get("timestamp") or "")
            project = str(event.get("cwd") or event.get("project") or project_hint)
            event_id = str(event.get("uuid") or message.get("id") or f"{path.name}:{line_no}")

            if event_type == "user" or role == "user":
                text = extract_text(message.get("content", event.get("content")), ignore_types={"tool_result"})
                if text:
                    user_prompt, redacted = normalize_text(text, max_chars)
                    last_user = {
                        "line": line_no,
                        "id": event_id,
                        "session_id": session_id,
                        "timestamp": timestamp,
                        "project": project,
                        "text": user_prompt,
                        "redacted": redacted,
                    }
                continue

            if event_type == "assistant" or role == "assistant":
                text = extract_text(
                    message.get("content", event.get("content")),
                    ignore_types={"thinking", "tool_use", "tool_result"},
                )
                if text and last_user:
                    assistant_response, _redacted = normalize_text(text, max_chars)
                    # BUG2-fix: if the previous turn already belongs to this user prompt
                    # (tool-loop continuation), append instead of creating a duplicate turn.
                    if turns and turns[-1].source_user_id == str(last_user["id"]):
                        turns[-1].assistant_response += "\n" + assistant_response
                        turns[-1].source_line_end = line_no
                        turns[-1].source_assistant_id = event_id
                        turns[-1].assistant_timestamp = timestamp
                    else:
                        turn_index += 1
                        turns.append(
                            Turn(
                                writer="claude",
                                session_id=last_user["session_id"],
                                project=last_user["project"],
                                source_path=str(path),
                                source_line_start=int(last_user["line"]),
                                source_line_end=line_no,
                                source_user_id=str(last_user["id"]),
                                source_assistant_id=event_id,
                                turn_index=turn_index,
                                user_timestamp=str(last_user["timestamp"]),
                                assistant_timestamp=timestamp,
                                user_prompt=last_user["text"],
                                assistant_response=assistant_response,
                            )
                        )
                    # Do NOT clear last_user here â€” tool_result events (which arrive as
                    # role=user with type=tool_result) are filtered out by extract_text's
                    # ignore_types, so last_user survives until the next genuine user turn.
        except Exception:
            parse_errors += 1
    return turns, parse_errors


def codex_session_id(event: dict[str, Any], fallback: str) -> str:
    meta = event.get("session_meta")
    if isinstance(meta, dict):
        payload = meta.get("payload")
        if isinstance(payload, dict):
            return str(payload.get("id") or payload.get("session_id") or fallback)
    payload = event.get("payload")
    if isinstance(payload, dict):
        return str(payload.get("session_id") or fallback)
    return fallback


def codex_project(event: dict[str, Any], fallback: str) -> str:
    meta = event.get("session_meta")
    if isinstance(meta, dict):
        payload = meta.get("payload")
        if isinstance(payload, dict):
            return str(payload.get("cwd") or payload.get("workdir") or fallback)
    payload = event.get("payload")
    if isinstance(payload, dict):
        return str(payload.get("cwd") or payload.get("workdir") or payload.get("project") or fallback)
    return fallback


def parse_codex(
    path: Path,
    max_chars: int,
    start_offset: int = 0,
    findings: list[dict[str, Any]] | None = None,
) -> tuple[list[Turn], int]:
    turns: list[Turn] = []
    last_user: dict[str, Any] | None = None
    turn_index = 0
    parse_errors = 0
    fallback_session = path.stem
    fallback_project = str(path.parent)

    for line_no, event in parse_jsonl(path, start_offset=start_offset, findings=findings):
        try:
            if not isinstance(event, dict):
                parse_errors += 1
                continue
            event_type = event.get("type")
            raw_payload = event.get("payload")
            payload: dict[str, Any] = raw_payload if isinstance(raw_payload, dict) else {}
            role = payload.get("role")
            session_id = codex_session_id(event, fallback_session)
            project = codex_project(event, fallback_project)
            timestamp = str(event.get("timestamp") or payload.get("timestamp") or "")
            event_id = str(payload.get("id") or payload.get("item_id") or f"{path.name}:{line_no}")

            if event_type == "response_item" and role == "user":
                text = extract_text(payload.get("content"), ignore_types={"tool_result", "function_call_output"})
                if text:
                    user_prompt, redacted = normalize_text(text, max_chars)
                    last_user = {
                        "line": line_no,
                        "id": event_id,
                        "session_id": session_id,
                        "timestamp": timestamp,
                        "project": project,
                        "text": user_prompt,
                        "redacted": redacted,
                    }
                continue

            assistant_text = ""
            if event_type == "response_item" and role == "assistant":
                assistant_text = extract_text(
                    payload.get("content"),
                    ignore_types={"reasoning", "encrypted_reasoning", "function_call", "function_call_output"},
                )
            elif event_type == "event_msg" and payload.get("type") == "agent_message":
                assistant_text = str(payload.get("message") or payload.get("text") or "")

            if assistant_text and last_user:
                assistant_response, _redacted = normalize_text(assistant_text, max_chars)
                # BUG2-fix: if the previous turn already belongs to this user prompt
                # (tool-loop continuation), append instead of creating a duplicate turn.
                if turns and turns[-1].source_user_id == str(last_user["id"]):
                    turns[-1].assistant_response += "\n" + assistant_response
                    turns[-1].source_line_end = line_no
                    turns[-1].source_assistant_id = event_id
                    turns[-1].assistant_timestamp = timestamp
                else:
                    turn_index += 1
                    turns.append(
                        Turn(
                            writer="codex",
                            session_id=last_user["session_id"],
                            project=last_user["project"],
                            source_path=str(path),
                            source_line_start=int(last_user["line"]),
                            source_line_end=line_no,
                            source_user_id=str(last_user["id"]),
                            source_assistant_id=event_id,
                            turn_index=turn_index,
                            user_timestamp=str(last_user["timestamp"]),
                            assistant_timestamp=timestamp,
                            user_prompt=last_user["text"],
                            assistant_response=assistant_response,
                        )
                    )
                # Do NOT clear last_user here â€” function_call_output events (which arrive as
                # role=user with type=function_call_output) are filtered out by extract_text's
                # ignore_types, so last_user survives until the next genuine user turn.
        except Exception:
            parse_errors += 1
    return turns, parse_errors


def content_hash(turn: Turn) -> str:
    payload = "|".join(
        [
            turn.writer,
            turn.session_id,
            turn.source_user_id,
            turn.source_assistant_id,
            sha256_text(turn.user_prompt),
            sha256_text(turn.assistant_response),
        ]
    )
    return sha256_text(payload)


def _reuse_existing_turn(conn: sqlite3.Connection, combined_hash: str, turn: Turn, zone: str) -> bool:
    """Reuse raw_turns.id for UNIQUE content_hash. Undelete if tombstoned.

    PLAN 2.7.1: IntegrityError already skipped a live duplicate. A tombstoned
    same-hash row must come back (file reappeared) without a second INSERT.
    zone_index is rebuilt because soft_delete_subtree deletes it.
    """
    row = conn.execute(
        "SELECT id, deleted_at FROM raw_turns WHERE content_hash=?",
        (combined_hash,),
    ).fetchone()
    if not row:
        return False
    raw_turn_id = int(row[0])
    if row[1] not in (None, ""):
        conn.execute(
            "UPDATE raw_turns SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL WHERE id=?",
            (raw_turn_id,),
        )
    conn.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (raw_turn_id,))
    conn.execute(
        "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?)",
        (raw_turn_id, zone, turn.writer if zone == "Z1" else None, utc_now()),
    )
    return True


def insert_turn(conn: sqlite3.Connection, turn: Turn) -> bool:
    prompt_hash = sha256_text(turn.user_prompt)
    response_hash = sha256_text(turn.assistant_response)
    combined_hash = content_hash(turn)
    # Zone at capture (Anh 13-07 RC1 fix): claude/codex sessions belong in Z1.
    # insert_turn previously omitted zone/source_type, so raw_turns took the
    # column DEFAULT 'Z3'/'manual'; ensure_api_tables' backfill else-branch only
    # healed zone='' (never 'Z3'), so every new session stayed stuck in Z3.
    _zone = "Z1" if turn.writer in ("claude", "codex") else "Z3"
    _stype = "session" if turn.writer in ("claude", "codex") else "manual"
    if _reuse_existing_turn(conn, combined_hash, turn, _zone):
        return False
    try:
        cursor = conn.execute(
            """
            INSERT INTO raw_turns(
                writer, session_id, project, source_path, source_line_start, source_line_end,
                source_user_id, source_assistant_id, turn_index, user_timestamp, assistant_timestamp,
                user_prompt, assistant_response, prompt_sha256, response_sha256, content_hash,
                redacted, status, created_at, zone, source_type
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'captured', ?, ?, ?)
            """,
            (
                turn.writer,
                turn.session_id,
                turn.project,
                turn.source_path,
                turn.source_line_start,
                turn.source_line_end,
                turn.source_user_id,
                turn.source_assistant_id,
                turn.turn_index,
                turn.user_timestamp,
                turn.assistant_timestamp,
                turn.user_prompt,
                turn.assistant_response,
                prompt_hash,
                response_hash,
                combined_hash,
                1 if "[REDACTED_SECRET]" in turn.user_prompt or "[REDACTED_SECRET]" in turn.assistant_response else 0,
                utc_now(),
                _zone,
                _stype,
            ),
        )
        if cursor.lastrowid is None:
            raise RuntimeError("raw_turns insert returned no lastrowid")
        raw_turn_id = int(cursor.lastrowid)
        conn.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (raw_turn_id,))
        conn.execute(
            "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?)",
            (raw_turn_id, _zone, turn.writer if _zone == "Z1" else None, utc_now()),
        )
        return True
    except sqlite3.IntegrityError:
        _reuse_existing_turn(conn, combined_hash, turn, _zone)
        return False


def update_file_state(conn: sqlite3.Connection, path: Path, writer: str, line_count: int,
                      *, stat: os.stat_result | None = None) -> None:
    stat = stat if stat is not None else path.stat()
    conn.execute(
        """
        INSERT INTO file_state(path, writer, size, mtime_epoch, line_count, last_seen_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(path) DO UPDATE SET
            writer=excluded.writer,
            size=excluded.size,
            mtime_epoch=excluded.mtime_epoch,
            line_count=excluded.line_count,
            last_seen_at=excluded.last_seen_at
        """,
        (str(path), writer, stat.st_size, stat.st_mtime, line_count, utc_now()),
    )


def prune_stale_turns(conn: sqlite3.Connection, source_path: str, live_hashes: set[str]) -> int:
    """Soft-delete stale captured turns through the canonical lineage primitive."""
    if not live_hashes:
        return 0
    placeholders = ",".join("?" * len(live_hashes))
    stale_ids = [int(row[0]) for row in conn.execute(
        f"SELECT id FROM raw_turns WHERE source_path=? AND deleted_at IS NULL "
        f"AND content_hash NOT IN ({placeholders})",
        [source_path, *live_hashes],
    )]
    if stale_ids:
        soft_delete_subtree(conn, raw_turn_ids=stale_ids, actor="capture_watcher", reason="stale_turn_pruned (file changed/truncated)")
    return len(stale_ids)

def scan_writer(writer: str, root: Path, args: argparse.Namespace, conn: sqlite3.Connection | None) -> dict[str, Any]:
    # Per-source durable watermarks survive arbitrarily long writer deferrals.
    # Unseen/changed files stay eligible regardless of the rolling time window.
    known_files = None if conn is None else {
        str(path): (int(size), float(mtime))
        for path, size, mtime in conn.execute(
            "SELECT path,size,mtime_epoch FROM file_state WHERE writer=?", (writer,)
        )
    }
    files, skipped_oversize = discover_files(
        root,
        args.since_days,
        args.limit_files if conn is None else 0,
        args.max_file_mb,
        args.oversize_policy,
        known_files=known_files,
    )
    summary = {
        "files_seen": len(files),
        "files_scanned": 0,
        "turns_found": 0,
        "turns_inserted": 0,
        "skipped_existing": 0,
        "skipped_oversize": skipped_oversize,
        "tail_windowed_files": 0,
        "parse_errors": 0,
        "integrity_findings": [],
        "integrity_quarantined": 0,
        "oversize_policy": args.oversize_policy,
    }
    parser = parse_claude if writer == "claude" else parse_codex
    completed_files = 0
    for item in files:
        if conn is not None and args.limit_files > 0 and completed_files >= args.limit_files:
            break
        path = item.path
        before = path.stat()
        start_offset = tail_start_offset(path, args.max_file_mb) if item.tail_window else 0
        if item.tail_window:
            summary["tail_windowed_files"] += 1
        file_findings: list[dict[str, Any]] = []
        turns, errors = parser(
            path,
            args.max_text_chars,
            start_offset=start_offset,
            findings=file_findings,
        )
        summary["files_scanned"] += 1
        summary["turns_found"] += len(turns)
        summary["parse_errors"] += errors
        summary["integrity_findings"].extend(file_findings)
        summary["integrity_quarantined"] += sum(
            1 for finding in file_findings if finding.get("disposition") == "quarantine"
        )
        line_count = 0
        try:
            with path.open("r", encoding="utf-8", errors="replace") as handle:
                line_count = sum(1 for _ in handle)
        except OSError:
            pass
        after = path.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            summary.setdefault("files_changed_during_scan", 0)
            summary["files_changed_during_scan"] += 1
            continue
        # Errors are not successful watermarks, and incomplete scans cannot prune.
        if errors or any(f.get("disposition") == "quarantine" for f in file_findings):
            continue
        if conn is not None:
            live_hashes = set()
            for turn in turns:
                if insert_turn(conn, turn):
                    summary["turns_inserted"] += 1
                else:
                    summary["skipped_existing"] += 1
                live_hashes.add(content_hash(turn))
            # A tail window is partial: it must not acknowledge the unseen prefix.
            if not item.tail_window:
                update_file_state(conn, path, writer, line_count, stat=before)
            # Feature 1: prune stale turns (file changed/truncated â€” old hashes not in live set)
            # --skip-prune: disable stale pruning (keep ingested turns even if source file rotates)
            # BUG1-fix: NEVER prune from a tail-window scan â€” live_hashes only covers the
            # tail portion, so every turn before the window would be falsely marked stale.
            if not getattr(args, "skip_prune", False) and not item.tail_window:
                pruned = prune_stale_turns(conn, str(path), live_hashes)
                if pruned:
                    summary.setdefault("stale_pruned", 0)
                    summary["stale_pruned"] += pruned
            conn.commit()
            completed_files += 1
    return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Capture Claude/Codex assistant responses into librarian.db")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--claude-root", type=Path, default=DEFAULT_CLAUDE_ROOT)
    parser.add_argument("--codex-root", type=Path, default=DEFAULT_CODEX_ROOT)
    parser.add_argument("--writer", choices=["both", "claude", "codex"], default="both")
    parser.add_argument("--since-days", type=int, default=10)
    parser.add_argument("--limit-files", type=int, default=50, help="0 means no limit per writer")
    parser.add_argument("--max-file-mb", type=float, default=100.0)
    parser.add_argument("--oversize-policy", choices=["skip", "tail-window"], default="skip")
    parser.add_argument("--max-text-chars", type=int, default=50000)
    parser.add_argument("--skip-prune", action="store_true",
                        help="Disable stale turn pruning (keep ingested turns even if source file rotates)")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    writers = ["claude", "codex"] if args.writer == "both" else [args.writer]
    if any(writer not in ALLOWED_WRITERS for writer in writers):
        print("Refusing writer outside whitelist", file=sys.stderr)
        return 2

    conn: sqlite3.Connection | None = None
    if not args.dry_run:
        # F022: never run two capture instances concurrently (scheduled task
        # overlap amplified DB lock contention).
        from clm_lib.disk_pressure import writer_admission_decision
        from clm_lib.runlock import acquire_singleton_lock, foreign_writer_running
        admission = writer_admission_decision("capture", args.db)
        if admission.get("defer"):
            print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                              "runner": "capture", "reason": admission["reason"],
                              "admission": admission}, ensure_ascii=False))
            return 0
        if acquire_singleton_lock("capture") is None:
            print(json.dumps({"ok": True, "skipped_overlap": True, "runner": "capture"}))
            return 0
        # Fix-R 2026-08-21 (Anh: chi chay tuan tu, 1 step moi luc): khoa self-name
        # chi chan ban sao CUA CHINH MINH. qnight phase (metadata/dedup/purge/
        # embed/rerank) va folder_watcher dung he khoa khac -> capture van cat
        # ngang giua phase va gay "database is locked". foreign_writer_running()
        # quet CA HAI he khoa. Bo qua lan nay la an toan: capture idempotent theo
        # file_state, chu ky sau se bat lai.
        _busy = foreign_writer_running("capture")
        if _busy is not None:
            print(json.dumps({"ok": True, "skipped_overlap": True,
                              "runner": "capture", "busy": _busy}))
            return 0
        args.db.parent.mkdir(parents=True, exist_ok=True)
        from clm_lib.writer_admission import connect_writer
        conn = connect_writer(str(args.db), timeout=60, writer="capture")
        # F021/F026: standardized writer settings
        conn.execute("PRAGMA busy_timeout=60000")
        # Fix-S 2026-08-21: default la FULL -> fsync moi commit xuong HDD D:, giu
        # write-lock lau hon busy_timeout. Xem clm_lib/store.py._SYNC_MODE.
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        init_db(conn)

    roots = {"claude": args.claude_root, "codex": args.codex_root}
    result = {"db": str(args.db), "dry_run": args.dry_run, "writers": {}}
    try:
        for writer in writers:
            result["writers"][writer] = scan_writer(writer, roots[writer], args, conn)
    finally:
        if conn is not None:
            # F021 (Cozo verify 11-07): SQLite auto-checkpoint is PASSIVE and
            # keeps losing to concurrent readers, so the WAL regrew to 150MB.
            # One TRUNCATE per scheduled run keeps it bounded.
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.OperationalError:
                pass
            conn.close()

    # Compact + bounded stdout: this runner's stdout is appended verbatim to
    # logs/librarian-capture.log every 5 minutes, and dumping every integrity
    # finding pretty-printed grew that log to 145MB / 3.6M lines. Print one compact
    # line and cap the findings to a preview + total count (findings are not parsed
    # from stdout by any caller; the full set is handled inside the pipeline).
    _printed = dict(result)
    _fnd = _printed.get("integrity_findings")
    if isinstance(_fnd, list) and len(_fnd) > 20:
        _printed["integrity_findings"] = _fnd[:20]
        _printed["integrity_findings_total"] = len(_fnd)
    print(json.dumps(_printed, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
