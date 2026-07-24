#!/usr/bin/env python3
"""Distill captured Claude/Codex turns into searchable local RAG chunks.

This is deliberately deterministic/extractive. It does not call an LLM and it
does not modify claude-mem.db. It reads librarian.db raw_turns, writes
distilled_points, then mirrors those points into an FTS5-backed rag_chunks index.
"""

from __future__ import annotations

import io
import argparse
import json
import math
import os
import re
import sqlite3
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from clm_text_integrity import validate_text_integrity
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")


DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem"))) / "librarian.db"
MAX_POINT_CHARS = 700
MIN_POINT_CHARS = 24
DEFAULT_WRITERS = ("claude", "codex", "A")  # +A: distill memory do [A] orchestrator capture (P0 bridge)

# STT-29: sentence terminators now cover Vietnamese/CJK/fullwidth punctuation,
# the ellipsis, and the semicolon — not just ASCII . ! ? and the CJK full stop.
SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?;。．！？；…])\s+")

# STT-44: align distill's FTS query tokenizer EXACTLY with the API's fts_query /
# important_query_terms charset (clm_librarian_api: r"[\w./:+@#%\\-]+") so a query
# tokenizes the same whether it hits the API or the distill CLI. Keep this literal
# identical to API_TOKEN_CHARSET below; the regression test asserts they agree.
API_TOKEN_CHARSET = r"[\w./:+@#%\\-]+"
SEARCH_TOKEN_RE = re.compile(API_TOKEN_CHARSET, re.UNICODE)

# ── A_Q Phase 4 Step 19 mirror: BM25 weights + quote-homoglyph strip ───────
# Keep in sync with clm_librarian_api.py (same env vars, same defaults).
_FTS_QUOTE_HOMOGLYPHS = dict.fromkeys(
    map(ord, '\u0022\u201c\u201d\u201e\u201f\uff02\u2032\u2033\u00ab\u00bb'), None)
def _env_float(name: str, default: str, min_value: float = None) -> float:
    """Safe env float parse (P4 SUSPECT-1 mirror) — malformed values fall back.
    P4 verify fix (STT-2/3/12 mirror): reject negative / non-finite + log fallback."""
    try:
        v = float(os.environ.get(name, default))
    except ValueError:
        sys.stderr.write(f"[clm_librarian_distill] env_parse_fallback name={name} default={default} (ValueError)\n")
        return float(default)
    if not math.isfinite(v) or (min_value is not None and v < min_value):
        sys.stderr.write(f"[clm_librarian_distill] env_parse_fallback name={name} default={default} (invalid value {v!r})\n")
        return float(default)
    return v


# P4 verify fix: weights must be non-negative (STT-2/3 mirror).
BM25_WEIGHT_CHUNK_TEXT = _env_float("CLM_BM25_W_CHUNK_TEXT", "2.0", min_value=0.0)
BM25_WEIGHT_SUBJECT = _env_float("CLM_BM25_W_SUBJECT", "3.0", min_value=0.0)
BM25_WEIGHT_SUBTOPIC = _env_float("CLM_BM25_W_SUBTOPIC", "1.5", min_value=0.0)
BM25_WEIGHT_TAGS = _env_float("CLM_BM25_W_TAGS", "0.5", min_value=0.0)


def _split_camel_terms(terms: list[str]) -> list[str]:
    """A_Q P4 Step 19 mirror of clm_librarian_api._split_camel_terms (BUG-2)."""
    extra: list[str] = []
    for term in terms:
        parts = re.findall(r"[A-Z]{2,}(?=[A-Z][a-z]|\b)|[A-Z]?[a-z]{2,}|[0-9]{2,}", term)
        if len(parts) >= 2:
            extra.extend(part for part in parts if len(part) >= 3)
    return extra


def get_writers() -> tuple[str, ...]:
    """STT-39: writer whitelist is configurable via CLM_DISTILL_WRITERS
    (comma-separated). Falls back to the historical default claude/codex."""
    raw = os.environ.get("CLM_DISTILL_WRITERS", "")
    writers = tuple(w.strip() for w in raw.split(",") if w.strip())
    return writers or DEFAULT_WRITERS

SUBJECT_RULES: list[tuple[str, list[str]]] = [
    ("clau-mem/librarian", ["clau-mem", "claude-mem", "librarian", "memory", "rag", "vector", "chroma"]),
    ("assistant-response-capture", ["assistant response", "raw_turns", "librarian.db", "capture", "jsonl"]),
    ("[A]/council", ["council", "ope", "comc", "hermc", "clauc", "project-orchestrator", "[a]", "8083"]),
    ("workflow-loop-guardrails", ["workflow", "loop", "brainstorm", "breakdown", "verify", "guardrail", "behavior"]),
    ("rawcut", ["rawcut", "raw cut", "video", "media bot"]),
    ("mcp-config", ["mcp", "query-only", "commandcode", "opencode", "hermes", "cline"]),
    ("frontend/design", ["frontend", "design", "ui", "ux", "taste", "component"]),
    ("bugfix/debug", ["bug", "fix", "error", "exception", "traceback", "regression", "failure"]),
]

STOPWORDS = {
    "the", "and", "for", "with", "this", "that", "from", "into", "trong", "cua", "cho",
    "anh", "codo", "claude", "codex", "assistant", "response", "user", "prompt",
}

# STT-5: dropped bare ascii-folded forms (me/dien/chui/tuc) that collide with
# common English ("me") and innocent Vietnamese ("diện","chùi","túc"). Real
# frustration guardrail preserved via accented forms + unambiguous profanity.
ANGER_PATTERNS = [
    r"\bbuc\b", r"\bbực\b", r"\bđiên\b", r"\bchửi\b",
    r"\bmẹ\b", r"\bfuck\b", r"\bshit\b", r"\bwtf\b", r"\bdamn\b",
    r"\bbitch\b", r"\bngu\b", r"\btức\b", r"\bpissed\b",
]


@dataclass
class RawTurn:
    id: int
    writer: str
    session_id: str
    project: str
    source_path: str
    source_line_start: int
    source_line_end: int
    assistant_timestamp: str
    user_prompt: str
    assistant_response: str


@dataclass
class Point:
    subject: str
    subtopic: str
    point: str
    confidence: float
    evidence_snippet: str
    tags: list[str]
    token_estimate: int


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def clean_space(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def compact(text: str, limit: int) -> str:
    text = clean_space(text)
    if len(text) <= limit:
        return text
    cut = text[:limit].rsplit(" ", 1)[0].rstrip()
    return cut + " ..."


def estimate_tokens(text: str) -> int:
    return max(1, int(len(text) / 4))


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA foreign_keys = ON")  # STT-34: enforce declared FKs
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS rag_chunks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            point_id INTEGER NOT NULL UNIQUE,
            raw_turn_id INTEGER NOT NULL,
            writer TEXT NOT NULL,
            session_id TEXT NOT NULL,
            project TEXT,
            subject TEXT NOT NULL,
            subtopic TEXT,
            chunk_text TEXT NOT NULL,
            tags_json TEXT NOT NULL,
            source_path TEXT NOT NULL,
            source_line_start INTEGER NOT NULL,
            source_line_end INTEGER NOT NULL,
            token_estimate INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(point_id) REFERENCES distilled_points(id),
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
        CREATE VIRTUAL TABLE IF NOT EXISTS rag_chunks_fts USING fts5(
            chunk_text,
            subject,
            subtopic,
            tags,
            tokenize='unicode61 remove_diacritics 2'
        );
        CREATE TABLE IF NOT EXISTS distill_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            raw_seen INTEGER NOT NULL DEFAULT 0,
            points_created INTEGER NOT NULL DEFAULT 0,
            chunks_indexed INTEGER NOT NULL DEFAULT 0,
            skipped INTEGER NOT NULL DEFAULT 0,
            mode TEXT NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_distilled_points_unique
            ON distilled_points(raw_turn_id, point);
        CREATE INDEX IF NOT EXISTS idx_rag_chunks_subject ON rag_chunks(subject);
        CREATE INDEX IF NOT EXISTS idx_rag_chunks_project ON rag_chunks(project);
        """
    )
    ensure_column(conn, "distilled_points", "observation_count", "INTEGER NOT NULL DEFAULT 1")
    ensure_column(conn, "distilled_points", "session_ids", "TEXT NOT NULL DEFAULT '[]'")
    ensure_column(conn, "distilled_points", "last_seen", "TEXT")
    ensure_column(conn, "distilled_points", "tags", "TEXT NOT NULL DEFAULT '[]'")
    ensure_column(conn, "distilled_points", "mood", "TEXT NOT NULL DEFAULT 'neutral'")
    ensure_column(conn, "distilled_points", "priority", "INTEGER NOT NULL DEFAULT 1")
    ensure_column(conn, "rag_chunks", "deleted_at", "TEXT")
    ensure_column(conn, "rag_chunks", "deleted_by", "TEXT")
    ensure_column(conn, "rag_chunks", "deleted_reason", "TEXT")
    repair_fts(conn)
    conn.commit()


def ensure_column(conn: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in columns:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def has_qwen_gate_columns(conn: sqlite3.Connection) -> bool:
    cols = table_columns(conn, "distilled_points")
    needed = {"qwen_verify_status", "vector_eligible", "verify_source", "qwen_score", "qwen_scored_at", "migration_batch_id"}
    return needed.issubset(cols)


def repair_fts(conn: sqlite3.Connection) -> None:
    """Rebuild FTS whenever it diverges from the live rag_chunks projection."""
    try:
        conn.execute("SELECT rowid FROM rag_chunks_fts LIMIT 1").fetchall()
    except sqlite3.OperationalError:
        conn.execute("DROP TABLE IF EXISTS rag_chunks_fts")
        conn.execute(
            """
            CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(
                chunk_text,
                subject,
                subtopic,
                tags,
                tokenize='unicode61 remove_diacritics 2'
            )
            """
        )

    live_where = "COALESCE(deleted_at, '') = ''" if "deleted_at" in table_columns(conn, "rag_chunks") else "1=1"
    count = conn.execute("SELECT count(*) FROM rag_chunks_fts").fetchone()[0]
    chunk_count = conn.execute(f"SELECT count(*) FROM rag_chunks WHERE {live_where}").fetchone()[0]
    stale_count = conn.execute(
        f"SELECT count(*) FROM rag_chunks_fts f "
        f"LEFT JOIN rag_chunks r ON r.id=f.rowid "
        f"WHERE r.id IS NULL OR NOT ({live_where})"
    ).fetchone()[0]
    if count != chunk_count or stale_count:
        conn.execute("DELETE FROM rag_chunks_fts")
        rows = conn.execute(
            f"SELECT id, chunk_text, subject, COALESCE(subtopic, ''), tags_json "
            f"FROM rag_chunks WHERE {live_where} ORDER BY id"
        ).fetchall()
        for row in rows:
            conn.execute(
                "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) VALUES (?, ?, ?, ?, ?)",
                (row[0], row[1], row[2], row[3], row[4]),
            )


def load_raw_turns(conn: sqlite3.Connection, limit: int, include_distilled: bool) -> list[RawTurn]:
    writers = get_writers()
    placeholders = ",".join("?" for _ in writers)
    has_zone = "zone" in table_columns(conn, "raw_turns")
    where = f"rt.writer IN ({placeholders})"
    if not include_distilled:
        # Requeue legacy/orphan rows whose status was marked distilled even though
        # no live point exists. Restrict this recovery path to Z4: other zones have
        # historical extractive points that may be soft-deleted intentionally.
        dp_live = ""
        if "deleted_at" in table_columns(conn, "distilled_points"):
            dp_live = " AND COALESCE(dp.deleted_at, '') = ''"
        orphan_scope = "rt.zone = 'Z4' AND " if has_zone else ""
        where += (
            " AND (rt.status = 'captured' OR (rt.status = 'distilled' AND "
            + orphan_scope
            + "NOT EXISTS (SELECT 1 FROM distilled_points dp WHERE dp.raw_turn_id = rt.id"
            + dp_live
            + ")))"
        )
    zone_priority = "CASE WHEN rt.zone = 'Z4' THEN 0 ELSE 1 END, " if has_zone else ""
    sql = f"""
        SELECT rt.id, rt.writer, rt.session_id, COALESCE(rt.project, ''), rt.source_path,
               rt.source_line_start, rt.source_line_end, COALESCE(rt.assistant_timestamp, ''),
               rt.user_prompt, rt.assistant_response
        FROM raw_turns rt
        WHERE {where}
        ORDER BY {zone_priority}rt.id ASC
        LIMIT ?
    """
    rows = conn.execute(sql, (*writers, limit)).fetchall()
    return [RawTurn(*row) for row in rows]


def detect_subject(text: str) -> str:
    lower = text.lower()
    scores: list[tuple[int, str]] = []
    for subject, needles in SUBJECT_RULES:
        score = sum(1 for needle in needles if needle in lower)
        if score:
            scores.append((score, subject))
    if not scores:
        return "general-session-memory"
    scores.sort(reverse=True)
    return scores[0][1]


def extract_tags(text: str, subject: str) -> list[str]:
    lower = text.lower()
    tags = {subject}
    for rule_subject, needles in SUBJECT_RULES:
        for needle in needles:
            if needle in lower:
                tags.add(needle.replace(" ", "-"))
                tags.add(rule_subject)
    # STT-43: Unicode-aware so Vietnamese words starting with accented letters
    # (e.g. "ổn", "ưu", "ánh") are extracted, not just ASCII a-z. First char must
    # be a letter (not digit/underscore); STOPWORDS filtering below is unchanged.
    words = re.findall(r"[^\W\d_][\w-]{3,}", lower, flags=re.UNICODE)
    for word in words:
        if word not in STOPWORDS and len(tags) < 14:
            tags.add(word)
    if detect_mood(text) == "angry":
        tags.add("mood:angry")
        tags.add("behavioral_flag")
    return sorted(tags)[:16]


def detect_mood(text: str) -> str:
    lower = text.lower()
    for pattern in ANGER_PATTERNS:
        if re.search(pattern, lower):
            return "angry"
    return "neutral"


def candidate_lines(response: str) -> list[str]:
    lines: list[str] = []
    for raw_line in response.splitlines():
        line = raw_line.strip(" \t-*0123456789.)[]")
        line = clean_space(line)
        if 1 <= len(line) <= MAX_POINT_CHARS:
            lines.append(line)
    if lines:
        return lines

    sentences = SENTENCE_SPLIT_RE.split(clean_space(response))
    return [sentence for sentence in sentences if 1 <= len(sentence) <= MAX_POINT_CHARS]


def score_line(line: str) -> int:
    lower = line.lower()
    score = 0
    high_signal = [
        "đã", "cần", "nên", "không", "done", "need", "can", "xong",
        "must", "should", "created", "updated", "fixed", "verified",
        "risk", "schema", "index", "query", "guardrail", "workflow",
        "rag", "capture", "distill", "error", "fail",
    ]
    score += sum(2 for token in high_signal if token in lower)
    if detect_mood(line) == "angry":
        score += 4
    if ":" in line:
        score += 1
    if re.search(r"\b(c:\\|\.db|\.py|\.json|http://|https://|8083|8085)\b", lower):
        score += 2
    if len(line) > 180:
        score += 1
    return score


def distill_turn(turn: RawTurn, max_points_per_turn: int) -> list[Point]:
    combined = f"{turn.user_prompt}\n{turn.assistant_response}"
    subject = detect_subject(combined)
    subtopic = compact(turn.user_prompt, 120)
    tags = extract_tags(combined, subject)
    lines = candidate_lines(turn.assistant_response)
    ranked = sorted(enumerate(lines), key=lambda item: (score_line(item[1]), -item[0]), reverse=True)

    points: list[Point] = []
    seen: set[str] = set()
    for _idx, line in ranked:
        point_text = compact(line, MAX_POINT_CHARS)
        key = point_text.lower()
        if key in seen:
            continue
        seen.add(key)
        confidence = 0.72 if score_line(line) >= 3 else 0.58
        evidence = compact(line, 260)
        points.append(
            Point(
                subject=subject,
                subtopic=subtopic,
                point=point_text,
                confidence=confidence,
                evidence_snippet=evidence,
                tags=tags,
                token_estimate=estimate_tokens(point_text) + estimate_tokens(subtopic),
            )
        )
        if len(points) >= max_points_per_turn:
            break

    if not points:
        line = compact(turn.assistant_response or turn.user_prompt, MAX_POINT_CHARS)
        points.append(
            Point(
                subject=subject,
                subtopic=subtopic,
                point=line,
                confidence=0.5,
                evidence_snippet=compact(line, 260),
                tags=tags,
                token_estimate=estimate_tokens(line) + estimate_tokens(subtopic),
            )
        )
    return points


def insert_point(conn: sqlite3.Connection, turn: RawTurn, point: Point) -> int | None:
    verify_status = "ok" if point.confidence >= 0.58 else "suspect"
    tags_json = json.dumps(point.tags, ensure_ascii=False)
    session_ids = json.dumps([turn.session_id], ensure_ascii=False)
    mood = "angry" if "mood:angry" in point.tags else "neutral"
    priority = 10 if mood == "angry" else 1
    qwen_gate = has_qwen_gate_columns(conn)
    try:
        if qwen_gate:
            cur = conn.execute(
                """
                INSERT INTO distilled_points(
                    raw_turn_id, subject, subtopic, point, point_type, confidence,
                    evidence_snippet, verify_status, rag_indexed, created_at,
                    observation_count, session_ids, last_seen, tags, mood, priority,
                    qwen_verify_status, vector_eligible, verify_source, qwen_score,
                    qwen_scored_at, migration_batch_id
                ) VALUES (?, ?, ?, ?, 'extractive', ?, ?, ?, 0, ?, 1, ?, ?, ?, ?, ?,
                    NULL, 0, 'legacy_heuristic', NULL, NULL, 'predevine_v0')
                """,
                (
                    turn.id,
                    point.subject,
                    point.subtopic,
                    point.point,
                    point.confidence,
                    point.evidence_snippet,
                    verify_status,
                    utc_now(),
                    session_ids,
                    turn.assistant_timestamp or utc_now(),
                    tags_json,
                    mood,
                    priority,
                ),
            )
        else:
            cur = conn.execute(
                """
                INSERT INTO distilled_points(
                    raw_turn_id, subject, subtopic, point, point_type, confidence,
                    evidence_snippet, verify_status, rag_indexed, created_at,
                    observation_count, session_ids, last_seen, tags, mood, priority
                ) VALUES (?, ?, ?, ?, 'extractive', ?, ?, ?, 0, ?, 1, ?, ?, ?, ?, ?)
                """,
                (
                    turn.id,
                    point.subject,
                    point.subtopic,
                    point.point,
                    point.confidence,
                    point.evidence_snippet,
                    verify_status,
                    utc_now(),
                    session_ids,
                    turn.assistant_timestamp or utc_now(),
                    tags_json,
                    mood,
                    priority,
                ),
            )
        return int(cur.lastrowid)
    except sqlite3.IntegrityError:
        row = conn.execute(
            "SELECT id, deleted_at FROM distilled_points WHERE raw_turn_id = ? AND point = ?",
            (turn.id, point.point),
        ).fetchone()
        if not row:
            return None
        point_id = int(row[0])
        if len(row) > 1 and row[1] not in (None, ""):
            conn.execute(
                "UPDATE distilled_points SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                "WHERE id=?",
                (point_id,),
            )
        return point_id


def build_chunk_text(turn: RawTurn, point: Point) -> str:
    chunk_text = "\n".join(
        [
            f"Memory point: {point.point}",
            f"Evidence: {point.evidence_snippet}",
            f"Subject: {point.subject}",
            f"Subtopic: {point.subtopic}",
            f"Writer: {turn.writer}",
            f"Project: {turn.project}",
            f"User intent: {compact(turn.user_prompt, 420)}",
        ]
    )
    integrity = validate_text_integrity(chunk_text)
    if not integrity.ok:
        raise ValueError(f"chunk_text integrity failed: {','.join(integrity.issues)}")
    return chunk_text


def index_chunk(conn: sqlite3.Connection, turn: RawTurn, point_id: int, point: Point) -> bool:
    qwen_gate = has_qwen_gate_columns(conn)
    if qwen_gate:
        status = conn.execute(
            """
            SELECT verify_status, qwen_verify_status
            FROM distilled_points
            WHERE id = ?
            """,
            (point_id,),
        ).fetchone()
    else:
        status = conn.execute(
            "SELECT verify_status FROM distilled_points WHERE id = ?",
            (point_id,),
        ).fetchone()
    if not status:
        return False
    if qwen_gate:
        if status[1] in {"rejected", "quarantine"}:
            return False
    elif status[0] != "ok":
        return False
    try:
        chunk_text = build_chunk_text(turn, point)
    except ValueError:
        return False
    tags_json = json.dumps(point.tags, ensure_ascii=False)
    # STT-41: rag_chunks row, its FTS mirror, and the rag_indexed flag must move
    # together. A SAVEPOINT makes the three writes atomic so a mid-step failure
    # cannot leave a chunk without its FTS entry or flag (no drift).
    conn.execute("SAVEPOINT index_chunk")
    try:
        cur = conn.execute(
            """
            INSERT INTO rag_chunks(
                point_id, raw_turn_id, writer, session_id, project, subject, subtopic,
                chunk_text, tags_json, source_path, source_line_start, source_line_end,
                token_estimate, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                point_id,
                turn.id,
                turn.writer,
                turn.session_id,
                turn.project,
                point.subject,
                point.subtopic,
                chunk_text,
                tags_json,
                turn.source_path,
                turn.source_line_start,
                turn.source_line_end,
                point.token_estimate,
                utc_now(),
            ),
        )
        chunk_id = int(cur.lastrowid)
        conn.execute(
            """
            INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags)
            VALUES (?, ?, ?, ?, ?)
            """,
            (chunk_id, chunk_text, point.subject, point.subtopic, " ".join(point.tags)),
        )
        conn.execute("UPDATE distilled_points SET rag_indexed = 1 WHERE id = ?", (point_id,))
        conn.execute("RELEASE index_chunk")
        return True
    except sqlite3.IntegrityError:
        conn.execute("ROLLBACK TO index_chunk")
        conn.execute("RELEASE index_chunk")
        existing = conn.execute(
            "SELECT id, deleted_at FROM rag_chunks WHERE point_id = ?",
            (point_id,),
        ).fetchone()
        if not existing:
            return False
        chunk_id = int(existing[0])
        if len(existing) > 1 and existing[1] not in (None, ""):
            conn.execute(
                "UPDATE rag_chunks SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                "WHERE id=?",
                (chunk_id,),
            )
        fts_exists = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid=?", (chunk_id,)
        ).fetchone()[0]
        if not fts_exists:
            conn.execute(
                "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
                "VALUES (?, ?, ?, ?, ?)",
                (chunk_id, chunk_text, point.subject, point.subtopic, " ".join(point.tags)),
            )
        conn.execute("UPDATE distilled_points SET rag_indexed=1 WHERE id=?", (point_id,))
        return True


def distill(conn: sqlite3.Connection, args: argparse.Namespace) -> dict[str, int]:
    raw_turns = load_raw_turns(conn, args.limit, args.include_distilled)
    run_id = None
    if not args.dry_run:
        cur = conn.execute(
            "INSERT INTO distill_runs(started_at, mode) VALUES (?, ?)",
            (utc_now(), "extractive"),
        )
        run_id = int(cur.lastrowid)
        conn.commit()

    stats = {"raw_seen": len(raw_turns), "points_created": 0, "chunks_indexed": 0, "skipped": 0}
    # STT-13: process the whole batch inside one transaction and commit once at the
    # end instead of committing every turn. index_chunk uses SAVEPOINTs internally,
    # so partial-chunk failures still roll back cleanly. Crash safety stays
    # reasonable: an interrupted run leaves raw_turns un-flagged and is reprocessed
    # idempotently (unique index on (raw_turn_id, point)).
    for turn in raw_turns:
        points = distill_turn(turn, args.max_points_per_turn)
        if not points:
            stats["skipped"] += 1
            if not args.dry_run:
                conn.execute("UPDATE raw_turns SET status = 'skipped' WHERE id = ?", (turn.id,))
            continue
        if args.dry_run:
            stats["points_created"] += len(points)
            stats["chunks_indexed"] += len(points)
            continue
        for point in points:
            point_id = insert_point(conn, turn, point)
            if point_id is None:
                stats["skipped"] += 1
                continue
            if index_chunk(conn, turn, point_id, point):
                stats["chunks_indexed"] += 1
            else:
                stats["skipped"] += 1
            stats["points_created"] += 1
        conn.execute("UPDATE raw_turns SET status = 'distilled' WHERE id = ?", (turn.id,))

    if not args.dry_run:
        conn.commit()

    if run_id is not None:
        conn.execute(
            """
            UPDATE distill_runs
            SET finished_at = ?, raw_seen = ?, points_created = ?, chunks_indexed = ?, skipped = ?
            WHERE id = ?
            """,
            (
                utc_now(),
                stats["raw_seen"],
                stats["points_created"],
                stats["chunks_indexed"],
                stats["skipped"],
                run_id,
            ),
        )
        conn.commit()
    return stats


def search(conn: sqlite3.Connection, query: str, limit: int) -> list[dict[str, object]]:
    terms = SEARCH_TOKEN_RE.findall(query)[:12]
    # A_Q Phase 4 Step 19 mirror: same shadow flag + weights as clm_librarian_api.
    weighted = os.environ.get("CLM_BM25_WEIGHTED", "1") in ("1", "true", "True")
    if weighted:
        # P4 hunt BUG-2: mirror the API's camelCase preprocessing so distill
        # search ranks camel identifiers like /query does.
        lowered = {t.casefold() for t in terms}
        for part in _split_camel_terms(terms):
            if part.casefold() not in lowered:
                lowered.add(part.casefold())
                terms.append(part)
        terms = terms[:16]
    safe_query = " OR ".join(f'"{term.translate(_FTS_QUOTE_HOMOGLYPHS)}"' for term in terms)
    if not safe_query:
        return []
    rank_expr = ((f"bm25(rag_chunks_fts, {BM25_WEIGHT_CHUNK_TEXT}, {BM25_WEIGHT_SUBJECT}, "
                  f"{BM25_WEIGHT_SUBTOPIC}, {BM25_WEIGHT_TAGS})") if weighted
                 else "bm25(rag_chunks_fts)")
    rows = conn.execute(
        f"""
        SELECT r.id, r.writer, r.project, r.subject, r.subtopic, r.chunk_text,
               r.source_path, r.source_line_start, {rank_expr} AS rank
        FROM rag_chunks_fts
        JOIN rag_chunks r ON r.id = rag_chunks_fts.rowid
        WHERE rag_chunks_fts MATCH ?
        ORDER BY rank
        LIMIT ?
        """,
        (safe_query, limit),
    ).fetchall()
    return [
        {
            "id": row[0],
            "writer": row[1],
            "project": row[2],
            "subject": row[3],
            "subtopic": compact(row[4] or "", 140),
            "snippet": compact(row[5] or "", 360),
            "source": f"{row[6]}:{row[7]}",
            "rank": row[8],
        }
        for row in rows
    ]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Distill librarian raw_turns into FTS RAG chunks")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--limit", type=int, default=200)
    parser.add_argument("--max-points-per-turn", type=int, default=10,
                        help="Max distilled points per raw turn (default 10 — turns rich in "
                             "rules/principles need >3 to avoid losing abstract-retrievable rules)")
    parser.add_argument("--include-distilled", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--search", type=str, default="")
    parser.add_argument("--search-limit", type=int, default=5)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.search and not args.dry_run:
        # F022: overlap guard — a slow distill run must not stack a second one.
        from clm_lib.runlock import acquire_singleton_lock
        if acquire_singleton_lock("distill") is None:
            print(json.dumps({"ok": True, "skipped_overlap": True, "runner": "distill"}))
            return 0
    conn = sqlite3.connect(str(args.db), timeout=30)
    # F021/F026: standardized writer settings
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    init_db(conn)
    try:
        if args.search:
            result = {"db": str(args.db), "query": args.search, "results": search(conn, args.search, args.search_limit)}
        else:
            result = {"db": str(args.db), "dry_run": args.dry_run, "stats": distill(conn, args)}
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    finally:
        # F021 (Cozo verify 11-07): passive auto-checkpoint loses to concurrent
        # readers -> WAL regrew to 150MB. TRUNCATE once per scheduled run.
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except sqlite3.OperationalError:
            pass
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
