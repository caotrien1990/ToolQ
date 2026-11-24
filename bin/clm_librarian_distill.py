#!/usr/bin/env python3
# pyright: reportArgumentType=false
"""Distill captured Claude/Codex turns into searchable local RAG chunks.

This is deliberately deterministic/extractive. It does not call an LLM and it
does not modify claude-mem.db. It reads librarian.db raw_turns, writes
distilled_points, then mirrors those points into an FTS5-backed rag_chunks index.
"""

from __future__ import annotations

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

from clm_text_integrity import CONTROL_CHARS, validate_text_integrity
from clm_lib.schema import NON_SERVABLE_POINT_STATUSES, ensure_schema, point_is_indexable
from clm_lib.code_classifier import classify_record, is_code_dump, is_machine_structured


def _force_utf8_stdout() -> None:
    """Re-wrap stdout as UTF-8 so Vietnamese output survives a cp1252 console.

    This used to run unconditionally at import time, which broke ANY caller that had
    already replaced sys.stdout - most importantly pytest. Under pytest, sys.stdout is a
    capture object; taking its .buffer and wrapping that detaches the file pytest still
    owns, so collection died with "ValueError: I/O operation on closed file" and the
    WHOLE ToolQ suite reported "no tests ran". Now it only fires when stdout is a real
    file-backed stream that is not already UTF-8, and never when a capture layer is in
    play, so importing this module is side-effect free.
    """
    out = getattr(sys, "stdout", None)
    if out is None or not hasattr(out, "buffer"):
        return  # already replaced by a non-file-backed object (pytest capture, StringIO)
    try:
        if (getattr(out, "encoding", "") or "").lower().replace("-", "") == "utf8":
            return
        if not hasattr(out, "fileno"):
            return
        out.fileno()  # raises for pseudo-streams; do not touch those
    except Exception:
        return
    try:
        out.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


if __name__ == "__main__":
    _force_utf8_stdout()


DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1]) / "librarian.db"
MAX_POINT_CHARS = 700
MIN_POINT_CHARS = 24
DEFAULT_WRITERS = ("claude", "codex", "A")  # +A: distill memory do [A] orchestrator capture (P0 bridge)
# File/vision-route turns (source_type='file') carry their whole payload in
# user_prompt (assistant_response is empty), so a chat-turn point cap of 3 throws
# away most of a PDF page or vision description — the "xe SUV / logo vàng" detail
# vanished this way. These turns get a much higher per-turn cap so every distinct
# line (colour code, layout note, graphic description) becomes its own retrievable
# point. Tunable via CLM_FILE_MAX_POINTS_PER_TURN.
try:
    FILE_MAX_POINTS_PER_TURN = int(os.environ.get("CLM_FILE_MAX_POINTS_PER_TURN", "40"))
except (TypeError, ValueError):
    FILE_MAX_POINTS_PER_TURN = 40

# STT-29: sentence terminators now cover Vietnamese/CJK/fullwidth punctuation,
# the ellipsis, and the semicolon â€” not just ASCII . ! ? and the CJK full stop.
# Fix-AAG (b): chan splitter bam sau '<sep><so>.'. Duong dan cua Anh co dau
# cham trong MOI thu muc (D:\\0. TRIEN\\1. DATA\\...) nen splitter cat
# 1 duong dan thanh 5-7 manh vun: 'TRIEN\\1.'  'DATA\\DATA\\5.'  'APP\\21.'
# Do tren mau that: duong Windows 7->2 manh, POSIX 4->2, va 0 regression tren
# 'Version 2. Ban ke tiep.' / 'Buoc 1. Buoc 2.' / 'Gia 10.5 USD.' (so thu tu va
# so thap phan van tach dung, vi guard chi an khi co dau phan cach duong dan).
SENTENCE_SPLIT_RE = re.compile(r"(?<![\\/]\d\.)(?<![\\/]\d\d\.)(?<=[.!?;\u3002\uff0e\uff01\uff1f\uff1b\u2026])\s+")

# STT-44: align distill's FTS query tokenizer EXACTLY with the API's fts_query /
# important_query_terms charset (clm_librarian_api: r"[\w./:+@#%\\-]+") so a query
# tokenizes the same whether it hits the API or the distill CLI. Keep this literal
# identical to API_TOKEN_CHARSET below; the regression test asserts they agree.
API_TOKEN_CHARSET = r"[\w./:+@#%\\-]+"
SEARCH_TOKEN_RE = re.compile(API_TOKEN_CHARSET, re.UNICODE)

# â”€â”€ A_Q Phase 4 Step 19 mirror: BM25 weights + quote-homoglyph strip â”€â”€â”€â”€â”€â”€â”€
# Keep in sync with clm_librarian_api.py (same env vars, same defaults).
_FTS_QUOTE_HOMOGLYPHS = dict.fromkeys(
    map(ord, '\u0022\u201c\u201d\u201e\u201f\uff02\u2032\u2033\u00ab\u00bb'), None)
def _env_float(name: str, default: str, min_value: float = None) -> float:
    """Safe env float parse (P4 SUSPECT-1 mirror) â€” malformed values fall back.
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


def _code_dump_distill_filter_enabled() -> bool:
    """D1 ingress policy: refuse to promote raw code-dump turns to distilled_points.

    Mirrors the folder-watcher gate (CLM_CODE_DUMP_FILTER, default ON) but fires
    one stage later: any raw_turn that is itself a raw code-dump (per
    clm_lib.code_classifier) is marked ``status='skipped'`` and never gets a
    distilled_point / rag_chunk. Legacy rows already in the DB are untouched;
    this gate only applies to turns loaded for future distillation.

    Set CLM_CODE_DUMP_FILTER=0 to restore pre-D1 behaviour.
    """
    return os.environ.get("CLM_CODE_DUMP_FILTER", "1").strip().lower() not in ("0", "false", "off", "no")


def _turn_is_code_dump(turn: "RawTurn") -> tuple[bool, str]:
    """True iff the raw turn looks like a raw code-dump or machine-generated junk.

    Two layers:
    1. Machine-structured check (ALL routes, Sprint 2): ``is_machine_structured``
       detects KV-dense machine output structurally. Unlike the old ``code_score``
       (which misfired on code-rich session turns — D1-fix B-D1-01), KV-density
       does not misfire on human code/prose, so this layer is safe across routes.
    2. File-only classifier gate (D1-fix B-D1-01): unchanged, file route only.

    The gate fails open: classifier failure / unknown source_type => NOT a dump.
    """
    filtered = _without_heartbeat(turn)
    if filtered is not turn and not (filtered.user_prompt + filtered.assistant_response).strip():
        return True, "operational_heartbeat"
    turn = filtered
    from clm_lib.ingest_content_policy import operational_file_reason
    if (getattr(turn, "source_type", "") or "").strip().lower() == "file":
        reason = operational_file_reason(turn.source_path or "", turn.user_prompt or turn.assistant_response or "")
        if reason:
            return True, reason
    if not _code_dump_distill_filter_enabled():
        return (False, "")
    text = turn.assistant_response or turn.user_prompt or ""
    # Layer 1: machine-generated structured content, any route (Sprint 2).
    try:
        if is_machine_structured(text):
            return (True, "machine-structured content (kv-dense)")
    except Exception:
        pass
    # Layer 2: file-only classifier gate. Do NOT default missing/unknown/None to file.
    st = (getattr(turn, "source_type", "") or "").strip().lower()
    if st != "file":
        return (False, "")
    try:
        cls = classify_record(
            writer=turn.writer or "",
            source_type="file",
            source_path=turn.source_path or "",
            text=text,
        )
    except Exception:
        return (False, "")
    return (is_code_dump(cls), cls.reason if is_code_dump(cls) else "")


def _record_code_dump_skip(conn: sqlite3.Connection, turn: "RawTurn", reason: str) -> None:
    """Audit a distill-side code-dump reject in filter_events. Never raises."""
    try:
        import hashlib as _hl
        event_id = _hl.sha256(
            f"distill_code_dump_reject|{turn.id}|{reason}".encode("utf-8")
        ).hexdigest()[:32]
        conn.execute(
            "INSERT OR IGNORE INTO filter_events(event_id, action, actor, reason, query, match_json, "
            "affected_json, affected_count, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                f"distill_code_dump_reject-{event_id}",
                "code_dump_reject",
                "distill",
                reason,
                turn.source_path or "",
                json.dumps({
                    "raw_turn_id": turn.id,
                    "path": turn.source_path or "",
                    "writer": turn.writer or "",
                    "reason": reason,
                }, ensure_ascii=False),
                "[]",
                0,
                utc_now(),
            ),
        )
    except sqlite3.OperationalError:
        pass

def _record_unindexable_skip(conn: sqlite3.Connection, turn: "RawTurn", n_bad: int) -> None:
    """Fix-AAI: audit mot turn bi loai VINH VIEN vi text hong (mojibake/utf8).

    Khac code_dump_reject: day khong phai quyet dinh loc noi dung, day la mat
    du lieu that tren dia (U+FFFD). Ghi lai de con duong sua duy nhat - re-ingest
    file goc bang encoding dung - van con dau vet, thay vi bien mat im lang.
    """
    try:
        import hashlib as _hl
        event_id = _hl.sha256(
            f"distill_unindexable|{turn.id}".encode("utf-8")
        ).hexdigest()[:32]
        conn.execute(
            "INSERT OR IGNORE INTO filter_events(event_id, action, actor, reason, query, match_json, "
            "affected_json, affected_count, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                f"distill_unindexable-{event_id}",
                "unindexable_reject",
                "distill",
                "text_integrity_permanent",
                turn.source_path or "",
                json.dumps({
                    "raw_turn_id": turn.id,
                    "path": turn.source_path or "",
                    "writer": turn.writer or "",
                    "points_dropped": int(n_bad),
                }, ensure_ascii=False),
                "[]",
                int(n_bad),
                utc_now(),
            ),
        )
    except sqlite3.OperationalError:
        pass

def _record_empty_points_skip(conn: sqlite3.Connection, turn: "RawTurn") -> None:
    """p1fix S4: audit an empty-candidate skip in filter_events. Never raises.

    One record per skipped turn, stable across retries (the event_id is
    keyed on the turn id only). Without this record an empty-candidate skip
    leaves no trace at all: the status flip is the only other artefact, so
    a skipped turn is indistinguishable from one never processed.
    """
    try:
        import hashlib as _hl
        event_id = _hl.sha256(
            f"empty_points_skip:{turn.id}".encode("utf-8")
        ).hexdigest()[:32]
        conn.execute(
            "INSERT OR IGNORE INTO filter_events(event_id, action, actor, reason, query, match_json, "
            "affected_json, affected_count, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                f"empty_points_skip-{event_id}",
                "empty_points_skip",
                "distill",
                "empty_candidate_set",
                turn.source_path or "",
                json.dumps({
                    "raw_turn_id": turn.id,
                    "path": turn.source_path or "",
                    "reason": "empty_candidate_set",
                }, ensure_ascii=False),
                "[]",
                0,
                utc_now(),
            ),
        )
    except sqlite3.OperationalError:
        pass


def _record_quarantine_blocked_skip(
    conn: sqlite3.Connection, turn: "RawTurn", kind: str, row_id: int, reason: str | None
) -> None:
    """Audit one quarantine-blocked reuse: a re-distill hit a quarantine_p1fix tombstone.

    Own namespace (action quarantine_reuse_blocked); one record per blocked
    point/chunk, keyed on turn + kind + row identity, never turn alone.
    NEVER-RAISE (sibling pattern): a recorder failure never propagates.
    """
    try:
        import hashlib as _hl

        event_id = _hl.sha256(
            f"quarantine_blocked:{turn.id}:{kind}:{row_id}".encode("utf-8")
        ).hexdigest()[:32]
        conn.execute(
            "INSERT OR IGNORE INTO filter_events(event_id, action, actor, reason, query, match_json, "
            "affected_json, affected_count, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                f"quarantine_reuse_blocked-{event_id}",
                "quarantine_reuse_blocked",
                "distill",
                "p1fix_nul_quarantine",
                turn.source_path or "",
                json.dumps(
                    {
                        "raw_turn_id": turn.id,
                        "path": turn.source_path or "",
                        "kind": kind,
                        "point_or_chunk_id": row_id,
                        "reason": reason,
                    },
                    ensure_ascii=False,
                ),
                json.dumps([row_id]),
                1,
                utc_now(),
            ),
        )
    except sqlite3.OperationalError:
        pass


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
    # D1-fix B-D1-01: preserve source_type from raw_turns so the distill-side
    # code-dump gate can scope itself to file-route turns ONLY. Older rows may
    # have NULL / missing source_type — the gate treats those as NOT file (never
    # silently defaults to file, which was the original B-D1-01 bug).
    source_type: str = ""


def _without_heartbeat(turn: RawTurn) -> RawTurn:
    """Apply provenance policy before either the batch or direct distill entry."""
    from dataclasses import replace
    from clm_lib.ingest_content_policy import is_operational_heartbeat_source, strip_operational_heartbeats
    if ((turn.source_type or "").strip().lower() != "file"
            or not is_operational_heartbeat_source(turn.source_path or "", turn.writer or "")):
        return turn
    subject = detect_subject(f"{turn.user_prompt}\n{turn.assistant_response}")
    prompt = strip_operational_heartbeats(turn.source_path, turn.user_prompt or "",
                                         writer=turn.writer, subject=subject)
    response = strip_operational_heartbeats(turn.source_path, turn.assistant_response or "",
                                           writer=turn.writer, subject=subject)
    if prompt == turn.user_prompt and response == turn.assistant_response:
        return turn
    return replace(turn, user_prompt=prompt, assistant_response=response)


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
    ensure_schema(conn)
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
            f"SELECT id, chunk_text, subject, COALESCE(subtopic, ''), COALESCE(tags_json,''), COALESCE(aliases_json,'') "
            f"FROM rag_chunks WHERE {live_where} ORDER BY id"
        ).fetchall()
        for row in rows:
            conn.execute(
                "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) VALUES (?, ?, ?, ?, ?)",
                (row[0], row[1], row[2], row[3], (row[4] or '') + ' ' + (row[5] or '')),
            )


def load_raw_turns(conn: sqlite3.Connection, limit: int, include_distilled: bool) -> list[RawTurn]:
    writers = get_writers()
    placeholders = ",".join("?" for _ in writers)
    has_zone = "zone" in table_columns(conn, "raw_turns")
    # D1-fix B-D1-01: load source_type when present so the code-dump gate can
    # distinguish file-route raw turns from session/capture/manual turns. On a
    # schema that predates the column (or on a row where it is NULL/empty) we
    # emit '' — the gate treats that as NOT file and never falls back to file.
    has_source_type = "source_type" in table_columns(conn, "raw_turns")
    source_type_col = "COALESCE(rt.source_type, '')" if has_source_type else "''"
    from clm_lib.cross_file_dedup import candidate_guard
    dedup_cte, dedup_guard = candidate_guard(conn)
    where = f"rt.writer IN ({placeholders})" + dedup_guard
    # FixQ-2607 C2: exclude soft-deleted raw turns from EVERY load path.
    # The clause below already filtered dp.deleted_at on the distilled_points side, but
    # never tested rt.deleted_at, so a soft-deleted raw turn was still selected and
    # distilled into fresh LIVE children. That silently resurrected deleted memory and
    # defeated the orphan sweep in clm_folder_watcher.reconcile_orphans(). Column is
    # detected first so this still works on a schema that predates the soft-delete
    # migration. This applies to include_distilled too - it is outside the branch below.
    if "deleted_at" in table_columns(conn, "raw_turns"):
        where += " AND COALESCE(rt.deleted_at, '') = ''"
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
    # Fix-AAL 2026-08-24 (Bug 3): CONG BANG THEO ZONE, khong con doi FIFO toan cuc.
    #
    # Ban cu: ORDER BY {zone_priority}rt.id ASC. Vi Z4 duoc uu tien roi tat ca zone
    # con lai xep chung theo rt.id, mot zone co nhieu row cu se an het slot. Do duoc
    # ngay 2026-08-24 tren librarian.db: hang doi thuc 46291 row (Z1=74, Z2=540,
    # Z5=17281, Z6=28396) nhung LIMIT 500 lay ra 500/500 la Z5. Z6 (project
    # dreye_redesign, 1191 file) co 28396 row captured va DUNG 0 row distilled -
    # bi chan vinh vien phia sau 17281 row Z5, khong phai cham ma la khong bao gio.
    #
    # ROW_NUMBER() PARTITION BY zone cho moi zone mot hang doi rieng roi tron theo
    # bac: hang 1 cua moi zone, roi hang 2 cua moi zone... Zone it row van xong som
    # (Z1 74 row lay het trong lot dau), zone nhieu row khong chan zone khac. Cung
    # hinh dang da dung o handle_graph3d.
    #
    # GIU NGUYEN uu tien Z4 (_zprio): Z4 la zone chi thi truc tiep cua Anh nen phai
    # het Z4 truoc, khong tron. Chi cong bang trong pham vi cac zone con lai.
    #
    # Do duoc: LIMIT 500 -> Z1=74, Z2=142, Z5=142, Z6=142. Cham hon 2.6x
    # (0.219s -> 0.563s) do TEMP B-TREE, khong dang ke so voi thoi gian distill
    # tung row. SQLite 3.53.1, window function can >= 3.25.
    #
    # has_zone=False (schema cu khong co cot zone): quay ve ORDER BY rt.id ASC y
    # nhu truoc, khong dung window function.
    if has_zone:
        sql = f"""
            SELECT id, writer, session_id, project, source_path, source_line_start,
                   source_line_end, assistant_timestamp, user_prompt,
                   assistant_response, source_type
            FROM (
                SELECT rt.id AS id, rt.writer AS writer, rt.session_id AS session_id,
                       COALESCE(rt.project, '') AS project, rt.source_path AS source_path,
                       rt.source_line_start AS source_line_start,
                       rt.source_line_end AS source_line_end,
                       COALESCE(rt.assistant_timestamp, '') AS assistant_timestamp,
                       rt.user_prompt AS user_prompt,
                       rt.assistant_response AS assistant_response,
                       {source_type_col} AS source_type,
                       CASE WHEN rt.zone = 'Z4' THEN 0 ELSE 1 END AS _zprio,
                       ROW_NUMBER() OVER (
                           PARTITION BY COALESCE(rt.zone, '') ORDER BY rt.id ASC
                       ) AS _zrank
                FROM raw_turns rt
                WHERE {where}
            )
            ORDER BY _zprio, _zrank, id ASC
            LIMIT ?
        """
    else:
        sql = f"""
            SELECT rt.id, rt.writer, rt.session_id, COALESCE(rt.project, ''), rt.source_path,
                   rt.source_line_start, rt.source_line_end, COALESCE(rt.assistant_timestamp, ''),
                   rt.user_prompt, rt.assistant_response, {source_type_col}
            FROM raw_turns rt
            WHERE {where}
            ORDER BY rt.id ASC
            LIMIT ?
        """
    rows = conn.execute(dedup_cte + sql, (*writers, limit)).fetchall()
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


def _strip_frontmatter(text: str) -> str:
    """Drop a leading YAML frontmatter block (--- ... ---). Root cause of skill/doc
    metadata leaking in as memory points: the folder-watcher ingests .md/.yaml files and
    line extraction kept the '--- name: ...' header. No closing fence within 60 lines =>
    treat as ordinary content (not frontmatter)."""
    stripped = text.lstrip("﻿ \t\r\n")
    if not stripped.startswith("---"):
        return text
    doc = stripped.splitlines()
    for i in range(1, min(len(doc), 60)):
        if doc[i].strip() == "---":
            return "\n".join(doc[i + 1:])
    return text


# --- Fix-AAG (a): loc rac cu phap truoc khi mot dong thanh point -------------
# 198674/472124 point live (42.1%) la manh vun vo nghia, 22630 trong so do chi
# 1-2 ky tu: '2.'  'APP/8.'  '{'  'try:'  'pass'  '"id": 2787397,'
# Tat ca deu verify_status='ok' va rag_indexed=1, nghia la chung da vao BM25.
#
# KHONG dung nguong do dai phang o nhanh line. Do tren corpus that: 72.0% manh
# PDF va 35.2% manh anh nam duoi 24 ky tu, va do la chi tiet Anh can giu
# ('Logo: **Dr. Eye', 'Hotline tu van:', 'trang 39 . vision', '# Project Map').
# Rac va noi dung that nam cung mot dai do dai => phai phan biet bang HINH DANG.
#
# Do tren 3600 raw_turn: chan 22.5% dong o nhom log/json + code (nguon rac chinh),
# chi 1.9% o nhom ANH/PDF, 0 rac lot tren 19 mau rac that, 0 chan oan tren 24 mau
# noi dung that.
_NOISE_WORD_RE = re.compile(r"[^\W\d_]{2,}", re.UNICODE)  # tu co >=2 chu cai
_NOISE_CODE_KEYWORDS = frozenset({
    "try", "pass", "break", "continue", "return", "except", "finally", "else",
    "raise", "yield", "import", "from", "def", "class", "with", "if", "elif",
    "for", "while", "async", "await", "true", "false", "null", "none",
})
# fence markdown / duong ke bang / duong ngang
_NOISE_FENCE_RE = re.compile(r"^(`{3,}[^`]*|~{3,}[^~]*|\|[\s\-:|]*\||[-=_*]{3,})$")
# cap khoa-gia tri JSON ngan: '"turn_index": 101,'  '"writer": "claude",'
_NOISE_JSON_KV_RE = re.compile(r'^"[\w.\-]+"\s*:\s*.{0,40}?,?$')
# Sprint 2 Tier-2: KV dong may sinh DAI BAO NHIEU cung loai (chi dung khi
# response da duoc xac dinh la machine-shaped o candidate_lines).
_MACHINE_KV_ANY_RE = re.compile(r'^\s*"[^"]+"\s*:')
# gan gia tri rong: 'detail = ""'  'items = []'  'count = 0'
_NOISE_EMPTY_ASSIGN_RE = re.compile(
    r"^[\w.\[\]'\"]+\s*=\s*(\"\"|''|\[\]|\{\}|0|None|null)\s*$", re.IGNORECASE)
# loi goi ham bi cat dong: 'conn.commit('
_NOISE_CALL_RE = re.compile(r"^[\w.]+\($")
# cau lenh dieu khien tron: 'return True, ""'  'except Exception:'
_NOISE_STMT_RE = re.compile(
    r"^(return|except|raise|assert|del|global|nonlocal)\b.{0,30}$", re.IGNORECASE)


def is_structural_noise(line: str) -> bool:
    """True khi dong KHONG mang thong tin doc duoc (cu phap, khong phai noi dung).

    Loc theo hinh dang, khong theo do dai — xem ghi chu Fix-AAG (a) o tren.
    """
    # P1FIX S3 (C7): byte-hygiene signal — any CONTROL_CHARS byte makes the
    # line structural noise, whatever its shape. Checked on the RAW line:
    # strip() would erase VT/FF before the shape rules run.
    if any(ch in CONTROL_CHARS for ch in line):
        return True
    stripped = line.strip()
    if not stripped:
        return True
    if _NOISE_FENCE_RE.match(stripped):
        return True
    if not _NOISE_WORD_RE.search(stripped):
        return True  # '{'  '},'  '...'  '|---|---|'  chi dau cau
    if stripped.rstrip(":,;()").strip().lower() in _NOISE_CODE_KEYWORDS:
        return True  # 'try:'  'pass'  'break'
    if _NOISE_JSON_KV_RE.match(stripped):
        return True
    if _NOISE_CALL_RE.match(stripped) or _NOISE_EMPTY_ASSIGN_RE.match(stripped):
        return True
    if _NOISE_STMT_RE.match(stripped):
        return True
    return False

def candidate_lines(response: str) -> list[str]:
    # Fix-AAG (a): ca hai nhanh deu loc rac cu phap. Do KHONG dung nguong do dai
    # phang (MIN_POINT_CHARS) o nhanh line: do trong corpus that, 72.0% manh PDF
    # va 35.2% manh anh nam duoi 24 ky tu, va do la CHI TIET THAT
    # ("Logo: **Dr. Eye", "trang 39 . vision", "Mau chinh: #005BAC").
    # Rac va noi dung cung nam trong dai do dai do, nen phai phan biet bang
    # HINH DANG (is_structural_noise), khong bang do dai. Nhanh sentence thi
    # nguoc lai: manh <MIN_POINT_CHARS o day gan nhu chac chan la manh vun do
    # splitter bam sai, nen ap ca hai dieu kien.
    response = _strip_frontmatter(response)
    # Sprint 2 Tier-2: machine-shaped responses get strict KV filtering.
    # (Fallback for when the dump gate is disabled; normally _turn_is_code_dump
    # already skipped these turns.)
    machine_shaped = is_machine_structured(response)
    lines: list[str] = []
    for raw_line in response.splitlines():
        if raw_line.strip() == "---":
            continue  # stray frontmatter fence (inline skill blocks in session content)
        # Remove only complete list markers; dates, ports, signs and [A] are data.
        line = re.sub(r"^\s*(?:[-*+]\s+|\d+[.)]\s+|\[\d+\]\s+)", "", raw_line).strip()
        line = clean_space(line)
        if 1 <= len(line) <= MAX_POINT_CHARS and not is_structural_noise(line):
            if machine_shaped and _MACHINE_KV_ANY_RE.match(line):
                continue  # Tier-2: KV fragment from machine content, any length
            lines.append(line)
    if lines:
        return lines

    prose = "\n".join(line for line in response.splitlines() if not is_structural_noise(line))
    sentences = SENTENCE_SPLIT_RE.split(clean_space(prose))
    return [
        sentence
        for sentence in sentences
        if MIN_POINT_CHARS <= len(sentence) <= MAX_POINT_CHARS
        and not is_structural_noise(sentence)
    ]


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


# ---------------------------------------------------------------------------
# Sprint 3: multi-signal confidence (replaces binary 0.72/0.58).
# ---------------------------------------------------------------------------
_CONF_STOPWORDS = frozenset({
    "là",
    "của",
    "và",
    "với",
    "trong",
    "cho",
    "để",
    "từ",
    "đến",
    "về",
    "một",
    "các",
    "những",
    "này",
    "kia",
    "đó",
    "thì",
    "mà",
    "như",
    "đã",
    "sẽ",
    "đang",
    "có",
    "không",
    "chưa",
    "rất",
    "quá",
    "the",
    "a",
    "an",
    "is",
    "are",
    "was",
    "were",
    "be",
    "been",
    "of",
    "and",
    "or",
    "in",
    "on",
    "at",
    "to",
    "for",
    "with",
    "this",
    "that",
    "it",
    "as",
    "by",
})


def _lexical_density(text: str) -> float:
    """Ratio of content words to total words. Higher = more informative."""
    words = re.findall(r"[^\W\d_]{2,}", text, re.UNICODE)
    if not words:
        return 0.0
    content = sum(1 for w in words if w.lower() not in _CONF_STOPWORDS)
    return content / len(words)


def _self_containment(text: str) -> float:
    """Does the point stand alone as a proposition? (0-1)"""
    t = text.strip()
    if not t:
        return 0.0
    score = 0.5
    if t[-1] in ".!?":
        score += 0.2
    if re.search(r"\b(đã|sẽ|đang|cần|nên|phải|là|có|is|are|has|have|will|should|must|can)\b", t.lower()):
        score += 0.2
    if not t.endswith(("...", "…")):
        score += 0.1
    return min(score, 1.0)


def _length_score(text: str) -> float:
    """Optimal point length: too short = fragment, too long = truncated."""
    n = len(text.strip())
    if n < 10:
        return 0.2
    if n < 30:
        return 0.5 + 0.5 * (n - 10) / 20
    if n <= 250:
        return 1.0
    return max(0.5, 1.0 - (n - 250) / 500)


def compute_confidence(line: str, qwen_score: float | None = None) -> float:
    """Multi-signal continuous confidence (Sprint 3).

    Weighted combination of deterministic signals. Blends with Qwen score
    when available (Qwen is the higher-quality signal).
    """
    s_keyword = min(score_line(line) / 7.0, 1.0)
    s_contain = _self_containment(line)
    s_density = _lexical_density(line)
    s_length = _length_score(line)
    conf = 0.35 * s_keyword + 0.25 * s_contain + 0.20 * s_density + 0.20 * s_length
    if qwen_score is not None and 0 <= qwen_score <= 1:
        conf = 0.5 * conf + 0.5 * qwen_score
    return round(min(max(conf, 0.0), 1.0), 3)


def distill_candidate_preview(turn: RawTurn, judge):
    """Explicit candidate-only entry; no database writer or live queue consumption."""
    from clm_lib.p3_hooks import distill_candidate
    body = turn.user_prompt if (turn.source_type or "").lower() == "file" else turn.assistant_response
    return distill_candidate(body, judge)


def distill_turn(turn: RawTurn, max_points_per_turn: int) -> list[Point]:
    filtered = _without_heartbeat(turn)
    if filtered is not turn and not (filtered.user_prompt + filtered.assistant_response).strip():
        return []
    turn = filtered
    # Direct callers and both extractive/fallback branches share this boundary.
    from clm_lib.ingest_content_policy import operational_file_reason
    if ((turn.source_type or "").strip().lower() == "file"
            and operational_file_reason(turn.source_path or "", turn.user_prompt or turn.assistant_response or "")):
        return []
    combined = f"{turn.user_prompt}\n{turn.assistant_response}"
    subject = detect_subject(combined)
    tags = extract_tags(combined, subject)
    # File/vision-route turns keep their content in user_prompt (assistant_response
    # is empty for a watched-folder ingest). Distilling from an empty response fell
    # through to a single truncated fallback point, so PDF-page / vision detail was
    # lost. Detect file-route and distill from user_prompt with the higher cap.
    is_file = (turn.source_type or "").strip().lower() == "file"
    # Fix-AAG (d): subtopic = compact(user_prompt, 120) dung cho chat-turn (do la
    # cau hoi cua nguoi dung), nhung voi file-route user_prompt LA NOI DUNG FILE
    # nen subtopic thanh 120 ky tu dau cua JSON tho, vi du:
    #   {"queue_version": "candidate-queue.1", "generated_at": "2026-07-01T...
    # 16529 point live mac loi nay. subtopic la 1 trong 4 cot cua rag_chunks_fts
    # nen rac do di truc tiep vao BM25. File-route dung ten file: ngan, on dinh,
    # va la thu nguoi dung that su tim theo. Khong co source_path thi giu hanh vi cu.
    if is_file:
        subtopic = os.path.basename((turn.source_path or "").rstrip("/\\")) or compact(
            turn.user_prompt, 120)
        body = turn.user_prompt
        max_points_per_turn = max(max_points_per_turn, FILE_MAX_POINTS_PER_TURN)
    else:
        subtopic = compact(turn.user_prompt, 120)
        body = turn.assistant_response
    lines = candidate_lines(body)
    ranked = sorted(enumerate(lines), key=lambda item: (score_line(item[1]), -item[0]), reverse=True)

    points: list[Point] = []
    seen: set[str] = set()
    for _idx, line in ranked:
        point_text = compact(line, MAX_POINT_CHARS)
        key = point_text.lower()
        if key in seen:
            continue
        seen.add(key)
        confidence = compute_confidence(line)
        # S23 (X5): context-window evidence -- +-1 neighbors in the FILTERED
        # lines list, capped with the existing compact(window, 260).
        window = lines[max(0, _idx - 1):_idx + 2]
        evidence = compact("\n".join(window), 260)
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

    # Fix-AAG (c): body rong -> KHONG tao point rong. Truoc day nhanh nay dat
    # point = compact("") = "" va van danh dau rag_indexed, sinh 343 point rong
    # da vao ca rag_chunks lan rag_chunks_fts. Mot point khong co noi dung thi
    # khong tra loi duoc truy van nao; bo qua turn nay.
    if not points:
        fallback = _strip_frontmatter(body or turn.assistant_response or turn.user_prompt)
        prose = "\n".join(line for line in fallback.splitlines() if not is_structural_noise(line))
        line = compact(prose, MAX_POINT_CHARS)
        if line.strip():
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


class QuarantinedReuseBlocked(Exception):
    """Refusal to revive a quarantine_p1fix tombstone at the re-distill boundary (SC-3).

    A DIRECT Exception subclass — deliberately NOT ValueError (the Fix-AAI
    signal) and NOT sqlite3.IntegrityError (the recover path) — so the catch
    arm in _distill_turns is unambiguous. Attributes: kind ("point" or
    "chunk"), row_id, actor, reason — the tombstone identity, read by the
    catch arm to build the recorder's event_id/match_json.
    """

    def __init__(self, kind: str, row_id: int, actor: str | None, reason: str | None) -> None:
        super().__init__(
            f"quarantine reuse blocked: {kind} {row_id} actor={actor} reason={reason}"
        )
        self.kind = kind
        self.row_id = row_id
        self.actor = actor
        self.reason = reason


def _reuse_existing_point(
    conn: sqlite3.Connection, turn: RawTurn, point: Point
) -> int | None:
    """Reuse distilled_points.id for unique (raw_turn_id, point).

    PLAN 2.7.1: idx_distilled_points_unique already exists. SELECT-before-INSERT
    makes a replay skip the autoincrement INSERT. Soft-deleted rows are
    undeleted — same contract as the IntegrityError recover path. No schema
    change. No production DB write.
    """
    row = conn.execute(
        "SELECT id, deleted_at, deleted_by, deleted_reason FROM distilled_points "
        "WHERE raw_turn_id = ? AND point = ?",
        (turn.id, point.point),
    ).fetchone()
    if not row:
        return None
    point_id = int(row[0])
    if len(row) > 1 and row[1] not in (None, ""):
        # P1FIX S2 (SC-3): refuse BEFORE the un-delete UPDATE — a quarantine
        # tombstone is terminal at the re-distill boundary. A reason mismatch
        # is a loud anomaly, logged, still refused.
        if row[2] == "quarantine_p1fix":
            if row[3] != "p1fix_nul_quarantine":
                print(
                    "quarantine_reuse_anomaly: point row has actor quarantine_p1fix "
                    f"with unexpected reason {row[3]!r} (row_id={point_id})",
                    file=sys.stderr,
                )
            raise QuarantinedReuseBlocked(
                kind="point", row_id=point_id, actor=row[2], reason=row[3]
            )
        # Fix 2026-10-09 (F1): refresh stale metadata on reuse, not just undelete.
        # Without this, re-distilled points keep old confidence/tags/evidence/subject.
        conn.execute(
            "UPDATE distilled_points SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL, "
            "confidence=?, tags=?, evidence_snippet=?, subject=? "
            "WHERE id=?",
            (
                point.confidence,
                json.dumps(point.tags, ensure_ascii=False),
                point.evidence_snippet,
                point.subject,
                point_id,
            ),
        )
    return point_id


def insert_point(conn: sqlite3.Connection, turn: RawTurn, point: Point) -> int | None:
    # RC-C 2026-09-03: never stamp verify_status=ok on heuristic confidence.
    # Schema default is pending; Qwen later promotes to ok. Confidence still
    # distinguishes low-score rows as suspect.
    verify_status = "suspect" if point.confidence < 0.58 else "pending"
    tags_json = json.dumps(point.tags, ensure_ascii=False)
    session_ids = json.dumps([turn.session_id], ensure_ascii=False)
    mood = "angry" if "mood:angry" in point.tags else "neutral"
    priority = 10 if mood == "angry" else 1
    qwen_gate = has_qwen_gate_columns(conn)
    existing = _reuse_existing_point(conn, turn, point)
    if existing is not None:
        return existing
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
        _new_point_id = int(cur.lastrowid)
        # CD-P0-A containment (2026-08-11): taxonomy tagging at write time,
        # feature-gated. When CODE_MEMORY_TAXONOMY_ENABLED=1 we classify the
        # source turn and stamp retrieval_class on the freshly-inserted row.
        # When OFF (default), the schema default 'legacy' holds and the row
        # is byte-identical to P1a — we do NOT touch it. Failure modes are
        # fail-open: any exception leaves the default 'legacy' in place.
        try:
            from clm_lib.code_classifier import (
                classify_record as _cc_classify_record,
                classify_retrieval_class as _cc_classify_rc,
                taxonomy_enabled as _cc_taxonomy_enabled,
            )
            if _cc_taxonomy_enabled():
                _cc_text = "\n".join(
                    [turn.user_prompt or "", turn.assistant_response or ""]
                )
                _cc_cls = _cc_classify_record(
                    writer=getattr(turn, "writer", "") or "",
                    source_type=getattr(turn, "source_type", "") or "",
                    migration_batch_id="",
                    verify_source="",
                    source_path=getattr(turn, "source_path", "") or "",
                    text=_cc_text,
                )
                _cc_rc = _cc_classify_rc(_cc_cls)
                conn.execute(
                    "UPDATE distilled_points SET retrieval_class=? WHERE id=?",
                    (_cc_rc, _new_point_id),
                )
        except Exception:
            # Fail-open: leave 'legacy' sentinel on the row. Never block a
            # distill INSERT on a taxonomy write failure.
            pass
        # CD-P2 containment (2026-08-11): JIT symbol-anchor at write time,
        # feature-gated behind CODE_MEMORY_GRAPH_ANCHOR (default 0). When ON
        # (and CODE_MEMORY_GRAPH_ENABLED=1 so graph_adapter is allowed to
        # consume a DTO), we attempt to load the cbm.graph/v1 DTO for the
        # project and stamp anchor_symbol + anchor_provenance on the freshly
        # inserted row. When OFF (default), this block is a strict no-op: no
        # env reads beyond the gate, no DTO load, no UPDATE — the row stays
        # byte-identical to P1a. Fail-open: any exception leaves the anchor
        # columns NULL and never blocks the distill INSERT.
        try:
            from clm_lib.anchor import (
                anchor_enabled as _anchor_enabled,
                resolve_anchor_for_point as _anchor_resolve,
            )
            if _anchor_enabled():
                # Lazy import inside the gate so flags-off never touches the
                # graph_adapter module (which itself is gated separately).
                from clm_lib.graph_adapter import (
                    graph_enabled as _ga_enabled,
                    load_dto as _ga_load_dto,
                )
                if _ga_enabled():
                    _dto_src = os.environ.get(
                        "CODE_MEMORY_GRAPH_DTO_PATH", "") or ""
                    if _dto_src:
                        _dto = _ga_load_dto(_dto_src)
                        # CD-P2 per-fragment fix (2026-11-19, ANCHOR_CLAIM verified by Ope):
                        # D1 — resolve from the POINT'S OWN fragment line, never the
                        # turn-level representative line (which stamped every point of a
                        # turn with the first line's symbol). Locate evidence_snippet in
                        # the frozen source window; unlocatable/ambiguous fragments are
                        # left NULL and logged.
                        import logging as _logging
                        from clm_lib.anchor_fragment import (
                            dto_postdates_turn as _frag_postdates,
                            live_source_crosscheck as _frag_crosscheck,
                            locate_fragment_line as _frag_locate,
                        )
                        _frag_log = _logging.getLogger("clm_librarian_distill.anchor")
                        _src_path = getattr(turn, "source_path", "") or ""
                        _snippet = getattr(point, "evidence_snippet", "") or ""
                        _line, _frag_reason = _frag_locate(
                            getattr(turn, "user_prompt", "") or "",
                            getattr(turn, "source_line_start", 0) or 0,
                            _snippet,
                        )
                        if not _line:
                            _frag_log.info(
                                "anchor_fragment_skip point=%s reason=%s",
                                _new_point_id, _frag_reason)
                        else:
                            _anchor, _reason, _prov = _anchor_resolve(
                                _src_path, _line, _dto)
                            # D2 — a DTO that postdates the turn's frozen source must
                            # agree with the LIVE full-file resolution before it may
                            # stamp (revision drift guard).
                            if _anchor and _frag_postdates(
                                    _dto, getattr(turn, "assistant_timestamp", "")):
                                _ok, _dreason = _frag_crosscheck(
                                    _src_path, _snippet,
                                    lambda p, l: _anchor_resolve(p, l, _dto)[:2],
                                    _anchor)
                                if not _ok:
                                    _frag_log.info(
                                        "anchor_fragment_skip point=%s reason=%s",
                                        _new_point_id, _dreason)
                                    _anchor = None
                            if _anchor:
                                conn.execute(
                                    "UPDATE distilled_points "
                                    "SET anchor_symbol=?, anchor_provenance=? "
                                    "WHERE id=?",
                                    (_anchor, _prov, _new_point_id),
                                )
        except Exception:
            # Fail-open: leave anchor columns NULL. Never block the distill
            # INSERT on an anchor write failure.
            pass
        return _new_point_id
    except sqlite3.IntegrityError as exc:
        # DEC-D15 / DEC-E12 / DEC-F8 (p1fix S26): UNIQUE-only recover. Only the
        # "UNIQUE constraint failed:" prefix takes the existing recover path;
        # CHECK / NOT NULL / FOREIGN KEY (exact "FOREIGN KEY constraint failed",
        # no colon) / any other IntegrityError form re-raises LOUDLY (fail-closed,
        # never recover, never return None). A CHECK violation must never be
        # misread as a unique-conflict recover (the CHECK is the backstop).
        if str(exc).startswith("UNIQUE constraint failed:"):
            return _reuse_existing_point(conn, turn, point)
        raise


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


def _reuse_existing_chunk(conn: sqlite3.Connection, point_id: int, chunk_text: str) -> bool:
    """Reuse one chunk and keep its FTS mirror and indexed flag atomic.

    point_id is not UNIQUE: reuse the first live row, otherwise the oldest.
    A local savepoint protects callers that catch an FTS error and later commit
    unrelated work; it never commits their outer transaction.
    """
    existing = conn.execute(
        "SELECT id, deleted_at, deleted_by, deleted_reason FROM rag_chunks WHERE point_id = ? "
        "ORDER BY CASE WHEN COALESCE(deleted_at,'')='' THEN 0 ELSE 1 END, id LIMIT 1",
        (point_id,),
    ).fetchone()
    if not existing:
        return False
    chunk_id = int(existing[0])
    # P1FIX S2 (SC-3): refuse BEFORE BEGIN/SAVEPOINT — a quarantine tombstone
    # is terminal at the re-distill boundary. A reason mismatch is a loud
    # anomaly, logged, still refused.
    if (
        len(existing) > 1
        and existing[1] not in (None, "")
        and existing[2] == "quarantine_p1fix"
    ):
        if existing[3] != "p1fix_nul_quarantine":
            print(
                "quarantine_reuse_anomaly: chunk row has actor quarantine_p1fix "
                f"with unexpected reason {existing[3]!r} (row_id={chunk_id})",
                file=sys.stderr,
            )
        raise QuarantinedReuseBlocked(
            kind="chunk", row_id=chunk_id, actor=existing[2], reason=existing[3]
        )
    if not conn.in_transaction:
        conn.execute("BEGIN")
    conn.execute("SAVEPOINT reuse_chunk")
    try:
        if len(existing) > 1 and existing[1] not in (None, ""):
            conn.execute(
                "UPDATE rag_chunks SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL, "
                "chunk_text=? WHERE id=?",
                (chunk_text, chunk_id),
            )
        else:
            conn.execute("UPDATE rag_chunks SET chunk_text=? WHERE id=?", (chunk_text, chunk_id))
        fts_exists = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid=?", (chunk_id,)
        ).fetchone()[0]
        if fts_exists:
            conn.execute(
                "UPDATE rag_chunks_fts SET (chunk_text, subject, subtopic, tags) = ("
                "SELECT COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), "
                "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
                "FROM rag_chunks WHERE id=?) WHERE rowid=?",
                (chunk_id, chunk_id),
            )
        else:
            conn.execute(
                "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
                "SELECT id, COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), "
                "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
                "FROM rag_chunks WHERE id=?",
                (chunk_id,),
            )
        conn.execute("UPDATE distilled_points SET rag_indexed=1 WHERE id=?", (point_id,))
        conn.execute("RELEASE reuse_chunk")
        return True
    except BaseException:
        conn.execute("ROLLBACK TO reuse_chunk")
        conn.execute("RELEASE reuse_chunk")
        raise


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
    verify_status = status[0]
    qwen_status = status[1] if qwen_gate else None
    if verify_status in NON_SERVABLE_POINT_STATUSES or qwen_status in NON_SERVABLE_POINT_STATUSES:
        return False
    # P6: every other live status is indexed now (clm_lib.schema.point_is_indexable);
    # the suspect hold is no failure. A true return means no transient failure;
    # it does not promise an index write.
    if not point_is_indexable(verify_status, qwen_status):
        return True
    try:
        chunk_text = build_chunk_text(turn, point)
    except ValueError:
        return False
    if _reuse_existing_chunk(conn, point_id, chunk_text):
        return True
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
            "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
            "SELECT id, COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), "
            "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
            "FROM rag_chunks WHERE id=?",
            (chunk_id,),
        )
        conn.execute("UPDATE distilled_points SET rag_indexed = 1 WHERE id = ?", (point_id,))
        conn.execute("RELEASE index_chunk")
        return True
    except sqlite3.IntegrityError:
        conn.execute("ROLLBACK TO index_chunk")
        conn.execute("RELEASE index_chunk")
        return _reuse_existing_chunk(conn, point_id, chunk_text)


def distill(conn: sqlite3.Connection, args: argparse.Namespace) -> dict[str, int]:
    # Explicit candidate mode must branch before any SQL, including load_raw_turns.
    # Turn and judge are supplied by the trusted in-process caller, never JSON/CLI.
    if os.environ.get("CLM_P3_DISTILL", "0") == "1":
        turns = getattr(args, "p3_turns", None)
        judge = getattr(args, "p3_judge", None)
        sink = getattr(args, "p3_candidate_sink", None)
        if (not isinstance(turns, (list, tuple)) or len(turns) > 100 or
                not all(isinstance(turn, RawTurn) for turn in turns) or
                not callable(judge) or not callable(sink)):
            raise ValueError("P3_DISTILL_CANDIDATE_DEPENDENCIES_REQUIRED")
        if conn.in_transaction:
            raise ValueError("P3_DISTILL_MODEL_IN_TRANSACTION")
        candidate_stats = {"raw_seen": len(turns), "points_created": 0,
                           "chunks_indexed": 0, "candidates_emitted": 0}
        for turn in turns:
            candidate = distill_candidate_preview(turn, judge)
            sink(turn.id, candidate)
            candidate_stats["candidates_emitted"] += len(candidate.get("decisions", []))
        return candidate_stats
    raw_turns = load_raw_turns(conn, args.limit, args.include_distilled)
    run_id = None
    if not args.dry_run:
        cur = conn.execute(
            "INSERT INTO distill_runs(started_at, mode) VALUES (?, ?)",
            (utc_now(), "extractive"),
        )
        run_id = int(cur.lastrowid)
        conn.commit()

    stats = {
        "raw_seen": len(raw_turns),
        "points_created": 0,
        "chunks_indexed": 0,
        "skipped": 0,
        "retryable_turns": 0,
        "points_deferred": 0,
        "points_rejected": 0,
        "quarantine_blocked": 0,
    }
    try:
        _distill_turns(conn, args, raw_turns, stats)
        if run_id is not None:
            conn.execute(
                """
                UPDATE distill_runs
                SET finished_at = ?, raw_seen = ?, points_created = ?, chunks_indexed = ?, skipped = ?,
                    error = NULL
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
    except BaseException as exc:
        # P7a 2026-09-28: truoc day loi thoat ra (do that: insert_point nem
        # OperationalError "database is locked") bo lai hang distill_runs voi
        # finished_at NULL mai mai (36 hang mo coi). Dong hang voi loi that roi nem
        # lai DUNG loi goc; neu dong cung loi thi close_orphan_runs cua run sau don.
        if run_id is not None:
            _close_failed_run(conn, run_id, stats, exc)
        raise
    return stats


def _distill_turns(conn: sqlite3.Connection, args: argparse.Namespace,
                   raw_turns: list[RawTurn], stats: dict[str, int]) -> None:
    qwen_gate = has_qwen_gate_columns(conn)
    # Commit each complete turn together with its lifecycle status.
    for turn in raw_turns:
        is_dump, dump_reason = _turn_is_code_dump(turn)
        if is_dump:
            stats["skipped"] += 1
            stats["code_dump_rejected"] = stats.get("code_dump_rejected", 0) + 1
            if not args.dry_run:
                conn.execute(
                    "UPDATE raw_turns SET status = 'skipped' WHERE id = ?",
                    (turn.id,),
                )
                _record_code_dump_skip(conn, turn, dump_reason)
                conn.commit()
            continue

        points = distill_turn(turn, args.max_points_per_turn)
        if not points:
            stats["skipped"] += 1
            if not args.dry_run:
                conn.execute(
                    "UPDATE raw_turns SET status = 'skipped' WHERE id = ?",
                    (turn.id,),
                )
                _record_empty_points_skip(conn, turn)
                conn.commit()
            continue
        if args.dry_run:
            stats["points_created"] += len(points)
            stats["points_deferred"] += len(points)
            continue

        savepoint = "distill_turn_%d" % int(turn.id)
        if not conn.in_transaction:
            conn.execute("BEGIN")
        conn.execute("SAVEPOINT %s" % savepoint)
        created = 0
        indexed = 0
        rejected = 0
        transient_fail = False
        permanent_skip = 0
        blocked_count = 0
        blocked_facts: list[QuarantinedReuseBlocked] = []
        try:
            for point in points:
                # Fix-AAI 2026-08-23 (Bug 1): mot point HONG VINH VIEN khong duoc
                # keo ca turn xuong. Truoc day bat ky point nao fail cung ROLLBACK
                # ca turn roi UPDATE status='captured' -> turn quay ve dau hang doi
                # (load_raw_turns ORDER BY rt.id ASC) va an het ngan sach 500 row
                # moi chu ky, mai mai. Do live: retryable_turns = 408 trong CA 12
                # run gan nhat; 1077/53676 turn co U+FFFD ngay tren dia = mat that,
                # khong bao gio distill duoc. Nhieu turn chi 1/36 point hong.
                # Phan biet 2 loai loi:
                #   - VINH VIEN (build_chunk_text ValueError: mojibake/utf8): bo
                #     rieng point do, giu cac point con lai, KHONG retry.
                #   - TAM THOI (insert_point None, verify gate, IntegrityError):
                #     van rollback ca turn + tra ve 'captured' de thu lai sau.
                try:
                    build_chunk_text(turn, point)
                except ValueError:
                    permanent_skip += 1
                    continue
                # P1FIX S2 (SC-3): one inner try enclosing BOTH insert_point and
                # index_chunk. A quarantine tombstone refuses loudly here; the
                # arm counts it, retains the facts for deferred recording, and
                # CONTINUES to the next point. Other errors still propagate.
                try:
                    point_id = insert_point(conn, turn, point)
                    if point_id is None:
                        transient_fail = True
                        break
                    if not index_chunk(conn, turn, point_id, point):
                        columns = "verify_status, qwen_verify_status" if qwen_gate else "verify_status"
                        status = conn.execute(
                            "SELECT " + columns + " FROM distilled_points WHERE id=?",
                            (point_id,),
                        ).fetchone()
                        if status and any(s in NON_SERVABLE_POINT_STATUSES for s in status):
                            rejected += 1
                            continue
                        transient_fail = True
                        break
                except QuarantinedReuseBlocked as blocked:
                    blocked_count += 1
                    stats["quarantine_blocked"] = stats.get("quarantine_blocked", 0) + 1
                    blocked_facts.append(blocked)
                    continue
                created += 1
                indexed += int(bool(conn.execute(
                    "SELECT rag_indexed FROM distilled_points WHERE id=?", (point_id,)
                ).fetchone()[0]))
            if transient_fail:
                conn.execute("ROLLBACK TO %s" % savepoint)
            conn.execute("RELEASE %s" % savepoint)
        except Exception:
            conn.execute("ROLLBACK TO %s" % savepoint)
            conn.execute("RELEASE %s" % savepoint)
            raise

        # P1FIX S2: deferred recording — the savepoint has SETTLED here
        # (released, or rolled back on the transient-fail path), so the
        # retained facts are recorded on the outer connection and commit
        # with the turn. The generic-exception path re-raised above and
        # never reaches this point (stated boundary, DEC-C1).
        for blocked in blocked_facts:
            _record_quarantine_blocked_skip(conn, turn, blocked.kind, blocked.row_id, blocked.reason)

        if transient_fail:
            # Loi tam thoi: giu 'captured' de chu ky sau thu lai.
            stats["skipped"] += 1
            stats["retryable_turns"] += 1
            conn.execute(
                "UPDATE raw_turns SET status = 'captured' WHERE id = ?",
                (turn.id,),
            )
        elif created:
            stats["points_created"] += created
            stats["chunks_indexed"] += indexed
            stats["points_deferred"] += created - indexed
            stats["points_rejected"] += rejected
            if permanent_skip:
                stats["points_unindexable"] = (
                    stats.get("points_unindexable", 0) + permanent_skip
                )
                stats["turns_partial"] = stats.get("turns_partial", 0) + 1
            conn.execute(
                "UPDATE raw_turns SET status = 'distilled' WHERE id = ?",
                (turn.id,),
            )
        elif blocked_count > 0:
            conn.execute(
                "UPDATE raw_turns SET status = 'skipped' WHERE id = ?",
                (turn.id,),
            )
            stats["skipped"] += 1
            stats["points_rejected"] += rejected
            stats["turns_quarantine_blocked"] = stats.get("turns_quarantine_blocked", 0) + 1
            if permanent_skip > 0:
                stats["points_unindexable"] = stats.get("points_unindexable", 0) + permanent_skip
                stats["turns_unindexable"] = stats.get("turns_unindexable", 0) + 1
                _record_unindexable_skip(conn, turn, permanent_skip)
        elif rejected and not permanent_skip:
            stats["skipped"] += 1
            stats["points_rejected"] += rejected
            conn.execute("UPDATE raw_turns SET status='skipped' WHERE id=?", (turn.id,))
        else:
            stats["points_rejected"] += rejected
            # Every point is permanently rejected/unindexable; do not retry.
            stats["skipped"] += 1
            stats["points_unindexable"] = (
                stats.get("points_unindexable", 0) + permanent_skip
            )
            stats["turns_unindexable"] = stats.get("turns_unindexable", 0) + 1
            conn.execute(
                "UPDATE raw_turns SET status = 'unindexable' WHERE id = ?",
                (turn.id,),
            )
            _record_unindexable_skip(conn, turn, permanent_skip)
        conn.commit()

    if not args.dry_run:
        conn.commit()


# P7a: ghi vao hang cua mot run da chet ma khong tu dong duoc hang (bi kill cung, hoac
# lan dong cung loi). finished_at luc do = thoi diem run sau phat hien, khong phai luc chet.
ORPHAN_RUN_ERROR = "orphaned: run ended without closing its row; finished_at = when a later run found it"


def _close_failed_run(conn: sqlite3.Connection, run_id: int, stats: dict[str, int],
                      exc: BaseException) -> None:
    # Best-effort: rollback phan turn dang do (chua commit) roi ghi hang voi so dem
    # den luc loi + loi that. Loi o day KHONG duoc che loi goc.
    try:
        conn.rollback()
        conn.execute(
            "UPDATE distill_runs SET finished_at = ?, raw_seen = ?, points_created = ?,"
            " chunks_indexed = ?, skipped = ?, error = ? WHERE id = ?",
            (utc_now(), stats["raw_seen"], stats["points_created"], stats["chunks_indexed"],
             stats["skipped"], repr(exc)[:500], run_id),
        )
        conn.commit()
    except sqlite3.Error as close_exc:
        sys.stderr.write(f"[clm_librarian_distill] could not close run {run_id}: {close_exc!r}\n")


def close_orphan_runs(conn: sqlite3.Connection) -> int:
    """Close every distill_runs row still open. Only main() calls this, while it holds
    the 'distill' singleton lock, so no other run is live; if that lock ever fails open,
    the live run's clean finish rewrites error = NULL."""
    if conn.execute("SELECT 1 FROM distill_runs WHERE finished_at IS NULL LIMIT 1").fetchone() is None:
        return 0
    cur = conn.execute(
        "UPDATE distill_runs SET finished_at = ?, error = ? WHERE finished_at IS NULL",
        (utc_now(), ORPHAN_RUN_ERROR),
    )
    conn.commit()
    return cur.rowcount


def search(conn: sqlite3.Connection, query: str, limit: int) -> list[dict[str, object]]:
    from clm_lib.schema import servable_point_sql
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
        LEFT JOIN distilled_points dp ON dp.id = r.point_id
        WHERE rag_chunks_fts MATCH ?
          AND COALESCE(r.deleted_at, '') = ''
          AND NOT EXISTS (SELECT 1 FROM raw_turns rt WHERE rt.id=r.raw_turn_id
                          AND COALESCE(rt.deleted_at, '') <> '')
          AND COALESCE(dp.deleted_at, '') = ''
          {servable_point_sql(table_columns(conn, "distilled_points"), "dp")}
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
                        help="Max distilled points per raw turn (default 10 â€” turns rich in "
                             "rules/principles need >3 to avoid losing abstract-retrievable rules)")
    parser.add_argument("--include-distilled", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--search", type=str, default="")
    parser.add_argument("--search-limit", type=int, default=5)
    return parser.parse_args()


def _qnight_apply_deferred() -> int:
    print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                      "runner": "distill", "reason": "QNIGHT_APPLY_ACTIVE"}))
    return 0


def main() -> int:
    from clm_lib.qnight_apply_pause import apply_active
    from clm_lib.writer_admission import QNightApplyActive
    args = parse_args()
    if not args.search and not args.dry_run:
        if apply_active(args.db.resolve().parent / "qsleep" / "ledger"):
            return _qnight_apply_deferred()
        # F022: overlap guard - a slow distill run must not stack a second one.
        from clm_lib.disk_pressure import writer_admission_decision
        from clm_lib.runlock import acquire_singleton_lock, foreign_writer_running
        admission = writer_admission_decision("distill", args.db)
        if admission.get("defer"):
            print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                              "runner": "distill", "reason": admission["reason"],
                              "admission": admission}, ensure_ascii=False))
            return 0
        if acquire_singleton_lock("distill") is None:
            print(json.dumps({"ok": True, "skipped_overlap": True, "runner": "distill"}))
            return 0
        # Fix-R 2026-08-21 (Anh: chi chay tuan tu, 1 step moi luc): khoa self-name
        # khong thay he khoa qnight JOB_FLAGS -> distill cat ngang phase va gay
        # "database is locked". foreign_writer_running() quet ca hai he.
        _busy = foreign_writer_running("distill")
        if _busy is not None:
            print(json.dumps({"ok": True, "skipped_overlap": True,
                              "runner": "distill", "busy": _busy}))
            return 0
    readonly = bool(args.search or args.dry_run)
    target = args.db.resolve().as_uri() + "?mode=ro" if readonly else str(args.db)
    from clm_lib.writer_admission import connect_writer
    try:
        conn = (sqlite3.connect(target, uri=True, timeout=1.5) if readonly else
                connect_writer(target, timeout=60, writer="distill"))
    except QNightApplyActive:
        return _qnight_apply_deferred()
    orphans_closed: int | None = None
    try:
        if readonly:
            conn.execute("PRAGMA query_only=ON")
        else:
            conn.execute("PRAGMA busy_timeout=60000")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA foreign_keys=ON")
            try:
                init_db(conn)
                # The distill singleton proves no previous distill run is alive.
                orphans_closed = close_orphan_runs(conn)
            except QNightApplyActive:
                raise
            except sqlite3.OperationalError as exc:
                code = (getattr(exc, "sqlite_errorcode", 0) or 0) & 0xFF
                if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise
                conn.rollback()
                print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                                  "skipped_overlap": True, "runner": "distill",
                                  "busy": "sqlite_writer", "error_name": "WRITER_BUSY",
                                  "reason": "SQLITE_BUSY"}, ensure_ascii=False))
                return 0
        if args.search:
            result = {"db": str(args.db), "query": args.search, "results": search(conn, args.search, args.search_limit)}
        else:
            result = {"db": str(args.db), "dry_run": args.dry_run, "stats": distill(conn, args),
                      "orphan_runs_closed": orphans_closed}
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except QNightApplyActive:
        conn.rollback()
        return _qnight_apply_deferred()
    finally:
        if not readonly:
            try:
                conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            except sqlite3.OperationalError:
                pass
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
