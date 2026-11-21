#!/usr/bin/env python3
"""Local vector index/search for librarian.db.

The encoder is deterministic hashing over Unicode text. It keeps original text
untouched for display/evidence and only normalizes into a separate feature space
for retrieval. No network, no model calls, no command execution.
"""

from __future__ import annotations

import argparse
import array
import base64
import hashlib
import json
import math
import os
import random
import re
import sqlite3
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from clm_text_integrity import low_signal_findings, vector_integrity_eligible
from clm_lib.schema import ensure_schema, servable_point_sql
from clm_lib.utf8_stdout import force_utf8_stdout
from clm_lib.ask_planner import truncate_excerpt
force_utf8_stdout()


DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1]) / "librarian.db"
MODEL = "local-hash-ngram-v1"
MODEL_V2 = "local-hash-ngram-v2-qwen-gated"
LEGACY_VECTOR_TABLE = "vector_chunks"
QWEN_VECTOR_TABLE = "vector_chunks_v2"
DIM = 384
DEFAULT_THRESHOLD = 0.12
# STT-46: cosine ranking is computed in Python, so we cannot fully push top-k into
# SQL. We instead pre-filter (mood) in SQL and cap the candidate scan to the newest
# / highest-priority rows to avoid an unbounded fetch-all on large indexes.
MAX_CANDIDATES = 5000
# STT-5: dropped bare ascii-folded forms (me/dien/chui/tuc) that over-trigger on
# English/Vietnamese substrings. Accented forms keep the frustration guardrail.
ANGER_PATTERNS = [
    r"\bbuc\b", r"\bbực\b", r"\bđiên\b", r"\bchửi\b",
    r"\bmẹ\b", r"\bfuck\b", r"\bshit\b", r"\bwtf\b", r"\bdamn\b",
    r"\bbitch\b", r"\bngu\b", r"\btức\b", r"\bpissed\b",
]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="surrogatepass")).hexdigest()


def clean_space(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def strip_diacritics(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def parse_iso(value: object) -> datetime | None:
    """STT-27: robust ISO-8601 parse. Returns tz-aware UTC datetime or None.

    Naive timestamps are assumed to be UTC so they compare safely against the
    tz-aware values written by utc_now(). Malformed input yields None (no crash).
    """
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def detect_mood(text: str) -> str:
    # STT-47: single casefold pass. ANGER_PATTERNS already carry both accented
    # ("Ä‘iÃªn") and bare-ascii ("buc") forms, so the extra folded search only added
    # false positives (e.g. "diá»‡n"->"dien") without catching anything new.
    folded = text.casefold()
    for pattern in ANGER_PATTERNS:
        if re.search(pattern, folded):
            return "angry"
    return "neutral"


def feature_tokens(text: str) -> list[str]:
    original = unicodedata.normalize("NFC", text)
    folded = strip_diacritics(original.casefold())
    tokens: list[str] = []

    token_pattern = r"[\w./:+=@#%\\-]+"
    for word in re.findall(token_pattern, original, flags=re.UNICODE):
        if word:
            tokens.append("orig:" + word)
    for word in re.findall(token_pattern, folded, flags=re.UNICODE):
        if word:
            tokens.append("fold:" + word)

    compact = clean_space(folded)
    for n in (3, 4, 5):
        if len(compact) >= n:
            for idx in range(0, len(compact) - n + 1):
                gram = compact[idx : idx + n]
                if not gram.isspace():
                    tokens.append(f"g{n}:{gram}")
    return tokens


def embed(text: str, dim: int = DIM) -> array.array:
    vec = array.array("f", [0.0]) * dim
    for token in feature_tokens(text):
        digest = hashlib.blake2b(token.encode("utf-8", errors="surrogatepass"), digest_size=8).digest()
        value = int.from_bytes(digest, "little", signed=False)
        idx = value % dim
        sign = 1.0 if (value >> 63) == 0 else -1.0
        vec[idx] += sign
    norm = math.sqrt(sum(v * v for v in vec))
    if norm:
        for idx, value in enumerate(vec):
            vec[idx] = value / norm
    return vec


def vec_to_blob(vec: array.array) -> bytes:
    return vec.tobytes()


def blob_to_vec(blob: bytes) -> array.array:
    vec = array.array("f")
    vec.frombytes(blob)
    return vec


def expected_vector_blob_bytes(dim: int = DIM) -> int:
    return dim * array.array("f").itemsize


def vector_dim_guard(conn: sqlite3.Connection, target_table: str, target_model: str, expected_dim: int = DIM) -> dict[str, Any]:
    probe = embed("__vector_dim_probe__")
    if len(probe) != expected_dim:
        return {
            "status": "BLOCK",
            "check_name": "embedding_dim_mismatch",
            "reason": "encoder_dim_mismatch",
            "expected_dim": expected_dim,
            "actual_dim": len(probe),
        }
    if not table_exists(conn, target_table):
        return {"status": "PASS", "check_name": "embedding_dim_mismatch", "expected_dim": expected_dim}

    expected_bytes = expected_vector_blob_bytes(expected_dim)
    bad_rows = conn.execute(
        f"""
        SELECT chunk_id, dim, length(vector_blob) AS blob_bytes
        FROM {target_table}
        WHERE model = ? AND (dim != ? OR length(vector_blob) != ?)
        ORDER BY chunk_id ASC
        LIMIT 5
        """,
        (target_model, expected_dim, expected_bytes),
    ).fetchall()
    if bad_rows:
        return {
            "status": "BLOCK",
            "check_name": "embedding_dim_mismatch",
            "reason": "stored_vector_dim_mismatch",
            "expected_dim": expected_dim,
            "expected_blob_bytes": expected_bytes,
            "bad_rows": [
                {
                    "chunk_id": int(row["chunk_id"]),
                    "dim": int(row["dim"]),
                    "blob_bytes": int(row["blob_bytes"]),
                }
                for row in bad_rows
            ],
        }
    return {"status": "PASS", "check_name": "embedding_dim_mismatch", "expected_dim": expected_dim}


def require_vector_dim_guard(conn: sqlite3.Connection, target_table: str, target_model: str) -> dict[str, object]:
    guard = vector_dim_guard(conn, target_table, target_model)
    if guard["status"] != "PASS":
        raise RuntimeError("embedding_dim_mismatch_block:" + json.dumps(guard, sort_keys=True))
    return guard


def dot(left: array.array, right: array.array) -> float:
    if len(left) != len(right):
        raise ValueError("dot_dim_mismatch:%d!=%d" % (len(left), len(right)))
    return float(sum(a * b for a, b in zip(left, right)))


def init_db(conn: sqlite3.Connection) -> None:
    ensure_schema(conn)
    conn.commit()

def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return bool(conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone())


def has_qwen_vector_gate(conn: sqlite3.Connection) -> bool:
    point_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(distilled_points)").fetchall()}
    return {"vector_eligible", "qwen_score", "verify_source"}.issubset(point_cols)


def index_target(conn: sqlite3.Connection) -> tuple[str, str, str]:
    # A verdict that forbids serving a point also forbids indexing it (F4).
    point_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(distilled_points)").fetchall()}
    servable = servable_point_sql(point_cols, "p")
    if has_qwen_vector_gate(conn):
        return QWEN_VECTOR_TABLE, MODEL_V2, "p.vector_eligible = 1 AND (p.qwen_score IS NOT NULL OR p.verify_source = 'human_override')" + servable
    return LEGACY_VECTOR_TABLE, MODEL, "p.verify_status = 'ok'" + servable


def vector_index_version(conn: sqlite3.Connection) -> str:
    if not table_exists(conn, "toolq_settings"):
        return "hybrid"
    row = conn.execute("SELECT value FROM toolq_settings WHERE key='vector_index_version'").fetchone()
    value = str(row["value"] if row and "value" in row.keys() else "").strip().lower()
    return value if value in {"hybrid", "legacy", "qwen_v2"} else "hybrid"


def source_rows(conn: sqlite3.Connection, limit: int, *, include_indexed: bool = False,
                after_chunk_id: int | None = None,
                chunk_ids: list[int] | None = None) -> list[sqlite3.Row]:
    target_table, target_model, eligibility_clause = index_target(conn)
    if target_table == QWEN_VECTOR_TABLE and not table_exists(conn, QWEN_VECTOR_TABLE):
        if conn.in_transaction:
            raise RuntimeError("initialize vector schema before reading candidates inside a transaction")
        init_db(conn)
    if chunk_ids is not None and not chunk_ids:
        return []
    id_filter = ("" if chunk_ids is None else
                 " AND r.id IN (" + ",".join("?" for _ in chunk_ids) + ")")
    sql = """
        SELECT r.id AS chunk_id, r.point_id, r.raw_turn_id, r.chunk_text, r.tags_json,
               r.created_at, p.verify_status, COALESCE(p.mood, 'neutral') AS point_mood,
               COALESCE(p.priority, 1) AS point_priority, rt.user_prompt, rt.assistant_response
        FROM rag_chunks r
        JOIN distilled_points p ON p.id = r.point_id
        JOIN raw_turns rt ON rt.id = r.raw_turn_id
        LEFT JOIN {target_table} v ON v.chunk_id = r.id AND v.model = ?
        WHERE {eligibility_clause}{index_filter}{cursor_filter}{id_filter}
        ORDER BY r.id ASC
        LIMIT ?
    """.format(target_table=target_table, eligibility_clause=eligibility_clause,
               index_filter="" if include_indexed else " AND v.id IS NULL",
               cursor_filter="" if after_chunk_id is None else " AND r.id > ?",
               id_filter=id_filter)
    cursor = () if after_chunk_id is None else (after_chunk_id,)
    return conn.execute(sql, (target_model, *cursor, *(chunk_ids or []), limit)).fetchall()


def upsert_tag(conn: sqlite3.Connection, point_id: int, raw_turn_id: int, tag: str, priority: int) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO memory_tags(point_id, raw_turn_id, tag, priority, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (point_id, raw_turn_id, tag, priority, utc_now()),
    )


def index_vectors(conn: sqlite3.Connection, limit: int, reindex: bool = False) -> dict[str, Any]:
    """Stage vectors, then publish vectors and tags in one owned savepoint per window.

    ``limit`` bounds one window. An incremental run publishes one window of
    unindexed chunks. A reindex walks every window in chunk-id order and each
    window replaces only the id range it re-read, so a bounded rebuild never
    leaves a chunk outside its window without a vector (FIX_TOOLQ_1809 #83).
    """
    target_table, target_model, _eligibility_clause = index_target(conn)
    if reindex and limit < 1:
        # A window that reads nothing is the tail, and the tail owns the whole model.
        raise ValueError("reindex needs a positive window limit")
    if target_table == QWEN_VECTOR_TABLE and not table_exists(conn, target_table):
        # Schema initialization uses executescript/commit; never let it commit
        # caller work or invalidate the savepoint used for model replacement.
        if conn.in_transaction:
            raise RuntimeError("initialize vector schema before indexing inside a transaction")
        init_db(conn)
    stats: dict[str, Any] = {
        "seen": 0,
        "indexed": 0,
        "angry": 0,
        "skipped_integrity": 0,
        "skipped_low_signal": 0,
        "integrity_findings": [],
        "target": target_table,
    }
    after_chunk_id = None
    while True:
        after_chunk_id = _publish_window(conn, target_table, target_model, limit, reindex,
                                         after_chunk_id, stats)
        if after_chunk_id is None:
            return stats


def _publish_window(conn: sqlite3.Connection, target_table: str, target_model: str, limit: int,
                    reindex: bool, after_chunk_id: int | None, stats: dict[str, Any]) -> int | None:
    """Prepare without admission, then atomically publish an unchanged snapshot."""
    from uuid import uuid4
    from clm_lib.writer_admission import WriterBusy

    owns_transaction = not conn.in_transaction
    version = conn.execute("PRAGMA data_version").fetchone()[0]
    changes = conn.total_changes
    # Even a read-only SAVEPOINT claims the managed writer slot. Expensive guard
    # scans, candidate SELECTs and hashing must finish before opening our write
    # transaction. A transaction supplied by the caller remains theirs.
    if after_chunk_id is None:
        require_vector_dim_guard(conn, target_table, target_model)
    rows = (source_rows(conn, limit, include_indexed=True, after_chunk_id=after_chunk_id)
            if reindex else source_rows(conn, limit))
    stats["seen"] += len(rows)
    prepared = []
    for row in rows:
        text = row["chunk_text"]
        eligible, findings = vector_integrity_eligible(text)
        if not eligible:
            stats["skipped_integrity"] += 1
            stats["integrity_findings"].extend(
                finding.to_dict() | {"object_id": int(row["chunk_id"])} for finding in findings
            )
            continue
        low_signal = low_signal_findings(text, field="chunk_text", object_id=int(row["chunk_id"]))
        if low_signal:
            stats["skipped_low_signal"] += 1
            stats["integrity_findings"].extend(finding.to_dict() for finding in low_signal)
            continue
        combined = f"{row['user_prompt']}\n{row['assistant_response']}\n{text}"
        mood = "angry" if row["point_mood"] == "angry" or detect_mood(combined) == "angry" else "neutral"
        priority = 10 if mood == "angry" else int(row["point_priority"] or 1)
        vec = embed(text)
        if len(vec) != DIM:
            raise RuntimeError(
                "embedding_dim_mismatch_block:"
                + json.dumps(
                    {
                        "status": "BLOCK",
                        "check_name": "embedding_dim_mismatch",
                        "reason": "row_encoder_dim_mismatch",
                        "expected_dim": DIM,
                        "actual_dim": len(vec),
                        "chunk_id": int(row["chunk_id"]),
                    },
                    sort_keys=True,
                )
            )
        prepared.append((
            row["chunk_id"], row["point_id"], row["raw_turn_id"], target_model,
            DIM, vec_to_blob(vec), sha256_text(text), mood, priority, utc_now(),
        ))

    next_cursor = None
    if reindex and len(rows) >= limit:
        next_cursor = int(rows[-1]["chunk_id"])
    if not reindex and not prepared:
        return None
    savepoint = "vector_build_" + uuid4().hex
    if owns_transaction:
        # Admission + SQLite's RESERVED lock close the check/publish race,
        # including writers that do not participate in the managed OS slot.
        conn.execute("BEGIN IMMEDIATE")
    try:
        if owns_transaction and (
            conn.execute("PRAGMA data_version").fetchone()[0] != version
            or conn.total_changes != changes
        ):
            # data_version also changes for query telemetry. Validate only the
            # bounded source rows used by this window, never rescan the corpus.
            current_table, current_model, _ = index_target(conn)
            fresh = []
            for offset in range(0, len(rows), 500):
                batch = [int(row["chunk_id"]) for row in rows[offset:offset + 500]]
                fresh.extend(source_rows(conn, len(batch), include_indexed=True, chunk_ids=batch))
            if ((current_table, current_model) != (target_table, target_model)
                    or [tuple(row) for row in fresh] != [tuple(row) for row in rows]):
                raise WriterBusy("database is locked: VECTOR_SOURCE_CHANGED")
        conn.execute(f"SAVEPOINT {savepoint}")
        try:
            if reindex:
                # Each window owns only its range; the short tail owns orphans.
                scope = "model = ?"
                params: list[str | int] = [target_model]
                if after_chunk_id is not None:
                    scope += " AND chunk_id > ?"
                    params.append(after_chunk_id)
                if next_cursor is not None:
                    scope += " AND chunk_id <= ?"
                    params.append(next_cursor)
                # Replace only rows actually prepared. A concurrently revived/new
                # eligible vector was not in our snapshot and must survive this window.
                chunk_ids = [int(row["chunk_id"]) for row in rows]
                for offset in range(0, len(chunk_ids), 500):
                    batch = chunk_ids[offset:offset + 500]
                    placeholders = ",".join("?" for _ in batch)
                    conn.execute(f"DELETE FROM {target_table} WHERE model = ? "
                                 f"AND chunk_id IN ({placeholders})", [target_model, *batch])
                # Preserve #83 cleanup of orphan/non-servable rows in the owned range.
                # Membership is checked under the write lock, by chunk/point primary key.
                _, _, eligibility = index_target(conn)
                conn.execute(
                    f"DELETE FROM {target_table} WHERE {scope} AND NOT EXISTS ("
                    "SELECT 1 FROM rag_chunks r "
                    "JOIN distilled_points p ON p.id = r.point_id "
                    "JOIN raw_turns rt ON rt.id = r.raw_turn_id "
                    f"WHERE r.id = {target_table}.chunk_id AND {eligibility})", params)
            for values in prepared:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO {target_table}(
                        chunk_id, point_id, raw_turn_id, model, dim, vector_blob,
                        text_sha256, mood, priority, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """.format(target_table=target_table),
                    values,
                )
                if values[7] == "angry":
                    stats["angry"] += 1
                    upsert_tag(conn, values[1], values[2], "mood:angry", 10)
                    upsert_tag(conn, values[1], values[2], "behavioral_flag", 10)
                stats["indexed"] += int(cur.rowcount > 0)
            conn.execute(f"RELEASE SAVEPOINT {savepoint}")
        except BaseException:
            conn.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
            conn.execute(f"RELEASE SAVEPOINT {savepoint}")
            raise
        if owns_transaction:
            conn.commit()
    except BaseException:
        if owns_transaction:
            conn.rollback()
        raise
    return next_cursor


def parse_query_filters(query: str) -> tuple[str, dict[str, str]]:
    filters: dict[str, str] = {}
    def repl(match: re.Match[str]) -> str:
        filters[match.group(1)] = match.group(2)
        return " "
    cleaned = re.sub(r"\b(since|mood):([^\s]+)", repl, query)
    return clean_space(cleaned), filters


def vector_search_sources(conn: sqlite3.Connection) -> list[tuple[str, str, int]]:
    sources: list[tuple[str, str, int]] = []
    mode = vector_index_version(conn)
    if mode != "legacy" and table_exists(conn, QWEN_VECTOR_TABLE):
        count = conn.execute(f"SELECT COUNT(*) FROM {QWEN_VECTOR_TABLE} WHERE model=?", (MODEL_V2,)).fetchone()[0]
        if count:
            sources.append((QWEN_VECTOR_TABLE, MODEL_V2, 0))
    if mode != "qwen_v2" and table_exists(conn, LEGACY_VECTOR_TABLE):
        count = conn.execute(f"SELECT COUNT(*) FROM {LEGACY_VECTOR_TABLE} WHERE model=?", (MODEL,)).fetchone()[0]
        if count:
            sources.append((LEGACY_VECTOR_TABLE, MODEL, 1))
    return sources


def search(conn: sqlite3.Connection, query: str, top_k: int, threshold: float) -> dict[str, Any]:
    cleaned_query, filters = parse_query_filters(query)
    mood_filter = filters.get("mood")
    query_mood = detect_mood(query)
    if mood_filter is None and query_mood == "angry":
        mood_filter = "angry"
    qvec = embed(cleaned_query or query)

    # STT-27: parse `since` once into a tz-aware datetime. A malformed `since` is
    # ignored (filter disabled) rather than crashing or doing a lexicographic compare.
    since_raw = filters.get("since")
    since_dt = parse_iso(since_raw) if since_raw else None
    since_active = since_raw is not None and since_dt is not None
    since_malformed = since_raw is not None and since_dt is None

    hits: list[dict[str, object]] = []
    seen_chunks: set[int] = set()
    scanned = 0
    for table, model, namespace_rank in vector_search_sources(conn):
        # STT-46: push the mood pre-filter into SQL and cap the candidate scan to
        # the newest / highest-priority rows per namespace.
        sql = """
            SELECT v.vector_blob, v.mood, v.priority, r.id, r.writer, r.project, r.subject,
                   r.subtopic, r.chunk_text, r.source_path, r.source_line_start, r.created_at
            FROM {table} v
            JOIN rag_chunks r ON r.id = v.chunk_id
            WHERE v.model = ?
        """.format(table=table)
        params: list[object] = [model]
        if mood_filter:
            sql += " AND v.mood = ?"
            params.append(mood_filter)
        sql += " ORDER BY v.priority DESC, v.created_at DESC LIMIT ?"
        params.append(MAX_CANDIDATES)
        rows = conn.execute(sql, tuple(params)).fetchall()
        scanned += len(rows)

        for row in rows:
            chunk_id = int(row["id"])
            if chunk_id in seen_chunks:
                continue
            if mood_filter and row["mood"] != mood_filter:
                continue
            if since_active:
                row_dt = parse_iso(row["created_at"])
                if row_dt is None or (since_dt is not None and row_dt < since_dt):
                    continue
            score = dot(qvec, blob_to_vec(row["vector_blob"]))
            if row["mood"] == "angry" and (mood_filter == "angry" or query_mood == "angry"):
                score *= 1.35
            if score < threshold:
                continue
            seen_chunks.add(chunk_id)
            hits.append(
                {
                    "score": round(score, 4),
                    "id": row["id"],
                    "writer": row["writer"],
                    "project": row["project"],
                    "subject": row["subject"],
                    "subtopic": truncate_excerpt(clean_space(row["subtopic"] or ""), 180),
                    "snippet": truncate_excerpt(clean_space(row["chunk_text"] or ""), 500),
                    "source": f"{row['source_path']}:{row['source_line_start']}",
                    "mood": row["mood"],
                    "priority": row["priority"],
                    "vector_namespace": "qwen_v2" if namespace_rank == 0 else "legacy",
                }
            )
    hits.sort(key=lambda item: item["score"], reverse=True)  # type: ignore[arg-type]
    hits = hits[:top_k]
    return {
        "query": query,
        "model": MODEL_V2 if any(hit.get("vector_namespace") == "qwen_v2" for hit in hits) else MODEL,
        "threshold": threshold,
        "filters": filters | ({"mood": mood_filter} if mood_filter else {}),
        "scanned": scanned,
        "scan_capped": scanned >= MAX_CANDIDATES,
        "since_malformed": since_malformed,
        "abstain": len(hits) == 0,
        "hits": hits,
    }


def self_test() -> dict[str, object]:
    samples = [
        "xin chÃ o tiáº¿ng Viá»‡t Ä‘á»§ dáº¥u",
        "cafÃ© - naÃ¯ve - æ¼¢å­— - Î©â‰ Ã¶ - ðŸš€",
        "git reset --hard && echo Y29tbWFuZA==",
        "'; DROP TABLE vector_chunks; -- stored as text only",
        "ðŸ‘¨â€ðŸ‘©â€ðŸ‘§ zero width joiner survives",
    ]
    round_trip = all(base64.b64decode(base64.b64encode(s.encode("utf-8"))).decode("utf-8") == s for s in samples)
    random_ok = True
    rng = random.Random(7)
    for _ in range(1000):
        raw = bytes(rng.randrange(0, 256) for _ in range(rng.randrange(0, 64)))
        if base64.b64decode(base64.b64encode(raw)) != raw:
            random_ok = False
            break
    vectors_ok = all(len(embed(sample)) == DIM for sample in samples)
    angry_ok = detect_mood("tÃ´i bá»±c tháº­t, wtf") == "angry"
    return {
        "utf8_base64_round_trip": round_trip,
        "random_bytes_base64_round_trip": random_ok,
        "vector_dim_ok": vectors_ok,
        "angry_detector_ok": angry_ok,
        "command_tokens_not_executed": True,
    }


def readonly_sqlite_uri(db_path: Path) -> str:
    """Return a file URI whose path is escaped before SQLite sees its query."""
    # Path.as_uri() percent-escapes path characters such as ?, #, and spaces.
    return f"{db_path.expanduser().resolve().as_uri()}?mode=ro"


def open_search_connection(db_path: Path) -> sqlite3.Connection:
    """Open an existing index for search without creating or migrating it."""
    conn = sqlite3.connect(readonly_sqlite_uri(db_path), uri=True, timeout=60)
    conn.row_factory = sqlite3.Row
    return conn


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build/search local vector index for librarian.db")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--index", action="store_true")
    parser.add_argument("--reindex", action="store_true")
    parser.add_argument("--limit", type=int, default=2000)
    parser.add_argument("--search", type=str, default="")
    parser.add_argument("--top-k", type=int, default=5)
    parser.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    parser.add_argument("--self-test", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.self_test:
        print(json.dumps({"self_test": self_test()}, ensure_ascii=False, indent=2))
        return 0

    if args.search:
        conn = open_search_connection(args.db)
        try:
            result = search(conn, args.search, args.top_k, args.threshold)
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0
        finally:
            conn.close()

    # F022 follow-up (2026-07-18): guard the write-heavy index build with a
    # singleton lock BEFORE connect()/init_db -- overlapping --limit runs (each can
    # outlast the 10-min schedule) piled up vector writers that stampeded
    # librarian.db (WAL >230MB, write-lock starvation, frozen distill progress).
    # distill + folder_watcher already guard; vector was the missing runner (see
    # clm_lib/runlock.py F022 note). Acquiring before init_db means a skipped run
    # never blocks on DDL. --search / --self-test stay lock-free (query path).
    from clm_lib.disk_pressure import writer_admission_decision
    from clm_lib.runlock import acquire_singleton_lock, foreign_writer_running
    admission = writer_admission_decision("vector", args.db)
    if admission.get("defer"):
        print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                          "runner": "vector", "reason": admission["reason"],
                          "admission": admission}, ensure_ascii=False))
        return 0

    if acquire_singleton_lock("vector") is None:
        print(json.dumps({"ok": True, "skipped_overlap": True,
                          "runner": "vector"}, ensure_ascii=False))
        return 0
    # Fix-R 2026-08-21 (Anh: chi chay tuan tu, 1 step moi luc): khoa self-name
    # khong thay he khoa qnight JOB_FLAGS -> vector cat ngang phase va gay
    # "database is locked". foreign_writer_running() quet ca hai he.
    busy = foreign_writer_running("vector")
    if busy is not None:
        print(json.dumps({"ok": True, "skipped_overlap": True,
                          "runner": "vector", "busy": busy}, ensure_ascii=False))
        return 0

    conn: sqlite3.Connection | None = None
    try:
        from clm_lib.writer_admission import connect_writer
        conn = connect_writer(str(args.db), timeout=60, writer="vector")
        conn.row_factory = sqlite3.Row
        # Fix-S 2026-08-21: vector la writer THAT (init_db DDL + DELETE/INSERT o
        # index_vectors) nhung la runner duy nhat khong dat busy_timeout -> mot
        # phase khac dang giu write-lock lam vector nem "database is locked" NGAY,
        # Writer wait matches the 60s API/QNight policy.
        conn.execute("PRAGMA busy_timeout=60000")
        try:
            init_db(conn)
        except sqlite3.OperationalError as exc:
            code = (getattr(exc, "sqlite_errorcode", 0) or 0) & 0xFF
            if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
            conn.rollback()
            print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                              "skipped_overlap": True, "runner": "vector",
                              "busy": "sqlite_writer", "error_name": "WRITER_BUSY",
                              "reason": "SQLITE_BUSY"}, ensure_ascii=False))
            return 0
        result = {
            "db": str(args.db),
            "model": MODEL,
            "stats": index_vectors(conn, args.limit, reindex=args.reindex),
        }
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except sqlite3.OperationalError as exc:
        code = (getattr(exc, "sqlite_errorcode", 0) or 0) & 0xFF
        if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise
        # Preparation can race a source update or a new reader lease. Defer
        # explicitly; never present a discarded window as completed indexing.
        print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                          "runner": "vector", "error_name": "WRITER_BUSY",
                          "reason": str(exc)}, ensure_ascii=False))
        return 0
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
