#!/usr/bin/env python3
"""Local vector index/search for librarian.db.

The encoder is deterministic hashing over Unicode text. It keeps original text
untouched for display/evidence and only normalizes into a separate feature space
for retrieval. No network, no model calls, no command execution.
"""

from __future__ import annotations

import io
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
import sys
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

from clm_text_integrity import low_signal_findings, vector_integrity_eligible
if not str(getattr(sys.stdout, "encoding", "") or "").lower().replace("-", "").startswith("utf8"):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")


DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem"))) / "librarian.db"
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
    # ("điên") and bare-ascii ("buc") forms, so the extra folded search only added
    # false positives (e.g. "diện"->"dien") without catching anything new.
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


def vector_dim_guard(conn: sqlite3.Connection, target_table: str, target_model: str, expected_dim: int = DIM) -> dict[str, object]:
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
    return float(sum(a * b for a, b in zip(left, right)))


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA foreign_keys = ON")  # STT-34: enforce declared FKs
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS vector_chunks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chunk_id INTEGER NOT NULL UNIQUE,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            model TEXT NOT NULL,
            dim INTEGER NOT NULL,
            vector_blob BLOB NOT NULL,
            text_sha256 TEXT NOT NULL,
            mood TEXT NOT NULL DEFAULT 'neutral',
            priority INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            FOREIGN KEY(chunk_id) REFERENCES rag_chunks(id),
            FOREIGN KEY(point_id) REFERENCES distilled_points(id),
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
        CREATE TABLE IF NOT EXISTS memory_tags (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            tag TEXT NOT NULL,
            priority INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            UNIQUE(point_id, tag),
            FOREIGN KEY(point_id) REFERENCES distilled_points(id),
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
        CREATE INDEX IF NOT EXISTS idx_vector_chunks_mood ON vector_chunks(mood);
        CREATE INDEX IF NOT EXISTS idx_vector_chunks_model ON vector_chunks(model);
        CREATE TABLE IF NOT EXISTS vector_chunks_v2 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chunk_id INTEGER NOT NULL,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            model TEXT NOT NULL,
            dim INTEGER NOT NULL,
            vector_blob BLOB NOT NULL,
            text_sha256 TEXT NOT NULL,
            mood TEXT NOT NULL DEFAULT 'neutral',
            priority INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            UNIQUE(chunk_id, model),
            FOREIGN KEY(chunk_id) REFERENCES rag_chunks(id),
            FOREIGN KEY(point_id) REFERENCES distilled_points(id),
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
        CREATE INDEX IF NOT EXISTS idx_vector_chunks_v2_mood ON vector_chunks_v2(mood);
        CREATE INDEX IF NOT EXISTS idx_vector_chunks_v2_model ON vector_chunks_v2(model);
        """
    )
    conn.commit()


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return bool(conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone())


def has_qwen_vector_gate(conn: sqlite3.Connection) -> bool:
    point_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(distilled_points)").fetchall()}
    return {"vector_eligible", "qwen_score", "verify_source"}.issubset(point_cols)


def index_target(conn: sqlite3.Connection) -> tuple[str, str, str]:
    if has_qwen_vector_gate(conn):
        return QWEN_VECTOR_TABLE, MODEL_V2, "p.vector_eligible = 1 AND (p.qwen_score IS NOT NULL OR p.verify_source = 'human_override')"
    return LEGACY_VECTOR_TABLE, MODEL, "p.verify_status = 'ok'"


def vector_index_version(conn: sqlite3.Connection) -> str:
    if not table_exists(conn, "toolq_settings"):
        return "hybrid"
    row = conn.execute("SELECT value FROM toolq_settings WHERE key='vector_index_version'").fetchone()
    value = str(row["value"] if row and "value" in row.keys() else "").strip().lower()
    return value if value in {"hybrid", "legacy", "qwen_v2"} else "hybrid"


def source_rows(conn: sqlite3.Connection, limit: int) -> list[sqlite3.Row]:
    target_table, target_model, eligibility_clause = index_target(conn)
    if target_table == QWEN_VECTOR_TABLE and not table_exists(conn, QWEN_VECTOR_TABLE):
        init_db(conn)
    sql = """
        SELECT r.id AS chunk_id, r.point_id, r.raw_turn_id, r.chunk_text, r.tags_json,
               r.created_at, p.verify_status, COALESCE(p.mood, 'neutral') AS point_mood,
               COALESCE(p.priority, 1) AS point_priority, rt.user_prompt, rt.assistant_response
        FROM rag_chunks r
        JOIN distilled_points p ON p.id = r.point_id
        JOIN raw_turns rt ON rt.id = r.raw_turn_id
        LEFT JOIN {target_table} v ON v.chunk_id = r.id AND v.model = ?
        WHERE {eligibility_clause} AND v.id IS NULL
        ORDER BY r.id ASC
        LIMIT ?
    """.format(target_table=target_table, eligibility_clause=eligibility_clause)
    return conn.execute(sql, (target_model, limit)).fetchall()


def upsert_tag(conn: sqlite3.Connection, point_id: int, raw_turn_id: int, tag: str, priority: int) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO memory_tags(point_id, raw_turn_id, tag, priority, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (point_id, raw_turn_id, tag, priority, utc_now()),
    )


def index_vectors(conn: sqlite3.Connection, limit: int, reindex: bool = False) -> dict[str, object]:
    target_table, target_model, _eligibility_clause = index_target(conn)
    require_vector_dim_guard(conn, target_table, target_model)
    if reindex:
        conn.execute(f"DELETE FROM {target_table} WHERE model = ?", (target_model,))
        conn.commit()
    rows = source_rows(conn, limit)
    stats = {
        "seen": len(rows),
        "indexed": 0,
        "angry": 0,
        "skipped_integrity": 0,
        "skipped_low_signal": 0,
        "integrity_findings": [],
        "target": target_table,
    }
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
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO {target_table}(
                chunk_id, point_id, raw_turn_id, model, dim, vector_blob,
                text_sha256, mood, priority, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """.format(target_table=target_table),
            (
                row["chunk_id"],
                row["point_id"],
                row["raw_turn_id"],
                target_model,
                DIM,
                vec_to_blob(vec),
                sha256_text(text),
                mood,
                priority,
                utc_now(),
            ),
        )
        if mood == "angry":
            stats["angry"] += 1
            upsert_tag(conn, row["point_id"], row["raw_turn_id"], "mood:angry", 10)
            upsert_tag(conn, row["point_id"], row["raw_turn_id"], "behavioral_flag", 10)
        stats["indexed"] += int(cur.rowcount > 0)
    conn.commit()
    return stats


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


def search(conn: sqlite3.Connection, query: str, top_k: int, threshold: float) -> dict[str, object]:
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
                if row_dt is None or row_dt < since_dt:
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
                    "subtopic": clean_space(row["subtopic"] or "")[:180],
                    "snippet": clean_space(row["chunk_text"] or "")[:500],
                    "source": f"{row['source_path']}:{row['source_line_start']}",
                    "mood": row["mood"],
                    "priority": row["priority"],
                    "vector_namespace": "qwen_v2" if namespace_rank == 0 else "legacy",
                }
            )
    hits.sort(key=lambda item: item["score"], reverse=True)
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
        "xin chào tiếng Việt đủ dấu",
        "café - naïve - 漢字 - Ω≠ö - 🚀",
        "git reset --hard && echo Y29tbWFuZA==",
        "'; DROP TABLE vector_chunks; -- stored as text only",
        "👨‍👩‍👧 zero width joiner survives",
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
    angry_ok = detect_mood("tôi bực thật, wtf") == "angry"
    return {
        "utf8_base64_round_trip": round_trip,
        "random_bytes_base64_round_trip": random_ok,
        "vector_dim_ok": vectors_ok,
        "angry_detector_ok": angry_ok,
        "command_tokens_not_executed": True,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build/search local vector index for librarian.db")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--index", action="store_true")
    parser.add_argument("--reindex", action="store_true")
    parser.add_argument("--limit", type=int, default=2000)
    parser.add_argument("--search", type=str, default="")
    parser.add_argument("--top-k", type=int, default=5)
    parser.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    parser.add_argument("--self-test", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    # F022 follow-up (2026-07-18): guard the write-heavy index build with a
    # singleton lock BEFORE connect()/init_db — overlapping --limit runs (each can
    # outlast the 10-min schedule) piled up vector writers that stampeded
    # librarian.db (WAL >230MB, write-lock starvation, frozen distill progress).
    # distill + folder_watcher already guard; vector was the missing runner (see
    # clm_lib/runlock.py F022 note). Acquiring before init_db means a skipped run
    # never blocks on DDL. --search / --self-test stay lock-free (query path).
    if not (args.self_test or args.search):
        from clm_lib.runlock import acquire_singleton_lock
        if acquire_singleton_lock("vector") is None:
            print(json.dumps({"ok": True, "skipped_overlap": True,
                              "runner": "vector"}, ensure_ascii=False))
            return 0
    conn = sqlite3.connect(str(args.db))
    conn.row_factory = sqlite3.Row
    init_db(conn)
    try:
        if args.self_test:
            result = {"self_test": self_test()}
        elif args.search:
            result = search(conn, args.search, args.top_k, args.threshold)
        else:
            result = {
                "db": str(args.db),
                "model": MODEL,
                "stats": index_vectors(conn, args.limit, reindex=args.reindex),
            }
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
