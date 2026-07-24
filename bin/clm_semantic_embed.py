"""Semantic embedding index for librarian.db using bge-m3 via HTTP embedding server.

Stores float32 embeddings in vector_chunks_semantic table. Uses dot product
for cosine similarity (embeddings are L2-normalized by the server).
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

try:
    import numpy as np
except ModuleNotFoundError as exc:  # Pure helpers (for example RRF) stay usable.
    np = None
    _NUMPY_IMPORT_ERROR: Exception | None = exc
else:
    _NUMPY_IMPORT_ERROR = None


def _require_numpy():
    if np is None:
        raise RuntimeError(
            "numpy is required for semantic vector operations; "
            "install numpy in the Python environment running ToolQ"
        ) from _NUMPY_IMPORT_ERROR
    return np

DEFAULT_MODEL_URL = "http://127.0.0.1:8089/v1/embeddings"
MODEL_VERSION = "bge-m3-q8"
DIM = 1024
DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem"))) / "librarian.db"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# 1. Table creation
# ---------------------------------------------------------------------------

def ensure_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS vector_chunks_semantic (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chunk_id INTEGER NOT NULL,
            point_id INTEGER,
            embedding BLOB NOT NULL,
            dim INTEGER NOT NULL,
            model_version TEXT,
            created_at TEXT NOT NULL,
            UNIQUE(chunk_id, model_version)
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_vcs_chunk_model "
        "ON vector_chunks_semantic(chunk_id, model_version)"
    )
    conn.commit()


# ---------------------------------------------------------------------------
# 2. Embed text via HTTP
# ---------------------------------------------------------------------------

# bge-m3 server enforces a physical batch size of 512 tokens. Long chunk_text
# (esp. Vietnamese, ~2.1 chars/token) exceeds that and the server replies
# HTTP 500 "input ... too large". Split on a char budget safely under the cap,
# embed each segment, then mean-pool + L2-normalize so the stored vector stays
# a single 1024-d unit vector compatible with dot-product cosine.
# NOTE: 500 chars is safe for code/regex content where escape sequences (\\s,
# \\d, \\w) tokenize denser than natural language — 1000 chars of regex can
# exceed the 512-token cap even though 1000 chars of prose fits.
_MAX_EMBED_CHARS = 500  # ~238 tokens Vietnamese / ~250 English / safe for regex-dense code


def _embed_segment(text: str, model_url: str) -> np.ndarray:
    _require_numpy()
    payload = json.dumps({"input": text, "model": "bge-m3"}).encode("utf-8")
    req = urllib.request.Request(
        model_url,
        data=payload,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    vec = np.array(data["data"][0]["embedding"], dtype=np.float32)
    if vec.shape[0] != DIM:
        raise RuntimeError(f"dim mismatch: expected {DIM}, got {vec.shape[0]}")
    return vec


def embed_text(text: str, model_url: str = DEFAULT_MODEL_URL) -> np.ndarray:
    _require_numpy()
    # Split over-long text into segments under the server's 512-token batch cap.
    # Split on sentence/clause boundaries when possible to keep semantic units.
    if len(text) <= _MAX_EMBED_CHARS:
        segments = [text]
    else:
        segments: list[str] = []
        buf = ""
        for clause in text.replace("\n", " ").split(". "):
            clause = clause.strip()
            if not clause:
                continue
            if len(buf) + len(clause) + 2 <= _MAX_EMBED_CHARS:
                buf = f"{buf}. {clause}" if buf else clause
            else:
                if buf:
                    segments.append(buf)
                if len(clause) <= _MAX_EMBED_CHARS:
                    buf = clause
                else:
                    # Hard-wrap an oversized clause on word boundaries.
                    words = clause.split(" ")
                    buf = ""
                    for w in words:
                        if len(buf) + len(w) + 1 <= _MAX_EMBED_CHARS:
                            buf = f"{buf} {w}" if buf else w
                        else:
                            if buf:
                                segments.append(buf)
                            buf = w
                    if not buf:
                        buf = clause[:_MAX_EMBED_CHARS]
        if buf:
            segments.append(buf)

    last_err: Exception | None = None
    for attempt in range(2):  # 1 retry per segment batch
        try:
            vecs = [_embed_segment(seg, model_url) for seg in segments]
            if len(vecs) == 1:
                return vecs[0]
            pooled = np.mean(np.stack(vecs), axis=0)
            norm = np.linalg.norm(pooled)
            if norm:
                pooled = pooled / norm
            return pooled.astype(np.float32)
        except Exception as exc:
            last_err = exc
            if attempt == 0:
                # Hard-truncate fallback: if a segment still exceeds the server's
                # token cap (regex-dense content tokenizes denser than prose),
                # re-split every segment to 300 chars and retry once.
                segments = [seg[i:i + 300] for seg in segments for i in range(0, len(seg), 300)]
                continue
            raise RuntimeError(f"embed_text failed after retry: {last_err}") from last_err
    raise RuntimeError(f"embed_text unreachable: {last_err}")  # pragma: no cover


# ---------------------------------------------------------------------------
# 3. Select pending chunks
# ---------------------------------------------------------------------------

def select_pending(conn: sqlite3.Connection, model_version: str = MODEL_VERSION) -> list[sqlite3.Row]:
    sql = """
        SELECT r.id AS chunk_id, r.point_id, r.chunk_text
        FROM rag_chunks r
        JOIN distilled_points dp ON dp.id = r.point_id
        LEFT JOIN vector_chunks_semantic v
            ON v.chunk_id = r.id AND v.model_version = ?
        WHERE dp.vector_eligible = 1
          AND v.id IS NULL
        ORDER BY r.id ASC
    """
    return conn.execute(sql, (model_version,)).fetchall()


# ---------------------------------------------------------------------------
# 4. Index
# ---------------------------------------------------------------------------

def index(
    conn: sqlite3.Connection,
    apply: bool = False,
    limit: int = 2000,
    model_url: str = DEFAULT_MODEL_URL,
    model_version: str = MODEL_VERSION,
) -> dict[str, object]:
    ensure_table(conn)
    pending = select_pending(conn, model_version)
    if limit:
        pending = pending[:limit]

    stats: dict[str, object] = {
        "pending": len(pending),
        "encoded": 0,
        "inserted": 0,
        "errors": 0,
        "dry_run": not apply,
    }

    for row in pending:
        try:
            vec = embed_text(row["chunk_text"], model_url)
            blob = vec.tobytes()
            assert len(blob) == DIM * 4, f"blob size mismatch: {len(blob)}"
            stats["encoded"] = int(stats["encoded"]) + 1
            if apply:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO vector_chunks_semantic
                        (chunk_id, point_id, embedding, dim, model_version, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (row["chunk_id"], row["point_id"], blob, DIM, model_version, utc_now()),
                )
                stats["inserted"] = int(stats["inserted"]) + int(cur.rowcount > 0)
        except Exception as exc:
            stats["errors"] = int(stats["errors"]) + 1
            print(f"[WARN] chunk_id={row['chunk_id']} error: {exc}", file=sys.stderr)
            continue

    if apply:
        conn.commit()

    return stats


# ---------------------------------------------------------------------------
# 5. Semantic search
# ---------------------------------------------------------------------------

def semantic_search(
    conn: sqlite3.Connection,
    query: str,
    top_k: int = 5,
    model_url: str = DEFAULT_MODEL_URL,
    model_version: str = MODEL_VERSION,
) -> list[dict[str, object]]:
    _require_numpy()
    qvec = embed_text(query, model_url)

    rows = conn.execute(
        """
        SELECT chunk_id, point_id, embedding
        FROM vector_chunks_semantic
        WHERE model_version = ?
        """,
        (model_version,),
    ).fetchall()

    results: list[dict[str, object]] = []
    for row in rows:
        stored = np.frombuffer(row["embedding"], dtype=np.float32)
        score = float(np.dot(qvec, stored))
        results.append({"chunk_id": row["chunk_id"], "point_id": row["point_id"], "score": round(score, 4)})

    results.sort(key=lambda r: r["score"], reverse=True)
    return results[:top_k]



# ---------------------------------------------------------------------------
# 5b. RRF (Reciprocal Rank Fusion) helper
# ---------------------------------------------------------------------------

def rrf_fuse(*hit_lists: list[dict[str, object]], k: int = 60, top_k: int = 5) -> list[dict[str, object]]:
    """Reciprocal Rank Fusion across multiple hit lists.

    Each hit must have an ``id`` (chunk_id) and ``score`` field.
    Returns fused list sorted by RRF score, capped at *top_k*.

    P0 surface (2026-07-14): RRF raw values (~1/(k+rank) ≈ 0.016) used to
    overwrite lexical/vector scores and trip WEAK_HIT_SCORE_THRESHOLD (0.35)
    even for usable dialog. Keep RRF for *ordering* only; surface the best
    original list score as ``score`` so /query gate matches /pre_search scale.
    """
    rrf_scores: dict[int, float] = {}
    best_orig: dict[int, float] = {}
    hit_lookup: dict[int, dict[str, object]] = {}
    for hits in hit_lists:
        ranked = sorted(hits, key=lambda h: float(h.get("score", 0)), reverse=True)
        for rank, hit in enumerate(ranked, start=1):
            hid = int(hit["id"])
            orig = float(hit.get("score") or 0.0)
            rrf_scores[hid] = rrf_scores.get(hid, 0.0) + 1.0 / (k + rank)
            if hid not in best_orig or orig > best_orig[hid]:
                best_orig[hid] = orig
            prev = hit_lookup.get(hid)
            if prev is None or orig >= float(prev.get("score") or 0.0):
                hit_lookup[hid] = hit
    fused = []
    for hid, rrf_score in sorted(rrf_scores.items(), key=lambda x: x[1], reverse=True):
        h = dict(hit_lookup[hid])
        h["rrf_score"] = round(rrf_score, 6)
        # Prefer original quality score for hit_gate / UI; fall back to scaled RRF.
        orig = best_orig.get(hid, 0.0)
        if orig > 0:
            h["score"] = round(orig, 4)
        else:
            # Scale lone-RRF into ~[0,1] so gate is not stuck at 0.016 forever.
            h["score"] = round(min(1.0, rrf_score * (k + 1)), 4)
        fused.append(h)
    return fused[:top_k]


# ---------------------------------------------------------------------------
# 6. CLI
# ---------------------------------------------------------------------------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Semantic embedding index for librarian.db")
    p.add_argument("--db", type=str, default=str(DEFAULT_DB))
    p.add_argument("--index", action="store_true", help="Index pending chunks")
    p.add_argument("--apply", action="store_true", help="Write to DB (default dry-run)")
    p.add_argument("--limit", type=int, default=2000)
    p.add_argument("--search", type=str, default="", help="Semantic search query")
    p.add_argument("--model-url", type=str, default=DEFAULT_MODEL_URL)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    conn = sqlite3.connect(args.db)
    conn.row_factory = sqlite3.Row
    try:
        ensure_table(conn)
        if args.search:
            results = semantic_search(conn, args.search, model_url=args.model_url)
            print(json.dumps(results, ensure_ascii=False, indent=2))
        elif args.index:
            stats = index(conn, apply=args.apply, limit=args.limit, model_url=args.model_url)
            print(json.dumps(stats, ensure_ascii=False, indent=2))
        else:
            print(json.dumps({"info": "use --index or --search", "db": args.db}))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
