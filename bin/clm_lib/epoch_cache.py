"""3.9/3.11 corpus_epoch + vector_index_epoch + retrieval cache key.

corpus_epoch: monotonic int, bump IN the same transaction as the data
change, last statement before COMMIT. Backfill does NOT bump corpus_epoch.
vector_index_epoch: nightly/milestone/interrupted-with-commit.
Cache key = (normalized_query, query_context_hash, corpus_epoch, vector_index_epoch).
apply_schema() is isolated-only.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import unicodedata
from pathlib import Path

POLICY_PATH = Path(__file__).with_name("retrieval_policy.json")
CACHE_TTL_S = 300.0  # 5 min bounded-staleness between epoch bumps

EPOCH_SQL = """
CREATE TABLE IF NOT EXISTS meta_kv(
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS epoch_log(
    epoch INTEGER NOT NULL,
    kind TEXT NOT NULL,
    writer TEXT NOT NULL,
    ts TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_epoch_log_ts ON epoch_log(ts DESC);
INSERT OR IGNORE INTO meta_kv(k, v) VALUES('corpus_epoch', '0');
INSERT OR IGNORE INTO meta_kv(k, v) VALUES('vector_index_epoch', '0');
"""


def epoch_cache_enabled() -> bool:
    return os.environ.get("CLM_EPOCH_CACHE", "0").strip() == "1"


def apply_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(EPOCH_SQL)


def _get(conn: sqlite3.Connection, key: str) -> int:
    row = conn.execute("SELECT v FROM meta_kv WHERE k=?", (key,)).fetchone()
    return int(row[0]) if row else 0


def current_epochs(conn: sqlite3.Connection) -> dict[str, int]:
    return {
        "corpus_epoch": _get(conn, "corpus_epoch"),
        "vector_index_epoch": _get(conn, "vector_index_epoch"),
    }


def bump_corpus_epoch(conn: sqlite3.Connection, writer: str, ts: str) -> int:
    """Last statement before COMMIT. Same transaction as the data change."""
    conn.execute("UPDATE meta_kv SET v = CAST(CAST(v AS INTEGER) + 1 AS TEXT) WHERE k='corpus_epoch'")
    epoch = _get(conn, "corpus_epoch")
    conn.execute(
        "INSERT INTO epoch_log(epoch, kind, writer, ts) VALUES(?,?,?,?)",
        (epoch, "corpus", writer, ts),
    )
    return epoch


def bump_vector_index_epoch(conn: sqlite3.Connection, writer: str, ts: str, committed_vectors: int) -> int | None:
    if int(committed_vectors or 0) < 1:
        return None
    conn.execute(
        "UPDATE meta_kv SET v = CAST(CAST(v AS INTEGER) + 1 AS TEXT) WHERE k='vector_index_epoch'"
    )
    epoch = _get(conn, "vector_index_epoch")
    conn.execute(
        "INSERT INTO epoch_log(epoch, kind, writer, ts) VALUES(?,?,?,?)",
        (epoch, "vector_index", writer, ts),
    )
    return epoch


def normalize_query(text: str) -> str:
    s = unicodedata.normalize("NFC", str(text or "")).strip().lower()
    return " ".join(s.split())


def zone_norm(zone: str | None) -> str:
    return unicodedata.normalize("NFC", str(zone or "")).strip().lower()


def load_policy_version(path: Path | None = None) -> int:
    p = path or POLICY_PATH
    if not p.exists():
        return 1
    data = json.loads(p.read_text(encoding="utf-8"))
    return int(data.get("version") or 1)


def query_context_hash(
    *,
    zone: str | None = "",
    planner_class: str = "",
    source_weight_snapshot: str = "",
    retrieval_policy_version: int | None = None,
) -> str:
    ver = retrieval_policy_version if retrieval_policy_version is not None else load_policy_version()
    raw = "\x1f".join(
        [zone_norm(zone), str(planner_class or ""), str(source_weight_snapshot or ""), str(ver)]
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def cache_key(
    query: str,
    *,
    zone: str | None = "",
    planner_class: str = "",
    source_weight_snapshot: str = "",
    corpus_epoch: int,
    vector_index_epoch: int,
    retrieval_policy_version: int | None = None,
) -> tuple[str, str, int, int]:
    return (
        normalize_query(query),
        query_context_hash(
            zone=zone,
            planner_class=planner_class,
            source_weight_snapshot=source_weight_snapshot,
            retrieval_policy_version=retrieval_policy_version,
        ),
        int(corpus_epoch),
        int(vector_index_epoch),
    )


def source_weight_snapshot(weights: dict[str, float]) -> str:
    parts = [f"{k}={weights[k]}" for k in sorted(weights)]
    blob = "\x1f".join(parts).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def prune_epoch_log(conn: sqlite3.Connection, cutoff_ts: str) -> int:
    cur = conn.execute("DELETE FROM epoch_log WHERE ts < ?", (cutoff_ts,))
    return int(cur.rowcount or 0)
