"""BUG4: semantic TTL cache must not return tombstoned live-chain rows."""
from __future__ import annotations

import os
import sqlite3
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import ensure_schema, soft_delete_subtree


def _seed_live_row(conn: sqlite3.Connection):
    now = "2026-08-28T00:00:00Z"
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','s','p','f',1,2,1,'q','a','p','r','h-cache',?,'Z4')",
        (now,),
    )
    raw_id = int(conn.execute("SELECT id FROM raw_turns").fetchone()[0])
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(?,?,?,?,1)",
        (raw_id, "s", "point", now),
    )
    point_id = int(conn.execute("SELECT id FROM distilled_points").fetchone()[0])
    conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (point_id, raw_id, "codex", "s", "s", "ttl_cache_token", now),
    )
    chunk_id = int(conn.execute("SELECT id FROM rag_chunks").fetchone()[0])
    fake_vec = struct.pack("1024f", *([0.0] * 1023 + [1.0]))
    conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
        "VALUES(?,?,?,1024,'bge-m3-q8',?)",
        (chunk_id, point_id, fake_vec, now),
    )
    conn.commit()
    return raw_id, point_id, chunk_id


def test_ttl_cache_drops_tombstoned_point() -> None:
    os.environ["CLM_SEMANTIC_ROWS_TTL"] = "120"
    from clm_semantic_embed import (
        invalidate_live_rows_cache,
        select_live_semantic_rows,
    )

    invalidate_live_rows_cache()
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    _raw_id, point_id, _chunk_id = _seed_live_row(conn)

    cached = select_live_semantic_rows(conn, "bge-m3-q8")
    assert len(cached) == 1, f"expected 1 live row before delete, got {len(cached)}"

    soft_delete_subtree(conn, point_ids=[point_id], actor="test_ttl_cache", reason="tombstone")
    after = select_live_semantic_rows(conn, "bge-m3-q8")
    assert after == [], f"cached tombstone leaked: {len(after)} rows"


if __name__ == "__main__":
    test_ttl_cache_drops_tombstoned_point()
    print("OK ttl cache tombstone")
