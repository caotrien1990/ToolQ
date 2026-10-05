"""P2A residual: TTL cache keys by DB identity + data/schema version."""
from __future__ import annotations

import sqlite3
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import ensure_schema


def _seed_live_row(conn: sqlite3.Connection, token: str) -> None:
    now = "2026-08-29T00:00:00Z"
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','s','p','f',1,2,1,'q','a','p','r',?,?,'Z4')",
        (token, now),
    )
    raw_id = int(conn.execute("SELECT id FROM raw_turns").fetchone()[0])
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(?,?,?,?,1)",
        (raw_id, "s", token, now),
    )
    point_id = int(conn.execute("SELECT id FROM distilled_points").fetchone()[0])
    conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (point_id, raw_id, "codex", "s", "s", token, now),
    )
    chunk_id = int(conn.execute("SELECT id FROM rag_chunks").fetchone()[0])
    fake_vec = struct.pack("1024f", *([0.0] * 1023 + [1.0]))
    conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
        "VALUES(?,?,?,1024,'bge-m3-q8',?)",
        (chunk_id, point_id, fake_vec, now),
    )
    conn.commit()


def test_two_file_dbs_do_not_share_cache(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "120")
    from clm_semantic_embed import invalidate_live_rows_cache, select_live_semantic_rows

    invalidate_live_rows_cache()
    a = tmp_path / "a.db"
    b = tmp_path / "b.db"
    ca = sqlite3.connect(a)
    cb = sqlite3.connect(b)
    ca.row_factory = sqlite3.Row
    cb.row_factory = sqlite3.Row
    ensure_schema(ca)
    ensure_schema(cb)
    _seed_live_row(ca, "token-a")
    rows_a = select_live_semantic_rows(ca, "bge-m3-q8")
    assert len(rows_a) == 1
    rows_b = select_live_semantic_rows(cb, "bge-m3-q8")
    assert rows_b == [], "empty DB B must not inherit DB A cache"
    ca.close()
    cb.close()


def test_two_memory_conns_do_not_share_cache(monkeypatch) -> None:
    monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "120")
    from clm_semantic_embed import invalidate_live_rows_cache, select_live_semantic_rows

    invalidate_live_rows_cache()
    ca = sqlite3.connect(":memory:")
    cb = sqlite3.connect(":memory:")
    ca.row_factory = sqlite3.Row
    cb.row_factory = sqlite3.Row
    ensure_schema(ca)
    ensure_schema(cb)
    _seed_live_row(ca, "token-mem")
    assert len(select_live_semantic_rows(ca, "bge-m3-q8")) == 1
    assert select_live_semantic_rows(cb, "bge-m3-q8") == []
    ca.close()
    cb.close()


def test_other_conn_commit_misses_cache(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "120")
    from clm_semantic_embed import invalidate_live_rows_cache, select_live_semantic_rows

    invalidate_live_rows_cache()
    path = tmp_path / "shared.db"
    reader = sqlite3.connect(path)
    writer = sqlite3.connect(path)
    reader.row_factory = sqlite3.Row
    writer.row_factory = sqlite3.Row
    ensure_schema(reader)
    _seed_live_row(reader, "before")
    first = select_live_semantic_rows(reader, "bge-m3-q8")
    assert len(first) == 1
    writer.execute(
        "UPDATE distilled_points SET deleted_at=?, deleted_by=?, deleted_reason=? WHERE id=1",
        ("2026-08-29T00:00:01Z", "other", "tombstone"),
    )
    writer.commit()
    after = select_live_semantic_rows(reader, "bge-m3-q8")
    assert after == [], "data_version must drop the stale in-process cache"
    reader.close()
    writer.close()
