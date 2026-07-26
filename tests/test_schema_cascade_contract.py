from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import ensure_schema, soft_delete_subtree
import clm_librarian_capture as capture
import clm_librarian_distill as distill
import clm_librarian_vector as vector
import clm_semantic_embed as semantic


def _seed_lineage(conn: sqlite3.Connection):
    now = "2026-07-25T00:00:00Z"
    conn.execute("INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) VALUES('codex','s','p','f',1,2,1,'q','a','p','r','h',?,'Z4')", (now,))
    raw_id = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    conn.execute("INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) VALUES(?,?,?, ?,1)", (raw_id,"s","point",now))
    point_id = conn.execute("SELECT id FROM distilled_points").fetchone()[0]
    conn.execute("INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) VALUES(?,?,?,?,?,?,?)", (point_id,raw_id,'codex','s','s','chunk',now))
    chunk_id = conn.execute("SELECT id FROM rag_chunks").fetchone()[0]
    for table, model in (("vector_chunks","m1"),("vector_chunks_v2","m2")):
        conn.execute(f"INSERT INTO {table}(chunk_id,point_id,raw_turn_id,model,dim,vector_blob,text_sha256,created_at) VALUES(?,?,?,?,1,?,?,?)", (chunk_id,point_id,raw_id,model,b'0','x',now))
    conn.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) VALUES(?,?,?,1,'sem',?)", (chunk_id,point_id,b'0',now))
    conn.execute("INSERT INTO zone_index(raw_turn_id,zone,ingested_at) VALUES(?,?,?)", (raw_id,'Z4',now))
    return raw_id, point_id, chunk_id


def test_schema_owner_supports_capture_distill_embed_query_startup(tmp_path):
    conn = sqlite3.connect(tmp_path / "fresh.db")
    conn.row_factory = sqlite3.Row
    capture.init_db(conn)
    distill.init_db(conn)
    vector.init_db(conn)
    semantic.ensure_table(conn)
    required = {"raw_turns","distilled_points","rag_chunks","rag_chunks_fts","vector_chunks","vector_chunks_v2","vector_chunks_semantic","zone_index"}
    present = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type IN ('table','view')")}
    assert required <= present
    assert all("deleted_at" in {r[1] for r in conn.execute(f"PRAGMA table_info({table})")} for table in ("raw_turns","distilled_points","rag_chunks","vector_chunks","vector_chunks_v2","vector_chunks_semantic"))


def test_soft_delete_at_raw_and_point_levels_clears_all_live_descendants():
    for level in ("raw", "point"):
        conn = sqlite3.connect(":memory:")
        ensure_schema(conn)
        raw_id, point_id, _ = _seed_lineage(conn)
        kwargs = {"raw_turn_ids": [raw_id]} if level == "raw" else {"point_ids": [point_id]}
        soft_delete_subtree(conn, actor="test", reason=level, **kwargs)
        tables = ("distilled_points","rag_chunks","vector_chunks","vector_chunks_v2","vector_chunks_semantic")
        assert all(conn.execute(f"SELECT COUNT(*) FROM {table} WHERE deleted_at IS NULL").fetchone()[0] == 0 for table in tables)
        if level == "raw":
            assert conn.execute("SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NULL").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM zone_index").fetchone()[0] == 0


def test_semantic_pending_skips_deleted_chunk_point_and_raw_parent():
    for deleted_table in (None, "rag_chunks", "distilled_points", "raw_turns"):
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        ensure_schema(conn)
        raw_id, point_id, chunk_id = _seed_lineage(conn)
        if deleted_table:
            target = {"raw_turns": raw_id, "distilled_points": point_id, "rag_chunks": chunk_id}[deleted_table]
            conn.execute(f"UPDATE {deleted_table} SET deleted_at='gone' WHERE id=?", (target,))
        pending = semantic.select_pending(conn, "new-model")
        assert len(pending) == (1 if deleted_table is None else 0), deleted_table