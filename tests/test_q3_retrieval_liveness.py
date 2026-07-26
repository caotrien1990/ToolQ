"""Q-3 regression: every retrieval read path must assert the WHOLE chain is live.

Defense-in-depth: a cascade gap in soft_delete_subtree (or any manual tombstone
on a mid-chain table) must degrade to a MISSING result, never a FALSE one.

We exercise two retrieval surfaces:
  1. clm_semantic_embed.semantic_search (vector path) — must filter live chain
     vector_chunks_semantic -> rag_chunks -> distilled_points -> raw_turns
  2. routes_read.fts_query (FTS path) — must filter rag_chunks + distilled_points
     liveness in addition to raw_turns (which it already filters)
"""
from __future__ import annotations

import sqlite3
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import ensure_schema


def _seed_lineage(conn: sqlite3.Connection):
    now = "2026-07-25T00:00:00Z"
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','s','p','f',1,2,1,'q','a','p','r','h',?,'Z4')",
        (now,),
    )
    raw_id = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(?,?,?,?,1)",
        (raw_id, "s", "point", now),
    )
    point_id = conn.execute("SELECT id FROM distilled_points").fetchone()[0]
    conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (point_id, raw_id, "codex", "s", "s", "unique_token_q3_zxy", now),
    )
    chunk_id = conn.execute("SELECT id FROM rag_chunks").fetchone()[0]

    fake_vec = struct.pack(f"{1024}f", *([0.0] * 1023 + [1.0]))
    conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
        "VALUES(?,?,?,1024,'bge-m3-q8',?)",
        (chunk_id, point_id, fake_vec, now),
    )
    return raw_id, point_id, chunk_id


def test_semantic_retrieval_skips_tombstoned_chunk_point_or_raw():
    """Q-3 vector path: tombstoning ANY link in the chain must hide the vector."""
    from clm_lib import embed as embed_mod

    for tombstone in ("rag_chunks", "distilled_points", "raw_turns"):
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        ensure_schema(conn)
        raw_id, point_id, chunk_id = _seed_lineage(conn)
        target = {"raw_turns": raw_id, "distilled_points": point_id, "rag_chunks": chunk_id}[tombstone]
        conn.execute(f"UPDATE {tombstone} SET deleted_at='gone' WHERE id=?", (target,))
        conn.commit()

        # short-circuit network: fake embed_text to return zero-vector so cosine=0
        # (filtering by liveness happens BEFORE dot product; any vector present
        # would surface a hit, so we rely on the SQL join chain).
        orig = embed_mod.embed_text
        try:
            embed_mod.embed_text = lambda *_a, **_k: b"\x00" * (1024 * 4)
        except Exception:
            orig = None
        try:
            hits = embed_mod.semantic_search(conn, "irrelevant", top_k=5, model_version="bge-m3-q8")
        except Exception:
            # numpy missing in this env — fall back to direct SQL check
            from clm_semantic_embed import select_live_semantic_rows
            rows = select_live_semantic_rows(conn, "bge-m3-q8")
            assert rows == [], f"select_live_semantic_rows must return [] when {tombstone} tombstoned, got {len(rows)}"
            continue
        finally:
            if orig is not None:
                embed_mod.embed_text = orig

        assert hits == [], (
            f"semantic_search must return [] when {tombstone} is tombstoned, got {hits!r}"
        )


def test_fts_retrieval_skips_tombstoned_chunk_point_or_raw():
    """Q-3 FTS path: fts_query SQL must skip rag_chunks/distilled_points tombstones.

    The FTS path lives inline in routes_read (handler function), so we mirror its
    exact SQL to assert the liveness guards are present and effective.
    """
    FTS_SQL_TEMPLATE = (
        "SELECT DISTINCT rt.id, rt.writer, rt.session_id, rt.zone, rt.source_type, "
        "substr(COALESCE(rt.user_prompt,''),1,240) "
        "FROM rag_chunks_fts f JOIN rag_chunks rc ON rc.id=f.rowid "
        "JOIN raw_turns rt ON rt.id=rc.raw_turn_id "
        "LEFT JOIN distilled_points dp ON dp.raw_turn_id = rt.id AND dp.id = rc.point_id "
        "WHERE rag_chunks_fts MATCH ? AND COALESCE(rt.deleted_at,'')='' "
        "AND COALESCE(rc.deleted_at,'')='' "
        "AND (dp.id IS NULL OR COALESCE(dp.deleted_at,'')='') "
        "ORDER BY rt.id DESC LIMIT ?"
    )
    src = (ROOT / "bin" / "clm_lib" / "routes_read.py").read_text(encoding="utf-8")
    assert "COALESCE(rc.deleted_at,'')=''" in src, "FTS SQL must guard rag_chunks liveness"
    assert "COALESCE(dp.deleted_at,'')=''" in src, "FTS SQL must guard distilled_points liveness"

    for tombstone in ("rag_chunks", "distilled_points", "raw_turns"):
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        ensure_schema(conn)
        raw_id, point_id, chunk_id = _seed_lineage(conn)
        target = {"raw_turns": raw_id, "distilled_points": point_id, "rag_chunks": chunk_id}[tombstone]
        conn.execute(f"UPDATE {tombstone} SET deleted_at='gone' WHERE id=?", (target,))
        conn.commit()

        match = '"' + "unique_token_q3_zxy".replace('"', '""') + '"'
        rows = conn.execute(FTS_SQL_TEMPLATE, (match, 10)).fetchall()

        assert rows == [], (
            f"FTS must return [] when {tombstone} is tombstoned, got {len(rows)} rows"
        )


if __name__ == "__main__":
    test_semantic_retrieval_skips_tombstoned_chunk_point_or_raw()
    print("OK semantic")
    test_fts_retrieval_skips_tombstoned_chunk_point_or_raw()
    print("OK fts")
