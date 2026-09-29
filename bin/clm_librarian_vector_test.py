# -*- coding: utf-8 -*-
"""STT-14 dedicated vector tests: self_test/search helpers + index behavior
without a live DB. Also covers STT-5 (anger tightening), STT-27 (since parse),
STT-34 (FK pragma), STT-46 (bounded scan), STT-47 (single-pass mood)."""
import os
import sqlite3
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import clm_librarian_vector as V
from clm_librarian_vector import (
    DIM,
    MAX_CANDIDATES,
    detect_mood,
    embed,
    init_db,
    parse_iso,
    parse_query_filters,
    search,
    self_test,
    source_rows,
    vector_dim_guard,
    blob_to_vec,
    vec_to_blob,
)


def test_self_test_helpers():
    r = self_test()
    for key in ("utf8_base64_round_trip", "random_bytes_base64_round_trip",
                "vector_dim_ok", "angry_detector_ok", "command_tokens_not_executed"):
        assert r[key] is True, "self_test failed: %s" % key
    assert len(embed("alpha beta gamma")) == DIM


def test_stt5_47_mood():
    for neutral in ("give it to me now", "diện tích lớn", "lau chùi sạch", "đủ túc số"):
        assert detect_mood(neutral) == "neutral", neutral
    for angry in ("tôi điên rồi", "mẹ nó", "this is shit", "pissed off", "bực mình", "chửi", "tức giận"):
        assert detect_mood(angry) == "angry", angry


def test_stt27_parse_iso():
    assert parse_iso("2026-01-01T00:00:00Z") is not None
    assert parse_iso("2026-01-01T00:00:00+00:00") is not None
    assert parse_iso("garbage") is None
    assert parse_iso("") is None
    # naive vs aware compare must not raise
    naive, aware = parse_iso("2026-01-01"), parse_iso("2026-06-01T12:00:00+00:00")
    assert naive is not None and aware is not None
    assert naive < aware


def test_parse_query_filters():
    cleaned, filters = parse_query_filters("rag bug since:2026-01-01 mood:angry")
    assert filters.get("since") == "2026-01-01" and filters.get("mood") == "angry"
    assert "rag" in cleaned and "since" not in cleaned


def test_stt46_constant():
    assert isinstance(MAX_CANDIDATES, int) and MAX_CANDIDATES > 0


def _seed(conn):
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, user_prompt TEXT, assistant_response TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, verify_status TEXT,
            mood TEXT DEFAULT 'neutral', priority INTEGER DEFAULT 1);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
            writer TEXT, project TEXT, subject TEXT, subtopic TEXT, chunk_text TEXT,
            tags_json TEXT, source_path TEXT, source_line_start INTEGER, created_at TEXT);
        INSERT INTO raw_turns(id, user_prompt, assistant_response) VALUES (1,'q','a');
        INSERT INTO distilled_points(id, verify_status) VALUES (1,'ok');
        INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, project, subject, subtopic,
            chunk_text, tags_json, source_path, source_line_start, created_at)
            VALUES (1,1,1,'claude','proj','subj','sub','alpha beta gamma rag bug','[]','x.jsonl',1,
                    '2026-01-01T00:00:00+00:00');
        """
    )
    init_db(conn)  # Migrate the fixture to the current Qwen-gated schema.
    conn.execute("UPDATE distilled_points SET raw_turn_id=id, vector_eligible=1, "
                 "qwen_score=0.9, verify_source='qwen_auto' WHERE id=1")
    conn.execute(
        "INSERT INTO vector_chunks_v2(chunk_id, point_id, raw_turn_id, model, dim, vector_blob,"
        " text_sha256, mood, priority, created_at) VALUES (1,1,1,?,?,?,?, 'neutral',1,"
        " '2026-01-01T00:00:00+00:00')",
        (V.MODEL_V2, DIM, vec_to_blob(embed("alpha beta gamma rag bug")), "deadbeef"),
    )
    conn.commit()


def test_stt34_46_27_search():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    _seed(conn)
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1  # STT-34

    res = search(conn, "alpha rag", top_k=5, threshold=-1.0)
    assert res["hits"], "expected a hit"
    assert "scanned" in res and res["scan_capped"] is False  # STT-46

    # STT-27: valid since in the future excludes the 2026-01-01 row, no crash
    res_future = search(conn, "alpha since:2099-01-01T00:00:00+00:00", top_k=5, threshold=-1.0)
    assert res_future["abstain"] is True

    # STT-27: malformed since -> handled predictably (filter ignored, flagged)
    res_bad = search(conn, "alpha since:not-a-date", top_k=5, threshold=-1.0)
    assert res_bad["since_malformed"] is True and res_bad["hits"]
    conn.close()


def test_stt17_integrity_skip_is_counted():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    _seed(conn)
    original_gate = V.vector_integrity_eligible
    try:
        V.vector_integrity_eligible = lambda _text: (
            False,
            [SimpleNamespace(to_dict=lambda: {"reason_code": "utf8_roundtrip_failed", "disposition": "quarantine"})],
        )
        stats = V.index_vectors(conn, limit=10, reindex=True)
    finally:
        V.vector_integrity_eligible = original_gate
        conn.close()

    assert stats["seen"] == 1
    assert stats["indexed"] == 0
    assert stats["skipped_integrity"] == 1
    assert stats["integrity_findings"][0]["object_id"] == 1


def test_low_signal_vector_candidate_is_quarantined():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    _seed(conn)
    conn.execute("UPDATE rag_chunks SET chunk_text='TODO' WHERE id=1")
    conn.commit()
    stats = V.index_vectors(conn, limit=10, reindex=True)
    count = conn.execute("SELECT COUNT(*) FROM vector_chunks_v2").fetchone()[0]
    conn.close()

    assert stats["skipped_low_signal"] == 1
    assert stats["integrity_findings"][0]["reason_code"] == "placeholder_text"
    assert count == 0


def test_qwen_schema_vector_gate_replaces_legacy_ok():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, user_prompt TEXT, assistant_response TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            qwen_score REAL,
            verify_source TEXT,
            mood TEXT DEFAULT 'neutral',
            priority INTEGER DEFAULT 1
        );
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
            writer TEXT, project TEXT, subject TEXT, subtopic TEXT, chunk_text TEXT,
            tags_json TEXT, source_path TEXT, source_line_start INTEGER, created_at TEXT);
        INSERT INTO raw_turns(id, user_prompt, assistant_response) VALUES (1,'q','a'), (2,'q','a');
        INSERT INTO distilled_points(id, verify_status, vector_eligible, qwen_score, verify_source)
            VALUES (1,'ok',0,NULL,'legacy_heuristic'),
                   (2,'metadata_reviewed',1,0.82,'qwen_auto');
        INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, project, subject, subtopic,
            chunk_text, tags_json, source_path, source_line_start, created_at)
            VALUES (1,1,1,'claude','proj','subj','sub','legacy ok must not vectorize','[]','x.jsonl',1,
                    '2026-01-01T00:00:00+00:00'),
                   (2,2,2,'claude','proj','subj','sub','qwen verified can vectorize','[]','x.jsonl',2,
                    '2026-01-01T00:00:00+00:00');
        """
    )
    init_db(conn)
    rows = source_rows(conn, 10)
    conn.close()
    assert [row["point_id"] for row in rows] == [2]


def _seed_qwen_gate_conn(with_legacy_vectors: bool = False) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, user_prompt TEXT, assistant_response TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            qwen_score REAL,
            verify_source TEXT,
            mood TEXT DEFAULT 'neutral',
            priority INTEGER DEFAULT 1
        );
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
            writer TEXT, project TEXT, subject TEXT, subtopic TEXT, chunk_text TEXT,
            tags_json TEXT, source_path TEXT, source_line_start INTEGER, created_at TEXT);
        INSERT INTO raw_turns(id, user_prompt, assistant_response) VALUES (1,'q','a'), (2,'q','a');
        INSERT INTO distilled_points(id, verify_status, vector_eligible, qwen_score, verify_source)
            VALUES (1,'ok',0,NULL,'legacy_heuristic'),
                   (2,'metadata_reviewed',1,0.82,'qwen_auto');
        INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, project, subject, subtopic,
            chunk_text, tags_json, source_path, source_line_start, created_at)
            VALUES (1,1,1,'claude','proj','subj','sub','legacy alpha only','[]','x.jsonl',1,
                    '2026-01-01T00:00:00+00:00'),
                   (2,2,2,'claude','proj','subj','sub','qwen verified alpha contains useful retrieval evidence','[]','x.jsonl',2,
                    '2026-01-01T00:00:00+00:00');
        """
    )
    init_db(conn)
    if with_legacy_vectors:
        conn.execute(
            "INSERT INTO vector_chunks(chunk_id, point_id, raw_turn_id, model, dim, vector_blob,"
            " text_sha256, mood, priority, created_at) VALUES (1,1,1,?,?,?,?, 'neutral',1,"
            " '2026-01-01T00:00:00+00:00')",
            (V.MODEL, DIM, vec_to_blob(embed("legacy alpha only")), "legacy1"),
        )
        conn.execute(
            "INSERT INTO vector_chunks(chunk_id, point_id, raw_turn_id, model, dim, vector_blob,"
            " text_sha256, mood, priority, created_at) VALUES (2,2,2,?,?,?,?, 'neutral',1,"
            " '2026-01-01T00:00:00+00:00')",
            (V.MODEL, DIM, vec_to_blob(embed("qwen verified alpha old")), "legacy2"),
        )
        conn.commit()
    return conn


def test_vector_build_only_verified():
    conn = _seed_qwen_gate_conn()
    rows = source_rows(conn, 10)
    stats = V.index_vectors(conn, limit=10, reindex=False)
    v2_ids = [row["chunk_id"] for row in conn.execute("SELECT chunk_id FROM vector_chunks_v2 ORDER BY chunk_id")]
    conn.close()

    assert [row["point_id"] for row in rows] == [2]
    assert stats["target"] == V.QWEN_VECTOR_TABLE
    assert stats["indexed"] == 1
    assert v2_ids == [2]


def test_vector_dimension_consistency():
    conn = _seed_qwen_gate_conn()
    V.index_vectors(conn, limit=10, reindex=False)
    rows = conn.execute("SELECT dim, vector_blob FROM vector_chunks_v2").fetchall()
    conn.close()

    assert rows, "expected qwen v2 vector row"
    assert all(row["dim"] == DIM for row in rows)
    assert all(len(blob_to_vec(row["vector_blob"])) == DIM for row in rows)


def test_embedding_dim_mismatch_block():
    conn = _seed_qwen_gate_conn()
    original_embed = V.embed
    try:
        V.embed = lambda _text: original_embed(_text, dim=DIM + 1)
        guard = vector_dim_guard(conn, V.QWEN_VECTOR_TABLE, V.MODEL_V2)
        blocked = False
        try:
            V.index_vectors(conn, limit=10, reindex=False)
        except RuntimeError as exc:
            blocked = "embedding_dim_mismatch_block" in str(exc)
    finally:
        V.embed = original_embed
        conn.close()

    assert guard["status"] == "BLOCK"
    assert guard["reason"] == "encoder_dim_mismatch"
    assert blocked is True


def test_stored_vector_dim_mismatch_block():
    conn = _seed_qwen_gate_conn()
    conn.execute(
        "INSERT INTO vector_chunks_v2(chunk_id, point_id, raw_turn_id, model, dim, vector_blob,"
        " text_sha256, mood, priority, created_at) VALUES (2,2,2,?,?,?,?, 'neutral',1,"
        " '2026-01-01T00:00:00+00:00')",
        (V.MODEL_V2, DIM + 1, vec_to_blob(embed("bad stored vector")), "bad-dim"),
    )
    conn.commit()
    guard = vector_dim_guard(conn, V.QWEN_VECTOR_TABLE, V.MODEL_V2)
    blocked = False
    try:
        V.index_vectors(conn, limit=10, reindex=False)
    except RuntimeError as exc:
        blocked = "embedding_dim_mismatch_block" in str(exc)
    finally:
        conn.close()

    assert guard["status"] == "BLOCK"
    assert guard["reason"] == "stored_vector_dim_mismatch"
    assert guard["bad_rows"][0]["chunk_id"] == 2
    assert blocked is True


def test_vector_build_idempotent():
    conn = _seed_qwen_gate_conn()
    first = V.index_vectors(conn, limit=10, reindex=False)
    before = conn.execute("SELECT vector_blob FROM vector_chunks_v2 WHERE chunk_id=2").fetchone()["vector_blob"]
    second = V.index_vectors(conn, limit=10, reindex=False)
    after_rows = conn.execute("SELECT vector_blob FROM vector_chunks_v2 WHERE chunk_id=2").fetchall()
    conn.close()

    assert first["indexed"] == 1
    assert second["seen"] == 0
    assert second["indexed"] == 0
    assert len(after_rows) == 1
    assert after_rows[0]["vector_blob"] == before


def test_legacy_vector_chunks_coexist():
    conn = _seed_qwen_gate_conn(with_legacy_vectors=True)
    stats = V.index_vectors(conn, limit=10, reindex=False)
    legacy_rows = conn.execute("SELECT chunk_id FROM vector_chunks ORDER BY chunk_id").fetchall()
    v2_rows = conn.execute("SELECT chunk_id, model FROM vector_chunks_v2 ORDER BY chunk_id").fetchall()
    conn.close()

    assert stats["target"] == V.QWEN_VECTOR_TABLE
    assert [row["chunk_id"] for row in legacy_rows] == [1, 2]
    assert [(row["chunk_id"], row["model"]) for row in v2_rows] == [(2, V.MODEL_V2)]


def test_qwen_vectors_use_v2_namespace_and_legacy_coexists():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, user_prompt TEXT, assistant_response TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            qwen_score REAL,
            verify_source TEXT,
            mood TEXT DEFAULT 'neutral',
            priority INTEGER DEFAULT 1
        );
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
            writer TEXT, project TEXT, subject TEXT, subtopic TEXT, chunk_text TEXT,
            tags_json TEXT, source_path TEXT, source_line_start INTEGER, created_at TEXT);
        INSERT INTO raw_turns(id, user_prompt, assistant_response) VALUES (1,'q','a'), (2,'q','a');
        INSERT INTO distilled_points(id, verify_status, vector_eligible, qwen_score, verify_source)
            VALUES (1,'ok',0,NULL,'legacy_heuristic'),
                   (2,'metadata_reviewed',1,0.82,'qwen_auto');
        INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, project, subject, subtopic,
            chunk_text, tags_json, source_path, source_line_start, created_at)
            VALUES (1,1,1,'claude','proj','subj','sub','legacy alpha only','[]','x.jsonl',1,
                    '2026-01-01T00:00:00+00:00'),
                   (2,2,2,'claude','proj','subj','sub','qwen verified alpha contains useful retrieval evidence','[]','x.jsonl',2,
                    '2026-01-01T00:00:00+00:00');
        """
    )
    init_db(conn)
    conn.execute(
        "INSERT INTO vector_chunks(chunk_id, point_id, raw_turn_id, model, dim, vector_blob,"
        " text_sha256, mood, priority, created_at) VALUES (1,1,1,?,?,?,?, 'neutral',1,"
        " '2026-01-01T00:00:00+00:00')",
        (V.MODEL, DIM, vec_to_blob(embed("legacy alpha only")), "legacy1"),
    )
    conn.execute(
        "INSERT INTO vector_chunks(chunk_id, point_id, raw_turn_id, model, dim, vector_blob,"
        " text_sha256, mood, priority, created_at) VALUES (2,2,2,?,?,?,?, 'neutral',1,"
        " '2026-01-01T00:00:00+00:00')",
        (V.MODEL, DIM, vec_to_blob(embed("qwen verified alpha old")), "legacy2"),
    )
    conn.commit()

    stats = V.index_vectors(conn, limit=10, reindex=False)
    v2_rows = conn.execute("SELECT chunk_id, model FROM vector_chunks_v2 ORDER BY chunk_id").fetchall()
    legacy_rows = conn.execute("SELECT chunk_id FROM vector_chunks ORDER BY chunk_id").fetchall()
    result = search(conn, "qwen verified alpha", top_k=5, threshold=-1.0)
    conn.close()

    assert stats["target"] == V.QWEN_VECTOR_TABLE
    assert stats["indexed"] == 1
    assert [(row["chunk_id"], row["model"]) for row in v2_rows] == [(2, V.MODEL_V2)]
    assert [row["chunk_id"] for row in legacy_rows] == [1, 2]
    hit_by_id = {hit["id"]: hit for hit in result["hits"]}
    assert hit_by_id[2]["vector_namespace"] == "qwen_v2"
    assert len([hit for hit in result["hits"] if hit["id"] == 2]) == 1


if __name__ == "__main__":
    test_self_test_helpers()
    test_stt5_47_mood()
    test_stt27_parse_iso()
    test_parse_query_filters()
    test_stt46_constant()
    test_stt34_46_27_search()
    test_stt17_integrity_skip_is_counted()
    test_qwen_schema_vector_gate_replaces_legacy_ok()
    test_vector_build_only_verified()
    test_vector_dimension_consistency()
    test_embedding_dim_mismatch_block()
    test_stored_vector_dim_mismatch_block()
    test_vector_build_idempotent()
    test_legacy_vector_chunks_coexist()
    test_qwen_vectors_use_v2_namespace_and_legacy_coexists()
    print("OK vector STT-5/14/17/27/34/46/47")
