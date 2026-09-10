# -*- coding: utf-8 -*-
"""Regression tests for clm_librarian_distill (STT-5/13/29/34/39/41/43/44)."""
import argparse
import os
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import clm_librarian_distill as D
from clm_librarian_distill import (
    SEARCH_TOKEN_RE,
    SENTENCE_SPLIT_RE,
    candidate_lines,
    detect_mood,
    extract_tags,
    get_writers,
    load_raw_turns,
    init_db,
    score_line,
)


def test_stt6_score_line_merged_signals():
    # STT-6: a single score_line def must keep BOTH Vietnamese and English signal
    # tokens, path/colon/length scoring, and the angry-mood bonus.
    assert score_line("đã xong cần nên không") > 0, "vietnamese tokens not scored"
    assert score_line("done need can error fail") > 0, "english tokens not scored"
    # error/fail are second-def English signals; must survive the merge.
    assert score_line("error fail") > score_line("plain neutral words")
    # angry mood bonus (+4) must apply on top of token scoring.
    assert score_line("mẹ nó chứ bực quá") >= 4, "angry bonus lost"
    # path + colon scoring preserved.
    assert score_line("fix C:\\proj\\app.py: schema") >= score_line("schema")


def test_vietnamese_accented_tags():
    text = "Kiểm tra tiếng Việt trên con đường mới"
    tags = extract_tags(text, subject="test")
    for word in ("kiểm", "tiếng", "việt", "đường"):
        assert word in tags, "missing accented tag %r in %r" % (word, tags)


def test_stt5_anger_no_false_positive():
    # No longer fire on innocent English/Vietnamese substrings.
    for neutral in ("please give it to me", "diện tích rất lớn", "lau chùi nhà cửa", "đầy đủ túc số"):
        assert detect_mood(neutral) == "neutral", "false positive: %r" % neutral
    # Real frustration still caught.
    for angry in ("tôi điên thật rồi", "mẹ nó chứ", "bực quá đi", "wtf is this", "thằng ngu"):
        assert detect_mood(angry) == "angry", "missed anger: %r" % angry


def test_stt29_unicode_sentence_split():
    # Fullwidth ! ? ; need whitespace AFTER the terminator (Fix-AAG).
    text = "Cau mot. Cau hai! Cau ba? Cau bon; Cau nam."
    parts = SENTENCE_SPLIT_RE.split(text)
    assert len(parts) >= 4, parts
    assert candidate_lines("Mot dong duy nhat. Cau nua.")  # smoke


def test_stt39_configurable_writers(monkeypatch_env=os.environ):
    saved = monkeypatch_env.get("CLM_DISTILL_WRITERS")
    try:
        monkeypatch_env.pop("CLM_DISTILL_WRITERS", None)
        assert get_writers() == ("claude", "codex", "A")
        monkeypatch_env["CLM_DISTILL_WRITERS"] = "claude, gemini ,opencode"
        assert get_writers() == ("claude", "gemini", "opencode")
    finally:
        if saved is None:
            monkeypatch_env.pop("CLM_DISTILL_WRITERS", None)
        else:
            monkeypatch_env["CLM_DISTILL_WRITERS"] = saved



def test_load_raw_turns_requeues_orphan_distilled_rows():
    conn = sqlite3.connect(":memory:")
    _seed(conn)
    init_db(conn)
    cols = {row[1] for row in conn.execute("PRAGMA table_info(raw_turns)")}
    if "zone" not in cols:
        conn.execute("ALTER TABLE raw_turns ADD COLUMN zone TEXT")
    conn.execute(
        "UPDATE raw_turns SET writer='A', status='distilled', zone='Z4' WHERE id=1"
    )
    conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, source_line_start, "
        "source_line_end, assistant_timestamp, user_prompt, assistant_response, status, zone) "
        "VALUES('A','s2','proj','y.jsonl',1,2,'now','q','a','captured','Z2')"
    )
    conn.commit()
    rows = load_raw_turns(conn, limit=1, include_distilled=False)
    assert [row.id for row in rows] == [1]
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id, subject, subtopic, point, point_type, "
        "confidence, evidence_snippet, verify_status, rag_indexed, created_at) "
        "VALUES(1, 's', 't', 'existing', 'extractive', 0.8, 'e', 'ok', 0, 'now')"
    )
    assert [row.id for row in load_raw_turns(conn, limit=10, include_distilled=False)] == [2]
    conn.close()


def test_stt44_token_alignment():
    import re as _re
    # API's fts_query / important_query_terms charset (clm_librarian_api.py).
    API_RE = _re.compile(r"[\w./:+@#%\\-]+", _re.UNICODE)
    # 1) distill's literal must equal the API charset literal exactly.
    assert D.API_TOKEN_CHARSET == r"[\w./:+@#%\\-]+"
    # 2) path / api / schema-style tokens parse identically under both regexes.
    for q in (
        "fix C:/proj/app.py http://x.io #tag @user 50%",
        "schema rag_chunks_fts bm25 col:subtopic path/to/file.py",
        "GET http://127.0.0.1:8082/health distilled_points.id",
    ):
        assert SEARCH_TOKEN_RE.findall(q) == API_RE.findall(q), q
    toks = SEARCH_TOKEN_RE.findall("fix C:/proj/app.py http://x.io")
    assert "C:/proj/app.py" in toks and "http://x.io" in toks


def _seed(conn):
    conn.executescript(
        """
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY AUTOINCREMENT, writer TEXT, session_id TEXT,
            project TEXT, source_path TEXT, source_line_start INTEGER,
            source_line_end INTEGER, assistant_timestamp TEXT, user_prompt TEXT,
            assistant_response TEXT, status TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY AUTOINCREMENT, raw_turn_id INTEGER, subject TEXT,
            subtopic TEXT, point TEXT, point_type TEXT, confidence REAL,
            evidence_snippet TEXT, verify_status TEXT, rag_indexed INTEGER DEFAULT 0,
            created_at TEXT);
        """
    )
    conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, source_line_start,"
        " source_line_end, assistant_timestamp, user_prompt, assistant_response, status)"
        " VALUES ('claude','s1','proj','x.jsonl',1,2,'2026-01-01T00:00:00+00:00',"
        "'cau hoi','Da fixed schema. Created index. Verified query xong.','captured')"
    )
    conn.commit()


def test_stt13_34_41_distill_atomic_and_fk():
    conn = sqlite3.connect(":memory:")
    _seed(conn)
    init_db(conn)
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1  # STT-34
    args = argparse.Namespace(limit=10, max_points_per_turn=3, include_distilled=False,
                              dry_run=False, search="", search_limit=5)
    stats = D.distill(conn, args)
    assert stats["points_created"] >= 1
    chunks = conn.execute("SELECT id, point_id FROM rag_chunks").fetchall()
    if D.has_qwen_gate_columns(conn):
        # QWEN-gate path: pending points are committed but not indexed yet.
        assert not chunks, "gated pending point must not index rag_chunks"
    else:
        assert chunks, "no chunks indexed"
        # STT-41: every chunk has a matching flagged point + an FTS mirror row (no drift)
        for cid, pid in chunks:
            flag = conn.execute("SELECT rag_indexed FROM distilled_points WHERE id=?", (pid,)).fetchone()[0]
            assert flag == 1
            fts = conn.execute("SELECT count(*) FROM rag_chunks_fts WHERE rowid=?", (cid,)).fetchone()[0]
            assert fts == 1
    # STT-13: exactly one finished distill_runs row for the batch
    assert conn.execute("SELECT count(*) FROM distill_runs WHERE finished_at IS NOT NULL").fetchone()[0] == 1
    conn.close()


def test_qwen_schema_distill_marks_legacy_without_vector_eligibility():
    conn = sqlite3.connect(":memory:")
    _seed(conn)
    init_db(conn)
    cols = {row[1] for row in conn.execute("PRAGMA table_info(distilled_points)")}
    if "qwen_verify_status" not in cols:
        conn.executescript(
            """
            ALTER TABLE distilled_points ADD COLUMN qwen_verify_status TEXT;
            ALTER TABLE distilled_points ADD COLUMN vector_eligible INTEGER NOT NULL DEFAULT 0;
            ALTER TABLE distilled_points ADD COLUMN verify_source TEXT;
            ALTER TABLE distilled_points ADD COLUMN qwen_score REAL;
            ALTER TABLE distilled_points ADD COLUMN qwen_scored_at TEXT;
            ALTER TABLE distilled_points ADD COLUMN migration_batch_id TEXT DEFAULT 'predevine_v0';
            """
        )
    args = argparse.Namespace(limit=10, max_points_per_turn=1, include_distilled=False,
                              dry_run=False, search="", search_limit=5)
    stats = D.distill(conn, args)
    assert stats["points_created"] == 1
    row = conn.execute(
        """
        SELECT verify_status, qwen_verify_status, vector_eligible, verify_source,
               qwen_score, qwen_scored_at, migration_batch_id
        FROM distilled_points ORDER BY id DESC LIMIT 1
        """
    ).fetchone()
    assert row[0] == "pending"
    assert row[1] is None
    assert row[2] == 0
    assert row[3] == "legacy_heuristic"
    assert row[4] is None
    assert row[5] is None
    assert row[6] == "predevine_v0"
    conn.close()


def test_stt17_index_chunk_false_increments_skipped():
    conn = sqlite3.connect(":memory:")
    _seed(conn)
    init_db(conn)
    args = argparse.Namespace(limit=10, max_points_per_turn=1, include_distilled=False,
                              dry_run=False, search="", search_limit=5)
    original_build_chunk_text = D.build_chunk_text
    try:
        def fail_integrity(*_args, **_kwargs):
            raise ValueError("chunk_text integrity failed: utf8_roundtrip_failed")

        D.build_chunk_text = fail_integrity
        stats = D.distill(conn, args)
    finally:
        D.build_chunk_text = original_build_chunk_text
        conn.close()

    # Fix-AAI: build_chunk_text ValueError is permanent skip (no insert).
    # Contract: turn is terminal unindexable, 0 chunks, 0 points.
    assert stats["points_created"] == 0
    assert stats["chunks_indexed"] == 0
    assert stats["skipped"] >= 1


def test_step_1_6_chunk_text_starts_with_memory_point():
    turn = D.RawTurn(
        id=1,
        writer="codex",
        session_id="s",
        project="p",
        source_path="x.jsonl",
        source_line_start=1,
        source_line_end=2,
        assistant_timestamp="2026-01-01T00:00:00Z",
        user_prompt="Gemma4 khong phai gatekeeper",
        assistant_response="Khong dung Gemma4 lam gatekeeper realtime.",
    )
    point = D.Point(
        subject="clau-mem/librarian",
        subtopic="Gemma4 khong phai gatekeeper",
        point="Khong dung Gemma4 lam gatekeeper realtime.",
        confidence=0.8,
        evidence_snippet="Khong dung Gemma4 lam gatekeeper realtime.",
        tags=["guardrail"],
        token_estimate=10,
    )
    chunk = D.build_chunk_text(turn, point)
    assert chunk.startswith("Memory point: Khong dung Gemma4 lam gatekeeper realtime."), chunk


def test_step_1_6_chunk_text_preserves_vietnamese_diacritics():
    turn = D.RawTurn(
        id=1,
        writer="codex",
        session_id="s",
        project="p",
        source_path="x.jsonl",
        source_line_start=1,
        source_line_end=2,
        assistant_timestamp="2026-01-01T00:00:00Z",
        user_prompt="Gemma4 không phải gatekeeper",
        assistant_response="Không dùng Gemma4 làm gatekeeper realtime.",
    )
    point = D.Point(
        subject="clau-mem/librarian",
        subtopic="Gemma4 không phải gatekeeper",
        point="Không dùng Gemma4 làm gatekeeper realtime.",
        confidence=0.8,
        evidence_snippet="Không dùng Gemma4 làm gatekeeper realtime.",
        tags=["guardrail"],
        token_estimate=10,
    )
    chunk = D.build_chunk_text(turn, point)
    assert chunk.startswith("Memory point: Không dùng Gemma4 làm gatekeeper realtime."), chunk
    assert "Evidence: Không dùng Gemma4 làm gatekeeper realtime." in chunk, chunk


if __name__ == "__main__":
    test_vietnamese_accented_tags()
    test_stt6_score_line_merged_signals()
    test_stt5_anger_no_false_positive()
    test_stt29_unicode_sentence_split()
    test_stt39_configurable_writers()
    test_load_raw_turns_requeues_orphan_distilled_rows()
    test_stt44_token_alignment()
    test_stt13_34_41_distill_atomic_and_fk()
    test_qwen_schema_distill_marks_legacy_without_vector_eligibility()
    test_stt17_index_chunk_false_increments_skipped()
    test_step_1_6_chunk_text_starts_with_memory_point()
    test_step_1_6_chunk_text_preserves_vietnamese_diacritics()
    print("OK distill STT-5/6/13/17/29/34/39/41/43/44 + orphan redistill")
