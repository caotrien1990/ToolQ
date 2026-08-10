# -*- coding: utf-8 -*-
"""Regression coverage for F-01 canonical FTS writer projection."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import clm_fts_integrity_verify as verify_fts
import clm_librarian_distill as distill


def _fixture() -> tuple[sqlite3.Connection, distill.RawTurn, int]:
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT, project TEXT,
            source_path TEXT, source_line_start INTEGER, source_line_end INTEGER,
            assistant_timestamp TEXT, user_prompt TEXT, assistant_response TEXT,
            status TEXT, deleted_at TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT, subtopic TEXT,
            point TEXT, point_type TEXT, confidence REAL, evidence_snippet TEXT,
            verify_status TEXT, rag_indexed INTEGER DEFAULT 0, created_at TEXT,
            deleted_at TEXT);
        INSERT INTO raw_turns VALUES(
            1, 'codex', 's', 'p', 'fixture.jsonl', 1, 2, 'now',
            'prompt', 'response', 'distilled', NULL);
        INSERT INTO distilled_points VALUES(
            1, 1, 'chủ đề', 'nhánh', 'ký ức Unicode ổn định', 'candidate', 0.9,
            'bằng chứng', 'ok', 0, 'now', NULL);
        """
    )
    distill.init_db(conn)
    turn = distill.RawTurn(
        id=1, writer="codex", session_id="s", project="p",
        source_path="fixture.jsonl", source_line_start=1, source_line_end=2,
        assistant_timestamp="now", user_prompt="prompt", assistant_response="response",
    )
    return conn, turn, 1


def test_incremental_writer_matches_rebuild_and_verifier_is_clean() -> None:
    """WHY: incremental writes must store the exact JSON+alias projection that rebuilds verify."""
    conn, turn, point_id = _fixture()
    tags = ["tiếng Việt", "quote \"stable\"", "東京"]
    point = distill.Point(
        subject="chủ đề", subtopic="nhánh", point="ký ức Unicode ổn định",
        confidence=0.9, evidence_snippet="bằng chứng", tags=tags, token_estimate=8,
    )
    assert distill.index_chunk(conn, turn, point_id, point)
    chunk_id, tags_json, aliases_json = conn.execute(
        "SELECT id, tags_json, aliases_json FROM rag_chunks WHERE point_id=?", (point_id,)
    ).fetchone()
    expected = tags_json + " " + aliases_json
    assert tags_json == json.dumps(tags, ensure_ascii=False)
    assert aliases_json == "[]"
    assert conn.execute("SELECT tags FROM rag_chunks_fts WHERE rowid=?", (chunk_id,)).fetchone()[0] == expected

    # Force the canonical rebuild path and prove byte-identical writer content.
    conn.execute("DELETE FROM rag_chunks_fts WHERE rowid=?", (chunk_id,))
    distill.repair_fts(conn)
    assert conn.execute("SELECT tags FROM rag_chunks_fts WHERE rowid=?", (chunk_id,)).fetchone()[0] == expected
    for parity in ("strict", "canonical"):
        report = verify_fts.verify(conn, parity=parity)
        assert report["exit_hint"] == 0, report
        assert report["findings"] == [], report
    conn.close()


def test_active_writers_cannot_regress_to_space_joined_tags() -> None:
    """WHY: any active writer using join(tags) recreates strict drift after reconciliation."""
    root = Path(__file__).resolve().parent
    writers = (
        "clm_librarian_distill.py",
        "clm_rag_chunks_reconcile.py",
        "clm_d2_reindex_backfill.py",
        "clm_librarian_api.py",
        "clm_lib/routes_write.py",
    )
    for relative in writers:
        source = (root / relative).read_text(encoding="utf-8")
        assert 'join(point.tags)' not in source, relative
        if "rag_chunks_fts" in source:
            assert "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'')" in source, relative
