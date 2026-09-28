"""Room 0309: preserve source text and report actual verified index writes."""
import argparse
import hashlib
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))
import clm_librarian_distill as d


def turn(body):
    return d.RawTurn(1, "claude", "s", "p", "notes.md", 1, 1, "", "question", body)


def seed():
    conn = sqlite3.connect(":memory:")
    d.init_db(conn)
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,source_path,user_prompt,"
        "assistant_response,status,content_hash,created_at) "
        "VALUES(1,'claude','s','notes.md','question','Need verified records.','captured','h','now')"
    )
    conn.commit()
    return conn


def args(**kw):
    values = dict(limit=10, max_points_per_turn=3, include_distilled=False,
                  dry_run=False, search="", search_limit=5)
    values.update(kw)
    return argparse.Namespace(**values)


@pytest.mark.parametrize("text", [
    "2026-09-06 release date", "8082: librarian API", "[A] orchestrator",
    "3.14 is the ratio", "-10 degrees outside", "0899 099 799 hotline",
])
def test_leading_source_values_survive(text):
    assert d.candidate_lines(text) == [text]


@pytest.mark.parametrize("prefix", ["- ", "* ", "1. ", "2) ", "[3] "])
def test_real_list_markers_are_removed(prefix):
    assert d.candidate_lines(prefix + "Keep this useful content") == ["Keep this useful content"]


@pytest.mark.parametrize("punct", ["。", "．", "！", "？", "；", "…"])
def test_unicode_sentence_terminators(punct):
    assert d.SENTENCE_SPLIT_RE.split("First sentence" + punct + " Next sentence") == [
        "First sentence" + punct, "Next sentence"]


@pytest.mark.parametrize("body", [chr(96)*3 + "python\npass\n" + chr(96)*3, "---\n{}\ntry:\n---"])
def test_structural_noise_is_not_resurrected_by_fallback(body):
    assert d.distill_turn(turn(body), 3) == []


def test_long_prose_still_has_fallback():
    assert d.distill_turn(turn("Useful prose " * 150), 3)


def test_pending_points_are_indexed_and_reported_as_written():
    # P6: pending is indexable; the report still counts only real index writes.
    conn = seed()
    result = d.distill(conn, args())
    held = conn.execute("SELECT count(*) FROM distilled_points WHERE verify_status='suspect'").fetchone()[0]
    written = conn.execute("SELECT count(*) FROM rag_chunks").fetchone()[0]
    assert result["points_created"] > 0
    assert result["chunks_indexed"] == written == result["points_created"] - held > 0
    assert result["points_deferred"] == held
    assert conn.execute("SELECT status FROM raw_turns").fetchone()[0] == "distilled"
    assert conn.execute("SELECT count(*) FROM distilled_points WHERE verify_status='ok'").fetchone()[0] == 0
    conn.close()


def test_legacy_pending_does_not_spin_or_index(monkeypatch):
    conn = seed()
    monkeypatch.setattr(d, "has_qwen_gate_columns", lambda _: False)
    result = d.distill(conn, args())
    assert result["retryable_turns"] == 0
    assert result["chunks_indexed"] == conn.execute("SELECT count(*) FROM rag_chunks").fetchone()[0] > 0
    assert result["points_created"] > 0
    conn.close()


@pytest.mark.parametrize("status", ["rejected", "quarantine"])
def test_terminal_qwen_points_are_not_retried(status):
    conn = seed()
    t = d.load_raw_turns(conn, 1, False)[0]
    p = d.distill_turn(t, 3)[0]
    pid = d.insert_point(conn, t, p)
    conn.execute("UPDATE distilled_points SET qwen_verify_status=? WHERE id=?", (status, pid))
    conn.commit()
    result = d.distill(conn, args())
    assert result["retryable_turns"] == 0
    assert result["points_rejected"] == 1
    assert conn.execute("SELECT status FROM raw_turns").fetchone()[0] == "skipped"
    assert conn.execute("SELECT count(*) FROM rag_chunks").fetchone()[0] == 0
    conn.close()


@pytest.mark.parametrize("dry,search", [(True, ""), (False, "memory")])
def test_readonly_cli_never_initializes_or_writes(tmp_path, monkeypatch, dry, search):
    db = tmp_path / "notes #100%.db"
    conn = sqlite3.connect(db)
    d.init_db(conn)
    conn.close()
    before = hashlib.sha256(db.read_bytes()).hexdigest()
    monkeypatch.setattr(d, "parse_args", lambda: args(db=db, dry_run=dry, search=search))
    def forbidden(_):
        pytest.fail("read-only CLI called schema initialization")
    monkeypatch.setattr(d, "init_db", forbidden)
    assert d.main() == 0
    assert hashlib.sha256(db.read_bytes()).hexdigest() == before


def test_cli_search_excludes_deleted_chunk_even_if_fts_stale():
    conn = seed()
    t = d.load_raw_turns(conn, 1, False)[0]
    p = d.distill_turn(t, 3)[0]
    pid = d.insert_point(conn, t, p)
    conn.execute("UPDATE distilled_points SET verify_status='ok' WHERE id=?", (pid,))
    assert d.index_chunk(conn, t, pid, p)
    assert d.search(conn, "verified", 5)
    conn.execute("UPDATE rag_chunks SET deleted_at='now'")
    assert d.search(conn, "verified", 5) == []
    conn.close()
