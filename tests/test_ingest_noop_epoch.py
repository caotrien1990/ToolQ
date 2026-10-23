"""WHY: idempotent ingest must not invalidate a ready semantic snapshot."""
import hashlib
import sqlite3

import pytest

from test_p2in02_file_replacement import env  # noqa: F401
from clm_lib.semantic_epoch import read_token


def attach_vector(conn, raw_id):
    point = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,point,created_at) VALUES(?,'known evidence','now')",
        (raw_id,)).lastrowid
    chunk = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,chunk_text,created_at) VALUES(?,?,'known evidence','now')",
        (point, raw_id)).lastrowid
    conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
        "VALUES(?,?,?,1024,'bge-m3-q8','now')", (chunk, point, bytes(4096)))


def token(db):
    with sqlite3.connect(db) as conn:
        return read_token(conn)


def test_capture_retry_keeps_snapshot_epoch(env, monkeypatch):
    _, route, _, db, _ = env
    def connect():
        conn = sqlite3.connect(db)
        conn.row_factory = sqlite3.Row
        return conn
    monkeypatch.setattr(route, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(route, "connect", connect)
    body = {"session_id": "epoch-capture", "turns": [{"user_prompt": "Verified project decision."}]}
    first = route.handle_capture(body)
    assert first["inserted"] == 1
    with sqlite3.connect(db) as conn:
        attach_vector(conn, first["inserted_ids"][0])
    before = token(db)
    again = route.handle_capture(body)
    assert again["inserted"] == 0 and again["skipped_dup"] == 1
    assert token(db) == before, "IGNORE is not a semantic mutation"


@pytest.mark.parametrize("method", ["ingest_file", "replace_file_atomic"])
def test_watcher_retry_keeps_snapshot_epoch(env, method):
    _, _, watcher, db, path = env
    content = "Verified project decision."
    with sqlite3.connect(db) as conn:
        assert watcher.ingest_file(conn, str(path), "Z1", None, "test", content=content) == 1
        raw_id = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
        attach_vector(conn, raw_id)
    before = token(db)
    with sqlite3.connect(db) as conn:
        assert getattr(watcher, method)(conn, str(path), "Z1", None, "test", content=content) == 0
    assert token(db) == before, "a file rescan cannot force another corpus BLOB load"


@pytest.mark.parametrize("method", ["ingest_file", "replace_file_atomic"])
def test_watcher_revive_tracks_only_the_real_semantic_change(env, method):
    _, _, watcher, db, path = env
    content = "Verified project decision."
    with sqlite3.connect(db) as conn:
        watcher.ingest_file(conn, str(path), "Z1", None, "test", content=content)
        raw_id = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
        attach_vector(conn, raw_id)
        conn.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=?", (raw_id,))
    before = token(db)
    assert before is not None
    with sqlite3.connect(db) as conn:
        assert getattr(watcher, method)(conn, str(path), "Z1", None, "test", content=content) == 1
        assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (raw_id,)).fetchone() == (None,)
    after = token(db)
    assert after is not None
    assert after[-1] == before[-1] + 1, "revive counts; the ignored preliminary INSERT must not"


def test_ingest_legacy_hash_fallback_keeps_snapshot_epoch(env):
    _, route, _, db, path = env
    text = "Verified project decision."
    digest = hashlib.sha256(text.encode()).hexdigest()
    content_hash = route._ingest_identity_hash("A", "file", str(path), digest, 0, "Z1")
    with sqlite3.connect(db) as conn:
        # Legacy rows can match content_hash while their source_type predates the
        # current identity fields; the existing hash fallback must remain a no-op.
        raw_id = conn.execute(
            "INSERT INTO raw_turns(writer,session_id,source_path,prompt_sha256,content_hash,"
            "source_type,created_at) VALUES('A','legacy',?,?,?,'manual','now')",
            (str(path), digest, content_hash)).lastrowid
        attach_vector(conn, raw_id)
    before = token(db)
    with sqlite3.connect(db) as conn:
        changed, actual_id = route._insert_ingest_chunk(
            conn, writer="A", session_id="current", project="test", source_type="file",
            source_path=str(path), line_start=1, line_end=1, turn_index=0, created_at="now",
            text=text, prompt_hash=digest, zone="Z1", subzone=None)
        assert not changed and actual_id == raw_id
    assert token(db) == before
