"""Watcher persistence must never receive unredacted secrets."""
import hashlib
import sqlite3

import clm_folder_watcher as watcher
import clm_librarian_capture as capture
import pytest


@pytest.mark.parametrize("kind", ["openai", "jwt"])
def test_redaction_happens_before_chunking_hashing_and_revive(monkeypatch, kind):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_CODE_DUMP_FILTER", "0")
    secret = ("sk-" + "abcd1234" * 7) if kind == "openai" else (
        "eyJhbGciOiJIUzI1NiJ9" + "." + "eyJzdWIiOiJhYmMiLCJpYXQiOjEyMzQ1Njc4OX0" + "." + "a" * 43)
    original = "Configuration credential: " + secret + "\nKeep this document safe."
    clean, changed = capture.redact(original)
    assert changed
    chunks_seen = []
    real_chunk = watcher.chunk_text
    def observe(text):
        chunks_seen.append(text)
        return real_chunk(text)
    monkeypatch.setattr(watcher, "chunk_text", observe)
    conn = sqlite3.connect(":memory:")
    try:
        capture.init_db(conn)
        assert watcher.ingest_file(conn, "synthetic.txt", "Z3", None, "test", content=original) == 1
        row = conn.execute("SELECT id,user_prompt,prompt_sha256,redacted FROM raw_turns").fetchone()
        assert row and row[1] == clean and row[3] == 1
        assert row[2] == hashlib.sha256(clean.encode()).hexdigest()
        assert chunks_seen == [clean]
        assert secret not in row[1]
        conn.execute("UPDATE raw_turns SET deleted_at='old',redacted=0")
        assert watcher.ingest_file(conn, "synthetic.txt", "Z3", None, "test", content=original) == 1
        assert conn.execute("SELECT redacted,deleted_at FROM raw_turns").fetchone() == (1, None)
        assert watcher.ingest_file(conn, "synthetic.txt", "Z3", None, "test", content=original) == 0
    finally:
        conn.close()

def test_prose_is_unchanged(monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_CODE_DUMP_FILTER", "0")
    conn = sqlite3.connect(":memory:")
    try:
        capture.init_db(conn)
        content = "A human design decision must keep its supporting evidence."
        watcher.ingest_file(conn, "note.txt", "Z3", None, "test", content=content)
        assert conn.execute("SELECT user_prompt,redacted FROM raw_turns").fetchone() == (content, 0)
    finally:
        conn.close()
