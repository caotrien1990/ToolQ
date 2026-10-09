"""A deferral must not age uncaptured files out of discovery."""
import argparse
import json
import os
import sqlite3
import time

import clm_librarian_capture as cap
import pytest


def args():
    return argparse.Namespace(since_days=3, limit_files=1, max_file_mb=100,
        oversize_policy="skip", max_text_chars=50000, skip_prune=True)

def source(path, age=10):
    events = [
        {"type":"response_item", "payload":{"role":"user","id":"u",
          "content":[{"type":"input_text","text":"Why preserve old files?"}]}},
        {"type":"response_item", "payload":{"role":"assistant","id":"a",
          "content":[{"type":"output_text","text":"A deferral must not discard evidence."}]}}]
    path.write_text("\n".join(json.dumps(x) for x in events) + "\n", encoding="utf-8")
    stamp = time.time() - age*86400
    os.utime(path, (stamp, stamp))
    return path

@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    cap.init_db(db)
    yield db
    db.close()

def test_old_uncaptured_file_survives_three_day_cutoff(tmp_path, conn):
    source(tmp_path / "old.jsonl")
    first = cap.scan_writer("codex", tmp_path, args(), conn)
    assert first["turns_inserted"] == 1
    second = cap.scan_writer("codex", tmp_path, args(), conn)
    assert second["files_scanned"] == 0
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 1

def test_file_cap_advances_across_backlog_instead_of_revisiting_newest(tmp_path, conn):
    for n in range(3):
        source(tmp_path / (str(n)+".jsonl"), age=10+n)
    counts = [cap.scan_writer("codex", tmp_path, args(), conn)["files_scanned"] for _ in range(4)]
    assert counts == [1, 1, 1, 0]
    assert conn.execute("SELECT COUNT(*) FROM file_state").fetchone()[0] == 3

def test_parse_failure_never_acknowledges_file(tmp_path, conn, monkeypatch):
    source(tmp_path / "broken.jsonl", age=0)
    monkeypatch.setattr(cap, "parse_codex", lambda *a, **k: ([], 1))
    cap.scan_writer("codex", tmp_path, args(), conn)
    assert conn.execute("SELECT COUNT(*) FROM file_state").fetchone()[0] == 0

def test_changed_during_parse_never_commits_a_checkpoint(tmp_path, conn, monkeypatch):
    path = source(tmp_path / "changing.jsonl", age=0)
    parse = cap.parse_codex
    def race(*a, **k):
        result = parse(*a, **k)
        path.write_text(path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
        return result
    monkeypatch.setattr(cap, "parse_codex", race)
    result = cap.scan_writer("codex", tmp_path, args(), conn)
    assert result["turns_inserted"] == 0
    assert conn.execute("SELECT COUNT(*) FROM file_state").fetchone()[0] == 0

def test_old_changed_file_is_revisited_even_after_checkpoint(tmp_path, conn):
    path = source(tmp_path / "old.jsonl")
    cap.scan_writer("codex", tmp_path, args(), conn)
    path.write_text(path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    stamp = time.time() - 20*86400
    os.utime(path, (stamp, stamp))
    assert cap.scan_writer("codex", tmp_path, args(), conn)["files_scanned"] == 1

def test_bad_old_file_does_not_consume_successful_capture_slot(tmp_path, conn, monkeypatch):
    bad = source(tmp_path / "broken.jsonl", age=30)
    source(tmp_path / "valid.jsonl", age=20)
    parse = cap.parse_codex
    monkeypatch.setattr(cap, "parse_codex", lambda p, *a, **k:
        ([], 1) if p == bad else parse(p, *a, **k))
    result = cap.scan_writer("codex", tmp_path, args(), conn)
    assert result["parse_errors"] == 1
    assert result["turns_inserted"] == 1
    assert conn.execute("SELECT COUNT(*) FROM file_state").fetchone()[0] == 1
