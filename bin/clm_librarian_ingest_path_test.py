#!/usr/bin/env python3
"""Focused tests for ToolQ /ingest_path contract.

Runs without starting the HTTP server and uses only temporary sqlite DBs.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import sys
import tempfile
from pathlib import Path

import clm_lib.config as lib_config
import clm_lib.store as lib_store

HERE = Path(__file__).resolve().parent
MODULE_PATH = HERE / "clm_librarian_api.py"
PROJECT_A_ROOT = Path(os.environ.get(
    "PROJECT_A_ROOT",
    r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator",
))

spec = importlib.util.spec_from_file_location("clm_librarian_api_under_test", MODULE_PATH)
api = importlib.util.module_from_spec(spec)
assert spec and spec.loader
sys.modules[spec.name] = api
sys.modules["clm_librarian_api"] = api
spec.loader.exec_module(api)


def create_raw_turns_db(db_path: Path) -> None:
    api.DB_PATH = db_path
    lib_config.DB_PATH = db_path
    lib_store.DB_PATH = db_path
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "CREATE TABLE raw_turns("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "writer TEXT, session_id TEXT, project TEXT, source_path TEXT,"
            "source_line_start INTEGER, source_line_end INTEGER,"
            "source_user_id TEXT, source_assistant_id TEXT, turn_index INTEGER,"
            "user_timestamp TEXT, assistant_timestamp TEXT,"
            "user_prompt TEXT, assistant_response TEXT,"
            "prompt_sha256 TEXT, response_sha256 TEXT, content_hash TEXT UNIQUE,"
            "redacted INTEGER, status TEXT, created_at TEXT,"
            "zone TEXT, source_type TEXT, deleted_at TEXT)"
        )
        conn.commit()
        api.ensure_api_tables(conn)
        conn.commit()
    finally:
        conn.close()


def ingest_with_db(db_path: Path, body: dict) -> dict:
    old_db_path = api.DB_PATH
    api.DB_PATH = db_path
    try:
        return api.handle_ingest_path(body)
    finally:
        api.DB_PATH = old_db_path


_original_handle_ingest_path = api.handle_ingest_path


def _handle_ingest_path_with_test_db(body: dict) -> dict:
    db_path = Path(body.pop("_test_db_path")) if "_test_db_path" in body else api.DB_PATH
    return ingest_with_db(db_path, body) if db_path != api.DB_PATH else _original_handle_ingest_path(body)


def assert_ok(result: dict, label: str) -> None:
    assert result.get("ok") is True, f"{label}: {result}"


def test_manual_text_returns_inserted_id() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        db_path = tmp_path / "manual.db"
        create_raw_turns_db(db_path)
        old_db_path = api.DB_PATH
        api.DB_PATH = db_path
        try:
            result = api.handle_ingest_path({
                "source_type": "manual_text",
                "zone": "Z3",
                "content": "manual ingest smoke",
                "session_id": "manual-session",
                "project": "unit",
            })
        finally:
            api.DB_PATH = old_db_path
        assert_ok(result, "manual_text")
        assert isinstance(result.get("inserted_id"), int)
        assert result.get("inserted") == 1


def test_file_ingest_honors_nested_options_max_file_mb() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        sample = tmp_path / "sample.txt"
        sample.write_text("0123456789", encoding="utf-8")
        result = ingest_with_db(tmp_path / "librarian.db", {
            "source_type": "file",
            "zone": "Z3",
            "path": str(sample),
            "session_id": "nested-options",
            "options": {"max_file_mb": "0.000001"},
        })
        assert result.get("ok") is False, result
        assert result.get("error_name") == "FileTooLarge"
        assert result.get("max_file_mb") == 0.000001


def test_missing_file_structured_error() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        missing = tmp_path / "missing.txt"
        result = api.handle_ingest_path({"source_type": "file", "zone": "Z3", "path": str(missing)})
        assert result.get("ok") is False, result
        assert result.get("error_name") == "PathNotFound"
        assert "path" in result


def test_zero_byte_file_behavior_is_insert() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        sample = tmp_path / "empty.txt"
        sample.write_bytes(b"")
        result = api.handle_ingest_path({
            "source_type": "file",
            "zone": "Z3",
            "path": str(sample),
            "session_id": "zero-byte",
        })
        assert_ok(result, "zero_byte_file")
        assert isinstance(result.get("inserted_id"), int)


def test_bridge_payload_contract_sends_top_level_without_int_truncation() -> None:
    bridge_path = PROJECT_A_ROOT / "orchestrator_server.py"
    source = bridge_path.read_text(encoding="utf-8")
    ui_source = MODULE_PATH.read_text(encoding="utf-8")
    assert 'payload["max_file_mb"] = max_file_mb' in source
    assert 'payload["options"] = {"max_file_mb": int(max_file_mb)}' not in source
    assert 'source_type not in ("manual_text", "file", "folder")' in source
    assert 'source_type in ("file", "folder")' in source
    assert '"max_file_mb": {"type": "number"' in source
    assert 'b.max_file_mb=Number(document.getElementById' in ui_source
    assert '<option value="folder">Thư mục</option>' in ui_source
    assert 'id="igPath" placeholder="Đường dẫn"' in ui_source
    assert "t==='file'||t==='folder'" in ui_source
    assert 'id="igJob"' in ui_source
    assert 'checkIngestStatus()' in ui_source
    assert "post('/ingest_status'" in ui_source
    assert 'filterPreview()' in ui_source
    assert 'filterDelete()' in ui_source
    assert 'filterUndo()' in ui_source
    assert 'filterPurgeEvent()' in ui_source
    assert 'filterPurgeAll()' in ui_source
    assert "post('/filter_preview'" in ui_source
    assert "post('/filter_delete'" in ui_source
    assert "post('/filter_undo'" in ui_source
    assert "post('/filter_purge'" in ui_source
    assert "confirm:'PURGE'" in ui_source
    assert "confirm:'PURGE_ALL'" in ui_source

def test_walk_allowed_files_basic() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        # Create files
        (tmp_path / "good.txt").write_text("hello", encoding="utf-8")
        (tmp_path / "good.py").write_text("x = 1", encoding="utf-8")
        (tmp_path / "bad.exe").write_bytes(b"\x00")
        (tmp_path / "bad.png").write_bytes(b"\x89PNG")
        # Create skip dir
        skip_dir = tmp_path / ".git"
        skip_dir.mkdir()
        (skip_dir / "config").write_text("git config", encoding="utf-8")
        accepted, skipped = api._walk_allowed_files(tmp_path, recursive=False)
        names = {p.name for p in accepted}
        assert "good.txt" in names, f"good.txt not in {names}"
        assert "good.py" in names, f"good.py not in {names}"
        assert "bad.exe" not in names, f"bad.exe should be excluded"
        assert "bad.png" not in names, f"bad.png should be excluded"
        assert "config" not in names, "files in .git should be skipped"


def test_walk_allowed_files_recursive() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        sub = tmp_path / "sub"
        sub.mkdir()
        (tmp_path / "root.txt").write_text("root", encoding="utf-8")
        (sub / "nested.txt").write_text("nested", encoding="utf-8")
        accepted, skipped = api._walk_allowed_files(tmp_path, recursive=True)
        names = {p.name for p in accepted}
        assert "root.txt" in names
        assert "nested.txt" in names


def test_walk_allowed_files_non_recursive() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        sub = tmp_path / "sub"
        sub.mkdir()
        (tmp_path / "root.txt").write_text("root", encoding="utf-8")
        (sub / "nested.txt").write_text("nested", encoding="utf-8")
        accepted, skipped = api._walk_allowed_files(tmp_path, recursive=False)
        names = {p.name for p in accepted}
        assert "root.txt" in names
        assert "nested.txt" not in names


def test_walk_allowed_files_max_files() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        for i in range(5):
            (tmp_path / f"f{i}.txt").write_text(f"content {i}", encoding="utf-8")
        accepted, skipped = api._walk_allowed_files(tmp_path, recursive=False, max_files=2)
        assert len(accepted) == 2, f"expected 2, got {len(accepted)}"
        assert any(s["error_name"] == "MaxFilesReached" for s in skipped)


def test_chunk_text_for_ingest_short() -> None:
    text = "hello world"
    chunks = api._chunk_text_for_ingest(text, max_chars=100, chunk_chars=50)
    assert len(chunks) == 1
    assert chunks[0]["content"] == text
    assert chunks[0]["line_start"] == 1
    assert chunks[0]["line_end"] == 1


def test_chunk_text_for_ingest_multiline_short() -> None:
    text = "line1\nline2\nline3"
    chunks = api._chunk_text_for_ingest(text, max_chars=100, chunk_chars=50)
    assert len(chunks) == 1
    assert chunks[0]["content"] == text
    assert chunks[0]["line_end"] == 3


def test_chunk_text_for_ingest_long() -> None:
    # Create text > max_chars with paragraph breaks
    para = "a" * 1800 + "\n\n"
    text = para * 6  # ~10800 chars
    chunks = api._chunk_text_for_ingest(text, max_chars=5000, chunk_chars=2000)
    assert len(chunks) > 1, f"expected >1 chunks, got {len(chunks)}"
    # Verify all content is accounted for
    reconstructed = "".join(c["content"] for c in chunks)
    assert reconstructed == text, "chunks should reconstruct original text"
    # Verify line ranges are contiguous
    for i in range(1, len(chunks)):
        assert chunks[i]["line_start"] == chunks[i - 1]["line_end"] + 1


def test_folder_ingest_inserts_files() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        (tmp_path / "a.txt").write_text("file a content", encoding="utf-8")
        (tmp_path / "b.md").write_text("file b content", encoding="utf-8")
        result = api.handle_ingest_path({
            "source_type": "folder",
            "zone": "Z3",
            "path": str(tmp_path),
            "session_id": "folder-test",
            "project": "unit",
        })
        assert result.get("ok") is True, f"folder ingest failed: {result}"
        assert result.get("inserted") == 2, f"expected 2 inserted, got {result.get('inserted')}"
        assert result.get("total_files") == 2


def test_folder_ingest_skips_unsupported() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        (tmp_path / "good.txt").write_text("text content", encoding="utf-8")
        (tmp_path / "bad.exe").write_bytes(b"\x00MZ")
        result = api.handle_ingest_path({
            "source_type": "folder",
            "zone": "Z3",
            "path": str(tmp_path),
            "session_id": "skip-test",
        })
        assert result.get("ok") is True, f"folder ingest failed: {result}"
        assert result.get("inserted") == 1
        assert result.get("total_files") == 1


def test_file_ingest_chunks_large_file() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        # Create a file larger than default max_chars (10000) for chunking
        content = ("x" * 1500 + "\n\n") * 8  # ~12400 chars
        sample = tmp_path / "large.txt"
        sample.write_text(content, encoding="utf-8")
        result = api.handle_ingest_path({
            "source_type": "file",
            "zone": "Z3",
            "path": str(sample),
            "session_id": "chunk-test",
            "project": "unit",
        })
        assert result.get("ok") is True, f"file ingest failed: {result}"
        assert result.get("chunks", 1) > 1, f"expected >1 chunks, got {result.get('chunks')}"
        assert result.get("inserted", 0) > 1, f"expected >1 inserted rows"


def test_manual_text_returns_job_id_and_status() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        db_path = tmp_path / "manual.db"
        create_raw_turns_db(db_path)
        old_db_path = api.DB_PATH
        api.DB_PATH = db_path
        try:
            result = api.handle_ingest_path({
                "source_type": "manual_text",
                "zone": "Z3",
                "content": "job_id smoke test",
                "session_id": "job-id-test",
                "project": "unit",
            })
        finally:
            api.DB_PATH = old_db_path
        assert_ok(result, "manual_text_job_id")
        assert isinstance(result.get("job_id"), str) and len(result["job_id"]) == 12
        assert result.get("status") == "completed"
        assert result.get("progress_pct") == 100
        assert result.get("inserted") == 1
        assert result.get("errors") == 0


def test_file_ingest_returns_job_id_and_status() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        sample = tmp_path / "hello.txt"
        sample.write_text("hello job_id", encoding="utf-8")
        result = api.handle_ingest_path({
            "source_type": "file",
            "zone": "Z3",
            "path": str(sample),
            "session_id": "file-job-test",
        })
        assert_ok(result, "file_ingest_job_id")
        assert isinstance(result.get("job_id"), str) and len(result["job_id"]) == 12
        assert result.get("status") == "completed"
        assert result.get("progress_pct") == 100
        assert result.get("inserted") >= 1
        assert result.get("errors") == 0


def test_folder_ingest_returns_job_id_and_status() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        (tmp_path / "a.txt").write_text("file a", encoding="utf-8")
        (tmp_path / "b.md").write_text("file b", encoding="utf-8")
        result = api.handle_ingest_path({
            "source_type": "folder",
            "zone": "Z3",
            "path": str(tmp_path),
            "session_id": "folder-job-test",
            "project": "unit",
        })
        assert_ok(result, "folder_ingest_job_id")
        assert isinstance(result.get("job_id"), str) and len(result["job_id"]) == 12
        assert result.get("status") == "completed"
        assert result.get("progress_pct") == 100
        assert result.get("inserted") == 2
        assert result.get("errors", -1) >= 0


def test_ingest_status_returns_job() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        db_path = tmp_path / "manual.db"
        create_raw_turns_db(db_path)
        old_db_path = api.DB_PATH
        api.DB_PATH = db_path
        try:
            result = api.handle_ingest_path({
                "source_type": "manual_text",
                "zone": "Z3",
                "content": "status lookup test",
                "session_id": "status-test",
            })
        finally:
            api.DB_PATH = old_db_path
        job_id = result["job_id"]
        status = api.handle_ingest_status({"job_id": job_id})
        assert status.get("ok") is True, f"ingest_status failed: {status}"
        assert status.get("result") == "completed"
        assert status["job"]["job_id"] == job_id
        assert status["job"]["status"] == "completed"
        assert status["job"]["inserted"] == 1


def test_ingest_status_unknown_job() -> None:
    result = api.handle_ingest_status({"job_id": "nonexistent1234"})
    assert result.get("ok") is False
    assert result.get("result") == "JobNotFound"
    assert result.get("error_name") == "JobNotFound"


def test_ingest_status_missing_job_id() -> None:
    result = api.handle_ingest_status({})
    assert result.get("ok") is False
    assert result.get("error_name") == "MissingField"



def test_folder_ingest_chunks_large_file() -> None:
    """STT-6: folder ingest must chunk large files like single-file ingest."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        create_raw_turns_db(tmp_path / "librarian.db")
        # Create a .md file larger than default max_chars (10000) for chunking
        content = ("paragraph " * 200 + "\n\n") * 6  # ~12600 chars
        (tmp_path / "large.md").write_text(content, encoding="utf-8")
        result = api.handle_ingest_path({
            "source_type": "folder",
            "zone": "Z3",
            "path": str(tmp_path),
            "session_id": "folder-chunk-test",
            "project": "unit",
        })
        assert result.get("ok") is True, f"folder ingest failed: {result}"
        assert result.get("chunks", 1) > 1, f"expected >1 chunks, got {result.get('chunks')}"
        assert result.get("inserted", 0) > 1, f"expected >1 inserted rows, got {result.get('inserted')}"
        # Verify DB has multiple rows for the large file
        db_path = tmp_path / "librarian.db"
        conn = sqlite3.connect(str(db_path))
        try:
            rows = conn.execute(
                "SELECT id, turn_index, source_line_start, source_line_end FROM raw_turns "
                "WHERE source_path LIKE '%large.md' ORDER BY turn_index"
            ).fetchall()
            assert len(rows) > 1, f"expected >1 rows in DB, got {len(rows)}"
            # Verify turn_index is incremental
            for i, row in enumerate(rows):
                assert row[1] == i, f"turn_index mismatch: row {i} has {row[1]}"
            # Verify line ranges are non-zero and contiguous
            for i in range(1, len(rows)):
                assert rows[i][2] == rows[i-1][3] + 1, (
                    f"line ranges not contiguous: row {i-1} ends at {rows[i-1][3]}, "
                    f"row {i} starts at {rows[i][2]}"
                )
        finally:
            conn.close()



def _zone_index_rows(db_path: Path) -> list[tuple]:
    conn = sqlite3.connect(str(db_path))
    try:
        return conn.execute(
            "SELECT raw_turn_id, zone, subzone FROM zone_index ORDER BY raw_turn_id"
        ).fetchall()
    finally:
        conn.close()


def test_zone_index_created_and_backfilled() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "librarian.db"
        create_raw_turns_db(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('A', 's', 'p', 'manual', 'zh1', 'captured', '2026-01-01T00:00:00+00:00', 'Z2', 'capture')"
            )
            conn.execute("DELETE FROM schema_versions WHERE version=2026062801")
            api.ensure_api_tables(conn)
            rows = conn.execute("SELECT raw_turn_id, zone, subzone, ingested_at FROM zone_index").fetchall()
        finally:
            conn.close()
        assert len(rows) == 1
        assert rows[0][1] == "Z2"
        assert rows[0][2] is None
        assert rows[0][3] == "2026-01-01T00:00:00+00:00"


def test_manual_text_writes_zone_index_subzone() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "manual.db"
        create_raw_turns_db(db_path)
        old_db_path = api.DB_PATH
        api.DB_PATH = db_path
        try:
            result = api.handle_ingest_path({
                "source_type": "manual_text",
                "zone": "Z3",
                "content": "manual subzone",
                "session_id": "manual-subzone",
                "zone": "Z3",
                "subzone": "manual",
            })
        finally:
            api.DB_PATH = old_db_path
        assert_ok(result, "manual_text_subzone")
        assert result.get("subzone") == "manual"
        assert _zone_index_rows(db_path) == [(result["inserted_id"], "Z3", "manual")]


def test_file_ingest_writes_zone_index_subzone() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        db_path = tmp_path / "librarian.db"
        create_raw_turns_db(db_path)
        sample = tmp_path / "code.py"
        sample.write_text("print('zone')", encoding="utf-8")
        result = api.handle_ingest_path({
            "source_type": "file",
            "zone": "Z3",
            "path": str(sample),
            "session_id": "file-subzone",
            "zone": "Z3",
            "subzone": "code",
        })
        assert_ok(result, "file_subzone")
        assert result.get("inserted") == 1
        assert _zone_index_rows(db_path) == [(result["inserted_id"], "Z3", "code")]


def test_folder_ingest_writes_zone_index_subzone() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        db_path = tmp_path / "librarian.db"
        create_raw_turns_db(db_path)
        (tmp_path / "a.md").write_text("doc a", encoding="utf-8")
        (tmp_path / "b.txt").write_text("doc b", encoding="utf-8")
        result = api.handle_ingest_path({
            "source_type": "folder",
            "zone": "Z3",
            "path": str(tmp_path),
            "session_id": "folder-subzone",
            "zone": "Z3",
            "subzone": "docs",
        })
        assert_ok(result, "folder_subzone")
        rows = _zone_index_rows(db_path)
        assert len(rows) == 2
        assert {row[1:] for row in rows} == {("Z3", "docs")}


def test_subzone_filter_uses_zone_index() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "librarian.db"
        create_raw_turns_db(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            cur1 = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('A', 's', 'p', 'one', 'sz1', 'captured', 'now', 'Z3', 'manual_text')"
            )
            cur2 = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('A', 's', 'p', 'two', 'sz2', 'captured', 'now', 'Z3', 'manual_text')"
            )
            api.ensure_api_tables(conn)
            api._upsert_zone_index(conn, int(cur1.lastrowid), "Z3", "manual", "now")
            api._upsert_zone_index(conn, int(cur2.lastrowid), "Z3", "code", "now")
            conn.commit()
            hits = [
                {"id": 1, "raw_turn_id": int(cur1.lastrowid)},
                {"id": 2, "raw_turn_id": int(cur2.lastrowid)},
            ]
            filtered = api.filter_hits_by_zone(conn, hits, ["Z3"], ["manual"])
        finally:
            conn.close()
        assert filtered == [{"id": 1, "raw_turn_id": 1}]


def test_invalid_subzone_is_structured_error() -> None:
    # Free-form subzones (2026-07-13): only MALFORMED subzones are rejected;
    # a well-formed NEW subzone is accepted (and auto-registered on real zones).
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "manual.db"
        create_raw_turns_db(db_path)
        old_db_path = api.DB_PATH
        api.DB_PATH = db_path
        try:
            bad = api.handle_ingest_path({
                "source_type": "manual_text",
                "zone": "Z3",
                "content": "bad subzone",
                "zone": "Z3",
                "subzone": "bad sub!",
            })
            good = api.handle_ingest_path({
                "source_type": "manual_text",
                "zone": "Z3",
                "content": "free subzone ok",
                "session_id": "free-sz",
                "zone": "Z3",
                "subzone": "memory_saving",
            })
        finally:
            api.DB_PATH = old_db_path
        assert bad.get("ok") is False
        assert bad.get("error_name") == "InvalidSubzone"
        assert good.get("ok") is True
        assert good.get("subzone") == "memory_saving"


def test_manual_text_subzone_filter_roundtrip() -> None:
    """Verify subzone from ingest body is stored and queryable via zone filter."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "manual.db"
        create_raw_turns_db(db_path)
        old_db_path = api.DB_PATH
        api.DB_PATH = db_path
        try:
            result = api.handle_ingest_path({
                "source_type": "manual_text",
                "zone": "Z3",
                "content": "subzone filter roundtrip",
                "session_id": "sz-rt",
                "zone": "Z2",
                "subzone": "skills",
            })
        finally:
            api.DB_PATH = old_db_path
        assert_ok(result, "sz_roundtrip")
        assert result.get("subzone") == "skills"
        assert _zone_index_rows(db_path) == [(result["inserted_id"], "Z2", "skills")]
def test_z1_subzone_taxonomy_accepts_meta_plan() -> None:
    assert api.normalize_subzone("Z1", "meta") == "meta"
    assert api.normalize_subzone("Z1", "plan") == "plan"


def test_add_zone_metadata_falls_back_to_raw_turn_zone_without_zone_index() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "librarian.db"
        create_raw_turns_db(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            cur = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('A', 's', 'p', 'fallback', 'fb1', 'captured', 'now', 'Z2', 'capture')"
            )
            conn.commit()
            hits = [{"id": 1, "raw_turn_id": int(cur.lastrowid)}]
            enriched = api.add_zone_metadata(conn, hits)
        finally:
            conn.close()
        assert enriched[0]["zone"] == "Z2"
        assert "subzone" not in enriched[0]


def test_add_zone_metadata_mixed_zone_index_and_raw_fallback() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "librarian.db"
        create_raw_turns_db(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            cur1 = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('A', 's', 'p', 'one', 'mx1', 'captured', 'now', 'Z3', 'manual_text')"
            )
            cur2 = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('A', 's', 'p', 'two', 'mx2', 'captured', 'now', 'Z2', 'capture')"
            )
            raw1, raw2 = int(cur1.lastrowid), int(cur2.lastrowid)
            api.ensure_api_tables(conn)
            api._upsert_zone_index(conn, raw1, "Z3", "manual", "now")
            conn.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (raw2,))
            conn.commit()
            hits = [{"id": 1, "raw_turn_id": raw1}, {"id": 2, "raw_turn_id": raw2}]
            enriched = api.add_zone_metadata(conn, hits)
        finally:
            conn.close()
        assert enriched[0]["zone"] == "Z3" and enriched[0]["subzone"] == "manual"
        assert enriched[1]["zone"] == "Z2" and "subzone" not in enriched[1]


def test_filter_hits_by_zone_without_zone_index_uses_raw_turns_zone() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "librarian.db"
        create_raw_turns_db(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            cur1 = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('A', 's', 'p', 'one', 'fz1', 'captured', 'now', 'Z2', 'capture')"
            )
            cur2 = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('A', 's', 'p', 'two', 'fz2', 'captured', 'now', 'Z3', 'manual_text')"
            )
            conn.execute("DROP TABLE zone_index")
            conn.commit()
            raw1 = int(cur1.lastrowid)
            raw2 = int(cur2.lastrowid)
            hits = [{"id": 1, "raw_turn_id": raw1}, {"id": 2, "raw_turn_id": raw2}]
            filtered = api.filter_hits_by_zone(conn, hits, ["Z2"], [])
        finally:
            conn.close()
        assert filtered == [{"id": 1, "raw_turn_id": raw1}]


def test_multi_zone_multi_subzone_filter() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "librarian.db"
        create_raw_turns_db(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            ids = []
            for idx, (zone, subzone) in enumerate((("Z2", "rules"), ("Z3", "docs"), ("Z3", "code")), start=1):
                cur = conn.execute(
                    "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                    "VALUES('A', 's', 'p', ?, ?, 'captured', 'now', ?, 'manual_text')",
                    (f"multi{idx}", f"mz{idx}", zone),
                )
                ids.append((int(cur.lastrowid), zone, subzone))
            api.ensure_api_tables(conn)
            for raw_id, zone, subzone in ids:
                api._upsert_zone_index(conn, raw_id, zone, subzone, "now")
            conn.commit()
            hits = [{"id": idx, "raw_turn_id": raw_id} for idx, (raw_id, _z, _s) in enumerate(ids, start=1)]
            filtered = api.filter_hits_by_zone(conn, hits, ["Z2", "Z3"], ["rules", "docs"])
        finally:
            conn.close()
        assert [hit["raw_turn_id"] for hit in filtered] == [ids[0][0], ids[1][0]]


def test_backfill_idempotent_preserves_manual_z3_assignment() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "librarian.db"
        create_raw_turns_db(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, content_hash, status, created_at, zone, source_type) "
                "VALUES('codex', 's', 'p', 'manual', 'bf1', 'captured', 'now', 'Z3', 'manual')"
            )
            api.ensure_api_tables(conn)
            api.ensure_api_tables(conn)
            row = conn.execute("SELECT zone, source_type FROM raw_turns WHERE content_hash='bf1'").fetchone()
            versions = conn.execute("SELECT COUNT(*) FROM schema_versions WHERE version=2026062801").fetchone()[0]
        finally:
            conn.close()
        assert tuple(row) == ("Z3", "manual")
        assert versions == 1


def test_raw_latest_responses_query_filters_subzone() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "librarian.db"
        create_raw_turns_db(db_path)
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        try:
            cur1 = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, source_line_start, turn_index, user_timestamp, assistant_timestamp, user_prompt, assistant_response, content_hash, status, created_at, zone, source_type) "
                "VALUES('codex', 's', 'p', 'one', 1, 1, 'now', 'now', 'u1', 'latest skills answer', 'lr1', 'captured', 'now', 'Z2', 'capture')"
            )
            cur2 = conn.execute(
                "INSERT INTO raw_turns(writer, session_id, project, source_path, source_line_start, turn_index, user_timestamp, assistant_timestamp, user_prompt, assistant_response, content_hash, status, created_at, zone, source_type) "
                "VALUES('codex', 's', 'p', 'two', 1, 2, 'now', 'now', 'u2', 'latest docs answer', 'lr2', 'captured', 'now', 'Z3', 'manual_text')"
            )
            api.ensure_api_tables(conn)
            api._upsert_zone_index(conn, int(cur1.lastrowid), "Z2", "skills", "now")
            api._upsert_zone_index(conn, int(cur2.lastrowid), "Z3", "docs", "now")
            conn.commit()
            hits = api.raw_latest_responses_query(conn, "latest codex assistant response", 5, ["Z2"], ["skills"])
        finally:
            conn.close()
        assert len(hits) == 1
        assert hits[0]["assistant_response"] == "latest skills answer"


def test_handle_query_accepts_subzone_filter_for_latest_responses() -> None:
    tmp_path = Path(tempfile.mkdtemp(prefix="toolq-query-subzone-"))
    db_path = tmp_path / "librarian.db"
    create_raw_turns_db(db_path)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, deleted_at TEXT)")
        cur = conn.execute(
            "INSERT INTO raw_turns(writer, session_id, project, source_path, source_line_start, turn_index, user_timestamp, assistant_timestamp, user_prompt, assistant_response, content_hash, status, created_at, zone, source_type) "
            "VALUES('codex', 's', 'p', 'one', 1, 1, 'now', 'now', 'u', 'handler skills answer', 'hq1', 'captured', 'now', 'Z2', 'capture')"
        )
        api.ensure_api_tables(conn)
        api._upsert_zone_index(conn, int(cur.lastrowid), "Z2", "skills", "now")
        conn.commit()
    finally:
        conn.close()
    old_db_path = api.DB_PATH
    api.DB_PATH = db_path
    try:
        result = api.handle_query({"query": "latest codex assistant response", "zone": "Z2", "subzone": "skills", "top_k": 5})
    finally:
        api.DB_PATH = old_db_path
    assert result.get("ok") is True, result
    assert result.get("hits") and result["hits"][0]["assistant_response"] == "handler skills answer"


def run() -> None:
    tests = [
        test_manual_text_returns_inserted_id,
        test_file_ingest_honors_nested_options_max_file_mb,
        test_missing_file_structured_error,
        test_zero_byte_file_behavior_is_insert,
        test_bridge_payload_contract_sends_top_level_without_int_truncation,
        test_walk_allowed_files_basic,
        test_walk_allowed_files_recursive,
        test_walk_allowed_files_non_recursive,
        test_walk_allowed_files_max_files,
        test_chunk_text_for_ingest_short,
        test_chunk_text_for_ingest_multiline_short,
        test_chunk_text_for_ingest_long,
        test_folder_ingest_inserts_files,
        test_folder_ingest_skips_unsupported,
        test_manual_text_returns_job_id_and_status,
        test_file_ingest_returns_job_id_and_status,
        test_folder_ingest_returns_job_id_and_status,
        test_ingest_status_returns_job,
        test_ingest_status_unknown_job,
        test_ingest_status_missing_job_id,
        test_file_ingest_chunks_large_file,
        test_folder_ingest_chunks_large_file,
        test_zone_index_created_and_backfilled,
        test_manual_text_writes_zone_index_subzone,
        test_file_ingest_writes_zone_index_subzone,
        test_folder_ingest_writes_zone_index_subzone,
        test_subzone_filter_uses_zone_index,
        test_invalid_subzone_is_structured_error,
        test_manual_text_subzone_filter_roundtrip,
        test_z1_subzone_taxonomy_accepts_meta_plan,
        test_add_zone_metadata_falls_back_to_raw_turn_zone_without_zone_index,
        test_add_zone_metadata_mixed_zone_index_and_raw_fallback,
        test_filter_hits_by_zone_without_zone_index_uses_raw_turns_zone,
        test_multi_zone_multi_subzone_filter,
        test_backfill_idempotent_preserves_manual_z3_assignment,
        test_raw_latest_responses_query_filters_subzone,
        test_handle_query_accepts_subzone_filter_for_latest_responses,
    ]
    failures: list[str] = []
    for test in tests:
        try:
            test()
            print(f"PASS {test.__name__}")
        except Exception as exc:
            failures.append(f"FAIL {test.__name__}: {exc}")
            print(failures[-1])
    if failures:
        raise SystemExit(1)
    print(json.dumps({"ok": True, "tests": len(tests)}, sort_keys=True))
if __name__ == "__main__":
    run()