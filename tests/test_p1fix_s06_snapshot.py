"""P1FIX Sprint 6 (C5 flag-OFF): guard at the ingest boundary.

Plan: STAGE2_PLAN.md section "Sprint 6". `prepare_file_snapshot` calls
S1's `validate_text_integrity` on the to-be-returned content AFTER `redact`
and refuses with `(content, 0, 'text_integrity_refused')`; the reason is
registered in the watcher's `_KNOWN_POLICY_SKIPS`; the `manual_text` arm in
`_handle_ingest_path_legacy` returns the structured error
`TEXT_INTEGRITY_REFUSED` / `content refused by text-integrity guard`.

U-D2-2 (settled by Stage 3; evidence in the stage3 run log): the watcher
runs as a fresh process every 10 minutes via Task Scheduler, so the guard +
registry take effect at the next scan with no restart; the manual arm is
daemon-imported and activates only after a :8082 restart (G-RESTART).

The guard refuses on `validate_text_integrity(...).ok == False` — the
validator's full issue set — per the plan's "call validate_text_integrity
... on failure" wording; it is not narrowed to the S1 codes.
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
for _p in (str(BIN), str(BIN / "clm_lib"), str(ROOT / "qsleep" / "bin")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from clm_lib.file_snapshot import prepare_file_snapshot  # noqa: E402


def load_watcher():
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_s06_test", BIN / "clm_folder_watcher.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def create_db(path: Path, watcher) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            writer TEXT,
            session_id TEXT,
            project TEXT,
            source_path TEXT,
            source_line_start INTEGER,
            source_line_end INTEGER,
            source_user_id TEXT,
            source_assistant_id TEXT,
            turn_index INTEGER,
            user_timestamp TEXT,
            assistant_timestamp TEXT,
            user_prompt TEXT,
            assistant_response TEXT,
            prompt_sha256 TEXT,
            response_sha256 TEXT,
            content_hash TEXT NOT NULL UNIQUE,
            redacted INTEGER,
            status TEXT,
            created_at TEXT,
            zone TEXT,
            source_type TEXT,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, rag_indexed INTEGER DEFAULT 0,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT,
            deleted_by TEXT, deleted_reason TEXT,
            chunk_text TEXT, subject TEXT, subtopic TEXT,
            tags_json TEXT, aliases_json TEXT
        );
        CREATE TABLE vector_chunks (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT,
            deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE vector_chunks_v2 (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT,
            deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE vector_chunks_semantic (
            id INTEGER PRIMARY KEY, chunk_id INTEGER, deleted_at TEXT,
            deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE zone_index (
            raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, subzone TEXT,
            ingested_at TEXT NOT NULL, PRIMARY KEY(raw_turn_id, zone)
        );
        CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(
            chunk_text, subject, subtopic, tags
        );
        CREATE TABLE watched_folders (
            path TEXT PRIMARY KEY, db_path TEXT NOT NULL, zone TEXT NOT NULL,
            subzone TEXT, recursive INTEGER NOT NULL DEFAULT 1,
            auto_delete_after_hours INTEGER, added_at TEXT NOT NULL,
            last_scanned_at TEXT
        );
        CREATE TABLE IF NOT EXISTS zones(
            name TEXT PRIMARY KEY, description TEXT,
            subzones_json TEXT NOT NULL DEFAULT '[]',
            auto_update INTEGER NOT NULL DEFAULT 0,
            rank INTEGER NOT NULL DEFAULT 9, created_at TEXT NOT NULL
        );
        """
    )
    conn.commit()
    watcher.ensure_schema(conn)
    conn.execute(
        "INSERT OR IGNORE INTO zones(name, created_at) VALUES('Z1', '2026-01-01T00:00:00+00:00')"
    )
    conn.commit()
    return conn


def watch(watcher, conn: sqlite3.Connection, db_path: Path, root: Path):
    row = (
        str(root), str(db_path), "Z1", "docs", 1, None,
        "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00+00:00",
    )
    return watcher.watch_folder(conn, row, False, main_db_path=db_path)


def live_rows(conn: sqlite3.Connection, path: Path):
    return conn.execute(
        "SELECT id, turn_index, user_prompt, content_hash FROM raw_turns "
        "WHERE source_path=? AND zone='Z1' AND deleted_at IS NULL "
        "ORDER BY turn_index, id",
        (str(path),),
    ).fetchall()


@pytest.fixture
def watcher_db(tmp_path: Path):
    watcher = load_watcher()
    db_path = tmp_path / "watcher.db"
    conn = create_db(db_path, watcher)
    try:
        yield watcher, conn, db_path
    finally:
        conn.close()


@pytest.fixture(autouse=True)
def _s06_env(monkeypatch: pytest.MonkeyPatch):
    # Flag-OFF path under test; settled files so same-tick writes are read.
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")


NUL_TEXT = "Quarterly review notes with a hidden \x00 byte inside prose text."
BEL_TEXT = "Draft with a bell \x07 character inside prose text."
CLEAN_TEXT = "Quarterly review notes for the rollout checklist, all clean text.\nSecond line here.\n"


# --------------------------------------------------------------------- tests


def test_snapshot_refuses_nul_file(watcher_db):
    watcher, conn, _db_path = watcher_db
    content, redacted, reason = prepare_file_snapshot("note.txt", NUL_TEXT)
    assert reason == "text_integrity_refused"
    assert redacted == 0
    assert content == NUL_TEXT
    _c, _r, reason_c0 = prepare_file_snapshot("note.txt", BEL_TEXT)
    assert reason_c0 == "text_integrity_refused"
    # Zero turns through the real ingest_file path (watcher call site 1).
    watcher._POLICY_SKIPS.clear()
    inserted = watcher.ingest_file(conn, "/tmp/s06/nul-note.txt", "Z1", "docs", "proj", content=NUL_TEXT)
    assert inserted == 0
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 0
    assert watcher._POLICY_SKIPS.get("text_integrity_refused") == 1


def test_snapshot_accepts_clean_cp1252():
    raw = "Le café du matin — résumé of the meeting.\nSecond line, plain text.\n".encode("cp1252")
    decoded = raw.decode("cp1252")
    content, redacted, reason = prepare_file_snapshot("note.txt", decoded)
    assert reason is None
    assert isinstance(redacted, int)
    assert content == decoded
    # Negative controls: clean UTF-8 and tab/CRLF text pass untouched.
    _c, _r, reason_utf8 = prepare_file_snapshot("note.txt", CLEAN_TEXT)
    assert reason_utf8 is None
    _c, _r, reason_tabs = prepare_file_snapshot("note.txt", "col1\tcol2\r\nrow2\tdata\r\n")
    assert reason_tabs is None


def test_all_ingest_sites_honor_reason(watcher_db):
    """Enumeration: exactly FOUR prepare_file_snapshot call sites exist
    (3 watcher + 1 shadow), each followed by a reason check + handling.
    Plus behavioral proof for call site 2 (replace_file_atomic); site 1
    is covered behaviorally by test_snapshot_refuses_nul_file and site 3
    by the benchmark e2e below."""
    watcher_src = (BIN / "clm_folder_watcher.py").read_text(encoding="utf-8").splitlines()
    shadow_src = (BIN / "clm_laya_v15_shadow.py").read_text(encoding="utf-8").splitlines()
    sites = []
    for fname, lines in (("clm_folder_watcher.py", watcher_src), ("clm_laya_v15_shadow.py", shadow_src)):
        for i, line in enumerate(lines):
            if "prepare_file_snapshot(" in line and "import" not in line and "def " not in line:
                sites.append((fname, i + 1))
    assert sorted(f for f, _ in sites) == [
        "clm_folder_watcher.py", "clm_folder_watcher.py", "clm_folder_watcher.py",
        "clm_laya_v15_shadow.py",
    ], sites
    for fname, lineno in sites:
        lines = watcher_src if fname.startswith("clm_folder") else shadow_src
        window = "\n".join(lines[lineno:lineno + 6])
        assert ("if reason:" in window or "if policy_skip:" in window), (fname, lineno, window)
        assert ("_report_policy_skip" in window or "Observation(" in window), (fname, lineno, window)
    # Behavioral: replace_file_atomic (site 2) refuses + records + writes nothing.
    watcher, conn, _db_path = watcher_db
    watcher._POLICY_SKIPS.clear()
    result = watcher.replace_file_atomic(conn, "/tmp/s06/repl-note.txt", "Z1", "docs", "proj", NUL_TEXT)
    assert result == 0
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 0
    assert watcher._POLICY_SKIPS.get("text_integrity_refused") == 1


def test_manual_text_guard_check(watcher_db):
    import clm_librarian_api  # noqa: F401  (must be loaded: _bind_api_globals looks it up in sys.modules)
    from clm_lib.routes_write import _handle_ingest_path_legacy

    _watcher, conn, db_path = watcher_db  # fixture provides the schema; the arm is routes_write's.
    base = {"source_type": "manual_text", "zone": "Z1", "writer": "A"}
    # NUL content → structured refusal, zero rows, never reaching insert.
    result = _handle_ingest_path_legacy(
        dict(base, content=NUL_TEXT), _db_target=db_path, _job_conn=conn
    )
    assert result == {
        "ok": False,
        "result": "error",
        "error": "content refused by text-integrity guard",
        "error_name": "TEXT_INTEGRITY_REFUSED",
    }
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 0
    # C0-only content → same refusal.
    result_c0 = _handle_ingest_path_legacy(
        dict(base, content=BEL_TEXT), _db_target=db_path, _job_conn=conn
    )
    assert result_c0["error_name"] == "TEXT_INTEGRITY_REFUSED"
    assert result_c0["error"] == "content refused by text-integrity guard"
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 0
    # Empty content → the pre-existing missing-content check still fires first.
    result_empty = _handle_ingest_path_legacy(
        dict(base, content=""), _db_target=db_path, _job_conn=conn
    )
    assert result_empty["error_name"] == "MissingField"
    # Clean content → the arm does not over-fire; the turn is inserted.
    result_clean = _handle_ingest_path_legacy(
        dict(base, content=CLEAN_TEXT), _db_target=db_path, _job_conn=conn
    )
    assert result_clean["ok"] is True
    assert result_clean["inserted"] == 1
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 1


def test_snapshot_guard_reason_recorded(watcher_db, capsys: pytest.CaptureFixture):
    watcher, conn, _db_path = watcher_db
    watcher._POLICY_SKIPS.clear()
    inserted = watcher.ingest_file(conn, "/tmp/s06/record-note.txt", "Z1", "docs", "proj", content=NUL_TEXT)
    assert inserted == 0
    assert dict(watcher._POLICY_SKIPS) == {"text_integrity_refused": 1}
    events = [
        json.loads(line) for line in capsys.readouterr().out.splitlines()
        if line.strip().startswith("{")
    ]
    skips = [e for e in events if e.get("event") == "folder_watcher_skip"]
    assert len(skips) == 1
    assert skips[0]["reason"] == "text_integrity_refused"
    assert skips[0]["path"] == "/tmp/s06/record-note.txt"


def test_report_policy_skip_accepts_new_reason(watcher_db):
    watcher, _conn, _db_path = watcher_db
    assert watcher._KNOWN_POLICY_SKIPS == frozenset({
        "operational_source", "operational_event_stream", "operational_heartbeat",
        "text_integrity_refused",
    })
    watcher._POLICY_SKIPS.clear()
    watcher._report_policy_skip("text_integrity_refused", "/tmp/x.txt")
    assert watcher._POLICY_SKIPS == {"text_integrity_refused": 1}
    for old in ("operational_source", "operational_event_stream", "operational_heartbeat"):
        watcher._report_policy_skip(old, "/tmp/x.txt")
    assert watcher._POLICY_SKIPS["operational_source"] == 1
    with pytest.raises(ValueError, match="unknown watcher skip reason"):
        watcher._report_policy_skip("not_a_reason", "/tmp/x.txt")


def test_benchmark_snapshot_dispositions(watcher_db, tmp_path: Path):
    """Benchmark + real-test line: 30 files (6 per kind) through the real
    decode + snapshot path, then one real watch_folder scan over the root.
    Expected dispositions (decoder state: POST-S22, DEC-B55 joint
    adaptation): clean UTF-8/cp1252 -> accept; NUL-bearing -> refuse at
    DECODE (None -- the guard is never reached, layer 1 refuses first);
    UTF-16LE+BOM -> decode cleanly + accept (the S22 fix: no more
    misdecode-into-NUL); empty -> pre-snapshot skip (ingest_file empty
    check), never the guard."""
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    root.mkdir()
    kinds: dict[str, list[Path]] = {}
    for i in range(6):
        utf8 = root / f"clean_utf8_{i}.txt"
        utf8.write_bytes(f"Clean UTF-8 note {i}: the rollout checklist review.\nSecond line.\n".encode("utf-8"))
        cp1252 = root / f"clean_cp1252_{i}.txt"
        cp1252.write_bytes(f"Le café {i} — résumé du matin.\nDeuxième ligne.\n".encode("cp1252"))
        nul = root / f"nul_{i}.txt"
        nul.write_bytes(f"Corrupted draft {i} with hidden \x00 byte inside.\n".encode("utf-8"))
        utf16 = root / f"utf16_{i}.txt"
        utf16.write_bytes(f"UTF-16 note {i}: hello world, second line here.\n".encode("utf-16"))
        empty = root / f"empty_{i}.txt"
        empty.write_bytes(b"")
        kinds.setdefault("utf8", []).append(utf8)
        kinds.setdefault("cp1252", []).append(cp1252)
        kinds.setdefault("nul", []).append(nul)
        kinds.setdefault("utf16", []).append(utf16)
        kinds.setdefault("empty", []).append(empty)
    start = time.perf_counter()
    # Snapshot-level matrix (real decoder + real snapshot, no DB).
    for path in kinds["utf8"] + kinds["cp1252"] + kinds["utf16"]:
        decoded = watcher._decode_text_bytes(path.read_bytes())
        assert decoded is not None and "\x00" not in decoded
        _c, _r, reason = prepare_file_snapshot(str(path), decoded)
        assert reason is None, path
    # NUL-bearing bytes are refused at decode (layer 1); the snapshot
    # guard (layer 2) never sees them. The guard's own NUL refusal is
    # pinned by the direct-guard tests above, with string content.
    for path in kinds["nul"]:
        assert watcher._decode_text_bytes(path.read_bytes()) is None, path
    # Empty: the ingest_file empty check skips before the snapshot; the
    # guard reason is never recorded for an empty file.
    watcher._POLICY_SKIPS.clear()
    for path in kinds["empty"]:
        assert watcher._decode_text_bytes(path.read_bytes()) == ""
        assert watcher.ingest_file(conn, str(path), "Z1", "docs", "proj", content="") == 0
    assert watcher._POLICY_SKIPS == {}
    # End-to-end: one real scan over all 30 files.
    watcher._POLICY_SKIPS.clear()
    watch(watcher, conn, db_path, root)
    elapsed = time.perf_counter() - start
    assert elapsed < 60, elapsed
    for path in kinds["utf8"] + kinds["cp1252"] + kinds["utf16"]:
        assert len(live_rows(conn, path)) >= 1, path
    for path in kinds["nul"] + kinds["empty"]:
        assert live_rows(conn, path) == [], path
    assert dict(watcher._POLICY_SKIPS) == {}
