"""C2 regression: distill must never resurrect a soft-deleted raw turn.

Before the fix, load_raw_turns() filtered dp.deleted_at on the distilled_points side but
never tested rt.deleted_at, so a soft-deleted raw turn was still selected and distilled
into fresh LIVE children -- silently undoing a delete and defeating the orphan sweep in
clm_folder_watcher.reconcile_orphans().
"""
import importlib.util
import sqlite3
import sys
from pathlib import Path

HOME = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HOME / "bin"))

_spec = importlib.util.spec_from_file_location(
    "clm_librarian_distill", HOME / "bin" / "clm_librarian_distill.py")
distill = importlib.util.module_from_spec(_spec)
# Register before exec: the module defines @dataclass types, and dataclasses resolves
# cls.__module__ through sys.modules. Without this the import dies with
# "AttributeError: 'NoneType' object has no attribute '__dict__'".
sys.modules[_spec.name] = distill
_spec.loader.exec_module(distill)


def _db(tmp_path):
    conn = sqlite3.connect(str(tmp_path / "t.db"))
    conn.executescript(
        """
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT, project TEXT,
            source_path TEXT, source_line_start INT, source_line_end INT,
            assistant_timestamp TEXT, user_prompt TEXT, assistant_response TEXT,
            status TEXT, zone TEXT, deleted_at TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INT, point TEXT, deleted_at TEXT);
        """
    )
    return conn


def _insert(conn, rid, writer, deleted_at=None):
    conn.execute(
        "INSERT INTO raw_turns(id, writer, session_id, project, source_path,"
        " source_line_start, source_line_end, assistant_timestamp, user_prompt,"
        " assistant_response, status, zone, deleted_at)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (rid, writer, "s", "p", "f.jsonl", 1, 2, "", "q", "a", "captured", "Z4", deleted_at),
    )


def test_soft_deleted_raw_turn_is_not_loaded_for_distill(tmp_path, monkeypatch):
    conn = _db(tmp_path)
    writer = distill.get_writers()[0]
    _insert(conn, 1, writer, deleted_at=None)
    _insert(conn, 2, writer, deleted_at="2026-07-25T00:00:00Z")
    conn.commit()

    loaded = distill.load_raw_turns(conn, limit=50, include_distilled=False)
    ids = sorted(t.id for t in loaded)

    assert ids == [1], f"soft-deleted raw turn leaked into distill: {ids}"


def test_soft_delete_filter_also_applies_with_include_distilled(tmp_path):
    """include_distilled takes a different branch; the tombstone filter must still hold."""
    conn = _db(tmp_path)
    writer = distill.get_writers()[0]
    _insert(conn, 10, writer, deleted_at=None)
    _insert(conn, 11, writer, deleted_at="2026-07-25T00:00:00Z")
    conn.commit()

    loaded = distill.load_raw_turns(conn, limit=50, include_distilled=True)
    ids = sorted(t.id for t in loaded)

    assert ids == [10], f"soft-deleted raw turn leaked with include_distilled: {ids}"
