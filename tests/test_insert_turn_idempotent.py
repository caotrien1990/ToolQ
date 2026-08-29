"""PLAN 2.7.1: insert_turn reuses UNIQUE content_hash and undeletes tombstones.

No production librarian.db. In-memory schema only.
"""
from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))


def _load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, BIN / rel)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _seed():
    schema = _load("clm_lib.schema_test_insert_turn_idem", "clm_lib/schema.py")
    cap = _load("clm_librarian_capture_test_insert_turn_idem", "clm_librarian_capture.py")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    schema.ensure_schema(conn)
    turn = cap.Turn(
        writer="claude",
        session_id="s1",
        project="p",
        source_path="x.jsonl",
        source_line_start=1,
        source_line_end=2,
        source_user_id="u1",
        source_assistant_id="a1",
        turn_index=0,
        user_timestamp="2026-08-29T00:00:00Z",
        assistant_timestamp="2026-08-29T00:00:01Z",
        user_prompt="hello",
        assistant_response="world",
    )
    return conn, cap, turn


def test_insert_turn_second_call_skips_and_count_stays_one():
    conn, cap, turn = _seed()
    assert cap.insert_turn(conn, turn) is True
    assert cap.insert_turn(conn, turn) is False
    n = conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0]
    assert n == 1
    z = conn.execute("SELECT COUNT(*) FROM zone_index").fetchone()[0]
    assert z == 1
    conn.close()


def test_insert_turn_undeletes_soft_deleted_row():
    conn, cap, turn = _seed()
    assert cap.insert_turn(conn, turn) is True
    tid = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    cap.soft_delete_subtree(
        conn, raw_turn_ids=[tid], actor="test", reason="tombstone"
    )
    row = conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (tid,)).fetchone()
    assert row[0] not in (None, "")
    assert conn.execute("SELECT COUNT(*) FROM zone_index").fetchone()[0] == 0
    assert cap.insert_turn(conn, turn) is False
    row = conn.execute(
        "SELECT deleted_at, deleted_by, deleted_reason FROM raw_turns WHERE id=?",
        (tid,),
    ).fetchone()
    assert row[0] in (None, "")
    assert row[1] in (None, "")
    assert row[2] in (None, "")
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 1
    zrow = conn.execute(
        "SELECT zone, subzone FROM zone_index WHERE raw_turn_id=?", (tid,)
    ).fetchone()
    assert zrow is not None
    assert zrow[0] == "Z1"
    assert zrow[1] == "claude"
    conn.close()


def test_insert_turn_integrityerror_reuses_without_select_hit():
    conn, cap, turn = _seed()
    assert cap.insert_turn(conn, turn) is True
    real_reuse = cap._reuse_existing_turn
    calls = {"n": 0}

    def _miss_once(c, h, t, z):
        calls["n"] += 1
        if calls["n"] == 1:
            return False
        return real_reuse(c, h, t, z)

    setattr(cap, "_reuse_existing_turn", _miss_once)
    assert cap.insert_turn(conn, turn) is False
    assert calls["n"] == 2
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 1
    conn.close()
