"""PLAN 2.7.1: insert_point must reuse unique (raw_turn_id, point).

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
    schema = _load("clm_lib.schema_test_insert_idem", "clm_lib/schema.py")
    distill = _load("clm_librarian_distill_test_insert_idem", "clm_librarian_distill.py")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    schema.ensure_schema(conn)
    conn.execute(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "(1,'w','s','x.md','p','r','h1','2026-08-29T00:00:00Z')"
    )
    turn = distill.RawTurn(
        id=1, writer="w", session_id="s", project="p",
        source_path="x.md", source_line_start=0, source_line_end=0,
        assistant_timestamp="2026-08-29T00:00:00Z",
        user_prompt="hello", assistant_response="world",
        source_type="session",
    )
    point = distill.Point(
        subject="s", subtopic="t", point="same-text-key",
        confidence=0.72, evidence_snippet="e",
        tags=["s"], token_estimate=4,
    )
    return conn, distill, turn, point


def test_insert_point_second_call_reuses_id():
    conn, distill, turn, point = _seed()
    first = distill.insert_point(conn, turn, point)
    second = distill.insert_point(conn, turn, point)
    assert first is not None and int(first) > 0
    assert second == first
    n = conn.execute(
        "SELECT COUNT(*) FROM distilled_points WHERE raw_turn_id=? AND point=?",
        (turn.id, point.point),
    ).fetchone()[0]
    assert n == 1
    conn.close()


def test_insert_point_undeletes_soft_deleted_row():
    conn, distill, turn, point = _seed()
    first = distill.insert_point(conn, turn, point)
    conn.execute(
        "UPDATE distilled_points SET deleted_at=?, deleted_by=?, deleted_reason=? WHERE id=?",
        ("2026-08-29T00:00:00Z", "test", "tombstone", first),
    )
    reused = distill.insert_point(conn, turn, point)
    assert reused == first
    row = conn.execute(
        "SELECT deleted_at, deleted_by, deleted_reason FROM distilled_points WHERE id=?",
        (first,),
    ).fetchone()
    assert row[0] in (None, "")
    assert row[1] in (None, "")
    assert row[2] in (None, "")
    n = conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
    assert n == 1
    conn.close()


def test_insert_point_integrityerror_reuses_without_select_hit():
    """Race-close: first SELECT misses; INSERT hits unique; recover returns id."""
    conn, distill, turn, point = _seed()
    first = distill.insert_point(conn, turn, point)
    real_reuse = distill._reuse_existing_point
    calls = {"n": 0}

    def _miss_once(c, t, p):
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return real_reuse(c, t, p)

    setattr(distill, "_reuse_existing_point", _miss_once)
    reused = distill.insert_point(conn, turn, point)
    assert reused == first
    assert calls["n"] == 2
    n = conn.execute(
        "SELECT COUNT(*) FROM distilled_points WHERE raw_turn_id=? AND point=?",
        (turn.id, point.point),
    ).fetchone()[0]
    assert n == 1
    conn.close()


def test_index_chunk_second_call_does_not_duplicate():
    conn, distill, turn, point = _seed()
    pid = distill.insert_point(conn, turn, point)
    # Indexing requires an explicit verification decision, not heuristic confidence.
    conn.execute("UPDATE distilled_points SET verify_status='ok' WHERE id=?", (pid,))
    assert distill.index_chunk(conn, turn, pid, point) is True
    assert distill.index_chunk(conn, turn, pid, point) is True
    n = conn.execute(
        "SELECT COUNT(*) FROM rag_chunks WHERE point_id=?",
        (pid,),
    ).fetchone()[0]
    assert n == 1
    flagged = conn.execute(
        "SELECT rag_indexed FROM distilled_points WHERE id=?", (pid,)
    ).fetchone()[0]
    assert int(flagged) == 1
    conn.close()


def test_index_chunk_undeletes_soft_deleted_chunk():
    conn, distill, turn, point = _seed()
    pid = distill.insert_point(conn, turn, point)
    # Indexing requires an explicit verification decision, not heuristic confidence.
    conn.execute("UPDATE distilled_points SET verify_status='ok' WHERE id=?", (pid,))
    assert distill.index_chunk(conn, turn, pid, point) is True
    conn.execute(
        "UPDATE rag_chunks SET deleted_at=?, deleted_by=?, deleted_reason=? WHERE point_id=?",
        ("2026-08-29T00:00:00Z", "test", "tombstone", pid),
    )
    conn.execute("UPDATE distilled_points SET rag_indexed=0 WHERE id=?", (pid,))
    assert distill.index_chunk(conn, turn, pid, point) is True
    row = conn.execute(
        "SELECT deleted_at, deleted_by, deleted_reason FROM rag_chunks WHERE point_id=?",
        (pid,),
    ).fetchone()
    assert row[0] in (None, "")
    n = conn.execute(
        "SELECT COUNT(*) FROM rag_chunks WHERE point_id=?", (pid,)
    ).fetchone()[0]
    assert n == 1
    flagged = conn.execute(
        "SELECT rag_indexed FROM distilled_points WHERE id=?", (pid,)
    ).fetchone()[0]
    assert int(flagged) == 1
    conn.close()
