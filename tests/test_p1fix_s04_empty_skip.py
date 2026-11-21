"""P1FIX Sprint 4 (F-B7): empty-candidate skips leave an audit record.

Plan: STAGE2_PLAN.md section "Sprint 4". `_distill_turns` records one
`empty_points_skip` filter_events row per turn that yields zero candidate
points (turn-keyed event_id, stable across retries). The record is written
only outside dry runs, and the recorder never raises.

U-A7 (settled by Stage 3; enumeration in the stage3 run log): no production
consumer enumerates filter_events action values — the only action predicates
are two action='delete' undo lookups and one action='code_dump_reject' test
lookup, and there is no GROUP BY action — so the new action value breaks
no consumer.

Empty-body note (measured by Stage 3 probe, pre-existing behavior, out of
scope): an EMPTY assistant_response ("") yields 1 point via a distill_turn
fallback, so it is NOT an empty-candidate body and is not used here. The
five empty variants below were all probed to yield 0 points and to not be
code dumps.
"""

from __future__ import annotations

import argparse
import hashlib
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


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def dist():
    return _load("clm_librarian_distill_s04_test", BIN / "clm_librarian_distill.py")


# ------------------------------------------------------------------ fixtures


def prose(n):
    return f"The working group reviewed item {n} of the rollout checklist today."


NUL_LINE = "A corrupted draft line carrying a hidden control byte \x00 inside prose text."

# Five empty-candidate bodies (probed: 0 points, not code dumps).
EMPTY_BODIES = [
    NUL_LINE,
    "{\ntry:\npass\n```",
    "2.\n...\n-----\n|---|---|",
    "   \n\t  \n",
    "```\n~~~",
]

_SCHEMA = """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT,
            project TEXT, source_path TEXT, source_line_start INTEGER,
            source_line_end INTEGER, assistant_timestamp TEXT,
            user_prompt TEXT, assistant_response TEXT, source_type TEXT,
            status TEXT
        );
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT,
            subtopic TEXT, point TEXT, point_type TEXT, confidence REAL,
            evidence_snippet TEXT, verify_status TEXT, rag_indexed INTEGER,
            created_at TEXT, observation_count INTEGER, session_ids TEXT,
            last_seen TEXT, tags TEXT, mood TEXT, priority INTEGER,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT
        );
        CREATE UNIQUE INDEX idx_distilled_points_unique
            ON distilled_points(raw_turn_id, point);
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
            writer TEXT, session_id TEXT, project TEXT, subject TEXT,
            subtopic TEXT, chunk_text TEXT, tags_json TEXT, aliases_json TEXT,
            source_path TEXT, source_line_start INTEGER, source_line_end INTEGER,
            token_estimate INTEGER, created_at TEXT,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT
        );
        CREATE VIRTUAL TABLE rag_chunks_fts
            USING fts5(chunk_text, subject, subtopic, tags);
"""

_FILTER_EVENTS = """
        CREATE TABLE filter_events (
            event_id TEXT PRIMARY KEY, action TEXT, actor TEXT,
            reason TEXT, query TEXT, match_json TEXT, affected_json TEXT,
            affected_count INTEGER, created_at TEXT
        );
"""


def make_db(path, with_filter_events=True):
    conn = sqlite3.connect(str(path))
    conn.executescript(_SCHEMA + (_FILTER_EVENTS if with_filter_events else ""))
    conn.commit()
    return conn


def make_turn(dist, turn_id, body):
    return dist.RawTurn(
        id=turn_id,
        writer="claude",
        session_id="s1",
        project="p1",
        source_path="/tmp/turn.jsonl",
        source_line_start=1,
        source_line_end=1,
        assistant_timestamp="2026-11-18T00:00:00+00:00",
        user_prompt="What is the plan for the rollout?",
        assistant_response=body,
        source_type="",
    )


def make_stats():
    return {
        "raw_seen": 0,
        "points_created": 0,
        "chunks_indexed": 0,
        "skipped": 0,
        "retryable_turns": 0,
        "points_deferred": 0,
        "points_rejected": 0,
        "quarantine_blocked": 0,
    }


def expected_event_id(turn_id):
    digest = hashlib.sha256(f"empty_points_skip:{turn_id}".encode("utf-8")).hexdigest()[:32]
    return f"empty_points_skip-{digest}"


def seed_turns(conn, turn_ids):
    for tid in turn_ids:
        conn.execute("INSERT INTO raw_turns(id, status) VALUES(?, 'captured')", (tid,))
    conn.commit()


# --------------------------------------------------------------------- tests


def test_empty_points_skip_recorded(dist, tmp_path):
    """Real-test line: full _distill_turns run incl. one NUL turn → the
    record is present with exact row values, zero points from that turn;
    a retry does not duplicate it; a dry run writes no record."""
    conn = make_db(tmp_path / "t.db")
    seed_turns(conn, [1])
    stats = make_stats()
    dist._distill_turns(
        conn,
        argparse.Namespace(dry_run=False, max_points_per_turn=10),
        [make_turn(dist, 1, NUL_LINE)],
        stats,
    )
    assert stats["skipped"] == 1
    assert stats["points_created"] == 0
    assert conn.execute("SELECT status FROM raw_turns WHERE id=1").fetchone()[0] == "skipped"
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 0
    rows = conn.execute(
        "SELECT event_id, action, actor, reason, query, match_json,"
        " affected_json, affected_count, created_at FROM filter_events"
    ).fetchall()
    assert len(rows) == 1
    (event_id, action, actor, reason, query, match_json, affected_json, affected_count, created_at) = rows[0]
    assert event_id == expected_event_id(1)
    assert action == "empty_points_skip"
    assert actor == "distill"
    assert reason == "empty_candidate_set"
    assert query == "/tmp/turn.jsonl"
    assert json.loads(match_json) == {
        "raw_turn_id": 1,
        "path": "/tmp/turn.jsonl",
        "reason": "empty_candidate_set",
    }
    assert affected_json == "[]"
    assert affected_count == 0
    assert created_at
    # Retry after the commit: INSERT OR IGNORE keeps exactly one record.
    conn.execute("UPDATE raw_turns SET status='captured' WHERE id=1")
    conn.commit()
    stats2 = make_stats()
    dist._distill_turns(
        conn,
        argparse.Namespace(dry_run=False, max_points_per_turn=10),
        [make_turn(dist, 1, NUL_LINE)],
        stats2,
    )
    assert stats2["skipped"] == 1
    assert conn.execute("SELECT COUNT(*) FROM filter_events").fetchone()[0] == 1
    conn.close()

    # Dry run: the skip is counted but no record is written.
    conn = make_db(tmp_path / "dry.db")
    seed_turns(conn, [1])
    stats3 = make_stats()
    dist._distill_turns(
        conn,
        argparse.Namespace(dry_run=True, max_points_per_turn=10),
        [make_turn(dist, 1, NUL_LINE)],
        stats3,
    )
    assert stats3["skipped"] == 1
    assert conn.execute("SELECT status FROM raw_turns WHERE id=1").fetchone()[0] == "captured"
    assert conn.execute("SELECT COUNT(*) FROM filter_events").fetchone()[0] == 0
    conn.close()


def test_skip_counts_reconcile(dist, tmp_path):
    """Benchmark fixture: 20 turns, 5 empty-candidate (interleaved) → the
    record count reconciles exactly with the empty-path skip count."""
    conn = make_db(tmp_path / "t.db")
    turn_ids = list(range(1, 21))
    empty_ids = {4, 8, 12, 16, 20}
    seed_turns(conn, turn_ids)
    turns = []
    empty_iter = iter(EMPTY_BODIES)
    for tid in turn_ids:
        if tid in empty_ids:
            turns.append(make_turn(dist, tid, next(empty_iter)))
        else:
            turns.append(make_turn(dist, tid, prose(tid)))
    stats = make_stats()
    start = time.perf_counter()
    dist._distill_turns(
        conn,
        argparse.Namespace(dry_run=False, max_points_per_turn=10),
        turns,
        stats,
    )
    elapsed = time.perf_counter() - start
    assert elapsed < 60, elapsed
    assert stats["points_created"] == 15
    assert stats["skipped"] == 5
    rows = conn.execute("SELECT event_id FROM filter_events").fetchall()
    assert len(rows) == 5
    assert {r[0] for r in rows} == {expected_event_id(tid) for tid in empty_ids}
    assert (
        conn.execute("SELECT COUNT(*) FROM raw_turns WHERE status='distilled'").fetchone()[0]
        == 15
    )
    assert (
        conn.execute("SELECT COUNT(*) FROM raw_turns WHERE status='skipped'").fetchone()[0]
        == 5
    )
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 15
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE raw_turn_id IN (4, 8, 12, 16, 20)"
        ).fetchone()[0]
        == 0
    )
    conn.close()


def test_empty_skip_recorder_failure_never_raises(dist, tmp_path):
    """The recorder never raises when filter_events is absent (legacy
    schema): direct call returns None, and a full _distill_turns run
    still completes with the turn skipped."""
    conn = make_db(tmp_path / "t.db", with_filter_events=False)
    turn = make_turn(dist, 1, NUL_LINE)
    assert dist._record_empty_points_skip(conn, turn) is None
    seed_turns(conn, [1])
    stats = make_stats()
    dist._distill_turns(
        conn,
        argparse.Namespace(dry_run=False, max_points_per_turn=10),
        [turn],
        stats,
    )
    assert stats["skipped"] == 1
    assert stats["points_created"] == 0
    assert conn.execute("SELECT status FROM raw_turns WHERE id=1").fetchone()[0] == "skipped"
    conn.close()
