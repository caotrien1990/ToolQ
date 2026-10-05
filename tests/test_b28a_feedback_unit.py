"""B28a L3: one feedback is ONE unit, and it never commits its caller.

clm_qwen_feedback used to commit three times inside a single record_feedback:
init_db ran executescript (which COMMITs whatever the caller has pending),
record_feedback committed the row plus the state transition, and
reindex_after_feedback committed again. Two consequences, both measured here:

  1. A failure in the LAST step (the embed) left the feedback row and the
     promote published, so a point was advertised as semantic_verified with no
     vector to serve -- and retrying the feedback hit the cooldown.
  2. A caller that had its own open transaction had it committed from under it,
     so a half-written caller unit became durable.

The promote also indexed chunks the indexer itself would not index, so the next
full reindex silently un-published what the feedback had just published. Both
sides now read ONE eligibility matcher: clm_librarian_vector.index_target.
"""
from __future__ import annotations

import sqlite3

import pytest

import clm_librarian_vector as V
import clm_qwen_feedback as F

NOW = "2026-06-01T00:00:00+00:00"


def make_db() -> sqlite3.Connection:
    """Canonical schema: a hand-rolled copy drifts and fails for its own reasons."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    V.init_db(conn)
    F.init_db(conn)
    conn.executemany(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, content_hash,"
        " created_at, zone, user_prompt, assistant_response)"
        " VALUES(?, 'test', ?, 'test.jsonl', ?, ?, ?, ?, ?)",
        [(1, "s1", "h1", NOW, "Z3", "prompt1", "resp1")])
    conn.executemany(
        "INSERT INTO zone_index(raw_turn_id, zone, ingested_at) VALUES(?, ?, ?)",
        [(1, "Z3", NOW)])
    conn.executemany(
        "INSERT INTO distilled_points(id, raw_turn_id, point, created_at,"
        " qwen_verify_status, vector_eligible, qwen_score, verify_source, priority)"
        " VALUES(?, ?, ?, ?, 'needs_review', 0, ?, 'qwen_auto', 1)",
        [(10, 1, "scored point", NOW, 0.6), (40, 1, "unscored point", NOW, None)])
    conn.executemany(
        "INSERT INTO rag_chunks(id, point_id, raw_turn_id, chunk_text, subject,"
        " tags_json, created_at) VALUES(?, ?, 1, ?, 'subj', '{}', ?)",
        [(110, 10, "a scored chunk to promote", NOW),
         (130, 40, "an unscored chunk to promote", NOW)])
    conn.commit()
    return conn


def vectors(conn: sqlite3.Connection, point_id: int) -> list[int]:
    return sorted(int(r[0]) for r in conn.execute(
        "SELECT chunk_id FROM vector_chunks_v2 WHERE point_id=? AND model=?",
        (point_id, V.MODEL_V2)))


def indexable(conn: sqlite3.Connection, point_id: int) -> list[int]:
    return sorted(int(r["chunk_id"]) for r in V.source_rows(conn, 1000, include_indexed=True)
                  if int(r["point_id"]) == point_id)


def test_a_promote_publishes_the_vector_and_commits_it():
    # Positive control for the two rollback tests: the happy path IS durable.
    conn = make_db()
    assert vectors(conn, 10) == []
    result = F.record_feedback(conn, 10, "rating", "ca-1", rating=5)
    assert result["effect"]["transition"] == "agent_feedback_promote"
    assert vectors(conn, 10) == [110]
    assert not conn.in_transaction, "an outermost feedback unit commits itself"


def test_a_failed_embed_rolls_the_whole_unit_back(monkeypatch):
    conn = make_db()

    def failing_embed(*_args, **_kwargs):
        raise RuntimeError("embed_down")

    monkeypatch.setattr(V, "embed", failing_embed)
    with pytest.raises(RuntimeError, match="embed_down"):
        F.record_feedback(conn, 10, "rating", "ca-1", rating=5)
    monkeypatch.undo()
    conn.rollback()
    assert conn.execute(
        "SELECT COUNT(*) FROM query_feedback WHERE distilled_point_id=10").fetchone()[0] == 0
    row = conn.execute(
        "SELECT qwen_verify_status, vector_eligible FROM distilled_points WHERE id=10").fetchone()
    assert (row["qwen_verify_status"], row["vector_eligible"]) == ("needs_review", 0)
    assert vectors(conn, 10) == []


def test_feedback_never_commits_the_caller_transaction():
    conn = make_db()
    conn.execute("UPDATE distilled_points SET priority=7 WHERE id=40")
    assert conn.in_transaction, "the caller owns an open transaction"
    result = F.record_feedback(conn, 10, "rating", "ca-1", rating=5)
    assert result["effect"]["transition"] == "agent_feedback_promote"
    assert conn.in_transaction, "the caller transaction is still the caller's"
    conn.rollback()
    assert conn.execute(
        "SELECT priority FROM distilled_points WHERE id=40").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM query_feedback").fetchone()[0] == 0
    assert conn.execute(
        "SELECT qwen_verify_status FROM distilled_points WHERE id=10"
    ).fetchone()[0] == "needs_review"
    assert vectors(conn, 10) == []


def test_a_promote_publishes_only_what_the_indexer_would_index():
    # Point 40 was never scored by Qwen, so index_target excludes it. Publishing
    # it here would be undone by the next full reindex -- a vector that appears
    # and disappears with no event explaining either.
    conn = make_db()
    result = F.record_feedback(conn, 40, "rating", "ca-1", rating=5)
    assert result["effect"]["transition"] == "agent_feedback_promote"
    assert indexable(conn, 40) == []
    assert vectors(conn, 40) == []


def test_a_promote_survives_a_full_reindex():
    conn = make_db()
    F.record_feedback(conn, 10, "rating", "ca-1", rating=5)
    assert vectors(conn, 10) == [110]
    V.index_vectors(conn, 10, reindex=True)
    assert vectors(conn, 10) == [110], "a reindex must not undo a published promote"


def test_human_override_publishes_the_vector_a_reindex_would_publish():
    conn = make_db()
    assert vectors(conn, 10) == []
    F.apply_human_override(conn, 10)
    assert vectors(conn, 10) == [110]
    assert vectors(conn, 10) == indexable(conn, 10)
    assert not conn.in_transaction


def test_init_db_does_not_commit_a_caller_transaction():
    # executescript() issues an implicit COMMIT; one execute() per statement
    # does not. This is the step that published half of a caller unit.
    conn = make_db()
    conn.execute("UPDATE distilled_points SET priority=7 WHERE id=40")
    F.init_db(conn)
    assert conn.in_transaction
    conn.rollback()
    assert conn.execute(
        "SELECT priority FROM distilled_points WHERE id=40").fetchone()[0] == 1
