#!/usr/bin/env python3
"""Zero-touch Qwen feedback loop helpers + re-index.

Records explicit CA feedback, applies Phase3 state transitions, and
immediately re-indexes vector_chunks_v2 so the next CA query sees the
change (promote->add to vector index, quarantine->remove from vector index).
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import clm_librarian_vector as V

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = ROOT / "librarian.db"
NEGATIVE_TYPES = {"wrong", "missing", "contradicted"}
POSITIVE_TYPES = {"correct", "rating_4", "rating_5"}
COOLDOWN_SECONDS = 5


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect(path: Path) -> sqlite3.Connection:
    from clm_lib.writer_admission import connect_writer
    con = connect_writer(path, timeout=5., writer="qwen_feedback")
    con.row_factory = sqlite3.Row
    return con


FEEDBACK_SCHEMA_SQL = (
    """
    CREATE TABLE IF NOT EXISTS query_feedback (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        distilled_point_id INTEGER NOT NULL,
        feedback_type TEXT NOT NULL,
        rating INTEGER,
        agent_session_id TEXT NOT NULL,
        query TEXT,
        note TEXT,
        created_at TEXT NOT NULL,
        FOREIGN KEY(distilled_point_id) REFERENCES distilled_points(id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_query_feedback_point ON query_feedback(distilled_point_id)",
    "CREATE INDEX IF NOT EXISTS idx_query_feedback_type_time ON query_feedback(feedback_type, created_at)",
)


def init_db(con: sqlite3.Connection) -> None:
    # One execute() per statement: executescript() COMMITs whatever the caller
    # has pending, which published half of a feedback unit (FIX_TOOLQ_1809 F4).
    for statement in FEEDBACK_SCHEMA_SQL:
        con.execute(statement)


def _ensure_vector_schema(con: sqlite3.Connection) -> None:
    # V.init_db() is ensure_schema() + commit(), so it may only run outside a transaction.
    if V.table_exists(con, V.QWEN_VECTOR_TABLE):
        return
    if con.in_transaction:
        raise RuntimeError("initialize vector schema before recording feedback inside a transaction")
    V.init_db(con)


@contextmanager
def _feedback_savepoint(con: sqlite3.Connection) -> Iterator[None]:
    # Releasing the outermost savepoint commits; nested in a caller's
    # transaction it commits nothing, and a failure rolls back only this unit.
    con.execute("SAVEPOINT qwen_feedback")
    try:
        yield
    except BaseException:
        con.execute("ROLLBACK TO SAVEPOINT qwen_feedback")
        con.execute("RELEASE SAVEPOINT qwen_feedback")
        raise
    con.execute("RELEASE SAVEPOINT qwen_feedback")


def zone_for_point(con: sqlite3.Connection, point_id: int) -> str:
    row = con.execute(
        """
        SELECT COALESCE(zi.zone, rt.zone, '') AS zone
        FROM distilled_points dp
        LEFT JOIN zone_index zi ON zi.raw_turn_id = dp.raw_turn_id
        LEFT JOIN raw_turns rt ON rt.id = dp.raw_turn_id
        WHERE dp.id = ?
        """,
        (point_id,),
    ).fetchone()
    return str(row["zone"] or "") if row else ""


def _check_cooldown(con: sqlite3.Connection, point_id: int, agent_session_id: str, now: str) -> dict[str, Any] | None:
    last = con.execute(
        """
        SELECT created_at FROM query_feedback
        WHERE distilled_point_id = ? AND agent_session_id = ?
        ORDER BY created_at DESC LIMIT 1
        """,
        (point_id, agent_session_id),
    ).fetchone()
    if last:
        try:
            raw = last["created_at"].replace("Z", "+00:00")
            last_dt = datetime.fromisoformat(raw)
            now_dt = datetime.fromisoformat(now.replace("Z", "+00:00"))
            if (now_dt - last_dt).total_seconds() < COOLDOWN_SECONDS:
                return {"ok": False, "rejected": True,
                        "reason": f"cooldown_<{COOLDOWN_SECONDS}s",
                        "point_id": point_id}
        except (ValueError, TypeError):
            pass
    return None


def reindex_after_feedback(
    con: sqlite3.Connection,
    promoted_ids: list[int] | None = None,
    quarantined_ids: list[int] | None = None,
) -> dict[str, Any]:
    """Re-index vector_chunks_v2 after feedback state transitions.

    quarantined_ids: DELETE vector rows so they disappear from retrieval.
    promoted_ids:    INSERT vector rows so the next CA query can find them --
                     only chunks index_target() would index, so a full reindex
                     never has to undo a vector that feedback published.
    Idempotent: uses INSERT OR IGNORE and skips already-indexed chunk_ids.
    Writes inside the caller's transaction and never commits it.
    """
    _ensure_vector_schema(con)
    result: dict[str, Any] = {"promoted_reindexed": 0, "quarantined_removed": 0}

    if quarantined_ids:
        placeholders = ",".join("?" for _ in quarantined_ids)
        cur = con.execute(
            f"DELETE FROM vector_chunks_v2 WHERE point_id IN ({placeholders}) AND model = ?",
            [*quarantined_ids, V.MODEL_V2],
        )
        result["quarantined_removed"] = cur.rowcount

    if promoted_ids:
        placeholders = ",".join("?" for _ in promoted_ids)
        _target_table, _target_model, eligibility_clause = V.index_target(con)
        rows = con.execute(
            f"""
            SELECT r.id AS chunk_id, r.point_id, r.raw_turn_id, r.chunk_text,
                   COALESCE(p.mood, 'neutral') AS point_mood,
                   COALESCE(p.priority, 1) AS point_priority,
                   rt.user_prompt, rt.assistant_response
            FROM rag_chunks r
            JOIN distilled_points p ON p.id = r.point_id
            JOIN raw_turns rt ON rt.id = r.raw_turn_id
            LEFT JOIN vector_chunks_v2 v ON v.chunk_id = r.id AND v.model = ?
            WHERE r.point_id IN ({placeholders}) AND v.id IS NULL AND {eligibility_clause}
            ORDER BY r.id ASC
            """,
            [V.MODEL_V2, *promoted_ids],
        ).fetchall()
        indexed = 0
        for row in rows:
            text = row["chunk_text"]
            combined = f"{row['user_prompt']}\n{row['assistant_response']}\n{text}"
            mood = "angry" if row["point_mood"] == "angry" or V.detect_mood(combined) == "angry" else "neutral"
            priority = 10 if mood == "angry" else int(row["point_priority"] or 1)
            vec = V.embed(text)
            con.execute(
                """INSERT OR IGNORE INTO vector_chunks_v2(
                    chunk_id, point_id, raw_turn_id, model, dim, vector_blob,
                    text_sha256, mood, priority, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    row["chunk_id"], row["point_id"], row["raw_turn_id"],
                    V.MODEL_V2, V.DIM, V.vec_to_blob(vec),
                    V.sha256_text(text), mood, priority, utc_now(),
                ),
            )
            indexed += 1
        result["promoted_reindexed"] = indexed

    return result


def record_feedback(
    con: sqlite3.Connection,
    point_id: int,
    feedback_type: str,
    agent_session_id: str,
    rating: int | None = None,
    query: str | None = None,
    note: str | None = None,
    now: str | None = None,
) -> dict[str, Any]:
    """Record one feedback row and its state transition + re-index as ONE unit.

    A failure anywhere (transition, embed, vector write) leaves nothing of the
    unit behind, and a caller's open transaction is never committed by it.
    """
    init_db(con)
    _ensure_vector_schema(con)
    if not agent_session_id:
        raise ValueError("agent_session_id_required")
    ts = now or utc_now()

    cooldown = _check_cooldown(con, point_id, agent_session_id, ts)
    if cooldown:
        return cooldown

    if feedback_type == "rating":
        if rating is None or rating < 1 or rating > 5:
            raise ValueError("rating_1_5_required")
        feedback_type = f"rating_{rating}"
    if feedback_type not in NEGATIVE_TYPES and feedback_type not in POSITIVE_TYPES and not feedback_type.startswith("rating_"):
        raise ValueError(f"unsupported_feedback_type:{feedback_type}")
    with _feedback_savepoint(con):
        con.execute(
            """
            INSERT INTO query_feedback(distilled_point_id, feedback_type, rating, agent_session_id, query, note, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (point_id, feedback_type, rating, agent_session_id, query, note, ts),
        )
        effect = apply_feedback_effects(con, point_id, now=ts)
    return {"ok": True, "point_id": point_id, "feedback_type": feedback_type, "effect": effect}


def apply_feedback_effects(con: sqlite3.Connection, point_id: int, now: str | None = None) -> dict[str, Any]:
    init_db(con)
    zone = zone_for_point(con, point_id)
    negative_sessions = con.execute(
        """
        SELECT COUNT(DISTINCT agent_session_id)
        FROM query_feedback
        WHERE distilled_point_id = ?
          AND feedback_type IN ('wrong','missing','contradicted')
          AND datetime(created_at) >= datetime(?, '-14 days')
        """,
        (point_id, now or utc_now()),
    ).fetchone()[0]
    if int(negative_sessions) >= 3:
        con.execute(
            """
            UPDATE distilled_points
            SET qwen_verify_status='quarantine',
                vector_eligible=0,
                verify_source='agent_quarantine',
                qwen_scored_at=?
            WHERE id=?
            """,
            (now or utc_now(), point_id),
        )
        reindex_after_feedback(con, quarantined_ids=[point_id])
        return {"transition": "agent_quarantine", "negative_sessions": int(negative_sessions), "zone": zone}

    positive_sessions = con.execute(
        """
        SELECT COUNT(DISTINCT agent_session_id)
        FROM query_feedback
        WHERE distilled_point_id = ?
          AND feedback_type IN ('correct','rating_4','rating_5')
        """,
        (point_id,),
    ).fetchone()[0]
    row = con.execute("SELECT qwen_verify_status, vector_eligible FROM distilled_points WHERE id=?", (point_id,)).fetchone()
    if row and row["qwen_verify_status"] == "needs_review" and int(positive_sessions) >= 1:
        con.execute(
            """
            UPDATE distilled_points
            SET qwen_verify_status='semantic_verified',
                vector_eligible=1,
                verify_source='agent_feedback_promote',
                qwen_scored_at=?
            WHERE id=?
            """,
            (now or utc_now(), point_id),
        )
        reindex_after_feedback(con, promoted_ids=[point_id])
        return {"transition": "agent_feedback_promote", "positive_sessions": int(positive_sessions), "zone": zone}
    return {"transition": "none", "negative_sessions": int(negative_sessions), "positive_sessions": int(positive_sessions), "zone": zone}


def apply_human_override(con: sqlite3.Connection, point_id: int, allow_zone1_debug: bool = False) -> dict[str, Any]:
    zone = zone_for_point(con, point_id)
    if zone == "Z1" and not allow_zone1_debug:
        raise PermissionError("human_override_blocked_for_zone1")
    _ensure_vector_schema(con)
    with _feedback_savepoint(con):
        con.execute(
            """
            UPDATE distilled_points
            SET qwen_verify_status='semantic_verified',
                vector_eligible=1,
                verify_source='human_override',
                qwen_scored_at=?
            WHERE id=?
            """,
            (utc_now(), point_id),
        )
        # An override is a promote: the next CA query must see it, as for agent feedback.
        reindex_after_feedback(con, promoted_ids=[point_id])
    return {"ok": True, "point_id": point_id, "zone": zone, "verify_source": "human_override"}


def main() -> int:
    parser = argparse.ArgumentParser(description="Record Qwen query feedback")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--point-id", type=int, required=True)
    parser.add_argument("--feedback-type", required=True)
    parser.add_argument("--agent-session-id", required=True)
    parser.add_argument("--rating", type=int)
    parser.add_argument("--query", default="")
    parser.add_argument("--note", default="")
    args = parser.parse_args()
    with connect(Path(args.db)) as con:
        result = record_feedback(
            con,
            args.point_id,
            args.feedback_type,
            args.agent_session_id,
            rating=args.rating,
            query=args.query,
            note=args.note,
        )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
