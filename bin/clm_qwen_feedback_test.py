#!/usr/bin/env python3
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_qwen_feedback as F
import clm_librarian_vector as V

PASS, FAIL = 0, 0


def check(name: str, cond: bool, extra: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def make_db() -> sqlite3.Connection:
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT, user_prompt TEXT, assistant_response TEXT);
        CREATE TABLE zone_index(raw_turn_id INTEGER PRIMARY KEY, zone TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            qwen_verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            verify_source TEXT,
            qwen_scored_at TEXT,
            mood TEXT DEFAULT 'neutral',
            priority INTEGER DEFAULT 1
        );
        CREATE TABLE rag_chunks(
            id INTEGER PRIMARY KEY,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            chunk_text TEXT NOT NULL,
            writer TEXT DEFAULT '',
            project TEXT DEFAULT '',
            subject TEXT DEFAULT '',
            subtopic TEXT DEFAULT '',
            source_path TEXT DEFAULT '',
            source_line_start INTEGER DEFAULT 0,
            tags_json TEXT,
            created_at TEXT
        );
        INSERT INTO raw_turns(id, zone, user_prompt, assistant_response)
            VALUES(1, 'Z1', 'prompt1', 'resp1'), (2, 'Z3', 'prompt2', 'resp2');
        INSERT INTO zone_index(raw_turn_id, zone) VALUES(1, 'Z1'), (2, 'Z3');
        INSERT INTO distilled_points(id, raw_turn_id, qwen_verify_status, vector_eligible, verify_source)
            VALUES(10, 1, 'needs_review', 0, 'qwen_auto'),
                  (20, 2, 'semantic_verified', 1, 'qwen_auto'),
                  (30, 2, 'needs_review', 0, 'qwen_auto');
        INSERT INTO rag_chunks(id, point_id, raw_turn_id, chunk_text, subject, tags_json, created_at)
            VALUES(100, 20, 2, 'test semantic chunk for quarantine test', 'quarantine_test', '{}', '2026-06-01T00:00:00+00:00'),
                  (110, 10, 1, 'test needs_review chunk for promote test', 'promote_test', '{}', '2026-06-01T00:00:00+00:00'),
                  (120, 30, 2, 'test promote loop chunk', 'promote_test', '{}', '2026-06-01T00:00:00+00:00');
        """
    )
    F.init_db(con)
    V.init_db(con)
    # Pre-index point 20 (semantic_verified) so quarantine test has something to remove
    rows = con.execute(
        """
        SELECT r.id AS chunk_id, r.point_id, r.raw_turn_id, r.chunk_text,
               COALESCE(p.mood, 'neutral') AS point_mood,
               COALESCE(p.priority, 1) AS point_priority,
               rt.user_prompt, rt.assistant_response
        FROM rag_chunks r
        JOIN distilled_points p ON p.id = r.point_id
        JOIN raw_turns rt ON rt.id = r.raw_turn_id
        WHERE r.point_id = 20
        """
    ).fetchall()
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
                V.sha256_text(text), mood, priority, "2026-06-01T00:00:00+00:00",
            ),
        )
    con.commit()
    return con


def test_positive_promotes_needs_review() -> None:
    print("\n[T1] positive feedback promotes needs_review")
    con = make_db()
    result = F.record_feedback(con, 10, "rating", "ca-1", rating=5)
    row = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=10").fetchone()
    check("transition promote", result["effect"]["transition"] == "agent_feedback_promote")
    check("semantic verified", row["qwen_verify_status"] == "semantic_verified")
    check("eligible", row["vector_eligible"] == 1)
    check("source agent promote", row["verify_source"] == "agent_feedback_promote")
    con.close()


def test_three_negative_sessions_quarantine() -> None:
    print("\n[T2] three independent negatives quarantine")
    con = make_db()
    result = None
    for idx, session in enumerate(["ca-1", "ca-2", "ca-3"], start=1):
        result = F.record_feedback(con, 20, "wrong", session, now=f"2026-06-{idx:02d}T00:00:00+00:00")
    row = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=20").fetchone()
    check("transition quarantine", result["effect"]["transition"] == "agent_quarantine")
    check("quarantine status", row["qwen_verify_status"] == "quarantine")
    check("not eligible", row["vector_eligible"] == 0)
    check("source quarantine", row["verify_source"] == "agent_quarantine")
    con.close()


def test_human_override_blocks_zone1() -> None:
    print("\n[T3] human override blocks Zone1")
    con = make_db()
    blocked = False
    try:
        F.apply_human_override(con, 10)
    except PermissionError as exc:
        blocked = "human_override_blocked_for_zone1" in str(exc)
    check("zone1 blocked", blocked)
    ok = F.apply_human_override(con, 20)
    check("zone3 allowed", ok["verify_source"] == "human_override")
    con.close()


def test_promote_loop_khepkin() -> None:
    """PROMOTE loop: needs_review + no vector -> feedback -> reindexed -> retrievable."""
    print("\n[LOOP-PROMOTE] promote re-index + vector search khep kin")
    con = make_db()
    # Point 10 is needs_review, NO vector_chunks_v2 rows yet (not indexed)
    # Verify no vector row exists
    before = con.execute(
        "SELECT COUNT(*) FROM vector_chunks_v2 WHERE point_id=10 AND model=?", (V.MODEL_V2,)
    ).fetchone()[0]
    check("no vector before promote", before == 0)

    # Send positive feedback -> promote + reindex
    result = F.record_feedback(con, 10, "rating", "ca-1", rating=5)
    check("promoted", result["effect"]["transition"] == "agent_feedback_promote")

    # (a) status = semantic_verified
    row = con.execute("SELECT qwen_verify_status FROM distilled_points WHERE id=10").fetchone()
    check("a) status semantic_verified", row["qwen_verify_status"] == "semantic_verified")

    # (b) vector_chunks_v2 has row (re-indexed)
    after = con.execute(
        "SELECT COUNT(*) FROM vector_chunks_v2 WHERE point_id=10 AND model=?", (V.MODEL_V2,)
    ).fetchone()[0]
    check("b) vector_chunks_v2 row exists", after >= 1)

    # (c) vector search returns it
    sr = V.search(con, "needs_review chunk promote test", top_k=5, threshold=0.01)
    search_found = any(int(h["id"]) == 110 for h in sr["hits"])
    check("c) vector search retrieves row", search_found)

    con.close()


def test_quarantine_loop_khepkin() -> None:
    """QUARANTINE loop: semantic_verified + vector -> 3 negatives -> removed -> not retrievable."""
    print("\n[LOOP-QUARANTINE] quarantine re-index + vector search khep kin")
    con = make_db()
    # Point 20 is semantic_verified WITH pre-indexed vector
    before = con.execute(
        "SELECT COUNT(*) FROM vector_chunks_v2 WHERE point_id=20 AND model=?", (V.MODEL_V2,)
    ).fetchone()[0]
    check("vector exists before quarantine", before >= 1)

    # 3 negative feedbacks from 3 different sessions
    result = None
    for idx, session in enumerate(["ca-5", "ca-6", "ca-7"], start=1):
        result = F.record_feedback(con, 20, "wrong", session, now=f"2026-06-{15+idx:02d}T00:00:00+00:00")
    check("quarantined", result["effect"]["transition"] == "agent_quarantine")

    # (a) status = quarantine
    row = con.execute("SELECT qwen_verify_status FROM distilled_points WHERE id=20").fetchone()
    check("a) status quarantine", row["qwen_verify_status"] == "quarantine")

    # (b) vector_chunks_v2 row deleted
    after = con.execute(
        "SELECT COUNT(*) FROM vector_chunks_v2 WHERE point_id=20 AND model=?", (V.MODEL_V2,)
    ).fetchone()[0]
    check("b) vector_chunks_v2 row removed", after == 0)

    # (c) vector search does NOT return it
    sr = V.search(con, "test semantic chunk quarantine", top_k=5, threshold=0.01)
    search_found = any(int(h["id"]) == 100 for h in sr["hits"])
    check("c) vector search does NOT retrieve", not search_found)

    con.close()


def test_cooldown_rejects_rapid_duplicate() -> None:
    print("\n[COOLDOWN] same session+point <5s rejected")
    con = make_db()
    r1 = F.record_feedback(con, 10, "rating", "ca-cooldown", rating=5, now="2026-07-01T00:00:00+00:00")
    check("first feedback ok", r1["ok"] is True)
    # Same session+point 1 second later
    r2 = F.record_feedback(con, 10, "rating", "ca-cooldown", rating=5, now="2026-07-01T00:00:01+00:00")
    check("second rejected", r2.get("rejected") is True)
    check("reason cooldown", "cooldown" in str(r2.get("reason", "")))
    con.close()


def test_positive_promotes_reindexes_vector() -> None:
    print("\n[T1b] positive feedback re-indexes vector for needs_review point")
    con = make_db()
    F.record_feedback(con, 10, "rating", "ca-1", rating=5)
    vec_count = con.execute(
        "SELECT COUNT(*) FROM vector_chunks_v2 WHERE point_id=10 AND model=?", (V.MODEL_V2,)
    ).fetchone()[0]
    check("vector indexed after promote", vec_count >= 1)
    con.close()


def test_quarantine_removes_vector() -> None:
    print("\n[T2b] quarantine removes vector for semantic_verified point")
    con = make_db()
    for idx, session in enumerate(["ca-a", "ca-b", "ca-c"], start=1):
        F.record_feedback(con, 20, "wrong", session, now=f"2026-06-{15+idx:02d}T00:00:00+00:00")
    vec_count = con.execute(
        "SELECT COUNT(*) FROM vector_chunks_v2 WHERE point_id=20 AND model=?", (V.MODEL_V2,)
    ).fetchone()[0]
    check("vector removed after quarantine", vec_count == 0)
    con.close()


def main() -> int:
    test_positive_promotes_needs_review()
    test_three_negative_sessions_quarantine()
    test_human_override_blocks_zone1()
    test_positive_promotes_reindexes_vector()
    test_quarantine_removes_vector()
    test_promote_loop_khepkin()
    test_quarantine_loop_khepkin()
    test_cooldown_rejects_rapid_duplicate()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
