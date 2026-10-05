#!/usr/bin/env python3
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_qwen_feedback as F
import clm_librarian_vector as V

PASS, FAIL = 0, 0
NOW = "2026-06-01T00:00:00+00:00"


def check(name: str, cond: bool, extra: str = "") -> None:
    # Counts for main() and raises, so a failed check also fails the test under pytest.
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
        return
    FAIL += 1
    print(f"  FAIL  {name} {extra}")
    raise AssertionError(f"{name} {extra}".strip())


def make_db() -> sqlite3.Connection:
    # Built on the canonical schema: a hand-rolled copy drifted from it and hit
    # idx_distilled_points_unique, so every test failed (FIX_TOOLQ_1809 F4).
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    V.init_db(con)
    F.init_db(con)
    con.executemany(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, content_hash, created_at, zone,"
        " user_prompt, assistant_response) VALUES (?, 'test', ?, 'test.jsonl', ?, ?, ?, ?, ?)",
        [(1, "s1", "h1", NOW, "Z1", "prompt1", "resp1"), (2, "s2", "h2", NOW, "Z3", "prompt2", "resp2")],
    )
    con.executemany("INSERT INTO zone_index(raw_turn_id, zone, ingested_at) VALUES (?, ?, ?)",
                    [(1, "Z1", NOW), (2, "Z3", NOW)])
    con.executemany(
        "INSERT INTO distilled_points(id, raw_turn_id, point, created_at, qwen_verify_status,"
        " vector_eligible, qwen_score, verify_source, priority) VALUES (?, ?, ?, ?, ?, ?, ?, 'qwen_auto', 1)",
        [
            (10, 1, "needs review point", NOW, "needs_review", 0, 0.6),
            (20, 2, "semantic point", NOW, "semantic_verified", 1, 0.9),
            (30, 2, "promote loop point", NOW, "needs_review", 0, 0.6),
            # never scored by Qwen: the indexer does not index it even when eligible
            (40, 2, "unscored point", NOW, "needs_review", 0, None),
        ],
    )
    con.executemany(
        "INSERT INTO rag_chunks(id, point_id, raw_turn_id, chunk_text, subject, tags_json, created_at)"
        " VALUES (?, ?, ?, ?, ?, '{}', ?)",
        [
            (100, 20, 2, "test semantic chunk for quarantine test", "quarantine_test", NOW),
            (110, 10, 1, "test needs_review chunk for promote test", "promote_test", NOW),
            (120, 30, 2, "test promote loop chunk", "promote_test", NOW),
            (130, 40, 2, "test unscored chunk for eligibility test", "promote_test", NOW),
        ],
    )
    con.commit()
    # Pre-index through the real indexer, so only point 20 has a vector.
    V.index_vectors(con, 10)
    return con


def vector_chunks(con: sqlite3.Connection, point_id: int) -> list[int]:
    return sorted(int(r[0]) for r in con.execute(
        "SELECT chunk_id FROM vector_chunks_v2 WHERE point_id=? AND model=?", (point_id, V.MODEL_V2)))


def indexable_chunks(con: sqlite3.Connection, point_id: int) -> list[int]:
    return sorted(int(r["chunk_id"]) for r in V.source_rows(con, 1000, include_indexed=True)
                  if int(r["point_id"]) == point_id)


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
    # Bind the last result directly: a None pre-binding made every use of it
    # an optional subscript (pyright reportOptionalSubscript), and an empty
    # session list would have raised here instead of failing the check.
    results = [F.record_feedback(con, 20, "wrong", session, now=f"2026-06-{idx:02d}T00:00:00+00:00")
               for idx, session in enumerate(["ca-1", "ca-2", "ca-3"], start=1)]
    result = results[-1]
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


def test_human_override_is_a_promote() -> None:
    print("\n[T3b] human override publishes the vector a reindex would publish")
    con = make_db()
    check("no vector before override", vector_chunks(con, 30) == [])
    F.apply_human_override(con, 30)
    check("override indexed", vector_chunks(con, 30) == [120], str(vector_chunks(con, 30)))
    check("same set as the indexer", vector_chunks(con, 30) == indexable_chunks(con, 30))
    check("committed when no caller transaction", not con.in_transaction)
    con.close()


def test_promote_loop_khepkin() -> None:
    """PROMOTE loop: needs_review + no vector -> feedback -> reindexed -> retrievable."""
    print("\n[LOOP-PROMOTE] promote re-index + vector search khep kin")
    con = make_db()
    check("no vector before promote", vector_chunks(con, 10) == [])

    result = F.record_feedback(con, 10, "rating", "ca-1", rating=5)
    check("promoted", result["effect"]["transition"] == "agent_feedback_promote")

    row = con.execute("SELECT qwen_verify_status FROM distilled_points WHERE id=10").fetchone()
    check("a) status semantic_verified", row["qwen_verify_status"] == "semantic_verified")
    check("b) vector_chunks_v2 row exists", vector_chunks(con, 10) == [110])

    sr = V.search(con, "needs_review chunk promote test", top_k=5, threshold=0.01)
    check("c) vector search retrieves row", any(int(h["id"]) == 110 for h in sr["hits"]))

    V.index_vectors(con, 10, reindex=True)
    check("d) full reindex keeps it", vector_chunks(con, 10) == [110])
    con.close()


def test_quarantine_loop_khepkin() -> None:
    """QUARANTINE loop: semantic_verified + vector -> 3 negatives -> removed -> not retrievable."""
    print("\n[LOOP-QUARANTINE] quarantine re-index + vector search khep kin")
    con = make_db()
    check("vector exists before quarantine", vector_chunks(con, 20) == [100])

    # Bind the last result directly: a None pre-binding made every use of it
    # an optional subscript (pyright reportOptionalSubscript), and an empty
    # session list would have raised here instead of failing the check.
    results = [F.record_feedback(con, 20, "wrong", session, now=f"2026-06-{15+idx:02d}T00:00:00+00:00")
               for idx, session in enumerate(["ca-5", "ca-6", "ca-7"], start=1)]
    result = results[-1]
    check("quarantined", result["effect"]["transition"] == "agent_quarantine")

    row = con.execute("SELECT qwen_verify_status FROM distilled_points WHERE id=20").fetchone()
    check("a) status quarantine", row["qwen_verify_status"] == "quarantine")
    check("b) vector_chunks_v2 row removed", vector_chunks(con, 20) == [])

    sr = V.search(con, "test semantic chunk quarantine", top_k=5, threshold=0.01)
    check("c) vector search does NOT retrieve", not any(int(h["id"]) == 100 for h in sr["hits"]))

    V.index_vectors(con, 10, reindex=True)
    check("d) full reindex keeps it out", vector_chunks(con, 20) == [])
    con.close()


def test_cooldown_rejects_rapid_duplicate() -> None:
    print("\n[COOLDOWN] same session+point <5s rejected")
    con = make_db()
    r1 = F.record_feedback(con, 10, "rating", "ca-cooldown", rating=5, now="2026-07-01T00:00:00+00:00")
    check("first feedback ok", r1["ok"] is True)
    r2 = F.record_feedback(con, 10, "rating", "ca-cooldown", rating=5, now="2026-07-01T00:00:01+00:00")
    check("second rejected", r2.get("rejected") is True)
    check("reason cooldown", "cooldown" in str(r2.get("reason", "")))
    con.close()


def test_positive_promotes_reindexes_vector() -> None:
    print("\n[T1b] positive feedback re-indexes vector for needs_review point")
    con = make_db()
    F.record_feedback(con, 10, "rating", "ca-1", rating=5)
    check("vector indexed after promote", vector_chunks(con, 10) == [110])
    con.close()


def test_quarantine_removes_vector() -> None:
    print("\n[T2b] quarantine removes vector for semantic_verified point")
    con = make_db()
    for idx, session in enumerate(["ca-a", "ca-b", "ca-c"], start=1):
        F.record_feedback(con, 20, "wrong", session, now=f"2026-06-{15+idx:02d}T00:00:00+00:00")
    check("vector removed after quarantine", vector_chunks(con, 20) == [])
    con.close()


def test_promote_indexes_only_what_the_indexer_indexes() -> None:
    # Feedback and index_vectors share one eligibility matcher, so a reindex
    # never has to undo a vector that feedback published (FIX_TOOLQ_1809 F4).
    print("\n[F4-3] promote of a point Qwen never scored publishes no vector")
    con = make_db()
    result = F.record_feedback(con, 40, "rating", "ca-1", rating=5)
    check("promoted", result["effect"]["transition"] == "agent_feedback_promote")
    check("indexer skips it", indexable_chunks(con, 40) == [])
    check("feedback skips it too", vector_chunks(con, 40) == [], str(vector_chunks(con, 40)))
    con.close()


def test_failed_feedback_leaves_nothing_behind() -> None:
    # Feedback row, transition and vector are one unit: before F4 two internal
    # commits published the row and the promote even though the embed failed.
    print("\n[F4-1] a failure inside the unit rolls the whole unit back")
    con = make_db()
    real_embed = V.embed

    def failing_embed(*_args, **_kwargs):
        raise RuntimeError("embed_down")

    V.embed = failing_embed
    try:
        raised = False
        try:
            F.record_feedback(con, 10, "rating", "ca-1", rating=5)
        except RuntimeError as exc:
            raised = "embed_down" in str(exc)
    finally:
        V.embed = real_embed
    check("failure surfaces", raised)
    con.rollback()
    rows = con.execute("SELECT COUNT(*) FROM query_feedback WHERE distilled_point_id=10").fetchone()[0]
    row = con.execute("SELECT qwen_verify_status, vector_eligible FROM distilled_points WHERE id=10").fetchone()
    check("no feedback row", rows == 0, f"rows={rows}")
    check("point unchanged", (row["qwen_verify_status"], row["vector_eligible"]) == ("needs_review", 0),
          str(tuple(row)))
    check("no vector", vector_chunks(con, 10) == [])
    con.close()


def test_feedback_never_commits_the_caller_transaction() -> None:
    # The caller owns its transaction: feedback nested in it commits nothing,
    # and the caller's rollback takes the feedback back with its own work.
    print("\n[F4-2] feedback inside a caller transaction leaves the commit to the caller")
    con = make_db()
    con.execute("UPDATE distilled_points SET priority=7 WHERE id=30")
    result = F.record_feedback(con, 10, "rating", "ca-1", rating=5)
    check("transition applied", result["effect"]["transition"] == "agent_feedback_promote")
    check("caller transaction still open", con.in_transaction)
    con.rollback()
    priority = con.execute("SELECT priority FROM distilled_points WHERE id=30").fetchone()[0]
    rows = con.execute("SELECT COUNT(*) FROM query_feedback").fetchone()[0]
    status = con.execute("SELECT qwen_verify_status FROM distilled_points WHERE id=10").fetchone()[0]
    check("caller work rolled back", priority == 1, f"priority={priority}")
    check("feedback rolled back with it", rows == 0 and status == "needs_review", f"rows={rows} status={status}")
    check("vector rolled back with it", vector_chunks(con, 10) == [])
    con.close()


TESTS = (
    test_positive_promotes_needs_review,
    test_three_negative_sessions_quarantine,
    test_human_override_blocks_zone1,
    test_human_override_is_a_promote,
    test_positive_promotes_reindexes_vector,
    test_quarantine_removes_vector,
    test_promote_loop_khepkin,
    test_quarantine_loop_khepkin,
    test_cooldown_rejects_rapid_duplicate,
    test_promote_indexes_only_what_the_indexer_indexes,
    test_failed_feedback_leaves_nothing_behind,
    test_feedback_never_commits_the_caller_transaction,
)


def main() -> int:
    global FAIL
    for test in TESTS:
        try:
            test()
        except AssertionError:
            continue  # counted by check()
        except Exception as exc:  # a crash is a failure, never a skip
            FAIL += 1
            print(f"  FAIL  {test.__name__} raised {exc!r}")
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
