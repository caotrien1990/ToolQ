"""Q-9 regression: deterministic contradiction-FLAGGING pass (NOT a semantic judge).

Distillation is single-pass and the existing `verify_status` column records
*review* state but never flags when a new point lands in the same topic-band
as an existing LIVE point without being a near-duplicate. A brain that
silently stores two opposite facts and returns whichever is retrieved first
is worse than one that says "I have conflicting records".

Q-9 closes that gap with a pure, deterministic cosine-band filter:

  * cos <  SIM_LOW  (0.85)        : unrelated, no action
  * SIM_LOW <= cos < SIM_HIGH     : SUSPECTED conflict -> flag both sides
    (0.85 <= cos < 0.93)            with verify_status='needs_adjudication'
  * cos >= SIM_HIGH (0.93)        : near-duplicate -> Q-7 merges, NOT a flag

True semantic contradiction is intentionally DEFERRED to the QSleep auditor
(this is a topic-overlap flag, not a semantic judge).

The implementation lives in clm_semantic_embed.py (the same module Q-7
already lives in, so the candidate-set plumbing is shared):

  detect_potential_contradiction(new_vec, candidates, sim_low, sim_high)
      -> list[point_id]   # pure helper, no DB, no network

  flag_for_adjudication(conn, point_ids, actor=...)
      -> {"flagged": N, "skipped": M, "ids": [...]}   # writes verify_status

Run: py -3.14 -m pytest -q tests/test_q9_contradiction_flagging.py
"""
from __future__ import annotations

import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import ensure_schema
from clm_semantic_embed import (
    DIM,
    MODEL_VERSION,
    SIM_HIGH,
    SIM_LOW,
    _as_unit_vec,
    detect_potential_contradiction,
    flag_for_adjudication,
    merge_into_existing,
    select_live_point_vectors,
)


# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _build_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    return conn


def _seed_lineage(
    conn: sqlite3.Connection,
    *,
    point_text: str = "p",
    subject: str = "s",
    obs_count: int = 1,
    salt: str = "a",
    verify_status: str = "ok",
) -> tuple[int, int]:
    """Insert raw_turn + distilled_point + rag_chunks. Returns (raw_id, point_id)."""
    now = _utcnow()
    cur = conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','sess','p','f',1,2,1,'q','a','p','r',?,?,'Z4')",
        (f"h_q9_{salt}", now),
    )
    raw_id = int(cur.lastrowid)
    cur = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,confidence,observation_count,"
        "last_seen,vector_eligible,verify_status,created_at) "
        "VALUES(?,?,?,?,?,?,1,?,?)",
        (raw_id, subject, point_text, 0.7, obs_count, now, verify_status, now),
    )
    point_id = int(cur.lastrowid)
    cur = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (point_id, raw_id, "codex", "sess", subject, "chunk_text_for_" + point_text, now),
    )
    chunk_id = int(cur.lastrowid)
    return raw_id, point_id


def _store_vector(conn: sqlite3.Connection, point_id: int, vec: np.ndarray) -> int:
    blob = np.ascontiguousarray(vec.astype(np.float32)).tobytes()
    cur = conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
        "VALUES((SELECT id FROM rag_chunks WHERE point_id=?),?,?,?,?,?)",
        (point_id, point_id, blob, DIM, MODEL_VERSION, _utcnow()),
    )
    return int(cur.lastrowid)


def _unit(rng: np.random.Generator, seed_int: int) -> np.ndarray:
    """Build a unit vector deterministically from a seed."""
    rs = np.random.default_rng(seed_int)
    v = rs.standard_normal(DIM).astype(np.float32)
    v /= np.linalg.norm(v)
    return v


def _rotate_to(base: np.ndarray, target_cos: float, seed_int: int) -> np.ndarray:
    """Rotate *base* so its cosine with itself after rotation is *target_cos*."""
    rs = np.random.default_rng(seed_int)
    orth = rs.standard_normal(DIM).astype(np.float32)
    orth -= float(np.dot(orth, base)) * orth  # placeholder
    orth -= float(np.dot(orth, base)) * base
    orth /= np.linalg.norm(orth)
    theta = float(np.arccos(target_cos))
    return (float(np.cos(theta)) * base + float(np.sin(theta)) * orth).astype(np.float32)


# ---------------------------------------------------------------------------
# Band-threshold pure-helper tests
# ---------------------------------------------------------------------------


def test_band_thresholds_match_brief_and_q7():
    """SIM_LOW=0.85, SIM_HIGH=0.93 -- the [0.85, 0.93) band must not overlap
    Q-7's near-duplicate cutoff (>=0.93) and must exclude unrelated points."""
    assert SIM_LOW == 0.85
    assert SIM_HIGH == 0.93
    # Sanity: 0.93 must equal Q-7's threshold (so the band is [0.85, 0.93)
    # half-open on the upper side and Q-7 takes over at 0.93 inclusive).
    from clm_semantic_embed import NEAR_DUP_THRESHOLD
    assert NEAR_DUP_THRESHOLD == SIM_HIGH


def test_detect_returns_suspect_in_same_topic_band():
    """cosine 0.89 -- same topic, NOT a near-duplicate -> suspect."""
    base = _unit(np.random.default_rng(0), 0)
    cand = _rotate_to(base, 0.89, seed_int=1)
    cos = float(np.dot(base, cand))
    assert 0.85 <= cos < 0.93, f"test setup wrong: cos={cos}"

    suspects = detect_potential_contradiction(base, [(42, cand)])
    assert suspects == [42], f"expected [42], got {suspects}"


def test_detect_skips_near_duplicate_owned_by_q7():
    """cosine >= 0.93 must NOT be flagged -- Q-7's near-duplicate path owns it."""
    base = _unit(np.random.default_rng(0), 0)
    near = _rotate_to(base, 0.95, seed_int=2)
    cos = float(np.dot(base, near))
    assert cos >= 0.93, f"test setup wrong: cos={cos}"

    suspects = detect_potential_contradiction(base, [(7, near)])
    assert suspects == [], f"0.95 must be owned by Q-7, got {suspects}"


def test_detect_skips_unrelated_below_sim_low():
    """cosine < SIM_LOW (0.85) must NOT be flagged -- unrelated topic."""
    base = _unit(np.random.default_rng(0), 0)
    far = _rotate_to(base, 0.60, seed_int=3)
    cos = float(np.dot(base, far))
    assert cos < 0.85, f"test setup wrong: cos={cos}"

    suspects = detect_potential_contradiction(base, [(99, far)])
    assert suspects == [], f"0.60 must not flag, got {suspects}"


def test_detect_handles_list_bytes_and_ndarray():
    """All three input shapes must work, like find_near_duplicate."""
    base = _unit(np.random.default_rng(0), 0)
    cand = _rotate_to(base, 0.88, seed_int=4)
    assert detect_potential_contradiction(base, [(1, cand)]) == [1]
    assert detect_potential_contradiction(base, [(2, cand.tolist())]) == [2]
    assert detect_potential_contradiction(base, [(3, cand.tobytes())]) == [3]


def test_detect_skips_zero_norm_candidates():
    """Zero-norm candidates must not crash, must not be picked."""
    base = _unit(np.random.default_rng(0), 0)
    cand = _rotate_to(base, 0.88, seed_int=5)
    zero = np.zeros(DIM, dtype=np.float32)
    out = detect_potential_contradiction(base, [(0, zero), (5, cand)])
    assert out == [5]


def test_detect_returns_empty_for_empty_candidates():
    assert detect_potential_contradiction(_unit(np.random.default_rng(0), 0), []) == []


def test_detect_returns_empty_for_zero_norm_new_vec():
    """Zero-norm new_vec must return [] and warn, never crash."""
    zero = np.zeros(DIM, dtype=np.float32)
    out = detect_potential_contradiction(zero, [(1, _unit(np.random.default_rng(0), 0))])
    assert out == []


def test_detect_dedupes_repeated_point_ids():
    base = _unit(np.random.default_rng(0), 0)
    cand = _rotate_to(base, 0.88, seed_int=6)
    out = detect_potential_contradiction(base, [(7, cand), (7, cand), (7, cand)])
    assert out == [7]


def test_detect_preserves_caller_order():
    base = _unit(np.random.default_rng(0), 0)
    a = _rotate_to(base, 0.88, seed_int=10)
    b = _rotate_to(base, 0.87, seed_int=11)
    c = _rotate_to(base, 0.86, seed_int=12)
    out = detect_potential_contradiction(base, [(30, a), (10, b), (20, c)])
    assert out == [30, 10, 20]


# ---------------------------------------------------------------------------
# flag_for_adjudication (DB side)
# ---------------------------------------------------------------------------


def test_flag_marks_only_live_points():
    """verify_status='needs_adjudication' must be written on LIVE points and
    ONLY on LIVE points. Tombstoned points must be skipped, not resurrected."""
    conn = _build_db()
    _, live_pid = _seed_lineage(conn, point_text="live", salt="live1", verify_status="ok")
    _, dead_pid = _seed_lineage(conn, point_text="dead", salt="dead1", verify_status="ok")
    conn.execute("UPDATE distilled_points SET deleted_at='gone' WHERE id=?", (dead_pid,))
    conn.commit()

    res = flag_for_adjudication(conn, [live_pid, dead_pid, 999_999])
    assert res["flagged"] == 1
    assert res["skipped"] == 2
    assert res["ids"] == [live_pid]

    live_row = conn.execute("SELECT verify_status, deleted_at FROM distilled_points WHERE id=?", (live_pid,)).fetchone()
    assert live_row["verify_status"] == "needs_adjudication"
    dead_row = conn.execute("SELECT verify_status, deleted_at FROM distilled_points WHERE id=?", (dead_pid,)).fetchone()
    assert dead_row["verify_status"] != "needs_adjudication", "tombstoned point must not be touched"
    assert dead_row["deleted_at"] == "gone"


def test_flag_empty_input_is_noop():
    conn = _build_db()
    res = flag_for_adjudication(conn, [])
    assert res == {"flagged": 0, "skipped": 0, "ids": []}


def test_flag_actor_recorded_in_result():
    conn = _build_db()
    _, pid = _seed_lineage(conn, salt="actor1")
    res = flag_for_adjudication(conn, [pid], actor="custom_actor")
    assert res["actor"] == "custom_actor"
    assert "marked_at" in res


# ---------------------------------------------------------------------------
# End-to-end: same-topic-band point flags BOTH new and suspect
# ---------------------------------------------------------------------------


def _simulate_q9_insert(
    conn: sqlite3.Connection,
    new_point_id: int,
    new_vec: np.ndarray,
) -> dict[str, object]:
    """Mirror the production index() Q-9 branch: find_near_duplicate first
    (Q-7 wins if >=0.93), then detect_potential_contradiction for the band,
    then flag_for_adjudication on the union (new + suspects)."""
    candidates = [
        (int(r["point_id"]), r["embedding"])
        for r in select_live_point_vectors(conn, model_version=MODEL_VERSION)
        if int(r["point_id"]) != int(new_point_id)
    ]
    from clm_semantic_embed import find_near_duplicate
    dup = find_near_duplicate(new_vec, candidates)
    if dup is not None:
        merge_into_existing(conn, int(dup), actor="q7_near_dup_merge")
        return {"action": "merged", "survivor_id": int(dup)}
    suspects = detect_potential_contradiction(new_vec, candidates)
    suspects = [int(s) for s in suspects if int(s) != int(new_point_id)]
    if not suspects:
        return {"action": "inserted", "flagged": []}
    all_ids = sorted(set(suspects + [int(new_point_id)]))
    flag_for_adjudication(conn, all_ids, actor="q9_contradiction_flag")
    return {"action": "flagged", "flagged": all_ids}


def test_q9_same_topic_band_flags_both_new_and_suspect():
    """A new point whose vector is cosine 0.89 with an existing LIVE point
    must mark BOTH with verify_status='needs_adjudication' (the new point
    AND the suspect)."""
    conn = _build_db()
    _, suspect_pid = _seed_lineage(conn, point_text="alpha topic X", salt="susA")
    _, new_pid = _seed_lineage(conn, point_text="alpha topic X (alternate fact)", salt="newA")
    base = _unit(np.random.default_rng(0), 100)
    suspect_vec = base
    new_vec = _rotate_to(base, 0.89, seed_int=101)
    # Sanity
    cos = float(np.dot(suspect_vec, new_vec))
    assert 0.85 <= cos < 0.93, f"test setup wrong: cos={cos}"

    _store_vector(conn, suspect_pid, suspect_vec)
    conn.commit()

    res = _simulate_q9_insert(conn, new_pid, new_vec)
    conn.commit()

    assert res["action"] == "flagged", f"expected flagging, got {res}"
    assert sorted(res["flagged"]) == sorted([new_pid, suspect_pid]), res

    new_row = conn.execute("SELECT verify_status FROM distilled_points WHERE id=?", (new_pid,)).fetchone()
    sus_row = conn.execute("SELECT verify_status FROM distilled_points WHERE id=?", (suspect_pid,)).fetchone()
    assert new_row["verify_status"] == "needs_adjudication", f"new point must be flagged: {new_row}"
    assert sus_row["verify_status"] == "needs_adjudication", f"suspect must be flagged: {sus_row}"


def test_q9_near_duplicate_does_not_flag_q7_owns_it():
    """cosine >= 0.93 -> Q-7 merge path runs; no flag should be written."""
    conn = _build_db()
    _, survivor_pid = _seed_lineage(conn, point_text="topic1", obs_count=2, salt="ndA")
    _, new_pid = _seed_lineage(conn, point_text="topic1 paraphrased", salt="ndB")
    base = _unit(np.random.default_rng(0), 200)
    near = _rotate_to(base, 0.95, seed_int=201)
    assert float(np.dot(base, near)) >= 0.93

    _store_vector(conn, survivor_pid, base)
    conn.commit()

    res = _simulate_q9_insert(conn, new_pid, near)
    conn.commit()

    assert res["action"] == "merged", f"0.95 must take Q-7 path, got {res}"
    assert res["survivor_id"] == survivor_pid

    # Neither side is needs_adjudication -- Q-7 handles near-dup via observation_count.
    for pid in (new_pid, survivor_pid):
        row = conn.execute("SELECT verify_status FROM distilled_points WHERE id=?", (pid,)).fetchone()
        assert row["verify_status"] != "needs_adjudication", (
            f"near-duplicate path must not flag, got verify_status={row['verify_status']} for pid={pid}"
        )


def test_q9_unrelated_below_sim_low_does_not_flag():
    """cosine < 0.85 -> unrelated, no action; no flag must be written."""
    conn = _build_db()
    _, other_pid = _seed_lineage(conn, point_text="unrelated topic", salt="urA")
    _, new_pid = _seed_lineage(conn, point_text="another unrelated topic", salt="urB")
    base = _unit(np.random.default_rng(0), 300)
    other_vec = base
    new_vec = _rotate_to(base, 0.60, seed_int=301)
    assert float(np.dot(other_vec, new_vec)) < 0.85

    _store_vector(conn, other_pid, other_vec)
    conn.commit()

    res = _simulate_q9_insert(conn, new_pid, new_vec)
    conn.commit()

    assert res["action"] == "inserted", f"0.60 must take plain insert path, got {res}"
    assert res["flagged"] == []
    for pid in (new_pid, other_pid):
        row = conn.execute("SELECT verify_status FROM distilled_points WHERE id=?", (pid,)).fetchone()
        assert row["verify_status"] != "needs_adjudication", (
            f"unrelated insert must not flag, got verify_status={row['verify_status']} for pid={pid}"
        )


def test_q9_band_boundary_0_85_does_flag_0_849_does_not():
    """cosine == 0.85 (inclusive lower bound) flags; 0.849 (just below) does not."""
    base = _unit(np.random.default_rng(0), 400)
    at_low = _rotate_to(base, 0.85, seed_int=401)
    below_low = _rotate_to(base, 0.849, seed_int=402)
    cos_at = float(np.dot(base, at_low))
    cos_below = float(np.dot(base, below_low))
    assert 0.8499 < cos_at <= 0.85 + 1e-5
    assert cos_below < 0.85

    assert detect_potential_contradiction(base, [(1, at_low)]) == [1]
    assert detect_potential_contradiction(base, [(2, below_low)]) == []


def test_q9_band_boundary_0_93_does_not_flag_q7_owns():
    """cosine == 0.93 (inclusive upper bound of Q-7) is owned by Q-7 -- no flag."""
    base = _unit(np.random.default_rng(0), 500)
    at_high = _rotate_to(base, 0.93, seed_int=501)
    cos_at = float(np.dot(base, at_high))
    assert cos_at >= 0.93 - 1e-5
    assert detect_potential_contradiction(base, [(1, at_high)]) == []


if __name__ == "__main__":
    import subprocess
    raise SystemExit(subprocess.call([sys.executable, "-m", "pytest", "-q", __file__]))
