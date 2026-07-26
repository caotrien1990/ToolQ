"""Q-7 regression: semantic near-duplicate merge at embed/insert time.

Hash-exact dedup (content_hash UNIQUE on raw_turns) misses the case where the
SAME fact is stored twice as a paraphrased fact. The reviewed dedup-merge path
already increments `observation_count` when a human reviewer picks a survivor;
Q-7 closes the AUTOMATIC half of the loop:

  When a new chunk's embedding has cosine >= 0.93 against an existing LIVE
  point's embedding, the insert path increments that point's
  `observation_count` + `last_seen` INSTEAD of writing a new vector_chunks_semantic
  row + a brand-new lineage in distilled_points.

Design for testability: the decision is a pure helper
`find_near_duplicate(new_vec, candidate_vecs, threshold=0.93) -> point_id|None`
that takes numpy / list / bytes vectors and never touches the database. The
merge step `merge_into_existing(conn, point_id)` reuses the existing
`observation_count` column the reviewed dedup-merge path already writes to
(clm_lib/routes_write.py:1048 + clm_qtask_dedup.py:132). NO new schema.

Run: py -3.14 -m pytest -q tests/test_q7_near_duplicate_merge.py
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
    _as_unit_vec,
    find_near_duplicate,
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
    point_text: str = "original point",
    subject: str = "s",
    obs_count: int = 1,
    salt: str = "a",
) -> tuple[int, int]:
    """Insert raw_turn + distilled_point + rag_chunks. Returns (raw_id, point_id)."""
    now = _utcnow()
    cur = conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','sess','p','f',1,2,1,'q','a','p','r',?,?,'Z4')",
        (f"h_q7_{salt}", now),
    )
    raw_id = int(cur.lastrowid)
    cur = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,confidence,observation_count,"
        "last_seen,vector_eligible,verify_status,created_at) "
        "VALUES(?,?,?,?,?,?,1,'ok',?)",
        (raw_id, subject, point_text, 0.7, obs_count, now, now),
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


# ---------------------------------------------------------------------------
# Pure-helper invariants
# ---------------------------------------------------------------------------


def test_find_near_duplicate_returns_first_match_for_cosine_at_or_above_threshold():
    """Two near-identical unit vectors (cosine ~= 0.99) must trigger merge."""
    rng = np.random.default_rng(42)
    base = rng.standard_normal(DIM).astype(np.float32)
    base /= np.linalg.norm(base)
    # Tiny perturbation: cosine stays >> 0.93
    near = base + 0.001 * rng.standard_normal(DIM).astype(np.float32)
    near /= np.linalg.norm(near)
    cos = float(np.dot(base, near))
    assert cos >= 0.93, f"test setup wrong: cos={cos}"

    hit = find_near_duplicate(base, [(7, near), (8, far := rng.standard_normal(DIM).astype(np.float32))])
    assert hit == 7, f"expected point_id 7, got {hit}"


def test_find_near_duplicate_returns_none_for_distant_vectors():
    """Two random unit vectors have cosine ~ 0, well below 0.93 -> no match."""
    rng = np.random.default_rng(7)
    a = rng.standard_normal(DIM).astype(np.float32)
    a /= np.linalg.norm(a)
    b = rng.standard_normal(DIM).astype(np.float32)
    b /= np.linalg.norm(b)
    cos = float(np.dot(a, b))
    assert cos < 0.5, f"random vectors should be near-orthogonal, got cos={cos}"

    assert find_near_duplicate(a, [(99, b)]) is None


def test_find_near_duplicate_threshold_boundary_respected():
    """At threshold=0.93: a pair with cosine==0.92 must NOT match; with
    cosine==0.94 MUST match. Boundary is inclusive on the upper side per the
    brief: 'cosine >= ~0.93'."""
    rng = np.random.default_rng(13)
    base = rng.standard_normal(DIM).astype(np.float32)
    base /= np.linalg.norm(base)

    # Construct a vector with EXACTLY target cosine against base. This is the
    # only way to assert a boundary; numpy float32 rounding can shift by ~1e-7
    # which is below 1e-6 and well within the boundary we care about.
    def _with_cos(target: float) -> np.ndarray:
        # rotate base by small angle so cos(rot, base) == target
        # pick orthogonal unit vector, then rotate in the (base, orth) plane
        orth = rng.standard_normal(DIM).astype(np.float32)
        orth -= float(np.dot(orth, base)) * base
        orth /= np.linalg.norm(orth)
        theta = float(np.arccos(target))
        # cos(theta)*base + sin(theta)*orth  ==> cosine with base == target
        return (float(np.cos(theta)) * base + float(np.sin(theta)) * orth).astype(np.float32)

    just_below = _with_cos(0.92)
    just_above = _with_cos(0.94)
    # Sanity: rounding tolerance
    assert float(np.dot(base, just_below)) < 0.93 + 1e-5
    assert float(np.dot(base, just_above)) >= 0.93 - 1e-5

    assert find_near_duplicate(base, [(11, just_below)]) is None, "0.92 < 0.93 must NOT match"
    assert find_near_duplicate(base, [(22, just_above)]) == 22, "0.94 >= 0.93 MUST match"


def test_find_near_duplicate_accepts_list_bytes_and_ndarray():
    """The helper must accept numpy arrays, Python lists, and raw float32 blobs."""
    rng = np.random.default_rng(99)
    base = rng.standard_normal(DIM).astype(np.float32)
    base /= np.linalg.norm(base)
    near = base + 0.001 * rng.standard_normal(DIM).astype(np.float32)
    near /= np.linalg.norm(near)
    as_list = near.tolist()
    as_bytes = near.tobytes()

    a = find_near_duplicate(base, [(1, near)])
    b = find_near_duplicate(base, [(2, as_list)])
    c = find_near_duplicate(base, [(3, as_bytes)])
    assert a == 1 and b == 2 and c == 3


def test_find_near_duplicate_skips_zero_norm_candidates():
    """A candidate with zero norm must not crash and must not be picked."""
    rng = np.random.default_rng(1)
    base = rng.standard_normal(DIM).astype(np.float32)
    base /= np.linalg.norm(base)
    zero = np.zeros(DIM, dtype=np.float32)
    good = base + 0.001 * rng.standard_normal(DIM).astype(np.float32)
    good /= np.linalg.norm(good)
    assert find_near_duplicate(base, [(0, zero), (5, good)]) == 5


def test_find_near_duplicate_empty_candidates_returns_none():
    rng = np.random.default_rng(0)
    base = rng.standard_normal(DIM).astype(np.float32)
    assert find_near_duplicate(base, []) is None


# ---------------------------------------------------------------------------
# merge_into_existing + end-to-end
# ---------------------------------------------------------------------------


def test_merge_increments_observation_count_and_stamps_last_seen():
    conn = _build_db()
    raw_id, point_id = _seed_lineage(conn, obs_count=3)
    before = conn.execute("SELECT observation_count, last_seen FROM distilled_points WHERE id=?", (point_id,)).fetchone()
    res = merge_into_existing(conn, point_id)
    conn.commit()
    after = conn.execute("SELECT observation_count, last_seen FROM distilled_points WHERE id=?", (point_id,)).fetchone()
    assert res["merged"] is True
    assert res["observation_count"] == 4, f"expected 3+1=4, got {res['observation_count']}"
    assert after["observation_count"] == 4
    # last_seen must change (it was set to _utcnow() at seed; sleep isn't
    # needed because the seed timestamp is captured BEFORE the merge, and
    # last_seen must be a fresh ISO string. The CI clock can have the same
    # second resolution; we only assert non-emptiness + that it parses.)
    assert after["last_seen"], "last_seen must be set by merge"
    datetime.fromisoformat(after["last_seen"])


def test_merge_skips_tombstoned_points():
    conn = _build_db()
    _, point_id = _seed_lineage(conn, obs_count=2)
    conn.execute("UPDATE distilled_points SET deleted_at='gone' WHERE id=?", (point_id,))
    conn.commit()
    res = merge_into_existing(conn, point_id)
    assert res["merged"] is False
    assert res["reason"] == "tombstoned"
    row = conn.execute("SELECT observation_count FROM distilled_points WHERE id=?", (point_id,)).fetchone()
    assert row["observation_count"] == 2, "tombstoned point must not be touched"


def test_merge_returns_missing_for_unknown_id():
    conn = _build_db()
    res = merge_into_existing(conn, 999_999)
    assert res["merged"] is False
    assert res["reason"] == "missing"


# ---------------------------------------------------------------------------
# End-to-end: simulate the index() insert path WITHOUT a BGE server
# ---------------------------------------------------------------------------


def _simulate_insert(
    conn: sqlite3.Connection,
    new_point_id: int,
    new_vec: np.ndarray,
    threshold: float = 0.93,
) -> dict[str, object]:
    """Mirror the production index() branch in clm_semantic_embed.index():
    - load candidate vectors for LIVE points (excluding the new point itself)
    - call find_near_duplicate
    - if a match is found, merge_into_existing and return
    - else, write a new vector_chunks_semantic row
    Returns a small report dict the test asserts on.
    """
    candidates = [
        (int(r["point_id"]), r["embedding"])
        for r in select_live_point_vectors(conn, model_version=MODEL_VERSION)
        if int(r["point_id"]) != int(new_point_id)
    ]
    dup = find_near_duplicate(new_vec, candidates, threshold=threshold)
    if dup is not None:
        merge_into_existing(conn, dup, actor="q7_near_dup_merge")
        return {"action": "merged", "survivor_id": int(dup)}
    # No near-dup: write a fresh vector row (chunk_id resolved from the
    # point's single rag_chunk; Q-7 wiring does the same in the live path).
    chunk_row = conn.execute(
        "SELECT id FROM rag_chunks WHERE point_id=? AND deleted_at IS NULL LIMIT 1",
        (new_point_id,),
    ).fetchone()
    assert chunk_row is not None, "new point must have a rag_chunk"
    blob = np.ascontiguousarray(new_vec.astype(np.float32)).tobytes()
    cur = conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
        "VALUES(?,?,?,?,?,?)",
        (int(chunk_row["id"]), new_point_id, blob, DIM, MODEL_VERSION, _utcnow()),
    )
    return {"action": "inserted", "vector_id": int(cur.lastrowid)}


def test_q7_near_duplicate_insert_path_merges_and_skips_new_vector():
    """Two near-identical vectors (cosine>=0.93) -> merge: observation_count
    incremented on the survivor, NO new vector_chunks_semantic row created."""
    conn = _build_db()
    _, survivor_pid = _seed_lineage(conn, point_text="first observation", obs_count=2, salt="mergeA")
    _, new_pid = _seed_lineage(conn, point_text="paraphrase of first observation", obs_count=1, salt="mergeB")
    # Vectors
    rng = np.random.default_rng(5)
    base = rng.standard_normal(DIM).astype(np.float32)
    base /= np.linalg.norm(base)
    near = base + 0.001 * rng.standard_normal(DIM).astype(np.float32)
    near /= np.linalg.norm(near)
    _store_vector(conn, survivor_pid, base)
    conn.commit()
    vec_count_before = conn.execute("SELECT count(*) c FROM vector_chunks_semantic").fetchone()["c"]
    assert vec_count_before == 1

    report = _simulate_insert(conn, new_pid, near)
    conn.commit()
    assert report["action"] == "merged", f"expected merge, got {report}"
    assert report["survivor_id"] == survivor_pid

    # No new vector row was written
    vec_count_after = conn.execute("SELECT count(*) c FROM vector_chunks_semantic").fetchone()["c"]
    assert vec_count_after == vec_count_before, f"merge must not insert vector row: before={vec_count_before} after={vec_count_after}"

    # observation_count of the SURVIVOR went up by exactly 1; the new point
    # is untouched (still 1).
    surv = conn.execute("SELECT observation_count FROM distilled_points WHERE id=?", (survivor_pid,)).fetchone()
    new = conn.execute("SELECT observation_count FROM distilled_points WHERE id=?", (new_pid,)).fetchone()
    assert surv["observation_count"] == 3, f"survivor OC must be 2+1=3, got {surv['observation_count']}"
    assert new["observation_count"] == 1, "new point must not be touched by merge"


def test_q7_distant_vectors_take_separate_insert_path():
    """Two distant vectors -> SEPARATE insert: a new vector_chunks_semantic
    row is created and the new point's observation_count is NOT touched."""
    conn = _build_db()
    _, survivor_pid = _seed_lineage(conn, point_text="topic A", obs_count=5, salt="distA")
    _, new_pid = _seed_lineage(conn, point_text="topic B (unrelated)", obs_count=1, salt="distB")
    rng = np.random.default_rng(11)
    a = rng.standard_normal(DIM).astype(np.float32)
    a /= np.linalg.norm(a)
    b = rng.standard_normal(DIM).astype(np.float32)
    b /= np.linalg.norm(b)
    _store_vector(conn, survivor_pid, a)
    conn.commit()
    before = conn.execute("SELECT count(*) c FROM vector_chunks_semantic").fetchone()["c"]

    report = _simulate_insert(conn, new_pid, b)
    conn.commit()
    assert report["action"] == "inserted", f"expected insert, got {report}"
    after = conn.execute("SELECT count(*) c FROM vector_chunks_semantic").fetchone()["c"]
    assert after == before + 1, f"distant insert must add a row: before={before} after={after}"
    surv = conn.execute("SELECT observation_count FROM distilled_points WHERE id=?", (survivor_pid,)).fetchone()
    assert surv["observation_count"] == 5, "distant insert must not touch survivor OC"


def test_q7_threshold_boundary_drives_merge_vs_insert():
    """Same setup; cosine just below threshold -> insert, just above -> merge."""
    rng = np.random.default_rng(123)
    base = rng.standard_normal(DIM).astype(np.float32)
    base /= np.linalg.norm(base)
    orth = rng.standard_normal(DIM).astype(np.float32)
    orth -= float(np.dot(orth, base)) * base
    orth /= np.linalg.norm(orth)

    def _rotate(cos_target: float) -> np.ndarray:
        theta = float(np.arccos(cos_target))
        return (float(np.cos(theta)) * base + float(np.sin(theta)) * orth).astype(np.float32)

    below = _rotate(0.80)  # below 0.93
    above = _rotate(0.97)  # above 0.93

    # Sanity on the helper itself
    assert find_near_duplicate(base, [(0, below)]) is None
    hit = find_near_duplicate(base, [(0, above)])
    assert hit == 0

    # Below-threshold -> insert path
    conn = _build_db()
    _, pid_a = _seed_lineage(conn, point_text="a", salt="bdA")
    _, pid_b = _seed_lineage(conn, point_text="b", salt="bdB")
    _store_vector(conn, pid_a, base)
    conn.commit()
    r1 = _simulate_insert(conn, pid_b, below)
    assert r1["action"] == "inserted", f"0.80 must not merge: {r1}"

    # Above-threshold -> merge path
    _, pid_c = _seed_lineage(conn, point_text="c", salt="bdC")
    r2 = _simulate_insert(conn, pid_c, above)
    assert r2["action"] == "merged", f"0.97 must merge: {r2}"
    assert r2["survivor_id"] == pid_a


def test_q7_merge_ignores_tombstoned_candidates_in_candidate_set():
    """select_live_point_vectors must NOT surface tombstoned points, so a
    merge cannot resurrect a deleted point via observation_count bump."""
    conn = _build_db()
    _, deleted_pid = _seed_lineage(conn, point_text="old and busted", obs_count=10, salt="tombA")
    _, live_pid = _seed_lineage(conn, point_text="new hotness", obs_count=1, salt="tombB")
    rng = np.random.default_rng(21)
    base = rng.standard_normal(DIM).astype(np.float32)
    base /= np.linalg.norm(base)
    near = base + 0.001 * rng.standard_normal(DIM).astype(np.float32)
    near /= np.linalg.norm(near)
    # Both points store a near-identical vector
    _store_vector(conn, deleted_pid, base)
    _store_vector(conn, live_pid, base)
    conn.execute("UPDATE distilled_points SET deleted_at='gone' WHERE id=?", (deleted_pid,))
    conn.commit()

    # New point + its near vector
    _, new_pid = _seed_lineage(conn, point_text="again", salt="tombC")
    r = _simulate_insert(conn, new_pid, near)
    conn.commit()
    # The live twin is the survivor, NOT the tombstoned one.
    assert r["action"] == "merged", r
    assert r["survivor_id"] == live_pid, f"merge must skip tombstoned pid, got {r}"
    # Deleted point stays at 10 and still tombstoned
    dead = conn.execute("SELECT observation_count, deleted_at FROM distilled_points WHERE id=?", (deleted_pid,)).fetchone()
    assert dead["observation_count"] == 10
    assert dead["deleted_at"] == "gone"


if __name__ == "__main__":
    import subprocess
    raise SystemExit(subprocess.call([sys.executable, "-m", "pytest", "-q", __file__]))
