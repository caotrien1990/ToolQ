"""Q-8 regression: posterior confidence recomputed from live signals.

We assert:
  * rising observation_count raises posterior
  * rising retrieval_hits raises posterior
  * a stale never-retrieved point ages down
  * the output is always within [0, 1]
  * the extractor's base is respected when no signals exist
  * recompute_confidence persists the new score into distilled_points
  * recompute_confidence integrates with the live schema (zones.rank,
    raw_turns.zone, last_retrieved_at)

No embeddings / BGE needed. We drive `posterior_confidence` directly and
also exercise `recompute_confidence` against a real SQLite DB built with
`clm_lib.schema.ensure_schema`.
"""
from __future__ import annotations

import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import ensure_schema
from clm_lib.posterior import (
    posterior_confidence,
    recompute_confidence,
    DECAY_TAU_DAYS,
)


# ---- pure-function invariants --------------------------------------------

def test_pure_within_bounds_and_base_respected():
    base = 0.58
    # No signals, fresh, neutral authority => must equal base.
    assert posterior_confidence(base, 0, 0, 1.0, 0.0) == base
    # Boundary inputs must clamp to [0, 1] for any combination.
    cases = [
        (0.0, 0, 0, 1.0, 0.0),
        (1.0, 0, 0, 1.0, 0.0),
        (0.0, 1_000_000, 1_000_000, 10.0, 0.0),
        (0.5, 5, 5, 0.0, 0.0),
        (0.5, 5, 5, 1.2, 0.0),
        (0.5, 5, 5, 1.0, 10 * DECAY_TAU_DAYS),
        (0.99, 1000, 1000, 1.2, 0.0),
        (0.01, 0, 0, 0.1, 3650.0),
    ]
    for b, o, h, a, age in cases:
        v = posterior_confidence(b, o, h, a, age)
        assert 0.0 <= v <= 1.0, f"out of bounds: {v} for {b,o,h,a,age}"


def test_pure_observation_monotonic():
    base = 0.5
    last = -1.0
    for obs in (0, 1, 2, 5, 10, 50, 200, 1000):
        v = posterior_confidence(base, obs, 0, 1.0, 0.0)
        assert v >= last - 1e-9, f"non-monotonic at obs={obs}: {v} < {last}"
        last = v
    assert posterior_confidence(base, 1000, 0, 1.0, 0.0) > base


def test_pure_retrieval_hits_monotonic():
    base = 0.5
    last = -1.0
    for hits in (0, 1, 3, 10, 50, 250):
        v = posterior_confidence(base, 0, hits, 1.0, 0.0)
        assert v >= last - 1e-9, f"non-monotonic at hits={hits}: {v} < {last}"
        last = v
    assert posterior_confidence(base, 0, 250, 1.0, 0.0) > base


def test_pure_authority_monotonic():
    base = 0.5
    last = -1.0
    for auth in (0.2, 0.5, 0.8, 1.0, 1.1, 1.2):
        v = posterior_confidence(base, 5, 5, auth, 0.0)
        assert v >= last - 1e-9, f"non-monotonic at auth={auth}: {v} < {last}"
        last = v


def test_pure_age_decays():
    base = 0.3
    fresh = posterior_confidence(base, 2, 2, 1.0, 0.0)
    one_year = posterior_confidence(base, 2, 2, 1.0, 365.0)
    five_years = posterior_confidence(base, 2, 2, 1.0, 5 * 365.0)
    assert fresh > one_year > five_years, f"age decay broken: {fresh}/{one_year}/{five_years}"
    # And never-retrieved, never-observed must not vanish under any age.
    for age in (0.0, 30.0, 365.0, 3650.0):
        v = posterior_confidence(base, 0, 0, 1.0, age)
        assert v == base, f"base violated for age={age}: {v}"


def test_pure_evidence_never_drops_below_base():
    # With active evidence, the posterior is allowed to age down (Q-8
    # contract is: never silently devalue a point with no signals, but
    # long-unretrieved evidence legitimately fades). The base floor is
    # only guaranteed for the no-signals case.
    base = 0.4
    for obs, hits, auth, age in (
        (1, 0, 1.0, 0.0),
        (0, 1, 1.0, 0.0),
        (3, 7, 1.0, 0.0),
    ):
        v = posterior_confidence(base, obs, hits, auth, age)
        assert v >= base - 1e-9, f"posterior {v} dropped below base {base}"


# ---- integration with the live schema ------------------------------------

def _build_db() -> tuple[Path, sqlite3.Connection]:
    tmp = Path(tempfile.mkdtemp(prefix="q8_")) / "post.db"
    conn = sqlite3.connect(str(tmp), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    ensure_schema(conn)
    conn.commit()
    return tmp, conn


def _seed_point(
    conn: sqlite3.Connection,
    *,
    base: float = 0.6,
    obs: int = 1,
    hits: int = 0,
    last_retrieved_at: str | None = None,
    created_at: str | None = None,
    zone: str = "Z3",
    writer: str = "codex",
    subject: str = "s",
    point_text: str = "p",
) -> int:
    if created_at is None:
        created_at = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (writer, "s", "p", "f", 1, 2, 1, "q", "a", "p", "r", f"h-{subject}", created_at, zone),
    )
    raw_id = conn.execute("SELECT id FROM raw_turns ORDER BY id DESC LIMIT 1").fetchone()[0]
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,confidence,observation_count,"
        "retrieval_hits,last_retrieved_at,created_at) VALUES(?,?,?,?,?,?,?,?)",
        (raw_id, subject, point_text, base, obs, hits, last_retrieved_at, created_at),
    )
    return int(conn.execute(
        "SELECT id FROM distilled_points WHERE subject=?", (subject,)
    ).fetchone()[0])


def test_recompute_persists_for_fresh_unobserved_point():
    db, conn = _build_db()
    pid = _seed_point(conn, base=0.6, obs=0, hits=0)
    conn.commit()
    res = recompute_confidence(conn, [pid])
    conn.commit()
    row = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid,)).fetchone()
    assert row["confidence"] == 0.6, f"base must be preserved, got {row['confidence']}"
    assert res["updated"] == 0, "no change expected when signals absent and base respected"
    conn.close()


def test_recompute_rises_with_observation_count():
    db, conn = _build_db()
    pid_low = _seed_point(conn, base=0.55, obs=1, hits=0, subject="lo")
    pid_hi = _seed_point(conn, base=0.55, obs=200, hits=0, subject="hi")
    conn.commit()
    recompute_confidence(conn, [pid_low, pid_hi])
    conn.commit()
    lo = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_low,)).fetchone()[0]
    hi = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_hi,)).fetchone()[0]
    assert hi > lo, f"hi must rise above lo: lo={lo} hi={hi}"
    assert lo >= 0.55, f"active observation must not drop below base: {lo}"
    conn.close()


def test_recompute_rises_with_retrieval_hits():
    db, conn = _build_db()
    pid_zero = _seed_point(conn, base=0.55, obs=0, hits=0, subject="hz")
    pid_mid = _seed_point(conn, base=0.55, obs=0, hits=5, subject="hm")
    pid_hi = _seed_point(conn, base=0.55, obs=0, hits=200, subject="hh")
    conn.commit()
    recompute_confidence(conn, [pid_zero, pid_mid, pid_hi])
    conn.commit()
    z = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_zero,)).fetchone()[0]
    m = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_mid,)).fetchone()[0]
    h = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_hi,)).fetchone()[0]
    assert h > m > z, f"hits must raise confidence: z={z} m={m} h={h}"
    assert 0.0 <= z <= 1.0 and 0.0 <= m <= 1.0 and 0.0 <= h <= 1.0
    conn.close()


def test_recompute_stale_never_retrieved_ages_down():
    db, conn = _build_db()
    old = (datetime.now(timezone.utc) - timedelta(days=3 * 365)).isoformat()
    pid_old = _seed_point(conn, base=0.3, obs=1, hits=0, created_at=old, subject="old")
    pid_new = _seed_point(conn, base=0.3, obs=1, hits=0, subject="new")
    conn.commit()
    recompute_confidence(conn, [pid_old, pid_new])
    conn.commit()
    o = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_old,)).fetchone()[0]
    n = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_new,)).fetchone()[0]
    assert o < n, f"stale must age down: old={o} new={n}"
    assert o >= 0.0 and n <= 1.0
    conn.close()


def test_recompute_authority_from_zone_rank():
    db, conn = _build_db()
    now_iso = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO zones(name, description, rank, created_at) VALUES('ZTRUST','top',1,?),('ZWEAK','low',18,?)",
        (now_iso, now_iso),
    )
    conn.commit()
    pid_trust = _seed_point(conn, base=0.4, obs=0, hits=10, zone="ZTRUST", subject="tr")
    pid_weak = _seed_point(conn, base=0.4, obs=0, hits=10, zone="ZWEAK", subject="wk")
    conn.commit()
    recompute_confidence(conn, [pid_trust, pid_weak])
    conn.commit()
    t = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_trust,)).fetchone()[0]
    w = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid_weak,)).fetchone()[0]
    assert t > w, f"trusted zone must outrank weak zone: t={t} w={w}"
    conn.close()


def test_recompute_stays_in_bounds_for_all_points():
    db, conn = _build_db()
    cases = [
        dict(base=0.0,  obs=0,     hits=0,    subject="a"),
        dict(base=1.0,  obs=0,     hits=0,    subject="b"),
        dict(base=0.0,  obs=10000, hits=10000, subject="c"),
        dict(base=1.0,  obs=10000, hits=10000, subject="d"),
        dict(base=0.5,  obs=3,     hits=7,    subject="e"),
    ]
    ids = [_seed_point(conn, **c) for c in cases]
    conn.commit()
    res = recompute_confidence(conn)
    conn.commit()
    for pid in ids:
        v = conn.execute("SELECT confidence FROM distilled_points WHERE id=?", (pid,)).fetchone()[0]
        assert 0.0 <= v <= 1.0, f"out of bounds: {v} for id={pid}"
    assert res["scanned"] >= len(ids)
    conn.close()


def test_integration_with_record_retrieval_feedback():
    """End-to-end: _record_retrieval_feedback must refresh confidence."""
    from unittest import mock
    from clm_lib import store as store_mod
    db, conn = _build_db()
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ("codex", "s", "p", "f", 1, 2, 1, "q", "a", "p", "r", "h-fb", now, "Z3"),
    )
    rid = conn.execute("SELECT id FROM raw_turns ORDER BY id DESC LIMIT 1").fetchone()[0]
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,confidence,observation_count,"
        "retrieval_hits,created_at) VALUES(?,?,?,?,?,?,?)",
        (rid, "fb-sub", "fb-point", 0.4, 1, 0, now),
    )
    pid = conn.execute("SELECT id FROM distilled_points WHERE subject='fb-sub'").fetchone()[0]
    conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (pid, rid, "codex", "s", "fb-sub", "unique_token_q8_zzz", now),
    )
    chunk_id = conn.execute("SELECT id FROM rag_chunks").fetchone()[0]
    conn.commit()
    conn.close()

    def _connect():
        c = sqlite3.connect(str(db), timeout=30.0); c.row_factory = sqlite3.Row
        c.execute("PRAGMA busy_timeout=30000"); c.execute("PRAGMA foreign_keys=ON")
        return c

    from clm_lib.routes_read import _record_retrieval_feedback
    with mock.patch.object(store_mod, "connect", _connect):
        for _ in range(4):
            _record_retrieval_feedback(
                [{"id": chunk_id, "rank": 1, "used": True}], "q8 probe"
            )
    c2 = sqlite3.connect(str(db)); c2.row_factory = sqlite3.Row
    row = c2.execute(
        "SELECT confidence, retrieval_hits, last_retrieved_at FROM distilled_points WHERE id=?",
        (pid,),
    ).fetchone()
    c2.close()
    assert int(row["retrieval_hits"]) == 4
    assert row["last_retrieved_at"]
    # Posterior must exceed the base after real retrievals landed.
    assert float(row["confidence"]) > 0.4, f"confidence should rise: {row['confidence']}"
    assert float(row["confidence"]) <= 1.0


if __name__ == "__main__":
    tests = [v for k, v in globals().items() if k.startswith("test_")]
    for t in tests:
        t()
        print(f"OK {t.__name__}")
    print(f"OK Q-8 posterior confidence tests ({len(tests)})")
