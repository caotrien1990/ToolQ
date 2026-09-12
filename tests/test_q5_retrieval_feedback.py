"""Q-5 regression: retrieval feedback logging foundation.

Asserts that after a successful retrieval that returns point P, the owner
schema records:
  * distilled_points.retrieval_hits incremented
  * distilled_points.last_retrieved_at set
  * retrieval_log has at least one row referencing P

And that:
  * a never-retrieved point stays at retrieval_hits = 0
  * a logging failure (e.g. retrieval_log missing) is swallowed and the
    retrieval path itself does not raise

No embeddings/BGE required. We drive the helper directly so the test does
not depend on a live API server.
"""
from __future__ import annotations

import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.schema import ensure_schema


def _seed_lineage(conn: sqlite3.Connection):
    now = "2026-07-25T00:00:00Z"
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','s','p','f',1,2,1,'q','a','p','r','h',?,'Z4')",
        (now,),
    )
    raw_id = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at) "
        "VALUES(?,?,?,?)",
        (raw_id, "s_hit", "point hit", now),
    )
    point_id_hit = conn.execute("SELECT id FROM distilled_points WHERE subject='s_hit'").fetchone()[0]
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at) "
        "VALUES(?,?,?,?)",
        (raw_id, "s_miss", "point miss", now),
    )
    point_id_miss = conn.execute("SELECT id FROM distilled_points WHERE subject='s_miss'").fetchone()[0]
    conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (point_id_hit, raw_id, "codex", "s", "s_hit", "unique_token_q5_zzz", now),
    )
    chunk_id = conn.execute("SELECT id FROM rag_chunks").fetchone()[0]
    return raw_id, point_id_hit, point_id_miss, chunk_id


def _feedback_target(db_path: Path):
    """Return a callable that opens a RW connection to db_path (for the helper)."""
    from clm_lib import store as store_mod

    def _connect():
        conn = sqlite3.connect(str(db_path), timeout=60.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=60000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    return _connect, store_mod


def test_retrieval_feedback_increments_hits_and_logs():
    db = Path(sys.modules["sqlite3"].connect(":memory:").execute("PRAGMA database_list").fetchone()[2])  # noqa: F841
    # Use a real on-disk DB so ensure_schema + the helper's RW connect share state.
    import tempfile
    tmp = Path(tempfile.mkdtemp(prefix="q5_")) / "fb.db"
    conn = sqlite3.connect(str(tmp))
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    raw_id, point_hit, point_miss, chunk_id = _seed_lineage(conn)
    conn.commit()
    conn.close()

    _connect_rw, store_mod = _feedback_target(tmp)
    from clm_lib.routes_read import _record_retrieval_feedback

    with mock.patch.object(store_mod, "connect", _connect_rw):
        _record_retrieval_feedback(
            [{"id": chunk_id, "rank": 1, "used": True}],
            "q5 probe query",
        )

    conn2 = sqlite3.connect(str(tmp))
    conn2.row_factory = sqlite3.Row
    hit_row = conn2.execute(
        "SELECT retrieval_hits, last_retrieved_at FROM distilled_points WHERE id=?",
        (point_hit,),
    ).fetchone()
    miss_row = conn2.execute(
        "SELECT retrieval_hits, last_retrieved_at FROM distilled_points WHERE id=?",
        (point_miss,),
    ).fetchone()
    log_count = int(conn2.execute(
        "SELECT COUNT(*) FROM retrieval_log WHERE point_id=?", (point_hit,)
    ).fetchone()[0])
    log_q = conn2.execute(
        "SELECT query, rank, used FROM retrieval_log WHERE point_id=? ORDER BY id DESC LIMIT 1",
        (point_hit,),
    ).fetchone()
    conn2.close()

    assert int(hit_row["retrieval_hits"]) == 1, f"expected 1 hit, got {hit_row['retrieval_hits']}"
    assert hit_row["last_retrieved_at"], "last_retrieved_at must be set"
    assert int(miss_row["retrieval_hits"]) == 0, "unhit point must stay at 0"
    assert miss_row["last_retrieved_at"] is None, "unhit point must have NULL last_retrieved_at"
    assert log_count >= 1, "retrieval_log must record the hit"
    assert log_q["query"] == "q5 probe query"
    assert int(log_q["rank"]) == 1
    assert int(log_q["used"]) == 1


def test_retrieval_feedback_increments_on_repeat():
    import tempfile
    tmp = Path(tempfile.mkdtemp(prefix="q5_repeat_")) / "fb.db"
    conn = sqlite3.connect(str(tmp))
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    raw_id, point_hit, point_miss, chunk_id = _seed_lineage(conn)
    conn.commit()
    conn.close()

    _connect_rw, store_mod = _feedback_target(tmp)
    from clm_lib.routes_read import _record_retrieval_feedback

    with mock.patch.object(store_mod, "connect", _connect_rw):
        for _ in range(3):
            _record_retrieval_feedback(
                [{"id": chunk_id, "rank": 1, "used": False}],
                "q5 repeat",
            )

    conn2 = sqlite3.connect(str(tmp))
    row = conn2.execute(
        "SELECT retrieval_hits FROM distilled_points WHERE id=?", (point_hit,)
    ).fetchone()
    log_rows = int(conn2.execute(
        "SELECT COUNT(*) FROM retrieval_log WHERE point_id=?", (point_hit,)
    ).fetchone()[0])
    conn2.close()
    assert int(row[0]) == 3, f"expected 3, got {row[0]}"
    assert log_rows == 3


def test_retrieval_feedback_swallows_logging_failure():
    import tempfile
    tmp = Path(tempfile.mkdtemp(prefix="q5_swall_")) / "fb.db"
    conn = sqlite3.connect(str(tmp))
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    raw_id, point_hit, point_miss, chunk_id = _seed_lineage(conn)
    conn.commit()
    conn.close()

    _connect_rw, store_mod = _feedback_target(tmp)
    from clm_lib.routes_read import _record_retrieval_feedback

    class _Boom:
        def __init__(self, *_a, **_k):
            raise RuntimeError("simulated logging failure")
        def __enter__(self): raise RuntimeError("simulated")
        def __exit__(self, *a): return False

    with mock.patch.object(store_mod, "connect", _Boom):
        # MUST NOT raise
        _record_retrieval_feedback(
            [{"id": chunk_id, "rank": 1, "used": True}],
            "q5 swallow",
        )

    conn2 = sqlite3.connect(str(tmp))
    row = conn2.execute(
        "SELECT retrieval_hits FROM distilled_points WHERE id=?", (point_hit,)
    ).fetchone()
    conn2.close()
    assert int(row[0]) == 0, "logging failure must not silently bump hits"


def test_retrieval_feedback_empty_hits_is_noop():
    from clm_lib.routes_read import _record_retrieval_feedback
    # No DB needed; empty hits short-circuit before any IO.
    _record_retrieval_feedback([], "no hits")
    _record_retrieval_feedback(None, "no hits")  # type: ignore[arg-type]


def test_feedback_busy_timeout_ms_clamps(monkeypatch):
    from clm_lib.routes_read import _feedback_busy_timeout_ms
    monkeypatch.delenv("CLM_FEEDBACK_BUSY_MS", raising=False)
    assert _feedback_busy_timeout_ms() == 1500
    monkeypatch.setenv("CLM_FEEDBACK_BUSY_MS", "50")
    assert _feedback_busy_timeout_ms() == 200
    monkeypatch.setenv("CLM_FEEDBACK_BUSY_MS", "99999")
    assert _feedback_busy_timeout_ms() == 8000
    monkeypatch.setenv("CLM_FEEDBACK_BUSY_MS", "nope")
    assert _feedback_busy_timeout_ms() == 1500


def test_schedule_retrieval_feedback_does_not_block():
    import time
    from clm_lib import store as store_mod
    from clm_lib.routes_read import _schedule_retrieval_feedback

    def _slow():
        time.sleep(2.0)
        raise RuntimeError("should stay off request thread")

    with mock.patch.object(store_mod, "connect", _slow):
        t0 = time.perf_counter()
        _schedule_retrieval_feedback([{"id": 1, "rank": 1}], "sched")
        elapsed = time.perf_counter() - t0
    assert elapsed < 0.5, f"schedule blocked {elapsed:.3f}s"


def test_record_retrieval_feedback_busy_is_fail_open():
    from clm_lib import store as store_mod
    from clm_lib.routes_read import _record_retrieval_feedback

    def _busy():
        raise sqlite3.OperationalError("database is locked")

    with mock.patch.object(store_mod, "connect", _busy):
        _record_retrieval_feedback([{"id": 1, "rank": 1}], "busy")


if __name__ == "__main__":
    test_retrieval_feedback_empty_hits_is_noop()
    test_retrieval_feedback_increments_hits_and_logs()
    test_retrieval_feedback_increments_on_repeat()
    test_retrieval_feedback_swallows_logging_failure()
    print("OK Q-5 feedback tests")
