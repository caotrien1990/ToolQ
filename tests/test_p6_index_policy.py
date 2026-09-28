"""P6 2026-09-28: one index policy for the distill producer, the backfill and the gauge.

RC-C (2026-09-03) made a fresh point an honest `pending`; the index gate still
admitted `ok` only and nothing promotes pending -> ok, so 117681 servable points
had no rag_chunk (7d RAG coverage 0.49 %) while the gauge, counting `ok` only,
reported 1.0. Each consumer carried its own copy of the rule; these tests pin
all three to clm_lib.schema.point_is_indexable. In-memory DBs only.
"""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))
import clm_distill_rag_coverage as coverage  # noqa: E402
import clm_librarian_distill as distill  # noqa: E402
import clm_rag_chunks_reconcile as reconcile  # noqa: E402
from clm_lib import schema  # noqa: E402

VERIFY = [None, "", "ok", "pending", "metadata_reviewed", "needs_adjudication",
          "suspect", "rejected", "quarantine"]
QWEN = [None, "ok", "rejected", "quarantine"]
INDEXED = ["ok", "pending", "metadata_reviewed", "needs_adjudication"]


def test_predicate_is_servable_minus_the_suspect_hold():
    for v in VERIFY:
        for q in QWEN:
            servable = v not in ("rejected", "quarantine") and q not in ("rejected", "quarantine")
            assert schema.point_is_indexable(v, q) == (servable and v != "suspect"), (v, q)


def test_sql_twin_selects_exactly_the_predicate_rows():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, verify_status TEXT,"
                 " qwen_verify_status TEXT)")
    rows = [(v, q) for v in VERIFY for q in QWEN]
    conn.executemany("INSERT INTO distilled_points(id, verify_status, qwen_verify_status)"
                     " VALUES(?,?,?)", [(i + 1, v, q) for i, (v, q) in enumerate(rows)])
    clause = schema.indexable_point_sql(["verify_status", "qwen_verify_status"])
    got = {r[0] for r in conn.execute("SELECT id FROM distilled_points dp WHERE 1=1" + clause)}
    want = {i + 1 for i, (v, q) in enumerate(rows) if schema.point_is_indexable(v, q)}
    assert got == want
    assert len(want) == 12  # 6 live verify values x 2 live qwen values
    conn.close()


def _db():
    conn = sqlite3.connect(":memory:")
    distill.init_db(conn)
    assert distill.has_qwen_gate_columns(conn)
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,source_path,user_prompt,"
        "assistant_response,status,content_hash,created_at) "
        "VALUES(1,'claude','s','notes.md','question','Need verified records.','captured','h','now')"
    )
    return conn


def _turn():
    return distill.RawTurn(1, "claude", "s", "p", "notes.md", 1, 1, "", "question",
                           "Need verified records.")


def _point(text):
    return distill.Point(subject="s", subtopic="t", point=text, confidence=0.72,
                         evidence_snippet="e", tags=["s"], token_estimate=4)


def _add(conn, text, verify, qwen=None, *, chunk=False):
    turn, point = _turn(), _point(text)
    pid = distill.insert_point(conn, turn, point)
    assert pid
    conn.execute("UPDATE distilled_points SET verify_status=?, qwen_verify_status=? WHERE id=?",
                 (verify, qwen, pid))
    if chunk:
        assert distill.index_chunk(conn, turn, pid, point)
    return pid, turn, point


def _chunks(conn, pid):
    live = conn.execute("SELECT COUNT(*) FROM rag_chunks WHERE point_id=?", (pid,)).fetchone()[0]
    fts = conn.execute("SELECT COUNT(*) FROM rag_chunks_fts WHERE rowid IN"
                       " (SELECT id FROM rag_chunks WHERE point_id=?)", (pid,)).fetchone()[0]
    flag, status = conn.execute("SELECT rag_indexed, verify_status FROM distilled_points"
                                " WHERE id=?", (pid,)).fetchone()
    return live, fts, flag, status


@pytest.mark.parametrize("status", INDEXED)
def test_index_chunk_indexes_every_live_status_without_relabeling(status):
    conn = _db()
    pid, turn, point = _add(conn, f"point {status}", status)
    assert distill.index_chunk(conn, turn, pid, point) is True
    assert _chunks(conn, pid) == (1, 1, 1, status)  # chunk + FTS + flag; the label stays honest
    conn.close()


def test_index_chunk_holds_suspect_without_a_failure():
    conn = _db()
    pid, turn, point = _add(conn, "point suspect", "suspect")
    assert distill.index_chunk(conn, turn, pid, point) is True  # held, not a transient failure
    assert _chunks(conn, pid) == (0, 0, 0, "suspect")
    conn.close()


@pytest.mark.parametrize("verify,qwen", [("rejected", None), ("quarantine", None),
                                         ("pending", "rejected"), ("pending", "quarantine")])
def test_index_chunk_refuses_non_servable(verify, qwen):
    conn = _db()
    pid, turn, point = _add(conn, f"point {verify} {qwen}", verify, qwen)
    assert distill.index_chunk(conn, turn, pid, point) is False
    assert _chunks(conn, pid)[:3] == (0, 0, 0)
    conn.close()


def test_coverage_gauge_counts_what_the_producer_indexes():
    conn = _db()
    _add(conn, "p ok", "ok", chunk=True)
    _add(conn, "p pending", "pending")
    _add(conn, "p suspect", "suspect")
    _add(conn, "p rejected", "rejected")
    _add(conn, "p qwen quarantine", "pending", "quarantine")
    conn.row_factory = sqlite3.Row  # the gauge reads rows by name (connect_readonly sets it)
    cov = coverage.coverage_report(conn)["coverage"]
    got = {k: cov[k] for k in ("eligible_distilled_points", "with_rag_chunk",
                               "missing_rag_chunk", "coverage_ratio")}
    assert got == {"eligible_distilled_points": 2, "with_rag_chunk": 1,
                   "missing_rag_chunk": 1, "coverage_ratio": 0.5}
    conn.close()


def test_reconcile_backfills_only_indexable_points():
    conn = _db()
    ids = {name: _add(conn, f"r {name}", verify, qwen)[0] for name, verify, qwen in [
        ("pending", "pending", None), ("metadata_reviewed", "metadata_reviewed", None),
        ("suspect", "suspect", None), ("rejected", "rejected", None),
        ("quarantine", "quarantine", None), ("qwen_rejected", "pending", "rejected"),
    ]}
    buckets = {c.dp_id: c.bucket for c in reconcile.discover_candidates(conn)}
    assert buckets == {
        ids["pending"]: "legit_never_indexed", ids["metadata_reviewed"]: "legit_never_indexed",
        ids["suspect"]: "excluded", ids["rejected"]: "excluded",
        ids["quarantine"]: "excluded", ids["qwen_rejected"]: "excluded",
    }
    conn.close()
