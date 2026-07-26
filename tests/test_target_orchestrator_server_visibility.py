"""C2 regression: large-file target raw_turns MUST produce visible rag_chunks and FTS hits.

Symptom that motivated this test: a worker reported "raw_turn exists for
D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/8. ToolA/project-orchestrator/orchestrator_server.py
but zero corresponding rag_chunks / no search visibility". That claim was investigated
end-to-end (see worker_output/TOOLQ_RAG_DESYNC_REPAIR_20260726.md) and the actual root
cause was a gatekeeper-driven `result=no` from /pre_search, not a missing rag_chunks row.

This test pins the three measurable invariants of the healthy state so any future
regression is caught at the DB layer (no ToolQ restart required, no side effects):

  1. raw_turns row count for the target file > 0
  2. rag_chunks row count for the target file > 0
  3. Every live rag_chunks row for the target has a non-NULL point_id AND raw_turn_id
     AND its raw_turn is also live.
  4. FTS query (rag_chunks_fts MATCH '<target-specific symbol>') returns at least one
     live rag_chunks row whose source_path points at the target.

A failure here means the distill/index pipeline genuinely broke the file
(e.g. partial distill, FK drop, FTS desync). Pass means the "desync" was
operator-side (gatekeeper, stale UI, query phrasing) — escalate to the
gatekeeper/diagnose path, NOT a re-distill.
"""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
# Live librarian DB (read-only); same path the running clm_librarian_api uses.
LIBRARIAN_DB = ROOT / "librarian.db"

# Hard-coded target — the file from TOOLQ_RAG_DESYNC_REPAIR_20260726.
TARGET = (
    r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA"
    r"\project-orchestrator\orchestrator_server.py"
)

# A symbol that MUST appear in the indexed chunks if the file's head section
# was distilled. Chosen because it is part of the orchestrator instance-lock
# contract and exists near the boot of the file.
TARGET_SYMBOL = "acquire_instance_lock"


def _connect() -> sqlite3.Connection:
    if not LIBRARIAN_DB.exists():
        # If the live DB is missing the suite cannot certify the contract;
        # surface that loudly instead of silently passing.
        raise AssertionError(
            f"librarian.db not found at {LIBRARIAN_DB}; "
            "regression test requires the live ToolQ DB to be present."
        )
    # Read-only URI so a buggy assertion cannot mutate the DB.
    uri = f"file:{LIBRARIAN_DB}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _count(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> int:
    return int(conn.execute(sql, params).fetchone()[0])


def test_target_raw_turns_present():
    conn = _connect()
    try:
        n = _count(
            conn,
            "SELECT count(*) FROM raw_turns "
            "WHERE source_path = ? AND deleted_at IS NULL",
            (TARGET,),
        )
    finally:
        conn.close()
    assert n > 0, (
        f"No live raw_turns row for {TARGET}. "
        "If this fails after a re-distill, the file watcher has stopped "
        "capturing the target or capture.filter has excluded it."
    )


def test_target_rag_chunks_present():
    conn = _connect()
    try:
        n = _count(
            conn,
            "SELECT count(*) FROM rag_chunks "
            "WHERE source_path = ? AND deleted_at IS NULL",
            (TARGET,),
        )
    finally:
        conn.close()
    assert n > 0, (
        f"No live rag_chunks for {TARGET}. "
        "Acceptance criterion (rag_chunks count > 0 for target) is violated. "
        "Re-run the folder watcher / distill and inspect the distill run logs."
    )


def test_target_rag_chunks_have_valid_links():
    conn = _connect()
    try:
        orphans = _count(
            conn,
            "SELECT count(*) FROM rag_chunks rc "
            "WHERE rc.source_path = ? AND rc.deleted_at IS NULL "
            "  AND (rc.point_id IS NULL OR rc.raw_turn_id IS NULL "
            "       OR NOT EXISTS (SELECT 1 FROM raw_turns rt "
            "                       WHERE rt.id = rc.raw_turn_id "
            "                         AND rt.deleted_at IS NULL))",
            (TARGET,),
        )
    finally:
        conn.close()
    assert orphans == 0, (
        f"Found {orphans} rag_chunks for {TARGET} with NULL or dead FK. "
        "Distill pipeline dropped a link — escalate, do NOT re-distill blindly."
    )


def test_target_fts_returns_target_symbol():
    conn = _connect()
    try:
        # Sanitize: the FTS5 MATCH parser will choke on a bare '.' or other
        # non-token chars; we just want a known substring that lives in the
        # distilled chunks (the index of `acquire_instance_lock`).
        symbol = TARGET_SYMBOL.replace('"', '""')
        rows = conn.execute(
            "SELECT rc.id, rc.source_path, rc.source_line_start "
            "FROM rag_chunks rc JOIN rag_chunks_fts fts ON fts.rowid = rc.id "
            "WHERE rag_chunks_fts MATCH ? "
            "  AND rc.deleted_at IS NULL "
            "  AND rc.source_path = ? "
            "LIMIT 5",
            (f'"{symbol}"', TARGET),
        ).fetchall()
    finally:
        conn.close()
    assert rows, (
        f"FTS did not return any rag_chunks for {TARGET} on symbol "
        f"{TARGET_SYMBOL!r}. Either the FTS index is stale, the symbol was "
        "never distilled into a chunk, or the chunk_text was truncated before "
        "FTS indexing. Run a targeted re-distill for this source_path and "
        "verify the FTS sync step."
    )
    # Every result must actually reference the target.
    for r in rows:
        assert r["source_path"] == TARGET, (
            f"FTS returned a hit whose source_path={r['source_path']!r} is "
            f"not the target {TARGET!r}."
        )
        assert r["source_line_start"] is not None and r["source_line_start"] > 0


if __name__ == "__main__":
    # Allow `python -m tests.test_target_orchestrator_server_visibility` for
    # ops-grade smoke check from the toolq root.
    failures = []
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
            except AssertionError as exc:
                failures.append(f"{name}: {exc}")
            except Exception as exc:  # noqa: BLE001
                failures.append(f"{name}: {type(exc).__name__}: {exc}")
    if failures:
        print("FAIL")
        for f in failures:
            print(" -", f)
        sys.exit(1)
    print("OK — target orchestrator_server.py desync invariants hold")