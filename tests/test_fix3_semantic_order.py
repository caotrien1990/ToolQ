"""WHY: exact semantic ties need a stable stream; tombstones are not read payload."""
import sqlite3
import time

import numpy as np
import pytest


@pytest.fixture
def semantic():
    import clm_semantic_embed as sem
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, deleted_at TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT);
        CREATE TABLE vector_chunks_semantic(
            id INTEGER PRIMARY KEY, chunk_id INTEGER, point_id INTEGER, embedding BLOB,
            model_version TEXT, deleted_at TEXT);
    """)
    vec = np.zeros(sem.DIM, dtype=np.float32)
    vec[-1] = 1.
    for i in range(1, 5):
        conn.execute("INSERT INTO raw_turns VALUES(?,NULL)", (i,))
        conn.execute("INSERT INTO distilled_points VALUES(?,NULL)", (i,))
        conn.execute("INSERT INTO rag_chunks VALUES(?,?,NULL)", (i, i))
        conn.execute("INSERT INTO vector_chunks_semantic VALUES(?,?,?,?,?,NULL)",
                     (i, i, i, vec.tobytes(), sem.MODEL_VERSION))
    yield sem, conn, vec
    conn.close()


def test_stream_ties_do_not_change_when_sqlite_scan_reverses(semantic, monkeypatch):
    sem, conn, vec = semantic
    monkeypatch.setattr(sem, "embed_text", lambda *a: vec)
    conn.execute("UPDATE vector_chunks_semantic SET deleted_at='gone' WHERE id=2")
    results = []
    for reverse in (0, 1):
        conn.execute(f"PRAGMA reverse_unordered_selects={reverse}")
        diag = {}
        result = sem._stream_semantic_search(
            conn, "same query", 2, "no model", sem.MODEL_VERSION,
            time.monotonic() + 20, diag)
        assert diag["complete"] is True
        results.append([h["id"] for h in result])
    assert results == [[1, 3], [1, 3]], "equal scores must not inherit the SQLite plan"


def test_cold_guard_does_not_charge_tombstones(semantic, monkeypatch):
    sem, conn, _ = semantic
    conn.execute("UPDATE vector_chunks_semantic SET deleted_at='gone' WHERE id>1")
    # Slow rate makes even this tiny fixture distinguish live bytes from dead bytes.
    monkeypatch.setenv("CLM_SEM_COLD_READ_MIB_PER_SEC", "0.001")
    sem._guard_cold_semantic_read(conn, sem.MODEL_VERSION, time.monotonic() + 12)


def test_cold_guard_still_rejects_live_payload_larger_than_budget(semantic, monkeypatch):
    sem, conn, _ = semantic
    monkeypatch.setenv("CLM_SEM_COLD_READ_MIB_PER_SEC", "0.001")
    with pytest.raises(TimeoutError, match="semantic_cold_budget"):
        sem._guard_cold_semantic_read(conn, sem.MODEL_VERSION, time.monotonic() + 12)
