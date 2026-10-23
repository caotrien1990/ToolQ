"""WHY: snapshot BLOB loading must avoid repeated ancestor-table disk lookups."""
import sqlite3

import pytest

from test_exact_snapshot_lifecycle import corpus, _wait  # noqa: F401
from clm_lib import semantic_snapshot as snapshots
import clm_semantic_embed as sem


def test_snapshot_blob_reads_do_not_join_wide_ancestor_tables(corpus, monkeypatch):
    manager = snapshots.SnapshotManager()
    original = manager._connect
    queries = []
    def connect(path):
        conn = original(path)
        conn.set_trace_callback(queries.append)
        return conn
    monkeypatch.setattr(manager, "_connect", connect)
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, sem.MODEL_VERSION).close()
        _wait(manager)
        assert manager.ready is not None, manager.status
        blob_queries = [q for q in queries if "SELECT" in q.upper() and "vcs.embedding" in q]
        assert blob_queries
        assert all("JOIN " not in q.upper() for q in blob_queries)
    finally:
        manager.close()


def test_membership_matches_exact_predicate_including_missing_ancestors(corpus):
    from clm_lib.semantic_snapshot_scan import prepare_membership, snapshot_cursor
    template = corpus.execute("SELECT embedding FROM vector_chunks_semantic").fetchone()[0]
    for i in range(2, 14):
        corpus.execute("INSERT INTO raw_turns(id,writer,session_id,source_path,content_hash,created_at) "
                       "VALUES(?,'x','s','p',?,'now')", (i, str(i)))
        corpus.execute("INSERT INTO distilled_points(id,raw_turn_id,point,created_at) VALUES(?,?,?,'now')",
                       (i, i, str(i)))
        corpus.execute("INSERT INTO rag_chunks(id,point_id,raw_turn_id,created_at) VALUES(?,?,?,'now')",
                       (i, i, i))
        corpus.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,model_version,created_at) "
                       "VALUES(?,?,?,'bge-m3-q8','now')", (i, i, template))
    for table, i in (("raw_turns", 2), ("distilled_points", 3), ("rag_chunks", 4),
                     ("vector_chunks_semantic", 5)):
        corpus.execute(f"UPDATE {table} SET deleted_at='gone' WHERE id=?", (i,))
    corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=6")
    corpus.execute("UPDATE distilled_points SET qwen_verify_status='rejected' WHERE id=7")
    corpus.execute("UPDATE rag_chunks SET raw_turn_id=999 WHERE id=8")
    corpus.execute("UPDATE vector_chunks_semantic SET point_id=999 WHERE chunk_id=9")
    corpus.execute("UPDATE vector_chunks_semantic SET chunk_id=999 WHERE chunk_id=10")
    corpus.execute("UPDATE vector_chunks_semantic SET model_version='other' WHERE chunk_id=11")
    corpus.execute("UPDATE distilled_points SET verify_status='suspect' WHERE id=12")
    corpus.commit()
    expected = {r["chunk_id"] for r in sem._live_semantic_cursor(corpus, sem.MODEL_VERSION)}
    calls, budgets = [], []
    membership = prepare_membership(corpus, lambda: calls.append(True), budgets.append)
    assert membership is not None and budgets and calls
    actual, last = set(), None
    while True:
        cursor = snapshot_cursor(corpus, sem.MODEL_VERSION, last)
        batch = cursor.fetchmany(512)
        cursor.close()
        if not batch:
            break
        last = batch[-1]["snapshot_id"]
        actual.update(r["chunk_id"] for r in batch
                      if r["chunk_id"] in membership[0] and r["point_id"] in membership[1])
    assert actual == expected == {1, 12, 13}, "F4, not indexability, defines serving"


def test_membership_reserves_before_allocation_and_closes_cursor_on_cancel(corpus):
    from clm_lib.semantic_snapshot_scan import prepare_membership
    def reject(_):
        raise MemoryError("membership_budget")
    with pytest.raises(MemoryError, match="membership_budget"):
        prepare_membership(corpus, lambda: None, reject)
    calls = []
    def cancel():
        calls.append(True)
        if len(calls) >= 4:
            raise InterruptedError("revision_changed")
    with pytest.raises(InterruptedError):
        prepare_membership(corpus, cancel, lambda _: None)
    assert not corpus.in_transaction
    # A second connection can take the writer lock: no SELECT cursor leaked.
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    other = sqlite3.connect(path, timeout=0)
    try:
        other.execute("BEGIN EXCLUSIVE")
        other.rollback()
    finally:
        other.close()


def test_membership_budget_counts_matrix_even_before_pages_become_resident(corpus, monkeypatch):
    from types import SimpleNamespace
    import psutil
    # Shared mappings are lazily committed: available RAM may not yet include
    # the matrix. Metadata admission must still budget matrix + scratch + sets.
    size = snapshots._ROW_BYTES
    scratch = 1024 * 16 + 64 + 4096
    metadata = 128 * 4
    available = (size + scratch + metadata - 1) / .7
    monkeypatch.setattr(psutil, "virtual_memory", lambda: SimpleNamespace(available=available))
    manager = snapshots.SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, sem.MODEL_VERSION).close()
        _wait(manager)
        assert manager.ready is None
        assert "membership_memory_budget" in manager.last_error
        assert manager.building_bytes == 0
    finally:
        manager.close()
