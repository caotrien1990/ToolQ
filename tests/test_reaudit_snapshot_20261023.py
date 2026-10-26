"""WHY: a rebuild must preserve provenance, completeness and recoverability."""
from __future__ import annotations

import pytest

from test_exact_snapshot_lifecycle import _wait, corpus, owner  # noqa: F401
from clm_lib import semantic_snapshot as snapshots
from clm_lib.semantic_epoch import ensure_epoch, read_token

MODEL = "bge-m3-q8"


def test_text_rewrite_invalidates_vector_and_requeues_atomically(corpus):
    from clm_semantic_embed import select_pending
    before = read_token(corpus)
    corpus.execute("UPDATE rag_chunks SET chunk_text='rewritten' WHERE id=1")
    assert read_token(corpus) != before
    assert corpus.execute("SELECT deleted_reason FROM vector_chunks_semantic").fetchone()[0] == "chunk_text_changed"
    assert [r["chunk_id"] for r in select_pending(corpus)] == [1]
    corpus.rollback()
    assert read_token(corpus) == before
    assert select_pending(corpus) == []
    corpus.execute("UPDATE rag_chunks SET chunk_text=chunk_text WHERE id=1")
    corpus.commit()
    assert read_token(corpus) == before, "no-op writes must not invalidate a good vector"


def test_epoch_upgrade_adds_content_contract_without_replacing_foreign_ddl(corpus):
    corpus.execute("DROP TRIGGER IF EXISTS semantic_epoch_rag_text_update")
    corpus.commit()
    ensure_epoch(corpus)
    corpus.commit()
    corpus.execute("UPDATE rag_chunks SET chunk_text='new' WHERE id=1")
    assert corpus.execute("SELECT deleted_at FROM vector_chunks_semantic").fetchone()[0] is not None


def test_failed_rebuild_retains_last_good_without_serving_stale(corpus, owner, monkeypatch):
    manager, path = owner
    old = manager.ready
    corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
    corpus.commit()
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_MAX_BYTES", "1")
    manager.offer(path, MODEL).close()
    _wait(manager)
    assert manager.ready is old, "retirement belongs to successful publish, not build start"
    lease = manager.offer(path, MODEL)
    try:
        monkeypatch.setattr(snapshots, "_OFFER", lease.payload)
        diag = {}
        assert snapshots.score_offer(corpus, MODEL, "q", 1, None, None, None, diag) is None
        assert "snapshot_stale" in diag["snapshot_fallback"], "retention never authorizes stale scores"
    finally:
        lease.close()


@pytest.mark.parametrize("reason", ["revision_changed", "schema_unavailable"])
def test_expected_abort_does_not_spend_failure_budget(corpus, monkeypatch, reason):
    manager = snapshots.SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    original = manager._connect
    def interrupted(path):
        raise InterruptedError(reason)
    monkeypatch.setattr(manager, "_connect", interrupted)
    try:
        for _ in range(12):
            manager.retry_after = 0
            manager.offer(path, MODEL).close()
            _wait(manager)
        assert manager.failures == 0
        assert manager.build_attempts == 0
        assert reason in manager.status
        monkeypatch.setattr(manager, "_connect", original)
        manager.retry_after = 0
        manager.offer(path, MODEL).close()
        _wait(manager)
        assert manager.ready is not None
    finally:
        manager.close()


def test_transient_fault_can_recover_after_ten_failures(corpus, monkeypatch):
    manager = snapshots.SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    original = manager._connect
    def failed(path):
        raise OSError("temporarily_unavailable")
    monkeypatch.setattr(manager, "_connect", failed)
    try:
        for _ in range(11):
            manager.retry_after = 0
            manager.offer(path, MODEL).close()
            _wait(manager)
        monkeypatch.setattr(manager, "_connect", original)
        manager.retry_after = 0
        manager.offer(path, MODEL).close()
        _wait(manager)
        assert manager.ready is not None, "a process restart cannot be the only recovery"
    finally:
        manager.close()


@pytest.mark.parametrize("blob", [b"short", bytes(4096)], ids=["short", "zero_norm"])
def test_nonempty_unusable_corpus_cannot_publish_authoritative_empty(corpus, monkeypatch, blob):
    corpus.execute("UPDATE vector_chunks_semantic SET embedding=?", (blob,))
    corpus.commit()
    manager = snapshots.SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, MODEL).close()
        _wait(manager)
        assert manager.ready is None
        assert "invalid_vectors" in manager.status
    finally:
        manager.close()


def test_tombstones_do_not_consume_live_row_budget(corpus, monkeypatch):
    corpus.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at,deleted_at) "
                   "VALUES(99,1,zeroblob(4096),1024,?,'now','gone')", (MODEL,))
    corpus.commit()
    monkeypatch.setenv("CLM_SEM_MATRIX_MAX_ROWS", "1")
    manager = snapshots.SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, MODEL).close()
        _wait(manager)
        assert manager.ready is not None, manager.status
        assert manager.ready.count == 1
    finally:
        manager.close()


def test_short_scan_is_not_a_complete_snapshot(corpus, monkeypatch):
    from clm_lib import semantic_snapshot_scan as scan
    monkeypatch.setattr(scan, "snapshot_cursor",
                        lambda conn, *a: conn.execute("SELECT 1 WHERE 0"))
    manager = snapshots.SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, MODEL).close()
        _wait(manager)
        assert manager.ready is None
        assert "snapshot_count_changed" in manager.status
    finally:
        manager.close()


@pytest.mark.parametrize("state", ["cold", "ready", "stale", "contract_missing"])
def test_health_reports_current_snapshot_not_just_numpy(corpus, owner, monkeypatch, state):
    import sqlite3
    from clm_lib import routes_read as rr
    manager, path = owner
    if state == "cold":
        manager = snapshots.SnapshotManager()
    elif state == "stale":
        corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
        corpus.commit()
    elif state == "contract_missing":
        corpus.execute("DROP TRIGGER semantic_epoch_raw_turns_update")
        corpus.commit()
    monkeypatch.setattr(snapshots, "OWNER", manager)
    monkeypatch.setattr(rr, "connect_readonly", lambda: sqlite3.connect(path), raising=False)
    try:
        result = rr.semantic_capability()
        assert result["semantic_ready"] is (state == "ready")
        assert result["semantic_available"] is True
        assert result["semantic_snapshot"]["current"] is (state == "ready")
    finally:
        if state == "cold":
            manager.close()
