"""WHY: exact snapshots must survive worker life without sacrificing committed liveness."""
from __future__ import annotations

import sqlite3

import pytest

from clm_lib.schema import ensure_schema
from test_semantic_ttl_cache_identity import _seed_live_row


@pytest.fixture
def corpus(tmp_path):
    conn = sqlite3.connect(tmp_path / "snapshot.db")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    _seed_live_row(conn, "snapshot")
    yield conn
    conn.close()


def test_epoch_ignores_telemetry_but_tracks_raw_sql_and_rollback(corpus):
    from clm_lib.semantic_epoch import read_token
    first = read_token(corpus)
    assert first is not None
    corpus.execute("INSERT INTO retrieval_log(point_id,query,ts) VALUES(1,'q','now')")
    corpus.execute("UPDATE distilled_points SET retrieval_hits=retrieval_hits+1 WHERE id=1")
    corpus.commit()
    assert read_token(corpus) == first, "query logging cannot trigger a corpus BLOB reload"
    corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
    assert read_token(corpus) != first
    corpus.rollback()
    assert read_token(corpus) == first, "epoch must roll back in the same writer transaction"
    corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
    corpus.commit()
    assert read_token(corpus) != first


@pytest.mark.parametrize("table", ["raw_turns", "distilled_points", "rag_chunks", "vector_chunks_semantic"])
def test_epoch_tracks_tombstone_revive_and_delete(corpus, table):
    from clm_lib.semantic_epoch import read_token
    previous = read_token(corpus)
    for sql in (f"UPDATE {table} SET deleted_at='gone' WHERE id=1",
                f"UPDATE {table} SET deleted_at=NULL WHERE id=1",
                f"DELETE FROM {table} WHERE id=1"):
        corpus.execute(sql)
        corpus.commit()
        current = read_token(corpus)
        assert current is not None and current != previous
        previous = current


def test_missing_trigger_fails_closed(corpus):
    from clm_lib.semantic_epoch import read_token
    assert read_token(corpus) is not None
    corpus.execute("DROP TRIGGER semantic_epoch_raw_turns_update")
    corpus.commit()
    assert read_token(corpus) is None


def _wait(manager):
    worker = manager.thread
    if worker is not None:
        worker.join(10)
        assert not worker.is_alive(), "tiny fixture must not leave a loader running"


@pytest.fixture
def owner(corpus, monkeypatch):
    from clm_lib.semantic_snapshot import SnapshotManager
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_ENABLED", "1")
    # Epoch/lease tests refresh immediately; probe cadence has a dedicated test.
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_PROBE_SEC", "0")
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_MAX_BYTES", str(16 * 1024**2))
    manager = SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    lease = manager.offer(path, "bge-m3-q8")
    lease.close()
    _wait(manager)
    assert manager.ready is not None, manager.status
    yield manager, path
    manager.close()


def test_ready_exact_ignores_ttl_and_worker_lifetime(corpus, owner, monkeypatch):
    import numpy as np
    import clm_semantic_embed as sem
    from clm_lib import semantic_snapshot as snapshots
    manager, path = owner
    monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "0")
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, 1024, 1023)[0])
    lease = manager.offer(path, "bge-m3-q8")
    try:
        monkeypatch.setattr(snapshots, "_OFFER", lease.payload)
        monkeypatch.setattr(sem, "_guard_cold_semantic_read",
                            lambda *a: pytest.fail("ready exact must bypass cold BLOB admission"))
        diagnostics = {}
        hits = sem.semantic_search(corpus, "q", 5, cold_deadline=1., diagnostics=diagnostics)
        assert [h["id"] for h in hits] == [1]
        assert hits[0]["score"] == 1.
        assert diagnostics["path"] == "exact_snapshot"
        assert diagnostics["rows_read"] == 0
        _wait(manager)
        assert manager.loads == 1
    finally:
        lease.close()


def test_stale_snapshot_never_serves_quarantine(corpus, owner, monkeypatch):
    import clm_semantic_embed as sem
    from clm_lib import semantic_snapshot as snapshots
    manager, path = owner
    lease = manager.offer(path, "bge-m3-q8")
    _wait(manager)
    corpus.execute("UPDATE distilled_points SET qwen_verify_status='quarantine' WHERE id=1")
    corpus.commit()
    try:
        monkeypatch.setattr(snapshots, "_OFFER", lease.payload)
        diagnostics = {}
        assert sem.semantic_search(corpus, "q", diagnostics=diagnostics) == []
        assert "snapshot_stale" in diagnostics["snapshot_fallback"]
    finally:
        lease.close()


def test_epoch_detects_same_length_embedding_and_orphan_revival(corpus):
    from clm_lib.semantic_epoch import read_token
    token = read_token(corpus)
    corpus.execute("UPDATE vector_chunks_semantic SET embedding=zeroblob(4096)")
    corpus.commit()
    assert read_token(corpus) != token
    corpus.execute("DELETE FROM raw_turns WHERE id=1")
    corpus.commit()
    token = read_token(corpus)
    corpus.execute("INSERT INTO raw_turns(id,writer,session_id,source_path,content_hash,created_at) "
                   "VALUES(1,'x','s','p','revived','now')")
    corpus.commit()
    assert read_token(corpus) != token, "reviving a missing ancestor can make orphan vectors live"


def test_unreferenced_capture_does_not_invalidate(corpus):
    from clm_lib.semantic_epoch import read_token
    token = read_token(corpus)
    corpus.execute("INSERT INTO raw_turns(writer,session_id,source_path,content_hash,created_at) "
                   "VALUES('x','new','p','unrelated','now')")
    corpus.commit()
    assert read_token(corpus) == token


def test_single_flight_and_memory_rejection(corpus, monkeypatch):
    import threading
    from clm_lib.semantic_snapshot import SnapshotManager
    manager = SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_MAX_BYTES", "1")
    entered, release = threading.Event(), threading.Event()
    real_connect = manager._connect
    calls = []
    def slow_connect(path):
        calls.append(path)
        entered.set()
        assert release.wait(5)
        return real_connect(path)
    monkeypatch.setattr(manager, "_connect", slow_connect)
    try:
        manager.offer(path, "bge-m3-q8").close()
        assert entered.wait(3)
        for _ in range(5):
            manager.offer(path, "bge-m3-q8").close()
        assert len(calls) == 1, "one loader across all request threads"
        release.set()
        _wait(manager)
        assert manager.ready is None
        assert "memory_budget" in manager.status
        assert manager.building_bytes == 0
    finally:
        release.set()
        manager.close()


def test_revision_change_during_build_prevents_publication(corpus, monkeypatch):
    from clm_lib.semantic_snapshot import SnapshotManager
    manager = SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    real_connect = manager._connect
    calls = []
    def changing_connect(path):
        calls.append(path)
        if len(calls) == 2:
            with sqlite3.connect(path) as writer:
                writer.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
        return real_connect(path)
    monkeypatch.setattr(manager, "_connect", changing_connect)
    try:
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        assert manager.ready is None
        assert "revision_changed" in manager.status
    finally:
        manager.close()


def test_retired_mapping_waits_for_inflight_lease(corpus, owner):
    from multiprocessing.shared_memory import SharedMemory
    manager, path = owner
    old = manager.offer(path, "bge-m3-q8")
    _wait(manager)
    old_name = old.payload["ready"]["name"]
    corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
    corpus.commit()
    manager.offer(path, "bge-m3-q8").close()
    _wait(manager)
    assert manager.ready is not None and manager.ready.count == 0, manager.status
    assert manager.loads == 2
    probe = SharedMemory(name=old_name)
    probe.close()
    old.close()
    with pytest.raises(FileNotFoundError):
        SharedMemory(name=old_name)


def test_embedding_time_commit_is_revalidated(corpus, owner, monkeypatch):
    import numpy as np
    import clm_semantic_embed as sem
    from clm_lib import semantic_snapshot as snapshots
    manager, path = owner
    lease = manager.offer(path, "bge-m3-q8")
    _wait(manager)
    def embed(*a):
        corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
        corpus.commit()
        return np.eye(1, 1024, 1023)[0]
    monkeypatch.setattr(sem, "embed_text", embed)
    try:
        monkeypatch.setattr(snapshots, "_OFFER", lease.payload)
        diagnostics = {}
        assert sem.semantic_search(corpus, "q", diagnostics=diagnostics) == []
        assert "snapshot_changed_during_embedding" in diagnostics["snapshot_fallback"]
    finally:
        lease.close()


def test_worker_reap_does_not_destroy_api_snapshot(corpus, owner, monkeypatch, tmp_path):
    from clm_lib import semantic_snapshot as snapshots, retrieval_deadline as wall
    manager, path = owner
    monkeypatch.setattr(snapshots, "OWNER", manager)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setenv("CLM_LIBRARIAN_DB", path)
    route = tmp_path / "snapshot_route.py"
    route.write_text(
        "import sqlite3, time, numpy as np\n"
        "import clm_semantic_embed as sem\n"
        "def handle_query(body):\n"
        "    if body.get('slow'): time.sleep(5)\n"
        "    sem.embed_text=lambda *a: np.eye(1,1024,1023)[0]\n"
        "    with sqlite3.connect(body['db']) as conn:\n"
        "        conn.row_factory=sqlite3.Row\n"
        "        diag={}\n"
        "        hits=sem.semantic_search(conn,'q',diagnostics=diag)\n"
        "    return {'ok':True,'hits':hits,'semantic_diagnostics':diag}\n", encoding="utf-8")
    wall.close_idle_workers()
    try:
        first = wall.execute_route(str(route), "handle_query", {"db": path}, 5.,
                                   reuse_worker=True, snapshot_db=path)
        assert first["semantic_diagnostics"]["path"] == "exact_snapshot", first
        timeout = wall.execute_route(str(route), "handle_query", {"db": path, "slow": True}, 1.,
                                     reuse_worker=True, snapshot_db=path)
        assert timeout["retrieval_trace"]["worker_reaped"]
        after = wall.execute_route(str(route), "handle_query", {"db": path}, 5.,
                                   reuse_worker=True, snapshot_db=path)
        assert after["semantic_diagnostics"]["path"] == "exact_snapshot", after
        assert after["retrieval_trace"]["worker_pid"] != first["retrieval_trace"]["worker_pid"]
        assert manager.loads == 1
    finally:
        wall.close_idle_workers()


@pytest.mark.parametrize("table", ["raw_turns", "distilled_points"])
def test_unique_replace_invalidates_even_when_sqlite_omits_delete_trigger(corpus, table):
    """WHY: REPLACE on a UNIQUE key silently deletes the old ancestor with recursive_triggers=OFF."""
    from clm_lib.semantic_epoch import read_token
    corpus.execute("PRAGMA recursive_triggers=OFF")
    before = read_token(corpus)
    if table == "raw_turns":
        corpus.execute("INSERT OR REPLACE INTO raw_turns(writer,session_id,source_path,content_hash,created_at) "
                       "SELECT writer,session_id,source_path,content_hash,created_at FROM raw_turns WHERE id=1")
    else:
        corpus.execute("INSERT OR REPLACE INTO distilled_points(raw_turn_id,point,created_at) "
                       "SELECT raw_turn_id,point,created_at FROM distilled_points WHERE id=1")
    corpus.commit()
    assert corpus.execute(f"SELECT 1 FROM {table} WHERE id=1").fetchone() is None
    assert read_token(corpus) != before, "a missing ancestor must invalidate the formerly live snapshot"


def test_exact_snapshot_matches_existing_matrix_and_excludes_malformed(corpus, monkeypatch):
    import numpy as np
    import clm_semantic_embed as sem
    from clm_lib import semantic_snapshot as snapshots
    rng = np.random.default_rng(19)
    for cid in range(2, 35):
        corpus.execute("INSERT INTO rag_chunks(id,point_id,raw_turn_id,created_at) VALUES(?,1,1,'now')", (cid,))
        vector = rng.standard_normal(1024).astype(np.float32)
        if cid == 2:
            vector[:] = 0
        if cid == 3:
            vector[0] = np.nan
        blob = vector.tobytes() if cid != 4 else b"short"
        corpus.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
                       "VALUES(?,1,?,1024,'bge-m3-q8','now')", (cid, blob))
    corpus.commit()
    manager = snapshots.SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, sem.MODEL_VERSION).close()
        _wait(manager)
        assert manager.ready is not None, manager.status
        assert manager.ready.count == 31
        lease = manager.offer(path, sem.MODEL_VERSION)
        with_snapshot = lease.payload
        try:
            monkeypatch.setattr(sem, "embed_text", lambda *a: rng.standard_normal(1024).astype(np.float32))
            # Pin identical inputs; compare exact IDs and rounded scores, not timing.
            for _ in range(3):
                q = rng.standard_normal(1024).astype(np.float32)
                monkeypatch.setattr(sem, "embed_text", lambda *a: q)
                monkeypatch.setattr(snapshots, "_OFFER", None)
                expected = sem.semantic_search(corpus, "q", 10)
                monkeypatch.setattr(snapshots, "_OFFER", with_snapshot)
                diag = {}
                actual = sem.semantic_search(corpus, "q", 10, diagnostics=diag)
                assert actual == expected
                assert diag["path"] == "exact_snapshot"
        finally:
            lease.close()
    finally:
        manager.close()


def test_empty_model_snapshot_never_embeds_or_leaks_other_model(corpus, monkeypatch):
    import clm_semantic_embed as sem
    from clm_lib import semantic_snapshot as snapshots
    manager = snapshots.SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, "empty-model").close()
        _wait(manager)
        assert manager.ready is not None and manager.ready.count == 0, manager.status
        lease = manager.offer(path, "empty-model")
        try:
            monkeypatch.setattr(snapshots, "_OFFER", lease.payload)
            monkeypatch.setattr(sem, "embed_text", lambda *a: pytest.fail("empty snapshot needs no model HTTP"))
            diag = {}
            assert sem.semantic_search(corpus, "q", model_version="empty-model", diagnostics=diag) == []
            assert diag["path"] == "exact_snapshot"
        finally:
            lease.close()
    finally:
        manager.close()


def test_snapshot_cannot_cross_database_identity(corpus, owner, monkeypatch, tmp_path):
    import clm_semantic_embed as sem
    from clm_lib import semantic_snapshot as snapshots
    manager, path = owner
    lease = manager.offer(path, sem.MODEL_VERSION)
    other = sqlite3.connect(tmp_path / "other.db")
    other.row_factory = sqlite3.Row
    ensure_schema(other)
    other.commit()
    try:
        monkeypatch.setattr(snapshots, "_OFFER", lease.payload)
        diag = {}
        assert sem.semantic_search(other, "q", diagnostics=diag) == []
        assert "snapshot_stale" in diag["snapshot_fallback"]
    finally:
        lease.close()
        other.close()


def test_telemetry_does_not_reload_ready_snapshot(corpus, owner):
    manager, path = owner
    name = manager.ready.shm.name
    corpus.execute("INSERT INTO retrieval_log(point_id,query,ts) VALUES(1,'q','now')")
    corpus.commit()
    manager.offer(path, "bge-m3-q8").close()
    _wait(manager)
    assert manager.loads == 1
    assert manager.ready is not None and manager.ready.shm.name == name


def test_schema_ready_path_remains_read_only_under_writer(corpus):
    """WHY: query startup cannot acquire a write lock merely to revalidate epoch DDL."""
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    blocker = sqlite3.connect(path, timeout=0)
    blocker.execute("BEGIN IMMEDIATE")
    try:
        ensure_schema(corpus)
    finally:
        blocker.rollback()
        blocker.close()


def test_epoch_rechecks_schema_after_contract_probe(corpus, monkeypatch):
    """WHY: DDL between autocommit reads must not validate a now-untracked writer."""
    from clm_lib import semantic_epoch as epoch
    real_check = epoch._contract_present
    def racing_check(conn):
        result = real_check(conn)
        conn.execute("DROP TRIGGER semantic_epoch_raw_turns_update")
        conn.commit()
        return result
    monkeypatch.setattr(epoch, "_contract_present", racing_check)
    assert epoch.read_token(corpus) is None


def test_partial_legacy_schema_never_installs_broken_triggers(tmp_path):
    from test_folder_watcher_regressions import create_db
    from clm_lib.semantic_epoch import read_token
    conn = create_db(tmp_path / "legacy.db")
    try:
        ensure_schema(conn)
        conn.execute("INSERT INTO distilled_points(id,raw_turn_id) VALUES(1,1)")
        conn.execute("UPDATE distilled_points SET deleted_at='gone' WHERE id=1")
        conn.commit()
        assert read_token(conn) is None, "incomplete provenance must use uncached fallback"
        assert conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE name LIKE 'semantic_epoch_%'").fetchone()[0] == 0
    finally:
        conn.close()


def test_loader_closed_during_read_cannot_publish(corpus, monkeypatch):
    import threading
    from clm_lib.semantic_snapshot import SnapshotManager
    manager = SnapshotManager()
    entered, release = threading.Event(), threading.Event()
    real_connect = manager._connect
    def delayed_connect(path):
        entered.set()
        assert release.wait(5)
        return real_connect(path)
    monkeypatch.setattr(manager, "_connect", delayed_connect)
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, "bge-m3-q8").close()
        assert entered.wait(3)
        manager.close()
        release.set()
        _wait(manager)
        assert manager.ready is None
        assert manager.building_bytes == 0
        assert manager.offer(path, "bge-m3-q8").payload["status"] == "closed"
    finally:
        release.set()
        manager.close()
