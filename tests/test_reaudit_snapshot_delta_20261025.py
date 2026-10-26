"""WHY: a committed delta must not reread unchanged BLOBs or mutate leased snapshots."""
import sqlite3
import numpy as np
import pytest

from test_exact_snapshot_lifecycle import corpus, owner, _wait  # noqa: F401
from clm_lib import semantic_snapshot as snapshots
from clm_lib.semantic_epoch import read_token, ensure_epoch

MODEL = "bge-m3-q8"


def _add(conn, i):
    blob = np.eye(1, 1024, i % 1024, dtype=np.float32).tobytes()
    conn.execute("INSERT INTO raw_turns(id,writer,session_id,source_path,content_hash,created_at) "
                 "VALUES(?,'x','s','p',?,'now')", (i, str(i)))
    conn.execute("INSERT INTO distilled_points(id,raw_turn_id,point,created_at) VALUES(?,?,?,'now')",
                 (i, i, str(i)))
    conn.execute("INSERT INTO rag_chunks(id,point_id,raw_turn_id,created_at) VALUES(?,?,?,'now')", (i, i, i))
    conn.execute("INSERT INTO vector_chunks_semantic(id,chunk_id,point_id,embedding,model_version,created_at) "
                 "VALUES(?,?,?,?,?,'now')", (i, i, i, blob, MODEL))
    conn.commit()


def _refresh(manager, path):
    manager.retry_after = 0
    manager.offer(path, MODEL).close()
    _wait(manager)
    assert manager.ready is not None, manager.last_error


def _vectors(allocation):
    mat, ids, _ = snapshots._views(allocation.shm, allocation.capacity)
    return {int(ids[i]): mat[i].copy() for i in range(allocation.count)}


def test_one_new_vector_reads_only_delta_and_preserves_leased_matrix(corpus, owner):
    manager, path = owner
    lease = manager.offer(path, MODEL)
    _wait(manager)
    old = lease.allocation
    before = _vectors(old)
    try:
        _add(corpus, 2)
        queries = []
        original_connect = manager._connect
        def traced(db):
            conn = original_connect(db)
            conn.set_trace_callback(queries.append)
            return conn
        manager._connect = traced
        _refresh(manager, path)
        blob_queries = [q for q in queries if q.startswith("SELECT") and (
            "vcs.embedding" in q or "SELECT id,embedding" in q)]
        assert len(blob_queries) == 1 and "id IN (2)" in blob_queries[0], blob_queries
        assert manager.last_build["blob_rows"] == 1
        assert manager.last_build["reused_rows"] == 1
        assert set(_vectors(manager.ready)) == {1, 2}
        assert np.array_equal(_vectors(old)[1], before[1]), "in-flight reader owns immutable storage"
        assert manager.ready.token == read_token(corpus)
    finally:
        lease.close()


def test_liveness_only_delta_does_not_fetch_unchanged_blob(corpus, owner):
    manager, path = owner
    _add(corpus, 2)
    _refresh(manager, path)
    corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
    corpus.commit()
    _refresh(manager, path)
    assert manager.last_build["blob_rows"] == 0
    assert manager.last_build["reused_rows"] == 1
    assert set(_vectors(manager.ready)) == {2}
    corpus.execute("UPDATE distilled_points SET verify_status='pending' WHERE id=1")
    corpus.commit()
    _refresh(manager, path)
    assert manager.last_build["blob_rows"] == 1, "revived row absent from prior snapshot must load"
    assert set(_vectors(manager.ready)) == {1, 2}


@pytest.mark.parametrize("operation", ["update", "replace", "delete_insert"])
def test_same_id_changed_blob_never_reuses_old_vector(corpus, owner, operation):
    manager, path = owner
    new = np.eye(1, 1024, 0, dtype=np.float32).tobytes()
    if operation == "update":
        corpus.execute("UPDATE vector_chunks_semantic SET embedding=? WHERE id=1", (new,))
    else:
        if operation == "delete_insert":
            corpus.execute("DELETE FROM vector_chunks_semantic WHERE id=1")
        corpus.execute("INSERT OR REPLACE INTO vector_chunks_semantic"
                       "(id,chunk_id,point_id,embedding,model_version,created_at) VALUES(1,1,1,?,?,'now')",
                       (new, MODEL))
    corpus.commit()
    _refresh(manager, path)
    assert manager.last_build["blob_rows"] == 1
    assert manager.last_build["reused_rows"] == 0
    assert _vectors(manager.ready)[1][0] == 1


def test_revision_ledger_is_transactional_and_noop_does_not_churn(corpus):
    first = corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0]
    token = read_token(corpus)
    corpus.execute("UPDATE vector_chunks_semantic SET embedding=zeroblob(4096) WHERE id=1")
    assert corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0] > first
    corpus.rollback()
    assert corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0] == first
    assert read_token(corpus) == token
    corpus.execute("UPDATE vector_chunks_semantic SET embedding=embedding WHERE id=1")
    corpus.commit()
    assert read_token(corpus) == token


def test_old_contract_upgrade_forces_cold_rebuild(corpus, owner):
    manager, path = owner
    corpus.execute("DROP TRIGGER semantic_epoch_vector_revision_update")
    corpus.commit()
    assert read_token(corpus) is None
    ensure_epoch(corpus)
    corpus.commit()
    _refresh(manager, path)
    assert manager.last_build["reused_rows"] == 0
    assert manager.last_build["blob_rows"] == 1


def test_changed_epoch_during_delta_refuses_mixed_publication(corpus, owner, monkeypatch):
    from clm_lib import semantic_snapshot_scan as scan
    manager, path = owner
    old = manager.ready
    _add(corpus, 2)
    original = scan.snapshot_changed_rows
    corpus_path = corpus.execute("PRAGMA database_list").fetchone()[2]
    def racing(conn, model, row_ids):
        rows = original(conn, model, row_ids)
        with sqlite3.connect(corpus_path) as writer:
            writer.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
        return rows
    monkeypatch.setattr(scan, "snapshot_changed_rows", racing)
    manager.offer(path, MODEL).close()
    _wait(manager)
    assert manager.ready is old
    assert "revision_changed" in manager.last_error


def test_delta_scan_uses_covering_metadata_index(corpus):
    from clm_lib.semantic_snapshot_scan import snapshot_cursor
    queries = []
    corpus.set_trace_callback(queries.append)
    try:
        rows = snapshot_cursor(corpus, MODEL, None, False).fetchall()
    finally:
        corpus.set_trace_callback(None)
    assert rows and "embedding" not in rows[0].keys()
    assert any("idx_semantic_snapshot_meta" in q for q in queries)


def test_delta_across_pages_reads_one_blob_after_update_and_delete(corpus, owner):
    manager, path = owner
    template = corpus.execute("SELECT embedding FROM vector_chunks_semantic WHERE id=1").fetchone()[0]
    corpus.executemany("INSERT INTO rag_chunks(id,point_id,raw_turn_id,created_at) VALUES(?,1,1,'now')",
                       [(i,) for i in range(2, 515)])
    corpus.executemany("INSERT INTO vector_chunks_semantic(id,chunk_id,point_id,embedding,model_version,created_at) "
                       "VALUES(?,?,1,?,?,'now')", [(i, i, template, MODEL) for i in range(2, 515)])
    corpus.commit()
    _refresh(manager, path)
    assert manager.ready.count == 514
    corpus.execute("DELETE FROM vector_chunks_semantic WHERE id=511")
    corpus.execute("UPDATE vector_chunks_semantic SET embedding=? WHERE id=514",
                   (np.eye(1, 1024, 0, dtype=np.float32).tobytes(),))
    corpus.commit()
    _refresh(manager, path)
    assert manager.ready.count == 513
    assert manager.last_build["blob_rows"] == 1
    assert manager.last_build["reused_rows"] == 512
    assert corpus.execute("SELECT COUNT(*) FROM semantic_vector_revision WHERE vector_id=511").fetchone()[0] == 0
    assert _vectors(manager.ready)[514][0] == 1


def test_delta_invalid_vector_cannot_be_hidden_by_reuse(corpus, owner):
    manager, path = owner
    old = manager.ready
    corpus.execute("UPDATE vector_chunks_semantic SET embedding=zeroblob(4096) WHERE id=1")
    corpus.commit()
    manager.offer(path, MODEL).close()
    _wait(manager)
    assert manager.ready is old
    assert "invalid_vectors" in manager.last_error
    assert not manager.readiness(corpus, MODEL)["current"]


def test_close_during_delta_keeps_parent_until_builder_releases(corpus, owner, monkeypatch):
    import threading
    from clm_lib import semantic_snapshot_scan as scan
    manager, path = owner
    old = manager.ready
    _add(corpus, 2)
    entered, release = threading.Event(), threading.Event()
    original = scan.snapshot_changed_rows
    def blocked(conn, model, row_ids):
        entered.set()
        assert release.wait(5)
        return original(conn, model, row_ids)
    monkeypatch.setattr(scan, "snapshot_changed_rows", blocked)
    try:
        manager.offer(path, MODEL).close()
        assert entered.wait(3)
        assert old.refs == 1, "builder must pin its source, independently of reader leases"
        manager.close()
        assert old in manager.retired
    finally:
        release.set()
        _wait(manager)
    assert manager.ready is None
    assert old.refs == 0
    assert old not in manager.retired


@pytest.mark.parametrize("policy", ["ABORT", "FAIL", "IGNORE", "REPLACE", "ROLLBACK"])
def test_outer_conflict_policy_cannot_suppress_generation_update(corpus, policy):
    """WHY: SQLite outer ON CONFLICT overrides conflict clauses inside trigger bodies."""
    before = corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0]
    corpus.execute(f"UPDATE OR {policy} vector_chunks_semantic SET embedding=zeroblob(4096) WHERE id=1")
    current = corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0]
    assert current > before, "a changed BLOB must never retain the reusable generation"
    corpus.rollback()
    assert corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0] == before


def test_outer_upsert_updates_generation_without_unique_error(corpus):
    before = corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0]
    corpus.execute("INSERT INTO vector_chunks_semantic(id,chunk_id,point_id,embedding,model_version,created_at) "
                   "VALUES(1,1,1,zeroblob(4096),?,'now') ON CONFLICT(id) DO UPDATE SET embedding=excluded.embedding",
                   (MODEL,))
    assert corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0] > before


# Frozen SQL captured from the deployed v1 schema, not derived from the code
# under test: an upgrade must recognize only these two historical definitions.
_LEGACY_REVISION_SQL = {
    "semantic_epoch_vector_revision_insert":
        "CREATE TRIGGER semantic_epoch_vector_revision_insert AFTER INSERT ON vector_chunks_semantic BEGIN "
        "UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; "
        "INSERT OR REPLACE INTO semantic_vector_revision(vector_id,revision) "
        "SELECT NEW.id,revision FROM semantic_snapshot_epoch WHERE id=1; END",
    "semantic_epoch_vector_revision_update":
        "CREATE TRIGGER semantic_epoch_vector_revision_update AFTER UPDATE OF id, chunk_id, point_id, "
        "embedding, model_version, deleted_at ON vector_chunks_semantic WHEN OLD.id IS NOT NEW.id OR "
        "OLD.chunk_id IS NOT NEW.chunk_id OR OLD.point_id IS NOT NEW.point_id OR "
        "OLD.embedding IS NOT NEW.embedding OR OLD.model_version IS NOT NEW.model_version OR "
        "OLD.deleted_at IS NOT NEW.deleted_at BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 "
        "WHERE id=1; INSERT OR REPLACE INTO semantic_vector_revision(vector_id,revision) "
        "SELECT NEW.id,revision FROM semantic_snapshot_epoch WHERE id=1; END",
}


def _legacy_revision_contract(conn, names=None):
    for name in names or _LEGACY_REVISION_SQL:
        conn.execute(f'DROP TRIGGER "{name}"')
        conn.execute(_LEGACY_REVISION_SQL[name])
    conn.commit()


def _schema_triggers(conn):
    return dict(conn.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger'"))


@pytest.mark.parametrize("names", [
    ("semantic_epoch_vector_revision_insert",),
    ("semantic_epoch_vector_revision_update",),
    tuple(_LEGACY_REVISION_SQL),
])
def test_known_revision_upgrade_preserves_data_and_invalidates_old_snapshot(corpus, names):
    """WHY: a deployed historical contract needs atomic migration, not a startup crash."""
    old = read_token(corpus)
    data = corpus.execute("SELECT id,embedding FROM vector_chunks_semantic").fetchall()
    generations = corpus.execute("SELECT * FROM semantic_vector_revision").fetchall()
    _legacy_revision_contract(corpus, names)
    assert read_token(corpus) is None, "old OR REPLACE semantics must not certify reuse"
    ensure_epoch(corpus)
    corpus.commit()
    current = read_token(corpus)
    assert current is not None and current != old
    assert current[-2] != old[-2], "migration rotates identity, not only schema_version"
    assert corpus.execute("SELECT id,embedding FROM vector_chunks_semantic").fetchall() == data
    assert corpus.execute("SELECT * FROM semantic_vector_revision").fetchall() == generations
    ensure_epoch(corpus)
    corpus.commit()
    assert read_token(corpus) == current, "repeat startup must be idempotent"
    before = corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0]
    corpus.execute("UPDATE vector_chunks_semantic SET embedding=zeroblob(4096) WHERE id=1")
    assert corpus.execute("SELECT revision FROM semantic_vector_revision WHERE vector_id=1").fetchone()[0] > before


@pytest.mark.parametrize("unknown", [
    "semantic_epoch_vector_revision_update",
    "semantic_epoch_rag_text_update",
])
def test_known_upgrade_never_overwrites_unknown_drift_or_leaves_partial_ddl(corpus, unknown):
    """WHY: recognizing v1 must not turn arbitrary trigger drift into silent repair."""
    _legacy_revision_contract(corpus)
    sql = _schema_triggers(corpus)[unknown].replace("; END", "; SELECT 1; END")
    corpus.execute(f'DROP TRIGGER "{unknown}"')
    corpus.execute(sql)
    corpus.commit()
    before = _schema_triggers(corpus)
    identity = tuple(corpus.execute("SELECT * FROM semantic_snapshot_epoch").fetchone())
    with pytest.raises(RuntimeError, match="semantic epoch trigger drift: " + unknown):
        ensure_epoch(corpus)
    assert _schema_triggers(corpus) == before, "failed upgrade rolls all earlier DDL back"
    assert tuple(corpus.execute("SELECT * FROM semantic_snapshot_epoch").fetchone()) == identity
    assert read_token(corpus) is None


def test_known_upgrade_obeys_outer_transaction_rollback(corpus):
    """WHY: no trigger replacement may commit independently of the schema writer."""
    _legacy_revision_contract(corpus)
    before = _schema_triggers(corpus)
    identity = tuple(corpus.execute("SELECT * FROM semantic_snapshot_epoch").fetchone())
    corpus.execute("BEGIN")
    ensure_epoch(corpus)
    assert read_token(corpus) is not None
    corpus.rollback()
    assert _schema_triggers(corpus) == before
    assert tuple(corpus.execute("SELECT * FROM semantic_snapshot_epoch").fetchone()) == identity
    assert read_token(corpus) is None


def test_known_upgrade_survives_repeated_api_schema_prepare(corpus):
    """WHY: startup migration followed by refresh_rule_bridge calls ensure_schema twice."""
    from clm_lib.schema import ensure_schema
    _legacy_revision_contract(corpus)
    ensure_schema(corpus)
    corpus.commit()
    token = read_token(corpus)
    assert token is not None
    ensure_schema(corpus)
    corpus.commit()
    assert read_token(corpus) == token
