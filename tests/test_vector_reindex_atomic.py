"""#83: a failed vector rebuild must preserve the committed model snapshot,
and a bounded rebuild may only replace the id range each window re-read."""
from __future__ import annotations

import importlib.util
import sqlite3
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def vector(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    spec = importlib.util.spec_from_file_location("vector_atomic_test", ROOT / "bin/clm_librarian_vector.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FaultConnection(sqlite3.Connection):
    fail_second_insert = False
    insert_count = 0

    def execute(self, sql, parameters=()):
        if self.fail_second_insert and "INSERT OR IGNORE INTO vector_chunks_v2" in sql:
            self.insert_count += 1
            if self.insert_count == 2:
                raise sqlite3.OperationalError("injected insert failure")
        return super().execute(sql, parameters)


@pytest.fixture
def database(tmp_path, vector):
    path = tmp_path / "atomic.sqlite"
    conn = sqlite3.connect(path, factory=FaultConnection)
    conn.row_factory = sqlite3.Row
    vector.init_db(conn)
    for i in (1, 2):
        conn.execute(
            "INSERT INTO raw_turns(id,writer,session_id,source_path,content_hash,created_at) "
            "VALUES (?,'test','session','fixture',?,'2026-09-20')", (i, str(i)))
        conn.execute(
            "INSERT INTO distilled_points(id,raw_turn_id,point,created_at,verify_status,"
            "vector_eligible,qwen_score,verify_source) "
            "VALUES (?,?,'verified evidence','2026-09-20','ok',1,0.9,'qwen_auto')", (i, i))
        conn.execute(
            "INSERT INTO rag_chunks(id,point_id,raw_turn_id,chunk_text,created_at) "
            "VALUES (?,?,?,?,'2026-09-20')",
            (i, i, i, f"Original useful retrieval evidence for candidate number {i}"))
    conn.commit()
    assert vector.index_vectors(conn, 10)["indexed"] == 2
    conn.execute("UPDATE rag_chunks SET chunk_text=chunk_text || ' updated'")
    conn.execute("UPDATE distilled_points SET mood='angry'")
    conn.commit()
    try:
        yield path, conn
    finally:
        conn.close()


def snapshot(conn):
    return (
        [tuple(row) for row in conn.execute("SELECT * FROM vector_chunks_v2 ORDER BY id")],
        [tuple(row) for row in conn.execute("SELECT * FROM memory_tags ORDER BY id")],
    )


@pytest.mark.parametrize("failure", ["source", "encoder", "insert", "tag"])
def test_failed_reindex_preserves_reopened_vectors_and_tags(vector, database, monkeypatch, failure):
    path, conn = database
    before = snapshot(conn)
    if failure == "source":
        monkeypatch.setattr(vector, "source_rows", lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("injected source failure")))
    elif failure == "encoder":
        original = vector.embed
        seen = []
        def encoder(text, *args, **kwargs):
            if text != "__vector_dim_probe__":
                seen.append(text)
                if len(seen) == 2:
                    raise RuntimeError("injected encoder failure")
            return original(text, *args, **kwargs)
        monkeypatch.setattr(vector, "embed", encoder)
    elif failure == "insert":
        conn.fail_second_insert = True
    else:
        original = vector.upsert_tag
        def tag(*args, **kwargs):
            original(*args, **kwargs)
            raise RuntimeError("injected tag failure")
        monkeypatch.setattr(vector, "upsert_tag", tag)
    with pytest.raises((RuntimeError, sqlite3.OperationalError), match="injected"):
        vector.index_vectors(conn, 10, reindex=True)
    assert snapshot(conn) == before
    assert not conn.in_transaction
    observer = sqlite3.connect(path)
    try:
        assert snapshot(observer) == before
    finally:
        observer.close()


@pytest.mark.parametrize("fail", [False, True])
@pytest.mark.parametrize("reindex", [False, True])
def test_rebuild_never_commits_or_discards_callers_transaction(vector, database, monkeypatch, fail, reindex):
    path, conn = database
    before = snapshot(conn)
    conn.execute("UPDATE raw_turns SET project='caller pending' WHERE id=1")
    if fail:
        monkeypatch.setattr(vector, "source_rows", lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("injected")))
        with pytest.raises(RuntimeError):
            vector.index_vectors(conn, 10, reindex=reindex)
        assert snapshot(conn) == before
    else:
        assert vector.index_vectors(conn, 10, reindex=reindex)["indexed"] == (2 if reindex else 0)
        assert (snapshot(conn) != before) == reindex
    assert conn.in_transaction
    assert conn.execute("SELECT project FROM raw_turns WHERE id=1").fetchone()[0] == "caller pending"
    observer = sqlite3.connect(path)
    try:
        assert snapshot(observer) == before
        assert observer.execute("SELECT project FROM raw_turns WHERE id=1").fetchone()[0] is None
    finally:
        observer.close()
    conn.rollback()
    assert snapshot(conn) == before


def test_staging_keeps_old_model_visible_and_replacement_is_scoped(vector, database, monkeypatch):
    path, conn = database
    conn.execute(
        "INSERT INTO vector_chunks_v2(chunk_id,point_id,raw_turn_id,model,dim,vector_blob,text_sha256,created_at) "
        "SELECT chunk_id,point_id,raw_turn_id,'other-model',dim,vector_blob,text_sha256,created_at "
        "FROM vector_chunks_v2 WHERE chunk_id=1")
    conn.commit()
    before = snapshot(conn)
    keys = vector_keys(conn)
    original = vector.embed
    observations = []
    def encoder(text, *args, **kwargs):
        if text != "__vector_dim_probe__":
            observer = sqlite3.connect(path)
            try:
                observations.append((snapshot(observer), vector_keys(observer)))
            finally:
                observer.close()
        return original(text, *args, **kwargs)
    monkeypatch.setattr(vector, "embed", encoder)
    stats = vector.index_vectors(conn, 1, reindex=True)
    # limit bounds each window, not the rebuild: every chunk is re-read (#83)
    assert stats["seen"] == stats["indexed"] == 2
    assert len(observations) == 2 and observations[0][0] == before
    # between windows a reader still finds a vector for every chunk
    assert all(seen_keys == keys for _snap, seen_keys in observations)
    assert vector_keys(conn) == keys
    texts = {row[0]: row[1] for row in conn.execute("SELECT id, chunk_text FROM rag_chunks")}
    assert model_shas(conn, vector.MODEL_V2) == {i: vector.sha256_text(texts[i]) for i in (1, 2)}
    assert not conn.in_transaction


def test_dimension_failure_does_not_clear_existing_vectors(vector, database, monkeypatch):
    _path, conn = database
    before = snapshot(conn)
    original = vector.embed
    monkeypatch.setattr(vector, "embed", lambda text: original(text, dim=vector.DIM + 1))
    with pytest.raises(RuntimeError, match="embedding_dim_mismatch"):
        vector.index_vectors(conn, 10, reindex=True)
    assert snapshot(conn) == before

def test_concurrent_wal_writer_cannot_publish_a_stale_rebuild(vector, database, monkeypatch):
    path, conn = database
    conn.execute("PRAGMA journal_mode=WAL")
    before = snapshot(conn)
    original = vector.embed
    modified = []
    def encoder(text, *args, **kwargs):
        if text != "__vector_dim_probe__" and not modified:
            writer = sqlite3.connect(path)
            try:
                writer.execute("UPDATE raw_turns SET project='concurrent change' WHERE id=1")
                writer.commit()
                modified.append(True)
            finally:
                writer.close()
        return original(text, *args, **kwargs)
    monkeypatch.setattr(vector, "embed", encoder)
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        vector.index_vectors(conn, 10, reindex=True)
    assert modified and not conn.in_transaction
    assert snapshot(conn) == before
    assert conn.execute("SELECT project FROM raw_turns WHERE id=1").fetchone()[0] == "concurrent change"


@pytest.mark.parametrize("operation", ["source_rows", "index_vectors"])
def test_missing_schema_never_commits_caller_work(vector, operation):
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE distilled_points(vector_eligible INTEGER, qwen_score REAL, verify_source TEXT)")
        conn.execute("CREATE TABLE marker(value TEXT)")
        conn.execute("INSERT INTO marker VALUES ('pending')")
        with pytest.raises(RuntimeError, match="initialize vector schema"):
            getattr(vector, operation)(conn, 10)
        assert conn.in_transaction
        assert conn.execute("SELECT value FROM marker").fetchone()[0] == "pending"
        assert not vector.table_exists(conn, vector.QWEN_VECTOR_TABLE)
        conn.rollback()
        assert conn.execute("SELECT COUNT(*) FROM marker").fetchone()[0] == 0
    finally:
        conn.close()


# A reindex window is bounded by `limit`, the model is not: the replacement must
# cover the id range each window re-read, never the whole model (#83).

def vector_keys(conn):
    return sorted(tuple(row) for row in conn.execute("SELECT chunk_id, model FROM vector_chunks_v2"))


def model_shas(conn, model):
    return {row[0]: row[1] for row in conn.execute(
        "SELECT chunk_id, text_sha256 FROM vector_chunks_v2 WHERE model=?", (model,))}


def test_bounded_reindex_drops_only_what_left_its_window(vector, database):
    _path, conn = database
    conn.execute("INSERT INTO raw_turns(id,writer,session_id,source_path,content_hash,created_at) "
                 "VALUES (3,'test','session','fixture','3','2026-09-20')")
    conn.execute("INSERT INTO distilled_points(id,raw_turn_id,point,created_at,verify_status,"
                 "vector_eligible,qwen_score,verify_source) "
                 "VALUES (3,3,'verified evidence','2026-09-20','ok',1,0.9,'qwen_auto')")
    conn.execute("INSERT INTO rag_chunks(id,point_id,raw_turn_id,chunk_text,created_at) "
                 "VALUES (3,3,3,'Original useful retrieval evidence for candidate number 3','2026-09-20')")
    conn.commit()
    assert vector.index_vectors(conn, 10)["indexed"] == 1
    conn.execute("INSERT INTO vector_chunks_v2(chunk_id,point_id,raw_turn_id,model,dim,vector_blob,text_sha256,created_at) "
                 "SELECT 99,point_id,raw_turn_id,model,dim,vector_blob,text_sha256,created_at "
                 "FROM vector_chunks_v2 WHERE chunk_id=1")
    conn.execute("UPDATE distilled_points SET vector_eligible=0 WHERE id=2")
    conn.commit()
    stats = vector.index_vectors(conn, 1, reindex=True)
    assert stats["seen"] == stats["indexed"] == 2
    kept = [row[0] for row in conn.execute(
        "SELECT chunk_id FROM vector_chunks_v2 WHERE model=? ORDER BY chunk_id", (vector.MODEL_V2,))]
    # 2 left the gate inside a window, 99 lost its chunk past the tail.
    assert kept == [1, 3]
    assert not conn.in_transaction


def test_failure_in_a_later_window_leaves_no_chunk_without_a_vector(vector, database, monkeypatch):
    path, conn = database
    before = vector_keys(conn)
    old = model_shas(conn, vector.MODEL_V2)
    original = vector.embed
    seen = []
    def encoder(text, *args, **kwargs):
        if text != "__vector_dim_probe__":
            seen.append(text)
            if len(seen) == 2:
                raise RuntimeError("injected encoder failure")
        return original(text, *args, **kwargs)
    monkeypatch.setattr(vector, "embed", encoder)
    with pytest.raises(RuntimeError, match="injected"):
        vector.index_vectors(conn, 1, reindex=True)
    assert not conn.in_transaction
    observer = sqlite3.connect(path)
    try:
        after = vector_keys(observer)
        shas = model_shas(observer, vector.MODEL_V2)
        texts = {row[0]: row[1] for row in observer.execute("SELECT id, chunk_text FROM rag_chunks")}
    finally:
        observer.close()
    assert after == before
    # window 1 published its rebuild; the failed window 2 kept its old vector
    assert shas[1] == vector.sha256_text(texts[1]) != old[1]
    assert shas[2] == old[2] != vector.sha256_text(texts[2])


def test_reindex_refuses_a_window_that_reads_nothing(vector, database):
    path, conn = database
    before = snapshot(conn)
    with pytest.raises(ValueError, match="positive window"):
        vector.index_vectors(conn, 0, reindex=True)
    observer = sqlite3.connect(path)
    try:
        assert snapshot(observer) == before
    finally:
        observer.close()


@pytest.mark.parametrize("column", ["verify_status", "qwen_verify_status"])
@pytest.mark.parametrize("status", ["rejected", "quarantine"])
def test_reindex_drops_a_non_servable_point(vector, database, column, status):
    # F4: a verdict that forbids serving a point also forbids indexing it, on
    # either verdict column. The fixture indexed both chunks first.
    _path, conn = database
    assert sorted(model_shas(conn, vector.MODEL_V2)) == [1, 2]
    conn.execute(f"UPDATE distilled_points SET {column}=? WHERE id=2", (status,))
    conn.commit()
    assert [row["chunk_id"] for row in vector.source_rows(conn, 10, include_indexed=True)] == [1]
    assert vector.index_vectors(conn, 10, reindex=True)["indexed"] == 1
    assert sorted(model_shas(conn, vector.MODEL_V2)) == [1]
    assert not conn.in_transaction
