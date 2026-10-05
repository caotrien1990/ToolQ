"""P1-M1: returned IDs and scores must belong to the selected rows snapshot."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import numpy as np
import pytest

from tests.helpers.matrix_snapshot import connect, db, ids, mod, seed  # noqa: F401


@pytest.mark.parametrize("expired", [False, True])
def test_insert_tombstone_fresh_connection_is_current(mod, db, expired):
    path, writer = db
    with connect(path) as c:
        assert ids(mod, c) == [1, 2]
    seed(writer, mod, 3, [1, 0, 0, 0])
    writer.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=1")
    writer.commit()
    if expired:
        mod._LIVE_ROWS_CACHE["ts"] -= 121
    with connect(path) as c:
        assert ids(mod, c) == [3, 2]
        assert [r["chunk_id"] for r in mod._LIVE_ROWS_CACHE["rows"]] == [2, 3]


@pytest.mark.parametrize("external", [False, True])
def test_vector_update_changes_ranking_before_ttl(mod, db, external):
    path, writer = db
    with connect(path) as reader:
        assert ids(mod, reader) == [1, 2]
        changed = writer if external else reader
        changed.execute("UPDATE vector_chunks_semantic SET embedding=? WHERE chunk_id=1",
                        (np.array([-1, 0, 0, 0], dtype=np.float32).tobytes(),))
        changed.commit()
        assert ids(mod, reader) == [2, 1]


def test_expired_refetch_has_new_matrix_snapshot(mod, db):
    if not hasattr(mod, "_SEM_MATRIX_CACHE"):
        pytest.skip("shared has no matrix path")
    path, _ = db
    with connect(path) as c:
        ids(mod, c)
        matrix = mod._SEM_MATRIX_CACHE["mat"]
        mod._LIVE_ROWS_CACHE["ts"] -= 121
        assert ids(mod, c) == [1, 2]
        assert mod._SEM_MATRIX_CACHE["mat"] is matrix, "unchanged row digest must reuse the matrix"


def test_repeated_same_snapshot_reuses_matrix(mod, db):
    path, _ = db
    with connect(path) as c:
        calls = []
        c.set_trace_callback(lambda sql: calls.append(sql) if "SELECT vcs.chunk_id" in sql else None)
        assert ids(mod, c) == ids(mod, c) == [1, 2]
        assert len(calls) == 1


def test_transaction_snapshot_never_replaces_committed_cache(mod, db):
    path, writer = db
    with connect(path) as c:
        assert ids(mod, c) == [1, 2]
        c.execute("BEGIN")
        c.execute("UPDATE raw_turns SET deleted_at='uncommitted' WHERE id=1")
        assert ids(mod, c) == [2]
        assert ids(mod, writer) == [1, 2]
        c.rollback()
        assert ids(mod, c) == [1, 2]


def test_ttl_zero_does_not_use_old_matrix(mod, db, monkeypatch):
    path, writer = db
    with connect(path) as c:
        ids(mod, c)
        monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "0")
        writer.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=1")
        writer.commit()
        assert ids(mod, c) == [2]


def test_reentrant_embedding_does_not_replace_snapshot_identity(mod, db, monkeypatch):
    path, writer = db
    entered = [False]
    def embedding(*a, **k):
        if not entered[0]:
            entered[0] = True
            seed(writer, mod, 3, [1, 0, 0, 0])
            writer.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=1")
            writer.commit()
            mod.invalidate_live_rows_cache()
            with connect(path) as other:
                assert ids(mod, other) == [3, 2]
        return np.array([1, 0, 0, 0], dtype=np.float32)
    monkeypatch.setattr(mod, "embed_text", embedding)
    with connect(path) as c:
        assert ids(mod, c) == [1, 2], "in-flight search must score its own selected snapshot"
    with connect(path) as c:
        assert ids(mod, c) == [3, 2], "next request must see committed changes"


def test_concurrent_invalidation_never_publishes_old_snapshot(mod, db, monkeypatch):
    path, writer = db
    selected, release = Event(), Event()
    def embedding(*a, **k):
        if a[0] == "slow":
            selected.set()
            assert release.wait(4), "reader release timeout"
        return np.array([1, 0, 0, 0], dtype=np.float32)
    monkeypatch.setattr(mod, "embed_text", embedding)
    def slow():
        with connect(path) as c:
            return [r["id"] for r in mod.semantic_search(c, "slow", top_k=10)]
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(slow)
        try:
            assert selected.wait(4)
            seed(writer, mod, 3, [1, 0, 0, 0])
            writer.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=1")
            writer.commit()
            mod.invalidate_live_rows_cache()
            with connect(path) as c:
                assert ids(mod, c) == [3, 2]
                current_matrix = getattr(mod, "_SEM_MATRIX_CACHE", {}).get("mat")
        finally:
            release.set()
        assert future.result(timeout=4) == [1, 2]
        if hasattr(mod, "_SEM_MATRIX_CACHE"):
            assert mod._SEM_MATRIX_CACHE["mat"] is current_matrix, "old build must not replace newer cache"
    with connect(path) as c:
        assert ids(mod, c) == [3, 2]


@pytest.mark.parametrize("boundary", ["schema", "epoch", "force"])
def test_explicit_refresh_boundaries_refetch(mod, db, boundary):
    path, writer = db
    with connect(path) as c:
        ids(mod, c)
        calls = []
        c.set_trace_callback(lambda sql: calls.append(sql) if "SELECT vcs.chunk_id" in sql else None)
        if boundary == "schema":
            writer.execute("CREATE TABLE schema_probe(value TEXT)")
            writer.commit()
        elif boundary == "epoch":
            mod.invalidate_live_rows_cache()
        if boundary == "force":
            mod.select_live_semantic_rows(c, force_refresh=True)
        else:
            ids(mod, c)
        assert len(calls) == 1


def test_unknown_version_never_hits_or_publishes_matrix(mod, db, monkeypatch):
    if not hasattr(mod, "_SEM_MATRIX_CACHE"):
        pytest.skip("semantic implementation has no matrix cache")
    path, _ = db
    monkeypatch.setattr(mod, "_live_rows_data_version", lambda _: (-1, -1))
    with connect(path) as c:
        calls = []
        c.set_trace_callback(lambda sql: calls.append(sql) if "SELECT vcs.chunk_id" in sql else None)
        assert ids(mod, c) == ids(mod, c) == [1, 2]
        assert len(calls) == 2
        assert mod._SEM_MATRIX_CACHE["mat"] is None
