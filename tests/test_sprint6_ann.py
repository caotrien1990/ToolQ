"""WHY: optional ANN must never weaken snapshot liveness or exact fallback."""
from __future__ import annotations

import ast
import importlib
import sqlite3
import threading
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row


@pytest.fixture
def ann():
    return importlib.import_module("clm_lib.semantic_ann")


@pytest.fixture
def sem(monkeypatch):
    module = _load()
    monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "120")
    monkeypatch.delenv("CLM_ANN_ENABLED", raising=False)
    module.invalidate_live_rows_cache()
    yield module
    module.invalidate_live_rows_cache()
    module._close_live_rows_observer()


@pytest.fixture
def db(sem, tmp_path):
    from clm_lib.writer_admission import connect_writer
    conn = connect_writer(tmp_path / "ann.db", writer="s6_test")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "ann-canonical")
    yield conn
    conn.close()


def matrix():
    mat = np.eye(3, dtype=np.float32)
    mat.setflags(write=False)
    return mat


def wait_build(cache):
    worker = cache.worker
    if worker is not None:
        worker.join(10)
        assert not worker.is_alive(), "a bounded tiny build must finish"


def test_ready_reranks_cosine_instead_of_trusting_backend_distances(ann):
    snap = ann.Snapshot(object(), (11, 22, 33), (1, 2, 3), matrix())
    backend = SimpleNamespace(search=lambda *a, **kw: SimpleNamespace(
        keys=np.array([2, 0, 1], dtype=np.uint64), distances=np.zeros(3)))
    ready = ann.ReadyIndex(snap, backend)
    hits = ready._ann_search(np.array([1, 0, 0], dtype=np.float32), 2)
    assert [h["chunk_id"] for h in hits] == [11, 22]
    assert [h["score"] for h in hits] == [1.0, 0.0]


@pytest.mark.parametrize("keys", [[0, 0, 1], [0, 1, 99], [0], [-1, 1, 2]])
def test_corrupt_or_incomplete_candidates_require_exact_fallback(ann, keys):
    backend = SimpleNamespace(search=lambda *a, **kw: SimpleNamespace(
        keys=np.array(keys), distances=np.zeros(len(keys))))
    ready = ann.ReadyIndex(ann.Snapshot(object(), (1, 2, 3), (1, 2, 3), matrix()), backend)
    with pytest.raises(ValueError):
        ready._ann_search(np.array([1, 0, 0], dtype=np.float32), 2)


def test_single_flight_drops_invalidated_build_and_never_keeps_connection(ann, monkeypatch):
    started, release = threading.Event(), threading.Event()
    built = []
    cache = ann.AnnCache()
    one = ann.Snapshot(object(), (1, 2, 3), (1, 2, 3), matrix())
    two = ann.Snapshot(object(), (4, 5, 6), (4, 5, 6), matrix())

    def build(snapshot, still_current):
        built.append(snapshot)
        started.set()
        assert release.wait(5)
        return ann.ReadyIndex(snapshot, object())

    monkeypatch.setattr(ann, "_build_index", build)
    assert cache.acquire(one, lambda: True) is None
    assert started.wait(5)
    for _ in range(10):
        assert cache.acquire(one, lambda: True) is None
    assert cache.acquire(two, lambda: True) is None
    release.set()
    wait_build(cache)
    assert cache.ready is None, "old snapshot must not publish after newer request"
    assert built == [one]
    assert cache.acquire(two, lambda: True) is None
    wait_build(cache)
    assert cache.acquire(two, lambda: True).snapshot is two
    assert not any(isinstance(v, sqlite3.Connection) for v in vars(two).values())


def test_build_failure_cools_down_instead_of_spawning_per_request(ann, monkeypatch):
    calls = []
    def fail(*args):
        calls.append(1)
        raise ImportError("optional dependency absent")
    monkeypatch.setattr(ann, "_build_index", fail)
    cache = ann.AnnCache()
    snap = ann.Snapshot(object(), (1, 2, 3), (1, 2, 3), matrix())
    cache.acquire(snap, lambda: True)
    wait_build(cache)
    for _ in range(10):
        assert cache.acquire(snap, lambda: True) is None
    assert len(calls) == 1
    assert cache.last_error == "ImportError"


def test_memory_budget_rejects_before_native_allocation(ann, monkeypatch):
    monkeypatch.setenv("CLM_ANN_MAX_BYTES", "1")
    snap = ann.Snapshot(object(), (1, 2, 3), (1, 2, 3), matrix())
    with pytest.raises(MemoryError):
        ann._build_index(snap, lambda: True)


def test_explicit_invalidation_discards_ready_and_inflight_publish(ann, monkeypatch):
    cache = ann.AnnCache()
    snap = ann.Snapshot(object(), (1, 2, 3), (1, 2, 3), matrix())
    monkeypatch.setattr(ann, "_build_index", lambda s, current: ann.ReadyIndex(s, object()))
    cache.acquire(snap, lambda: True)
    wait_build(cache)
    assert cache.acquire(snap, lambda: True) is not None
    cache.invalidate()
    assert cache.ready is None
    assert cache.acquire(snap, lambda: False) is None


def test_default_off_does_not_touch_optional_backend(sem, db, monkeypatch, ann):
    monkeypatch.setattr(ann.CACHE, "acquire", lambda *a: pytest.fail("ANN default must be OFF"))
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    assert len(sem.semantic_search(db, "q")) == 1


@pytest.mark.parametrize("failure", ["acquire", "search"])
def test_ann_exception_falls_back_same_request_without_second_embedding(sem, db, monkeypatch, ann, failure):
    embeddings = []
    def embed(*args):
        embeddings.append(1)
        return np.eye(1, sem.DIM, sem.DIM - 1)[0]
    def fail(*args):
        raise RuntimeError("native ANN failure")
    monkeypatch.setattr(sem, "embed_text", embed)
    monkeypatch.setattr(ann.CACHE, "acquire", fail if failure == "acquire" else
                        lambda *a: SimpleNamespace(_ann_search=fail))
    hits = sem.semantic_search(db, "q", use_ann=True)
    assert [h["chunk_id"] for h in hits] == [1]
    assert hits[0]["score"] == 1.0
    assert len(embeddings) == 1


@pytest.mark.parametrize("table", ["raw_turns", "distilled_points", "rag_chunks", "vector_chunks_semantic"])
def test_tombstone_does_not_enter_ann_and_revive_gets_new_snapshot(sem, db, monkeypatch, ann, table):
    seen = []
    monkeypatch.setattr(ann.CACHE, "acquire", lambda snap, current: seen.append(snap) or None)
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    assert sem.semantic_search(db, "q", use_ann=True)
    first = seen[-1].token
    db.execute(f"UPDATE {table} SET deleted_at='gone'")
    db.commit()
    assert sem.semantic_search(db, "q", use_ann=True) == []
    assert len(seen) == 1
    db.execute(f"UPDATE {table} SET deleted_at=NULL")
    db.commit()
    assert sem.semantic_search(db, "q", use_ann=True)
    assert seen[-1].token is not first


@pytest.mark.parametrize("column", ["verify_status", "qwen_verify_status"])
@pytest.mark.parametrize("verdict", ["rejected", "quarantine"])
def test_f4_is_enforced_before_ann_indexing(sem, db, monkeypatch, ann, column, verdict):
    columns = {r[1] for r in db.execute("PRAGMA table_info(distilled_points)")}
    if column not in columns:
        db.execute(f"ALTER TABLE distilled_points ADD COLUMN {column} TEXT")
    db.execute(f"UPDATE distilled_points SET {column}=?", (verdict,))
    db.commit()
    monkeypatch.setattr(ann.CACHE, "acquire", lambda *a: pytest.fail("F4 row sent to ANN"))
    assert sem.semantic_search(db, "q", use_ann=True) == []


def test_private_transaction_uses_own_rows_not_ann_cache(sem, db, monkeypatch, ann):
    monkeypatch.setattr(ann.CACHE, "acquire", lambda *a: pytest.fail("private snapshot shared"))
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    db.execute("BEGIN")
    assert sem.semantic_search(db, "q", use_ann=True)
    db.rollback()


def test_nested_embedding_cannot_replace_request_snapshot(sem, db, monkeypatch, ann):
    observed = []
    rows = sem.select_live_semantic_rows(db)
    key = sem._LIVE_ROWS_TLS.last_key
    def embed(*args):
        sem.invalidate_live_rows_cache()
        sem._LIVE_ROWS_TLS.last_key = object()
        return np.eye(1, sem.DIM, sem.DIM - 1)[0]
    def acquire(snap, current):
        observed.append((snap.token, current()))
        return None
    monkeypatch.setattr(sem, "embed_text", embed)
    monkeypatch.setattr(ann.CACHE, "acquire", acquire)
    assert sem.semantic_search(db, "q", use_ann=True)[0]["chunk_id"] == rows[0]["chunk_id"]
    assert observed == [(key, False)]


@pytest.mark.parametrize("flag,expected", [(None, False), ("0", False), ("true", False), ("1", True)])
def test_handler_gate_is_explicit_and_keeps_default_call_contract(monkeypatch, flag, expected):
    import clm_lib.embed as bridge
    source = Path(__file__).resolve().parents[1] / "bin/clm_lib/routes_read.py"
    node = next(n for n in ast.parse(source.read_text(encoding="utf-8")).body
                if isinstance(n, ast.FunctionDef) and n.name == "_semantic_hits")
    import os
    namespace = {"Any": object, "os": os}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), namespace)
    if flag is None:
        monkeypatch.delenv("CLM_ANN_ENABLED", raising=False)
    else:
        monkeypatch.setenv("CLM_ANN_ENABLED", flag)
    calls = []
    monkeypatch.setattr(bridge, "semantic_search", lambda *a, **kw: calls.append(kw) or [])
    assert namespace["_semantic_hits"](None, "q", 3) == ([], None)
    assert calls == ([{"use_ann": True}] if expected else [{}])


def test_native_usearch_smoke_uses_bound_snapshot(ann):
    pytest.importorskip("usearch.index")
    snap = ann.Snapshot(object(), (11, 22, 33), (1, 2, 3), matrix())
    ready = ann._build_index(snap, lambda: True)
    assert ready._ann_search(np.array([0, 1, 0], dtype=np.float32), 1) == [
        {"id": 22, "chunk_id": 22, "point_id": 2, "score": 1.0}]


def test_optional_module_partial_import_cannot_break_invalidation(sem, monkeypatch):
    import sys
    monkeypatch.setitem(sys.modules, "clm_lib.semantic_ann", SimpleNamespace())
    sem.invalidate_live_rows_cache()
    assert sem._LIVE_ROWS_CACHE["snapshot"] is None


def test_broken_optional_invalidation_cannot_break_writer(sem, ann, monkeypatch):
    def fail():
        raise RuntimeError("optional cache fault")
    monkeypatch.setattr(ann.CACHE, "invalidate", fail)
    sem.invalidate_live_rows_cache()
    assert sem._SEM_MATRIX_CACHE["mat"] is None


def test_superseded_native_build_is_cancelled_before_library_import(ann, monkeypatch):
    monkeypatch.setattr(ann.importlib, "import_module", lambda *a: pytest.fail("obsolete build imported library"))
    snap = ann.Snapshot(object(), (1, 2, 3), (1, 2, 3), matrix())
    with pytest.raises(InterruptedError):
        ann._build_index(snap, lambda: False)


def test_faulty_index_is_retired_with_cooldown(ann, monkeypatch):
    cache = ann.AnnCache()
    snap = ann.Snapshot(object(), (1, 2, 3), (1, 2, 3), matrix())
    monkeypatch.setattr(ann, "_build_index", lambda s, current: ann.ReadyIndex(s, object()))
    cache.acquire(snap, lambda: True)
    wait_build(cache)
    assert cache.acquire(snap, lambda: True) is not None
    cache.reject(snap)
    assert cache.acquire(snap, lambda: True) is None
    assert cache.last_error == "search_failure"


def test_on_native_build_then_search_integration_is_read_only(sem, db, ann, monkeypatch):
    pytest.importorskip("usearch.index")
    cache = ann.AnnCache()
    monkeypatch.setattr(ann, "CACHE", cache)
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    calls = []
    real_search = ann.ReadyIndex._ann_search
    def record(self, query_vector, k):
        calls.append(self.snapshot.token)
        return real_search(self, query_vector, k)
    monkeypatch.setattr(ann.ReadyIndex, "_ann_search", record)
    before = db.total_changes
    initial = sem.semantic_search(db, "q", use_ann=True)
    wait_build(cache)
    assert calls == []
    assert sem.semantic_search(db, "q", use_ann=True) == initial
    assert len(calls) == 1
    assert db.total_changes == before and not db.in_transaction


def test_missing_library_still_returns_exact_results(sem, db, ann, monkeypatch):
    cache = ann.AnnCache()
    monkeypatch.setattr(ann, "CACHE", cache)
    def unavailable(*a):
        raise ModuleNotFoundError("usearch")
    monkeypatch.setattr(ann.importlib, "import_module", unavailable)
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    assert sem.semantic_search(db, "q", use_ann=True)[0]["score"] == 1.0
    wait_build(cache)
    assert cache.last_error == "ModuleNotFoundError"
    assert sem.semantic_search(db, "q", use_ann=True)[0]["score"] == 1.0


def test_oversized_matrix_keeps_row_loop_fallback(sem, db, ann, monkeypatch):
    monkeypatch.setattr(sem, "_sem_matrix_max_rows", lambda: 0)
    monkeypatch.setattr(ann.CACHE, "acquire", lambda *a: pytest.fail("oversized matrix queued"))
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    assert sem.semantic_search(db, "q", use_ann=True)[0]["score"] == 1.0


@pytest.mark.parametrize("blob", [b"x", np.zeros(1024, dtype=np.float32).tobytes(),
                                 np.full(1024, np.nan, dtype=np.float32).tobytes()])
def test_malformed_vectors_never_enter_index(sem, db, ann, monkeypatch, blob):
    db.execute("UPDATE vector_chunks_semantic SET embedding=?", (blob,))
    db.commit()
    monkeypatch.setattr(ann.CACHE, "acquire", lambda *a: pytest.fail("malformed row queued"))
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    assert sem.semantic_search(db, "q", use_ann=True) == []


def test_external_vector_update_replaces_ann_generation_before_ttl(sem, db, ann, monkeypatch):
    from clm_lib.writer_admission import connect_writer
    seen = []
    monkeypatch.setattr(ann.CACHE, "acquire", lambda s, current: seen.append(s) or None)
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    assert sem.semantic_search(db, "q", use_ann=True)[0]["score"] == 1.0
    path = db.execute("PRAGMA database_list").fetchone()[2]
    writer = connect_writer(path, writer="s6_external_test")
    try:
        writer.execute("UPDATE vector_chunks_semantic SET embedding=?",
                       (np.eye(1, sem.DIM, 0, dtype=np.float32)[0].tobytes(),))
        writer.commit()
    finally:
        writer.close()
    assert sem.semantic_search(db, "q", use_ann=True)[0]["score"] == 0.0
    assert seen[0].token is not seen[1].token


def test_model_change_cannot_share_old_ann_snapshot(sem, db, ann, monkeypatch):
    seen = []
    monkeypatch.setattr(ann.CACHE, "acquire", lambda s, current: seen.append(s) or None)
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    sem.semantic_search(db, "q", use_ann=True)
    db.execute("UPDATE vector_chunks_semantic SET model_version='other'")
    db.commit()
    assert sem.semantic_search(db, "q", use_ann=True) == []
    assert sem.semantic_search(db, "q", model_version="other", use_ann=True)
    assert seen[0].token is not seen[1].token


def test_foreign_database_never_reuses_same_numeric_chunk_ids(sem, db, ann, monkeypatch, tmp_path):
    from clm_lib.writer_admission import connect_writer
    seen = []
    monkeypatch.setattr(ann.CACHE, "acquire", lambda s, current: seen.append(s) or None)
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    sem.semantic_search(db, "q", use_ann=True)
    other = connect_writer(tmp_path / "other.db", writer="s6_other_test")
    other.row_factory = sqlite3.Row
    try:
        sem.ensure_table(other)
        _seed_live_row(other, "foreign")
        sem.semantic_search(other, "q", use_ann=True)
    finally:
        other.close()
    assert seen[0].ids == seen[1].ids
    assert seen[0].token is not seen[1].token


def test_off_never_imports_optional_module(sem, db, monkeypatch):
    import sys
    monkeypatch.delitem(sys.modules, "clm_lib.semantic_ann", raising=False)
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.eye(1, sem.DIM, sem.DIM - 1)[0])
    assert sem.semantic_search(db, "q")[0]["score"] == 1.0
    assert "clm_lib.semantic_ann" not in sys.modules


@pytest.mark.parametrize("guard", ["budget", "available_ram"])
def test_denser_graph_cannot_spend_the_old_graph_memory_allowance(ann, monkeypatch, guard):
    """WHY: M32 doubles graph storage; admitting an M16-sized allowance risks OOM."""
    import psutil
    mat = matrix()
    n = len(mat)
    snap = ann.Snapshot(object(), (1, 2, 3), (1, 2, 3), mat)
    # This allowance fits M16 but must reject M32, before native allocation.
    between_graph_sizes = n * 768
    if guard == "budget":
        monkeypatch.setenv("CLM_ANN_MAX_BYTES", str(mat.nbytes * 3 + between_graph_sizes))
        monkeypatch.setattr(psutil, "virtual_memory", lambda: SimpleNamespace(available=10**9))
        reason = "working-set budget exceeded"
    else:
        monkeypatch.setenv("CLM_ANN_MAX_BYTES", str(8 * 1024**3))
        available = (mat.nbytes * 2 + between_graph_sizes) / 0.7
        monkeypatch.setattr(psutil, "virtual_memory", lambda: SimpleNamespace(available=available))
        reason = "insufficient available RAM"
    monkeypatch.setattr(ann.importlib, "import_module",
                        lambda *a: pytest.fail("underbudget graph reached native allocation"))
    with pytest.raises(MemoryError, match=reason):
        ann._build_index(snap, lambda: True)


def test_recall_tuning_preserves_bounded_single_threaded_snapshot_ingestion(ann, monkeypatch):
    """WHY: a denser graph must not turn batch ingestion into an unbounded parallel copy."""
    import psutil
    mat = np.tile(np.array([[1, 0, 0]], dtype=np.float32), (2050, 1))
    mat.setflags(write=False)
    ids = tuple(range(len(mat)))
    snap = ann.Snapshot(object(), ids, ids, mat)
    constructor, batches = {}, []

    class Backend:
        def __init__(self, **kwargs):
            constructor.update(kwargs)

        def add(self, keys, vectors, **kwargs):
            batches.append((keys.copy(), vectors.shape, kwargs))

    monkeypatch.setenv("CLM_ANN_MAX_BYTES", str(8 * 1024**3))
    monkeypatch.setattr(psutil, "virtual_memory", lambda: SimpleNamespace(available=10**9))
    monkeypatch.setattr(ann.importlib, "import_module",
                        lambda name: SimpleNamespace(Index=Backend))
    ready = ann._build_index(snap, lambda: True)
    assert ready.snapshot is snap
    assert constructor == {"ndim": 3, "metric": "cos", "dtype": "f32",
                           "connectivity": 32, "expansion_add": 512, "expansion_search": 128}
    assert [shape for _, shape, _ in batches] == [(1024, 3), (1024, 3), (2, 3)]
    assert all(kwargs == {"threads": 1, "copy": True} for _, _, kwargs in batches)
    np.testing.assert_array_equal(np.concatenate([keys for keys, _, _ in batches]),
                                  np.arange(2050, dtype=np.uint64))
