# pyright: reportArgumentType=false, reportIncompatibleMethodOverride=false
# WHY: the fake response read() intentionally narrows the signature for the seam
# under test and headers are passed as a plain dict; same header as
# test_room_0309_gatekeeper.py.
"""Embedding boundaries: no network, production DB, or service activity."""
from __future__ import annotations

import io
import json
import sqlite3
import urllib.error
from pathlib import Path

import numpy as np
import pytest

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row


@pytest.fixture
def sem(monkeypatch):
    module = _load()
    monkeypatch.setattr(module.urllib.request, "urlopen", lambda *a, **k: (_ for _ in ()).throw(AssertionError("network forbidden")))
    monkeypatch.setattr(module, "_park_if_interactive_hold", lambda *a, **k: False)
    monkeypatch.setattr(module, "_yield_if_interactive_hold", lambda: None)
    module.invalidate_live_rows_cache()
    return module


def unit(sem):
    vec = np.zeros(sem.DIM, dtype=np.float32)
    vec[0] = 1
    return vec


@pytest.fixture
def db(sem, tmp_path):
    conn = sqlite3.connect(tmp_path / "isolated.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "canonical")
    yield conn
    conn.close()


@pytest.mark.parametrize("bad", [b"x", [float("nan")], [float("inf")], [[1, 0]], []])
def test_invalid_vectors_do_not_enter_similarity(sem, bad):
    assert sem._as_unit_vec(bad) is None
    assert sem.find_near_duplicate([1, 0], [(1, bad), (2, [1, 0])]) == 2
    assert sem.detect_potential_contradiction([1, 0], [(1, bad)]) == []


def test_wrong_dimension_candidate_is_skipped(sem):
    assert sem.find_near_duplicate([1, 0], [(1, [1]), (2, [1, 0])]) == 2
    assert sem.detect_potential_contradiction([1, 0], [(1, [1])]) == []


@pytest.mark.parametrize("embedding", [[1] * 1023, [[1]] * 1024, [float("nan")] * 1024, [0] * 1024, "1" * 1024])
def test_http_embedding_shape_and_values_are_validated(sem, monkeypatch, embedding):
    response = io.BytesIO(json.dumps({"data": [{"embedding": embedding}]}).encode())
    monkeypatch.setattr(sem.urllib.request, "urlopen", lambda *a, **k: response)
    with pytest.raises((ValueError, RuntimeError)):
        sem._embed_segment("input", sem.DEFAULT_MODEL_URL)
    assert response.closed


def test_http_embedding_read_is_bounded_and_normalized(sem, monkeypatch):
    class Response(io.BytesIO):
        def read(self, size=-1):
            assert 0 < size <= 4 * 1024 * 1024
            return super().read(size)
    response = Response(json.dumps({"data": [{"embedding": (unit(sem) * 3).tolist()}]}).encode())
    monkeypatch.setattr(sem.urllib.request, "urlopen", lambda *a, **k: response)
    vec = sem._embed_segment("input", sem.DEFAULT_MODEL_URL)
    assert np.linalg.norm(vec) == pytest.approx(1)
    assert response.closed


def test_transport_retry_keeps_identical_segmentation(sem, monkeypatch):
    calls = []
    def segment(text, _url):
        calls.append(text)
        if len(calls) == 1:
            raise TimeoutError("temporary")
        return unit(sem)
    monkeypatch.setattr(sem, "_embed_segment", segment)
    sem.embed_text("x" * 450)
    assert calls == ["x" * 450, "x" * 450]


def test_long_unbroken_token_is_bounded_before_http(sem, monkeypatch):
    calls = []
    def segment(text, _url):
        calls.append(text)
        assert len(text) <= sem._MAX_EMBED_CHARS
        return unit(sem)
    monkeypatch.setattr(sem, "_embed_segment", segment)
    sem.embed_text("x" * 1400)
    assert "".join(calls) == "x" * 1400


def test_http_size_error_retries_smaller_and_closes_error(sem, monkeypatch):
    calls = []
    error_body = io.BytesIO(b'{"error":"input too large"}')
    def send(req, **kwargs):
        calls.append(json.loads(req.data)["input"])
        if len(calls) == 1:
            raise urllib.error.HTTPError(req.full_url, 413, "too large", {}, error_body)
        return io.BytesIO(json.dumps({"data": [{"embedding": unit(sem).tolist()}]}).encode())
    monkeypatch.setattr(sem.urllib.request, "urlopen", send)
    sem.embed_text("x" * 450)
    assert calls == ["x" * 450, "x" * 300, "x" * 150]
    assert error_body.closed


def test_self_write_invalidates_cache_even_without_explicit_hook(sem, db):
    assert sem.select_live_semantic_rows(db)
    db.execute("UPDATE distilled_points SET deleted_at='gone'")
    db.commit()
    assert sem.select_live_semantic_rows(db) == []


def test_uncommitted_rows_are_never_reused_after_rollback(sem, db):
    db.execute("UPDATE distilled_points SET deleted_at='gone'")
    assert sem.select_live_semantic_rows(db) == []
    db.rollback()
    assert len(sem.select_live_semantic_rows(db)) == 1


def test_new_connection_never_reuses_same_file_counter_from_old_connection(sem, db):
    path = db.execute("PRAGMA database_list").fetchone()[2]
    assert sem.select_live_semantic_rows(db)
    writer = sqlite3.connect(path)
    writer.execute("UPDATE distilled_points SET deleted_at='gone'")
    writer.commit()
    writer.close()
    reader = sqlite3.connect(path)
    reader.row_factory = sqlite3.Row
    try:
        assert sem.select_live_semantic_rows(reader) == []
    finally:
        reader.close()


def test_search_skips_corrupt_rows_and_exposes_rrf_id(sem, monkeypatch):
    good = unit(sem)
    monkeypatch.setattr(sem, "embed_text", lambda *a: good)
    monkeypatch.setattr(sem, "select_live_semantic_rows", lambda *a: [
        {"chunk_id": 1, "point_id": 1, "embedding": b"x"},
        {"chunk_id": 2, "point_id": 2, "embedding": np.zeros(2, dtype=np.float32).tobytes()},
        {"chunk_id": 3, "point_id": 3, "embedding": (good * 3).tobytes()},
    ])
    result = sem.semantic_search(None, "query")
    assert [row["id"] for row in result] == [3]
    assert result[0]["score"] == pytest.approx(1)
    assert sem.rrf_fuse(result)[0]["id"] == 3


def test_index_dry_run_does_not_run_schema_or_commit(sem, db, monkeypatch):
    monkeypatch.setattr(sem, "ensure_table", lambda *a: pytest.fail("dry-run schema mutation"))
    stats = sem.index(db, apply=False)
    assert stats["dry_run"] is True


def test_search_cli_is_read_only(sem, db, monkeypatch):
    path = db.execute("PRAGMA database_list").fetchone()[2]
    monkeypatch.setattr(sem, "ensure_table", lambda *a: pytest.fail("search schema mutation"))
    def search(conn, *a, **k):
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("CREATE TABLE unexpected_write(id)")
        return []
    monkeypatch.setattr(sem, "semantic_search", search)
    assert sem.main(["--db", path, "--search", "query"]) == 0


def test_open_failure_releases_acquired_slot(sem, monkeypatch, tmp_path):
    marker = tmp_path / "owned.running"
    released = []
    monkeypatch.setattr(sem, "_acquire_embed_slot", lambda **k: (marker, ""))
    monkeypatch.setattr(sem, "_release_embed_slot", released.append)
    monkeypatch.setattr(sem, "_connect_embed_db", lambda *a, **k: (_ for _ in ()).throw(sqlite3.OperationalError("injected")))
    assert sem.main(["--index", "--apply", "--db", str(tmp_path / "missing" / "x.db")]) == 1
    assert released == [marker]


def pending(sem, db, same_point=False):
    if same_point:
        pid = 1
    else:
        pid = db.execute("INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) VALUES(1,'subject','new','now',1)").lastrowid
    cid = db.execute("INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) VALUES(?,1,'codex','s','s','new','now')", (pid,)).lastrowid
    db.commit()
    return pid, cid


def test_old_tombstone_gets_near_duplicate_disposition_once(sem, db, monkeypatch):
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.frombuffer(db.execute("SELECT embedding FROM vector_chunks_semantic WHERE chunk_id=1").fetchone()[0], dtype=np.float32))
    pid, cid = pending(sem, db)
    db.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at,deleted_at,deleted_reason) VALUES(?,?,?,1024,?,'now','old','old-reindex')", (cid, pid, unit(sem).tobytes(), sem.MODEL_VERSION))
    db.commit()
    before = db.execute("SELECT observation_count FROM distilled_points WHERE id=1").fetchone()[0]
    stats = sem.index(db, apply=True)
    assert stats["merged"] == 1
    assert stats["remaining"] == 0
    assert sem.index(db, apply=True)["merged"] == 0
    assert db.execute("SELECT observation_count FROM distilled_points WHERE id=1").fetchone()[0] == before + 1


def test_self_vector_does_not_hide_other_duplicate(sem, db, monkeypatch):
    pid, cid = pending(sem, db)
    blob = db.execute("SELECT embedding FROM vector_chunks_semantic WHERE chunk_id=1").fetchone()[0]
    db.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) VALUES(?,?,?,1024,?,'now')", (cid, pid, blob, sem.MODEL_VERSION))
    db.commit()
    pending(sem, db, same_point=True)
    monkeypatch.setattr(sem, "embed_text", lambda *a: np.frombuffer(blob, dtype=np.float32))
    stats = sem.index(db, apply=True)
    assert stats["merged"] == 1
    assert db.execute("SELECT observation_count FROM distilled_points WHERE id=?", (pid,)).fetchone()[0] == 2


def test_maintenance_vectors_exclude_rejected_points(sem, db):
    db.execute("UPDATE distilled_points SET verify_status='rejected',vector_eligible=1")
    db.commit()
    assert sem.select_live_point_vectors(db) == []


def test_delete_during_embedding_never_publishes_vector(sem, db, monkeypatch):
    pid, cid = pending(sem, db)
    path = db.execute("PRAGMA database_list").fetchone()[2]
    def embed(*args):
        with sqlite3.connect(path, timeout=0) as other:
            other.execute("CREATE TABLE IF NOT EXISTS writer_probe(v INTEGER)")
            other.execute("UPDATE distilled_points SET deleted_at='gone' WHERE id=?", (pid,))
            other.execute("INSERT INTO writer_probe VALUES(1)")
            other.commit()
        return unit(sem)
    monkeypatch.setattr(sem, "embed_text", embed)
    stats = sem.index(db, apply=True)
    assert db.execute("SELECT count(*) FROM vector_chunks_semantic WHERE chunk_id=?", (cid,)).fetchone()[0] == 0
    assert db.execute("SELECT count(*) FROM writer_probe").fetchone()[0] == 1
    assert stats["inserted"] == stats["merged"] == 0


@pytest.mark.parametrize("column", ["verify_status", "qwen_verify_status"])
@pytest.mark.parametrize("status", ["rejected", "quarantine"])
def test_semantic_serving_rows_exclude_non_servable_points(sem, db, column, status):
    # F4: the semantic cache load is a serving producer. A rejected/quarantine
    # verdict on EITHER column must hide the chunk, or /query serves it.
    assert len(sem.select_live_semantic_rows(db)) == 1
    db.execute(f"UPDATE distilled_points SET {column}=?", (status,))
    db.commit()
    assert sem.select_live_semantic_rows(db) == []


@pytest.mark.parametrize("column", ["verify_status", "qwen_verify_status"])
@pytest.mark.parametrize("status", ["rejected", "quarantine"])
def test_pending_selector_skips_non_servable_points(sem, db, column, status):
    # F4: a verdict that forbids serving a point also forbids indexing it, so
    # select_pending must not hand a rejected/quarantine point to the embedder.
    # Positive control first: the chunk IS pending while its point is servable.
    pid, cid = pending(sem, db)
    assert cid in [row["chunk_id"] for row in sem.select_pending(db)]
    db.execute(f"UPDATE distilled_points SET {column}=? WHERE id=?", (status, pid))
    db.commit()
    assert cid not in [row["chunk_id"] for row in sem.select_pending(db)]


@pytest.mark.parametrize("column", ["verify_status", "qwen_verify_status"])
@pytest.mark.parametrize("status", ["rejected", "quarantine"])
def test_verdict_during_embedding_never_publishes_vector(sem, db, monkeypatch, column, status):
    # F4: the verdict can land while the HTTP embed runs, after select_pending
    # already chose the row, so its filter cannot cover this window. The per-row
    # recheck is the last gate before publish.
    pid, cid = pending(sem, db)
    path = db.execute("PRAGMA database_list").fetchone()[2]
    def embed(*args):
        other = sqlite3.connect(path, timeout=0)
        try:
            other.execute(f"UPDATE distilled_points SET {column}=? WHERE id=?", (status, pid))
            other.commit()
        finally:
            other.close()
        return unit(sem)
    monkeypatch.setattr(sem, "embed_text", embed)
    stats = sem.index(db, apply=True)
    assert db.execute("SELECT count(*) FROM vector_chunks_semantic WHERE chunk_id=?", (cid,)).fetchone()[0] == 0
    assert stats.get("stale_skipped", 0) == 1
