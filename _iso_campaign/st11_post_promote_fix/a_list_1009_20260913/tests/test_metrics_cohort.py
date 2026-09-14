import json
import sqlite3
from contextlib import contextmanager
from dataclasses import replace
from typing import cast

import pytest
from metrics_cohort import Cohort, measure
from ret_ui_snapshot_gate import WindowProof, run_scheduled_snapshot
from snapshot_artifact import envelope, publish_clone


def corpus():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE raw_turns(id PRIMARY KEY, deleted_at);
        CREATE TABLE distilled_points(id PRIMARY KEY, raw_turn_id, deleted_at,
            vector_eligible, verify_status, qwen_verify_status);
        CREATE TABLE rag_chunks(id PRIMARY KEY, point_id, raw_turn_id, deleted_at, chunk_text);
        CREATE TABLE vector_chunks_semantic(chunk_id, point_id, model_version, dim, deleted_at, embedding);
        INSERT INTO raw_turns VALUES(1,NULL),(2,'dead');
        INSERT INTO distilled_points VALUES
          (1,1,NULL,1,'verified','semantic_verified'),
          (2,1,NULL,1,'rejected','rejected'),
          (3,2,NULL,1,'verified','semantic_verified');
        INSERT INTO rag_chunks VALUES
          (1,1,1,NULL,'good'),(2,1,1,NULL,'wrong model'),(3,1,1,NULL,'wrong dim'),
          (4,1,1,'dead','deleted'),(5,2,1,NULL,'rejected'),(6,3,2,NULL,'dead ancestor'),
          (7,1,1,NULL,'wrong point'),(8,1,1,NULL,'truncated vector');
        INSERT INTO vector_chunks_semantic VALUES
          (1,1,'m',2,NULL,zeroblob(8)),(1,1,'m',2,NULL,zeroblob(8)),
          (2,1,'other',2,NULL,zeroblob(8)),(3,1,'m',3,NULL,zeroblob(12)),
          (7,2,'m',2,NULL,zeroblob(8)),(8,1,'m',2,NULL,zeroblob(4));
    """)
    return conn


def basis():
    return Cohort(tuple(range(1, 9)), (1, 2, 3), "m", 2, "test-policy", "2026-09-14T00:00:00Z")


def test_fixed_denominator_exact_vector_identity_and_exclusions():
    conn = corpus()
    try:
        value = measure(conn, basis())
        assert value["status"] == "measured"
        assert (value["frozen_chunks"], value["_total_chunks"], value["_vector_chunks"]) == (8, 5, 1)
        assert value["vector_pct"] == 20
        assert (value["_total_points"], value["_verified_points"], value["verify_pct"]) == (2, 1, 50)
        assert sum(value["exclusions"].values()) == 4
        conn.execute("INSERT INTO rag_chunks VALUES(99,1,1,NULL,'new arrival')")
        conn.commit()
        again = measure(conn, basis())
        assert again["basis"]["sha256"] == value["basis"]["sha256"]
        assert again["_total_chunks"] == 5
        assert not conn.in_transaction
    finally:
        conn.close()


def test_missing_schema_is_unknown_and_does_not_create_schema():
    conn = sqlite3.connect(":memory:")
    try:
        result = measure(conn, basis())
        assert result["status"] == "unknown" and result["vector_pct"] is None
        assert conn.execute("SELECT name FROM sqlite_master").fetchall() == []
    finally:
        conn.close()


def test_missing_fixed_ids_are_disclosed_and_outer_transaction_preserved():
    conn = corpus()
    try:
        conn.execute("BEGIN")
        value = measure(conn, replace(basis(), chunk_ids=(999,), point_ids=(999,)))
        assert value["exclusions"] == {"chunk_missing_or_deleted": 1, "point_missing_or_dead_ancestor": 1}
        assert value["vector_pct"] is None and value["verify_pct"] is None
        assert conn.in_transaction
    finally:
        conn.close()


@pytest.mark.parametrize("ids", [(1, 1), (True,), (), tuple(range(1, 1002))])
def test_invalid_cohort_rejected_before_sql(ids):
    class Forbidden:
        def __getattr__(self, name):
            raise AssertionError("invalid basis must fail before database access")
    with pytest.raises(ValueError, match="COHORT_IDS"):
        measure(cast(sqlite3.Connection, Forbidden()), replace(basis(), chunk_ids=ids))


def test_cohort_hash_canonical_and_model_sensitive():
    assert basis().basis()["sha256"] == replace(basis(), chunk_ids=tuple(range(8, 0, -1))).basis()["sha256"]
    assert basis().basis()["sha256"] != replace(basis(), model_version="next").basis()["sha256"]


def test_snapshot_gate_envelope_and_atomic_clone_publication(tmp_path):
    (tmp_path / ".snapshot-clone-owner.json").write_text(json.dumps({"owner": "test"}))
    conn = corpus()
    held = []
    @contextmanager
    def window():
        held.append(True)
        try:
            yield WindowProof("test", "lease", True, 0, 99, lambda: bool(held))
        finally:
            held.clear()
    def build():
        assert held
        return envelope({"db": {}, "coverage": measure(conn, basis())}, task_epoch=2,
                        source_head="fixture", dirty_files={"source.py": "a" * 64}, duration_seconds=0.1)
    def publish(body):
        assert held
        publish_clone(body, tmp_path / "metrics.json", clone_root=tmp_path, owner="test")
    try:
        result = run_scheduled_snapshot(window, build, publish, clock=lambda: 100)
        assert result["executed"] and not held
        saved = json.loads((tmp_path / "metrics.json").read_text())
        assert saved["coverage"]["vector_pct"] == 20 and saved["task_epoch"] == 2
        assert len(saved["source"]["dirty_sha256"]) == 64
        before = (tmp_path / "metrics.json").read_bytes()
        with pytest.raises(ValueError, match="OWNER_MISMATCH"):
            publish_clone(saved, tmp_path / "metrics.json", clone_root=tmp_path, owner="foreign")
        assert (tmp_path / "metrics.json").read_bytes() == before
    finally:
        conn.close()


def test_publish_failure_preserves_previous_artifact(tmp_path, monkeypatch):
    import snapshot_artifact
    (tmp_path / ".snapshot-clone-owner.json").write_text(json.dumps({"owner": "test"}))
    target = tmp_path / "metrics.json"
    target.write_text("previous")
    body = envelope({}, task_epoch=1, source_head="test", dirty_files={}, duration_seconds=0)
    def fail(*args):
        raise OSError("injected publication failure")
    monkeypatch.setattr(snapshot_artifact.os, "replace", fail)
    with pytest.raises(OSError):
        publish_clone(body, target, clone_root=tmp_path, owner="test")
    assert target.read_text() == "previous"
    assert len(list(tmp_path.glob("*.pending"))) == 1
