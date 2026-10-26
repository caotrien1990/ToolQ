"""WHY: corpus scoring is compute, never a reason to retain the SQLite writer fence."""
import sqlite3
import time
import numpy as np
import pytest
from clm_lib import writer_admission as admission
from clm_lib import interactive_hold as hold
from test_qnight_runner_p5_regressions import semantic, _seed_lineage, _utcnow


def setup(tmp_path, monkeypatch):
    db = tmp_path / "test.db"
    conn = admission.connect_writer(db, writer="semantic_embed")
    conn.row_factory = sqlite3.Row
    semantic.ensure_table(conn)
    _, survivor, survivor_chunk = _seed_lineage(conn, point_text="survivor", observation_count=2, salt="s")
    _, source, source_chunk = _seed_lineage(conn, point_text="source", observation_count=1, salt="new")
    vec = np.ones(1024, dtype=np.float32)
    conn.execute("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) VALUES(?,?,?,?,?,?)",
                 (survivor_chunk, survivor, vec.tobytes(), 1024, semantic.MODEL_VERSION, _utcnow()))
    conn.commit()
    monkeypatch.setattr(semantic, "embed_text", lambda *a: vec)
    monkeypatch.setattr(semantic, "_park_if_interactive_hold", lambda *a, **kw: False)
    monkeypatch.setattr(hold, "active", lambda *a: False)
    return db, conn, survivor, source, source_chunk


@pytest.mark.parametrize("helper", ["find_near_duplicate", "detect_potential_contradiction"])
def test_corpus_compute_releases_slot_and_sqlite_fence(tmp_path, monkeypatch, helper):
    db, conn, _, _, _ = setup(tmp_path, monkeypatch)
    seen = []
    monkeypatch.setattr(semantic, "find_near_duplicate", lambda *a: None)
    monkeypatch.setattr(semantic, "detect_potential_contradiction", lambda *a: [])
    def check(*a):
        seen.append(True)
        assert not conn.in_transaction and not conn.admission_owned
        slot = admission._Slot(db)
        slot.acquire(time.monotonic() + .1)
        try:
            peer = sqlite3.connect(db, timeout=.1)
            try:
                peer.execute("BEGIN IMMEDIATE")
                peer.rollback()
            finally:
                peer.close()
        finally:
            slot.release()
        return None if helper == "find_near_duplicate" else []
    monkeypatch.setattr(semantic, helper, check)
    try:
        result = semantic.index(conn, apply=True)
        assert seen and result["errors"] == 0 and result["inserted"] == 1
    finally:
        conn.close()


@pytest.mark.parametrize("change", ["target_vector", "source_text", "source_eligibility"])
def test_precomputed_decision_is_revalidated_before_mutation(tmp_path, monkeypatch, change):
    db, conn, survivor, source, source_chunk = setup(tmp_path, monkeypatch)
    def compute(*a):
        peer = sqlite3.connect(db, timeout=.1)
        try:
            if change == "target_vector":
                peer.execute("UPDATE vector_chunks_semantic SET embedding=? WHERE point_id=?",
                             (np.zeros(1024, dtype=np.float32).tobytes(), survivor))
            elif change == "source_text":
                peer.execute("UPDATE rag_chunks SET chunk_text='replacement' WHERE id=?", (source_chunk,))
            else:
                peer.execute("UPDATE distilled_points SET vector_eligible=0 WHERE id=?", (source,))
            peer.commit()
        finally:
            peer.close()
        return survivor
    monkeypatch.setattr(semantic, "find_near_duplicate", compute)
    monkeypatch.setattr(semantic, "detect_potential_contradiction", lambda *a: [])
    try:
        result = semantic.index(conn, apply=True)
        assert result["errors"] == 0 and result.get("stale_skipped") == 1
        assert result["inserted"] == result["merged"] == 0
        assert conn.execute("SELECT observation_count FROM distilled_points WHERE id=?", (survivor,)).fetchone()[0] == 2
    finally:
        conn.close()
