"""Tests for clm_semantic_embed.py against backup copy librarian_cp01.db.

Embedding server must be live at http://127.0.0.1:8089.
"""

# pyright: reportArgumentType=false, reportOptionalMemberAccess=false, reportInvalidTypeForm=false, reportUndefinedVariable=false, reportReturnType=false, reportOperatorIssue=false, reportCallIssue=false, reportGeneralTypeIssues=false
from __future__ import annotations

import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

import numpy as np
from clm_semantic_embed import (
    DIM,
    MODEL_VERSION,
    embed_text,
    ensure_table,
    index,
    select_pending,
    semantic_search,
)

BACKUP_DB = Path(r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\backups\v1_embed\librarian_before_resurrect_053207.db")
MODEL_URL = "http://127.0.0.1:8089/v1/embeddings"


def test_all() -> None:
    assert BACKUP_DB.exists(), f"Backup DB not found: {BACKUP_DB}"

    tmp_dir = Path(tempfile.mkdtemp())
    tmp_path = tmp_dir / "test.db"
    try:
        shutil.copy2(BACKUP_DB, tmp_path)
        conn = sqlite3.connect(str(tmp_path))
        conn.row_factory = sqlite3.Row

        # 1. Table creation
        ensure_table(conn)
        tables = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='vector_chunks_semantic'"
        ).fetchall()]
        assert "vector_chunks_semantic" in tables, "Table not created"
        print("[PASS] table vector_chunks_semantic created")

        # 2. Index --apply limit 5
        stats = index(conn, apply=True, limit=5, model_url=MODEL_URL)
        n_inserted = stats["inserted"]
        n_encoded = stats["encoded"]
        n_errors = stats["errors"]
        # Some chunks may fail due to server-side 500 (text too long) -- spec allows skip+count
        assert n_inserted + n_errors <= 5, f"total exceeds limit: {stats}"
        assert n_inserted > 0, f"nothing inserted: {stats}"
        count = conn.execute("SELECT COUNT(*) FROM vector_chunks_semantic").fetchone()[0]
        assert count == n_inserted, f"row count {count} != inserted {n_inserted}"
        print(f"[PASS] indexed: inserted={n_inserted}, encoded={n_encoded}, errors={n_errors} (limit 5)")

        # 3. Verify blob dim=1024
        rows = conn.execute(
            "SELECT id, chunk_id, dim, LENGTH(embedding) as blob_bytes FROM vector_chunks_semantic"
        ).fetchall()
        for row in rows:
            assert row["dim"] == DIM, f"dim mismatch: {row['dim']}"
            assert row["blob_bytes"] == DIM * 4, f"blob_bytes mismatch: {row['blob_bytes']}"
        print(f"[PASS] all {len(rows)} rows: dim={DIM}, blob_bytes={DIM * 4}")

        # 4. Idempotent re-run -> 0 new
        time.sleep(0.1)
        stats2 = index(conn, apply=True, limit=5, model_url=MODEL_URL)
        count2 = conn.execute("SELECT COUNT(*) FROM vector_chunks_semantic").fetchone()[0]
        assert count2 == count, f"idempotent fail: {count} -> {count2}"
        assert stats2["inserted"] == 0, f"re-run inserted {stats2['inserted']}"
        print(f"[PASS] idempotent: 0 new rows, total={count2}")

        # 5. Semantic search descending scores in [0,1]
        results = semantic_search(conn, "vector embedding search", top_k=5, model_url=MODEL_URL)
        assert len(results) > 0, "search returned empty"
        scores = [r["score"] for r in results]
        for s in scores:
            assert 0.0 <= s <= 1.0, f"score out of [0,1]: {s}"
        assert scores == sorted(scores, reverse=True), f"scores not descending: {scores}"
        print(f"[PASS] search: {len(results)} hits, scores={[round(s, 3) for s in scores]}")

        # 6. Blob roundtrip float32
        row0 = conn.execute("SELECT embedding FROM vector_chunks_semantic LIMIT 1").fetchone()
        vec = np.frombuffer(row0["embedding"], dtype=np.float32)
        assert vec.shape == (DIM,), f"roundtrip shape: {vec.shape}"
        assert vec.dtype == np.float32, f"roundtrip dtype: {vec.dtype}"
        norm = float(np.linalg.norm(vec))
        assert 0.9 < norm < 1.1, f"unexpected norm: {norm}"
        print(f"[PASS] blob roundtrip: shape={vec.shape}, norm={norm:.4f}")

        conn.close()
        print("\n=== ALL TESTS PASSED ===")
    finally:
        # Cleanup: close any lingering handles
        import gc
        gc.collect()
        time.sleep(0.2)
        try:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        except Exception:
            pass



def test_resurrect_soft_deleted_vectors() -> None:
    """Regression for V1 embed coverage gap (2026-08-11).

    WHY: previously, select_pending LEFT JOINed vector_chunks_semantic WITHOUT
    filtering v.deleted_at IS NULL, so chunks whose only VCS row was soft-deleted
    (e.g. by a prior low-confidence purge or a stale near-dup mark) were
    permanently invisible to the indexer even though the chunk itself was live,
    pending, and not rejected/quarantine. INSERT OR IGNORE then silently did
    nothing because of the UNIQUE(chunk_id, model_version) constraint, so the
    soft-deleted row could never be resurrected.

    Invariant: a live, trust-eligible chunk whose VCS row is soft-deleted must
    be re-embedded on the next index run when it is no longer a near-duplicate
    of a live canonical point. vector_eligible=0 must not block embedding.
    rejected/quarantine must still be excluded.
    """
    assert BACKUP_DB.exists(), f"Backup DB not found: {BACKUP_DB}"

    tmp_dir = Path(tempfile.mkdtemp())
    tmp_path = tmp_dir / "test_resurrect.db"
    try:
        shutil.copy2(BACKUP_DB, tmp_path)
        conn = sqlite3.connect(str(tmp_path))
        conn.row_factory = sqlite3.Row
        ensure_table(conn)

        # Find a live trust-eligible chunk to use as the test subject.
        row = conn.execute(
            """
            SELECT r.id AS chunk_id, r.point_id, r.chunk_text
            FROM rag_chunks r
            JOIN distilled_points dp ON dp.id = r.point_id
            JOIN raw_turns rt ON rt.id = r.raw_turn_id
            WHERE r.deleted_at IS NULL AND dp.deleted_at IS NULL AND rt.deleted_at IS NULL
              AND COALESCE(dp.qwen_verify_status, '') NOT IN ('rejected', 'quarantine')
              AND COALESCE(dp.verify_status, '') NOT IN ('rejected', 'quarantine')
              AND LENGTH(TRIM(COALESCE(r.chunk_text, ''))) > 0
            LIMIT 1
            """
        ).fetchone()
        assert row, "no live chunk available for test"
        chunk_id = int(row["chunk_id"])

        # 1. Index it once so it has a live VCS row.
        stats = index(conn, apply=True, limit=200, model_url=MODEL_URL)
        assert stats["errors"] == 0, f"unexpected errors: {stats}"
        vcs = conn.execute(
            "SELECT deleted_at FROM vector_chunks_semantic WHERE chunk_id=? AND model_version=?",
            (chunk_id, MODEL_VERSION),
        ).fetchone()
        assert vcs and vcs["deleted_at"] is None, "chunk not indexed live"
        print(f"[PASS] chunk {chunk_id} initially indexed live")

        # 2. Simulate an external purge: soft-delete its VCS row (e.g. 'low confidence extractive').
        conn.execute(
            "UPDATE vector_chunks_semantic SET deleted_at=?, deleted_by=?, deleted_reason=? WHERE chunk_id=? AND model_version=?",
            ("2026-08-11T00:00:00+00:00", "test_purge", "low confidence extractive", chunk_id, MODEL_VERSION),
        )
        conn.commit()
        # Sanity: select_pending must now see this chunk again.
        pending_ids = {int(r["chunk_id"]) for r in select_pending(conn, MODEL_VERSION)}
        assert chunk_id in pending_ids, "select_pending missed soft-deleted chunk"
        print(f"[PASS] select_pending sees soft-deleted chunk {chunk_id}")

        # 3. Re-run index: the soft-deleted row must be resurrected (deleted_at=NULL).
        stats2 = index(conn, apply=True, limit=500, model_url=MODEL_URL)
        assert stats2["errors"] == 0, f"unexpected errors on re-index: {stats2}"
        vcs2 = conn.execute(
            "SELECT deleted_at, deleted_reason FROM vector_chunks_semantic WHERE chunk_id=? AND model_version=?",
            (chunk_id, MODEL_VERSION),
        ).fetchone()
        # Either resurrected (deleted_at NULL) OR correctly suppressed again as near-dup.
        # For 'low confidence extractive' purge state with no live near-dup match, expected resurrect.
        if vcs2["deleted_at"] is None:
            print(f"[PASS] chunk {chunk_id} resurrected (deleted_at=NULL)")
        else:
            # Acceptable alternate: still soft-deleted with near_duplicate_of reason.
            assert (vcs2["deleted_reason"] or "").startswith("near_duplicate_of:"),                 f"unexpected persistent suppression: {dict(vcs2)}"
            print(f"[PASS] chunk {chunk_id} correctly re-suppressed as near-dup")

        # 4. Rejected/quarantine must remain excluded.
        rej_count = conn.execute(
            """
            SELECT COUNT(*) FROM rag_chunks r
            JOIN distilled_points dp ON dp.id = r.point_id
            WHERE r.deleted_at IS NULL AND dp.deleted_at IS NULL
              AND (COALESCE(dp.qwen_verify_status, '') IN ('rejected', 'quarantine')
                   OR COALESCE(dp.verify_status, '') IN ('rejected', 'quarantine'))
            """
        ).fetchone()[0]
        if rej_count > 0:
            pending_ids2 = {int(r["chunk_id"]) for r in select_pending(conn, MODEL_VERSION)}
            rej_chunk = conn.execute(
                """
                SELECT r.id FROM rag_chunks r
                JOIN distilled_points dp ON dp.id = r.point_id
                WHERE r.deleted_at IS NULL AND dp.deleted_at IS NULL
                  AND (COALESCE(dp.qwen_verify_status, '') IN ('rejected', 'quarantine')
                       OR COALESCE(dp.verify_status, '') IN ('rejected', 'quarantine'))
                LIMIT 1
                """
            ).fetchone()
            assert int(rej_chunk[0]) not in pending_ids2, "rejected/quarantine chunk leaked into pending"
            print(f"[PASS] rejected/quarantine still excluded from pending")

        conn.close()
    finally:
        import gc
        gc.collect()
        time.sleep(0.2)
        try:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        except Exception:
            pass


if __name__ == "__main__":
    test_all()
    test_resurrect_soft_deleted_vectors()
