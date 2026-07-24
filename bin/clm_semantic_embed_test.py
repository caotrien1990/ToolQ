"""Tests for clm_semantic_embed.py against backup copy librarian_cp01.db.

Embedding server must be live at http://127.0.0.1:8089.
"""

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

BACKUP_DB = Path(r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\backups\devine_cp01_20260701\librarian_cp01.db")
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


if __name__ == "__main__":
    test_all()
