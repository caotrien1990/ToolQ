"""ST04w: transient lock on except-path conn.rollback() must retry cleanup.

Invariant: after a row error with an open savepoint, ROLLBACK TO fails
non-busy so fallback conn.rollback() runs. First rollback "database is
locked" must not abort index(). Production raises out of the except.
"""
from __future__ import annotations

import sqlite3

import numpy as np

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row


def _unit(sem):
    vec = np.zeros(sem.DIM, dtype=np.float32)
    vec[0] = 1
    return vec


def test_transient_lock_on_rollback_fallback_retries_cleanup(tmp_path, monkeypatch):
    sem = _load()
    monkeypatch.setattr(sem, "_park_if_interactive_hold", lambda *a, **k: False)
    monkeypatch.setattr(sem, "_yield_if_interactive_hold", lambda: None)
    monkeypatch.setattr(sem, "embed_text", lambda *a, **k: _unit(sem))
    monkeypatch.setattr(
        sem.urllib.request,
        "urlopen",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("network forbidden")),
    )
    monkeypatch.setattr(sem, "_commit_index_batch", lambda *a, **k: None)
    monkeypatch.setattr(sem, "find_near_duplicate", lambda *a, **k: None)

    conn = sqlite3.connect(tmp_path / "lock_rollback_fallback.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "canonical")
    pid = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(1,'subject','pending-rb-fb','now',1)"
    ).lastrowid
    cid = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,1,'codex','s','s','pending-rb-fb','now')",
        (pid,),
    ).lastrowid
    conn.commit()

    class LockedRollbackFallbackOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact.startswith(
                "INSERT INTO VECTOR_CHUNKS_SEMANTIC (CHUNK_ID, POINT_ID, "
                "EMBEDDING, DIM, MODEL_VERSION, CREATED_AT)"
            ):
                raise RuntimeError("forced row error after savepoint")
            if compact.startswith("ROLLBACK TO SAVEPOINT SEMANTIC_INDEX_ROW"):
                raise RuntimeError("forced rollback-to fail")
            return self._inner.execute(sql, *args, **kwargs)

        def rollback(self):
            self.hits += 1
            if self.hits == 1:
                raise sqlite3.OperationalError("database is locked")
            return self._inner.rollback()

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedRollbackFallbackOnce(conn)
    stats = sem.index(locked, apply=True)
    assert locked.hits >= 2, locked.hits
    assert int(stats["errors"]) == 1, stats
    assert int(stats["inserted"]) == 0, stats
    assert conn.execute(
        "SELECT count(*) FROM vector_chunks_semantic WHERE chunk_id=?",
        (cid,),
    ).fetchone()[0] == 0
    conn.execute("SELECT 1").fetchone()
    conn.close()
