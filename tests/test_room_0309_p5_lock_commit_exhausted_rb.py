"""ST04al: first rollback after exhausted commit lock must retry.

Invariant: all commit() locked; first rollback OperationalError
('database is locked') retries. rb_hits>=2; commit_failures>=1.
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


def test_exhausted_commit_rollback_lock_retries(tmp_path, monkeypatch):
    sem = _load()
    monkeypatch.setenv("CLM_EMBED_COMMIT_EVERY", "1")
    monkeypatch.setattr(sem, "_park_if_interactive_hold", lambda *a, **k: False)
    monkeypatch.setattr(sem, "_yield_if_interactive_hold", lambda: None)
    monkeypatch.setattr(sem.time, "sleep", lambda *_a, **_k: None)
    monkeypatch.setattr(sem, "embed_text", lambda *a, **k: _unit(sem))
    monkeypatch.setattr(
        sem.urllib.request,
        "urlopen",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("network forbidden")),
    )
    monkeypatch.setattr(sem, "ensure_table", lambda *_a, **_k: None)

    db_path = tmp_path / "lock_commit_exhausted_rb.db"
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    sem.ensure_schema(conn)
    _seed_live_row(conn, "canonical")
    pid = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(1,'subject','pending-commit-exh-rb','now',1)"
    ).lastrowid
    conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,1,'codex','s','s','pending-commit-exh-rb','now')",
        (pid,),
    )
    conn.commit()

    class LockedRollbackOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0
            self.rb_hits = 0

        def commit(self):
            self.hits += 1
            raise sqlite3.OperationalError("database is locked")

        def rollback(self):
            self.rb_hits += 1
            if self.rb_hits == 1:
                raise sqlite3.OperationalError("database is locked")
            return self._inner.rollback()

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedRollbackOnce(conn)
    stats = sem.index(locked, apply=True)
    assert locked.hits >= 4, locked.hits
    assert locked.rb_hits >= 2, locked.rb_hits
    assert int(stats.get("commit_failures") or 0) >= 1, stats
    conn.close()
