"""ST04i: transient lock on RELEASE after stale recheck must retry.

Invariant: database is locked on the first RELEASE SAVEPOINT after the
post-HTTP recheck marks the row stale is not a row error. Production
currently increments errors and continue-skips, so stale_skipped stays 0.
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


def test_transient_lock_on_stale_release_retries_same_row(tmp_path, monkeypatch):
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

    conn = sqlite3.connect(tmp_path / "lock_release_stale.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "canonical")
    pid = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(1,'subject','pending-stale','now',1)"
    ).lastrowid
    cid = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,1,'codex','s','s','pending-stale','now')",
        (pid,),
    ).lastrowid
    conn.commit()

    class LockedStaleReleaseOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0
            self._deleted = False

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact.startswith("SAVEPOINT SEMANTIC_INDEX_ROW") and not self._deleted:
                self._inner.execute(
                    "UPDATE rag_chunks SET deleted_at='now' WHERE id=?",
                    (cid,),
                )
                self._deleted = True
            if compact.startswith("RELEASE SAVEPOINT SEMANTIC_INDEX_ROW"):
                self.hits += 1
                if self.hits == 1:
                    raise sqlite3.OperationalError("database is locked")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedStaleReleaseOnce(conn)
    stats = sem.index(locked, apply=True)
    assert locked.hits >= 2, locked.hits
    assert int(stats["errors"]) == 0, stats
    assert int(stats.get("stale_skipped") or 0) == 1, stats
    assert int(stats["inserted"]) == 0, stats
    assert conn.execute(
        "SELECT count(*) FROM vector_chunks_semantic WHERE chunk_id=?",
        (cid,),
    ).fetchone()[0] == 0
    conn.close()
