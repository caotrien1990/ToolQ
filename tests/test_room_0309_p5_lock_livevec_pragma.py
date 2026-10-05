"""ST04s: transient lock on select_live_point_vectors PRAGMA must retry same row.

Invariant: second PRAGMA table_info(distilled_points) (post-SAVEPOINT confirm,
not the pre-loop preload) "database is locked" is not a row error.
Production except errors+=1; continue and abandons an already-encoded row.
"""
from __future__ import annotations

import sqlite3

import numpy as np

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row


def _unit(sem):
    vec = np.zeros(sem.DIM, dtype=np.float32)
    vec[-1] = 1
    return vec


def test_transient_lock_on_livevec_pragma_retries_same_row(tmp_path, monkeypatch):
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

    conn = sqlite3.connect(tmp_path / "lock_livevec_pragma.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "canonical")
    canon_pid = int(conn.execute("SELECT id FROM distilled_points").fetchone()[0])
    pid = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(1,'subject','pending-livevec-pragma','now',1)"
    ).lastrowid
    cid = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,1,'codex','s','s','pending-livevec-pragma','now')",
        (pid,),
    ).lastrowid
    conn.commit()

    class LockedLivevecPragmaOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact == "PRAGMA TABLE_INFO(DISTILLED_POINTS)":
                self.hits += 1
                if self.hits == 2:
                    raise sqlite3.OperationalError("database is locked")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedLivevecPragmaOnce(conn)
    stats = sem.index(locked, apply=True)
    assert locked.hits >= 3, locked.hits
    assert int(stats["errors"]) == 0, stats
    assert int(stats["merged"]) == 1, stats
    tomb = conn.execute(
        "SELECT deleted_reason FROM vector_chunks_semantic WHERE chunk_id=?",
        (cid,),
    ).fetchone()
    assert tomb is not None
    assert tomb[0] == "near_duplicate_of:%s" % canon_pid
    conn.close()
