"""ST04n: transient lock on merge_into_existing SELECT must retry same row.

Invariant: first SELECT observation_count, deleted_at after a near-dup
INSERT "database is locked" is not a row error. Production except
errors+=1; continue and abandons an already-tombstoned savepoint.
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


def test_transient_lock_on_merge_select_retries_same_row(tmp_path, monkeypatch):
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

    conn = sqlite3.connect(tmp_path / "lock_merge_select.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "canonical")
    canon_pid = int(conn.execute("SELECT id FROM distilled_points").fetchone()[0])
    pid = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(1,'subject','pending-merge-sel','now',1)"
    ).lastrowid
    cid = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,1,'codex','s','s','pending-merge-sel','now')",
        (pid,),
    ).lastrowid
    conn.commit()

    class LockedMergeSelectOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact.startswith(
                "SELECT OBSERVATION_COUNT, DELETED_AT FROM DISTILLED_POINTS WHERE ID=?"
            ):
                self.hits += 1
                if self.hits == 1:
                    raise sqlite3.OperationalError("database is locked")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedMergeSelectOnce(conn)
    stats = sem.index(locked, apply=True)
    assert locked.hits >= 2, locked.hits
    assert int(stats["errors"]) == 0, stats
    assert int(stats["merged"]) == 1, stats
    tomb = conn.execute(
        "SELECT deleted_reason FROM vector_chunks_semantic WHERE chunk_id=?",
        (cid,),
    ).fetchone()
    assert tomb is not None, "tombstone missing"
    assert str(tomb[0] or "").startswith("near_duplicate_of:"), tomb[0]
    assert int(str(tomb[0]).split(":", 1)[1]) == canon_pid
    conn.close()
