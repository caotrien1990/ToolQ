"""ST04f: crash after encode/INSERT before RELEASE must resume cleanly.

Invariant: a kill after the first row RELEASE and the second row INSERT
keeps the committed vector and re-selects the uncommitted chunk.
"""
from __future__ import annotations

import sqlite3

import numpy as np

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row


def _unit(sem, axis=0):
    vec = np.zeros(sem.DIM, dtype=np.float32)
    vec[int(axis)] = 1
    return vec


def _pending(conn, label):
    pid = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(1,'subject',?,'now',1)",
        (label,),
    ).lastrowid
    cid = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,1,'codex','s','s',?,'now')",
        (pid, label),
    ).lastrowid
    return int(cid)


def test_crash_after_second_insert_resumes_uncommitted_row(tmp_path, monkeypatch):
    sem = _load()
    n = {"i": 0}

    def _embed(*a, **k):
        axis = n["i"]
        n["i"] += 1
        return _unit(sem, axis)

    monkeypatch.setattr(sem, "_park_if_interactive_hold", lambda *a, **k: False)
    monkeypatch.setattr(sem, "_yield_if_interactive_hold", lambda: None)
    monkeypatch.setattr(sem, "embed_text", _embed)
    monkeypatch.setattr(sem, "find_near_duplicate", lambda *a, **k: None)
    monkeypatch.setattr(
        sem.urllib.request,
        "urlopen",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("network forbidden")),
    )
    monkeypatch.setattr(sem, "_commit_index_batch", lambda *a, **k: None)

    db = tmp_path / "crash_resume.db"
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "canonical")
    cid1 = _pending(conn, "pending-crash-1")
    cid2 = _pending(conn, "pending-crash-2")
    conn.commit()

    class CrashAfterSecondLiveInsert:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            # Live upsert lists 6 columns. Near-dup also says DELETED_REASON
            # (column + tombstone). The live ON CONFLICT path sets
            # deleted_reason = NULL, so a bare DELETED_REASON filter misses
            # every live INSERT.
            if compact.startswith(
                "INSERT INTO VECTOR_CHUNKS_SEMANTIC (CHUNK_ID, POINT_ID, "
                "EMBEDDING, DIM, MODEL_VERSION, CREATED_AT)"
            ):
                self.hits += 1
                cur = self._inner.execute(sql, *args, **kwargs)
                if self.hits == 2:
                    raise KeyboardInterrupt("crash after insert before release")
                return cur
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = CrashAfterSecondLiveInsert(conn)
    crashed = False
    try:
        sem.index(locked, apply=True)
    except KeyboardInterrupt:
        crashed = True
        crashed = True
    assert crashed, locked.hits
    assert locked.hits == 2, locked.hits
    # Process kill does not run a clean close/commit. SQLite recovery rolls
    # back the hot journal — same as an explicit rollback of the open txn.
    conn.rollback()
    conn.close()

    conn2 = sqlite3.connect(db)
    conn2.row_factory = sqlite3.Row
    live = {
        int(r[0])
        for r in conn2.execute(
            "SELECT chunk_id FROM vector_chunks_semantic WHERE deleted_at IS NULL"
        )
    }
    assert cid1 in live, live
    assert cid2 not in live, live
    pending_ids = {int(r["chunk_id"]) for r in sem.select_pending(conn2)}
    assert cid2 in pending_ids, pending_ids
    assert cid1 not in pending_ids, pending_ids

    stats = sem.index(conn2, apply=True)
    assert int(stats["errors"]) == 0, stats
    assert int(stats["inserted"]) == 1, stats
    assert int(stats["remaining"]) == 0, stats
    live2 = {
        int(r[0])
        for r in conn2.execute(
            "SELECT chunk_id FROM vector_chunks_semantic WHERE deleted_at IS NULL"
        )
    }
    assert {cid1, cid2}.issubset(live2), live2
    conn2.close()
