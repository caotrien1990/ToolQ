"""ST04x: deadline after encode must keep committed rows and abandon current.

Invariant: two pending chunks; clock expires after row-2 encode, before
SAVEPOINT. Production must stop with stopped_on_budget, keep row-1 vector,
not write row-2, remaining>=1, errors==0.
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


def test_deadline_after_encode_keeps_committed_abandons_current(tmp_path, monkeypatch):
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

    conn = sqlite3.connect(tmp_path / "lock_deadline_budget.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "canonical")
    ids = []
    for label in ("pending-dl-1", "pending-dl-2"):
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
        ids.append(cid)
    conn.commit()

    clock = {"n": 0}

    def fake_mono():
        clock["n"] += 1
        # 1: start deadline = now+1 -> 100+1=101
        # 2: row1 loop check
        # 3: row1 post-encode check
        # 4: row2 loop check
        # 5: row2 post-encode check -> expire
        if clock["n"] <= 4:
            return 100.0
        return 101.0

    monkeypatch.setattr(sem.time, "monotonic", fake_mono)
    stats = sem.index(conn, apply=True, max_seconds=1.0)
    assert stats.get("stopped_on_budget") is True, stats
    assert int(stats["errors"]) == 0, stats
    assert int(stats["inserted"]) == 1, stats
    live = {
        cid: conn.execute(
            "SELECT count(*) FROM vector_chunks_semantic WHERE chunk_id=? AND deleted_at IS NULL",
            (cid,),
        ).fetchone()[0]
        for cid in ids
    }
    assert live[ids[0]] == 1, live
    assert live[ids[1]] == 0, live
    assert int(stats["remaining"]) >= 1, stats
    conn.close()
