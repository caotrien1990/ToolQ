"""Park-if must drop the write lock before wait_clear blocks. Do not stub _park_if."""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))
from clm_lib import interactive_hold as hold


def _route_gate(monkeypatch, gate):
    def bind(fn):
        def wrapped(*a, **k):
            if not a and "path" not in k:
                k["path"] = gate
            return fn(*a, **k)
        return wrapped
    for name in ("active", "wait_clear"):
        monkeypatch.setattr(hold, name, bind(getattr(hold, name)))


def test_park_drops_wal_before_wait_blocks(tmp_path, monkeypatch):
    sem = _load()
    gate = tmp_path / "gate.json"
    db = tmp_path / "park.db"
    _route_gate(monkeypatch, gate)
    holder = hold.hold("ask", gate)
    conn = sqlite3.connect(db)
    conn.execute("BEGIN IMMEDIATE")
    conn.execute("CREATE TABLE t(x INTEGER)")
    probed = []

    def sleep_and_probe(_n):
        with sqlite3.connect(str(db), timeout=0) as other:
            other.execute("BEGIN IMMEDIATE")
            other.execute("CREATE TABLE probe(v INTEGER)")
            other.commit()
        probed.append(1)
        hold.release(holder, path=gate)

    real_wait = hold.wait_clear
    def wait_probe(*a, **k):
        k.setdefault("path", gate)
        k["sleep_fn"] = sleep_and_probe
        return real_wait(*a, **k)

    monkeypatch.setattr(hold, "wait_clear", wait_probe)
    assert sem._park_if_interactive_hold(conn, {}, True) is True
    assert probed == [1]
    conn.close()


def test_park_after_wait_does_not_start_savepoint_if_still_active(tmp_path, monkeypatch):
    sem = _load()
    gate = tmp_path / "gate.json"
    _route_gate(monkeypatch, gate)
    hold.hold("ask", gate)
    monkeypatch.setattr(hold, "wait_clear", lambda *a, **k: 0.0)
    monkeypatch.setattr(sem.urllib.request, "urlopen", lambda *a, **k: (_ for _ in ()).throw(AssertionError("network forbidden")))

    conn = sqlite3.connect(tmp_path / "e2.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "canonical")
    pid = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) VALUES(1,'subject','new','now',1)"
    ).lastrowid
    cid = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) VALUES(?,1,'codex','s','s','new','now')",
        (pid,),
    ).lastrowid
    conn.commit()

    embeds = []

    def embed(*a, **k):
        embeds.append(1)
        vec = np.zeros(sem.DIM, dtype=np.float32)
        vec[0] = 1
        return vec

    monkeypatch.setattr(sem, "embed_text", embed)
    stats = sem.index(conn, apply=True)
    assert embeds == []
    assert conn.execute("SELECT count(*) FROM vector_chunks_semantic WHERE chunk_id=?", (cid,)).fetchone()[0] == 0
    assert stats["inserted"] == stats["merged"] == 0
    conn.close()


def test_park_releases_sqlite_but_preserves_lease_when_wait_raises(tmp_path, monkeypatch):
    import pytest

    sem = _load()
    gate = tmp_path / "gate.json"
    _route_gate(monkeypatch, gate)
    hold.hold("ask", gate)

    def boom_wait(*a, **k):
        raise RuntimeError("wait boom")

    monkeypatch.setattr(hold, "wait_clear", boom_wait)
    conn = sqlite3.connect(tmp_path / "e3.db")
    try:
        conn.execute("BEGIN IMMEDIATE")
        # WHY R14: False means "no hold" to callers. A failed wait must not
        # let them continue after an unconfirmed yield; cleanup still runs.
        with pytest.raises(RuntimeError, match="wait boom"):
            sem._park_if_interactive_hold(conn, {}, True)
        assert not conn.in_transaction
        assert hold.active(gate)
        gate_data = json.loads(gate.read_text(encoding="utf-8"))
        assert not ({"writers", "writing", "yielded_at"} & gate_data.keys())
    finally:
        conn.close()


def test_hold_acquired_during_embedding_blocks_following_savepoint(tmp_path, monkeypatch):
    sem = _load()
    gate = tmp_path / "late-hold.json"
    _route_gate(monkeypatch, gate)
    monkeypatch.setattr(hold, "wait_clear", lambda *a, **k: 0.0)
    monkeypatch.setattr(sem.urllib.request, "urlopen", lambda *a, **k: (_ for _ in ()).throw(AssertionError("network forbidden")))
    conn = sqlite3.connect(tmp_path / "late-hold.db")
    conn.row_factory = sqlite3.Row
    try:
        sem.ensure_table(conn)
        _seed_live_row(conn, "canonical")
        pid = conn.execute("INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) VALUES(1,'s','new','now',1)").lastrowid
        cid = conn.execute("INSERT INTO rag_chunks(point_id,raw_turn_id,chunk_text,created_at) VALUES(?,1,'new','now')", (pid,)).lastrowid
        conn.commit()
        statements = []
        conn.set_trace_callback(statements.append)
        def embed(*a, **k):
            hold.hold("ask-arrives-during-llm", gate)
            vector = np.zeros(sem.DIM, dtype=np.float32)
            vector[0] = 1
            return vector
        monkeypatch.setattr(sem, "embed_text", embed)
        stats = sem.index(conn, apply=True)
        assert hold.active(gate)
        assert not any(sql.startswith("SAVEPOINT semantic_index_row") for sql in statements), statements
        assert conn.execute("SELECT id FROM vector_chunks_semantic WHERE chunk_id=?", (cid,)).fetchall() == []
        assert stats["encoded"] == 1 and stats["inserted"] == stats["merged"] == 0
    finally:
        conn.close()
