# -*- coding: utf-8 -*-
"""DRA-04: JobStore.submit race on Unique idempotency_key."""
from __future__ import annotations

import sqlite3
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from q_agent.jobs import JobStore


def _patch_select_barrier(store_a, store_b):
    barrier = threading.Barrier(2)
    armed = {"n": 0}
    lock = threading.Lock()
    orig_a = store_a._cx
    orig_b = store_b._cx

    class Cursor:
        def __init__(self, cur, sql):
            self.cur = cur
            self.sql = sql

        def fetchone(self):
            row = self.cur.fetchone()
            sql = self.sql.lstrip().upper()
            if sql.startswith("SELECT") and "FROM JOBS" in sql and "RETURNING" not in sql:
                with lock:
                    n = armed["n"]
                    if n < 2:
                        armed["n"] = n + 1
                        should_wait = True
                    else:
                        should_wait = False
                if should_wait:
                    barrier.wait(timeout=8)
            return row

        def __getattr__(self, name):
            return getattr(self.cur, name)

    class Conn:
        def __init__(self, c):
            self.c = c

        def execute(self, sql, *args):
            return Cursor(self.c.execute(sql, *args), sql)

        def __getattr__(self, name):
            return getattr(self.c, name)

    @contextmanager
    def cx():
        c = sqlite3.connect(store_a.db_path, timeout=60)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA busy_timeout=60000")
        try:
            yield Conn(c)
            c.commit()
        except Exception:
            c.rollback()
            raise
        finally:
            c.close()

    store_a._cx = cx
    store_b._cx = cx

    def restore():
        store_a._cx = orig_a
        store_b._cx = orig_b

    return restore


def _worker(store, key):
    try:
        job = store.submit(kind="test", idempotency_key=key, input_ids=[1], input_hash="h")
        return {"ok": True, "id": job["id"], "replay": bool(job.get("idempotent_replay")), "error": None}
    except Exception as exc:
        return {"ok": False, "id": None, "replay": None, "error": type(exc).__name__, "detail": str(exc)}


def test_dra04_sequential_same_key_replays(tmp_path):
    a = JobStore(tmp_path)
    b = JobStore(tmp_path)
    first = a.submit(kind="test", idempotency_key="dra04-seq", input_ids=[1], input_hash="h")
    second = b.submit(kind="test", idempotency_key="dra04-seq", input_ids=[2], input_hash="h2")
    assert first["idempotent_replay"] is False
    assert second["idempotent_replay"] is True
    assert first["id"] == second["id"]


@pytest.mark.parametrize("_round", range(3))
def test_dra04_two_instance_barrier_replays(tmp_path, _round):
    a = JobStore(tmp_path)
    b = JobStore(tmp_path)
    restore = _patch_select_barrier(a, b)
    key = "dra04-race-%s" % _round
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_worker, a, key)
            f2 = pool.submit(_worker, b, key)
            results = [f1.result(timeout=10), f2.result(timeout=10)]
    finally:
        restore()
    errors = [r for r in results if not r.get("ok")]
    assert not errors, results
    created = [r for r in results if r["replay"] is False]
    replayed = [r for r in results if r["replay"] is True]
    assert len(created) == 1, results
    assert len(replayed) == 1, results
    assert created[0]["id"] == replayed[0]["id"]
    rows = [r for r in a.list(limit=50) if r["idempotency_key"] == key]
    assert len(rows) == 1
