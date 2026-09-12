# -*- coding: utf-8 -*-
"""N31-03/N31-04: JobStore CAS lease + versioned transition. Temp SQLite only."""
from __future__ import annotations

import json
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

from q_agent.errors import QAgentError
from q_agent.jobs import RUNNING, JobStore


def _two_stores(tmp_path: Path) -> tuple[JobStore, JobStore, dict]:
    a = JobStore(tmp_path)
    b = JobStore(tmp_path)
    job = a.submit(kind="test", idempotency_key="n31-cas", input_ids=[1], input_hash="h")
    return a, b, job


def _patch_select_barrier(store_a: JobStore, store_b: JobStore):
    """Force both instances past the first SELECT before either UPDATE."""
    barrier = threading.Barrier(2)
    armed = {"n": 0}
    lock = threading.Lock()
    patch = pytest.MonkeyPatch()

    class Cursor:
        def __init__(self, cur, sql: str):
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
        c.execute("PRAGMA busy_timeout=60000")
        try:
            yield Conn(c)
            c.commit()
        except Exception:
            c.rollback()
            raise
        finally:
            c.close()

    patch.setattr(store_a, "_cx", cx)
    patch.setattr(store_b, "_cx", cx)

    def restore() -> None:
        patch.undo()

    return restore


def test_n31_03_two_instance_acquire_exactly_one_winner(tmp_path):
    a, b, job = _two_stores(tmp_path)
    restore = _patch_select_barrier(a, b)

    def worker(store: JobStore, owner: str):
        try:
            got = store.acquire_lease(job["id"], owner)
            return {"ok": True, "owner": got["lease_owner"]}
        except QAgentError as exc:
            return {"ok": False, "code": exc.code, "error": type(exc).__name__}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(worker, a, "A")
        f2 = pool.submit(worker, b, "B")
        results = [f1.result(timeout=10), f2.result(timeout=10)]
    restore()
    winners = [r for r in results if r.get("ok")]
    losers = [r for r in results if not r.get("ok")]
    assert len(winners) == 1, results
    assert len(losers) == 1, results
    assert losers[0]["code"] == "STATE_CONFLICT"
    final = a.get(job["id"])
    assert final["lease_owner"] == winners[0]["owner"]
    assert final["lease_owner"] in {"A", "B"}


def test_n31_03_sequential_foreign_owner_denied(tmp_path):
    store = JobStore(tmp_path)
    job = store.submit(kind="test", idempotency_key="seq-lease", input_ids=[1], input_hash="h")
    first = store.acquire_lease(job["id"], "A")
    assert first["lease_owner"] == "A"
    with pytest.raises(QAgentError) as exc:
        store.acquire_lease(job["id"], "B")
    assert exc.value.code == "STATE_CONFLICT"
    assert store.get(job["id"])["lease_owner"] == "A"


def test_n31_04_two_instance_transition_exactly_one_accepted(tmp_path):
    a, b, job = _two_stores(tmp_path)
    version = job["state_version"]
    restore = _patch_select_barrier(a, b)

    def worker(store: JobStore, owner: str):
        try:
            got = store.transition(
                job["id"],
                RUNNING,
                expected_state_version=version,
                checkpoint={owner: True},
                attempt_note=owner,
            )
            return {"ok": True, "version": got["state_version"], "owner": owner,
                    "checkpoints": got["checkpoints"]}
        except QAgentError as exc:
            return {"ok": False, "code": exc.code, "error": type(exc).__name__}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(worker, a, "A")
        f2 = pool.submit(worker, b, "B")
        results = [f1.result(timeout=10), f2.result(timeout=10)]
    restore()
    winners = [r for r in results if r.get("ok")]
    losers = [r for r in results if not r.get("ok")]
    assert len(winners) == 1, results
    assert len(losers) == 1, results
    assert losers[0]["code"] == "STATE_CONFLICT"
    final = a.get(job["id"])
    assert final["state_version"] == version + 1
    assert final["status"] == RUNNING
    cps = final["checkpoints"]
    if isinstance(cps, str):
        cps = json.loads(cps)
    winner_owner = winners[0]["owner"]
    loser_owner = "B" if winner_owner == "A" else "A"
    assert winner_owner in cps
    assert loser_owner not in cps


def test_n31_04_sequential_stale_version_denied(tmp_path):
    store = JobStore(tmp_path)
    job = store.submit(kind="test", idempotency_key="seq-ver", input_ids=[1], input_hash="h")
    first = store.transition(job["id"], RUNNING, expected_state_version=job["state_version"])
    assert first["state_version"] == job["state_version"] + 1
    with pytest.raises(QAgentError) as exc:
        store.transition(job["id"], RUNNING, expected_state_version=job["state_version"])
    assert exc.value.code == "STATE_CONFLICT"
    assert store.get(job["id"])["state_version"] == first["state_version"]
