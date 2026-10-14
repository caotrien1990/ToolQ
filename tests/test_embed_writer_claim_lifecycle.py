"""WHY: completed, failed and cancelled embed rows must release the real writer slot."""
import functools
import json
import sqlite3
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from clm_lib import interactive_hold as hold
from clm_lib.writer_admission import _Slot, WriterBusy, gate_path
from test_embed_em1_em3 import _load, _seed_pending


@pytest.fixture
def embed_case(tmp_path, monkeypatch):
    semantic = _load()
    gate = gate_path(tmp_path / "embed.db")
    for name in ("active", "wait_clear"):
        monkeypatch.setattr(hold, name, functools.partial(getattr(hold, name), path=gate))
    monkeypatch.setenv("CLM_EMBED_HEARTBEAT_FLAG", "")
    monkeypatch.setattr(semantic, "embed_text",
                        lambda *a: SimpleNamespace(tobytes=lambda: bytes(semantic.DIM * 4)))
    conn = semantic._connect_embed_db(tmp_path / "embed.db")
    _seed_pending(conn, "claim-lifecycle")
    semantic.ensure_table(conn)
    try:
        yield semantic, conn, gate
    finally:
        conn.close()


def assert_released(conn, gate):
    assert not conn.in_transaction
    assert not conn.admission_owned
    data = json.loads(gate.read_text(encoding="utf-8")) if gate.exists() else {}
    assert not ({"writers", "writing"} & data.keys())
    slot = _Slot(Path(conn.execute("PRAGMA database_list").fetchone()[2]))
    slot.acquire(time.monotonic() + .1)
    slot.release()


def test_completed_row_retires_claim_even_without_an_interactive_reader(embed_case):
    semantic, conn, gate = embed_case
    stats = semantic.index(conn, apply=True)
    assert stats["ok"] and stats["inserted"] == 1
    assert_released(conn, gate)


def test_stale_row_continue_retires_claim(embed_case, monkeypatch):
    semantic, conn, gate = embed_case
    execute = semantic._exec_busy

    def stale(db, sql, *args):
        if "SELECT rc.point_id" in sql:
            return SimpleNamespace(fetchone=lambda: None)
        return execute(db, sql, *args)

    monkeypatch.setattr(semantic, "_exec_busy", stale)
    stats = semantic.index(conn, apply=True)
    assert stats["stale_skipped"] == 1 and stats["inserted"] == 0
    assert_released(conn, gate)


@pytest.mark.parametrize("failure", [RuntimeError("row failed"), KeyboardInterrupt("worker cancelled")],
                         ids=["row-error", "thread-cancellation"])
def test_failed_row_rolls_back_before_releasing_claim(embed_case, monkeypatch, failure):
    semantic, conn, gate = embed_case
    execute = semantic._exec_busy

    def fail(db, sql, *args):
        if "SELECT rc.point_id" in sql:
            assert conn.in_transaction and conn.admission_owned
            raise failure
        return execute(db, sql, *args)

    monkeypatch.setattr(semantic, "_exec_busy", fail)
    if isinstance(failure, KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            semantic.index(conn, apply=True)
    else:
        stats = semantic.index(conn, apply=True)
        assert not stats["ok"] and stats["errors"] == 1
    assert_released(conn, gate)


def test_admission_race_cleans_claim_before_waiting_for_reader(embed_case, monkeypatch):
    semantic, conn, gate = embed_case
    from clm_lib.writer_admission import WriterBusy
    waits = []

    class LostAdmission:
        def __getattr__(self, name):
            return getattr(conn, name)

        def execute(self, sql, *args):
            if sql.startswith("SAVEPOINT semantic_index_row"):
                raise WriterBusy("INTERACTIVE_READER_ACTIVE")
            return conn.execute(sql, *args)

    def wait():
        assert_released(conn, gate)
        waits.append(True)

    monkeypatch.setattr(semantic, "_yield_if_interactive_hold", wait)
    monkeypatch.setattr(semantic.time, "sleep", lambda _: None)
    stats = semantic.index(LostAdmission(), apply=True)
    assert waits and not stats["ok"]
    assert_released(conn, gate)


def test_cleanup_failure_is_loud_and_never_advertises_idle(embed_case, monkeypatch):
    semantic, conn, gate = embed_case
    execute = semantic._exec_busy

    def fail(db, sql, *args):
        if "SELECT rc.point_id" in sql:
            raise SystemExit("cancel during transaction")
        return execute(db, sql, *args)

    class BrokenRollback:
        def __getattr__(self, name):
            return getattr(conn, name)

        def execute(self, sql, *args):
            if sql.startswith("ROLLBACK TO SAVEPOINT"):
                raise sqlite3.OperationalError("savepoint cleanup unavailable")
            return conn.execute(sql, *args)

        def rollback(self):
            raise sqlite3.OperationalError("rollback unavailable")

    monkeypatch.setattr(semantic, "_exec_busy", fail)
    with pytest.raises(sqlite3.OperationalError, match="rollback unavailable"):
        semantic.index(BrokenRollback(), apply=True)
    assert conn.in_transaction and conn.admission_owned
    slot = _Slot(Path(conn.execute("PRAGMA database_list").fetchone()[2]))
    with pytest.raises(WriterBusy):
        slot.acquire(time.monotonic() + .01)


def test_lease_arriving_during_embed_prevents_row_write(embed_case, monkeypatch):
    semantic, conn, gate = embed_case
    embed = semantic.embed_text
    holders = []

    def arrive(*args):
        holders.append(hold.hold("query", gate))
        return embed(*args)

    monkeypatch.setattr(semantic, "embed_text", arrive)
    monkeypatch.setattr(semantic, "_park_if_interactive_hold", lambda *args, **kwargs: False)
    try:
        stats = semantic.index(conn, apply=True)
        assert stats["hold_deferred"] == 1 and stats["inserted"] == 0
        assert hold.active()
        assert_released(conn, gate)
    finally:
        for hid in holders:
            hold.release(hid, gate)


def test_finished_worker_thread_does_not_poison_the_surviving_process(tmp_path, monkeypatch):
    semantic = _load()
    gate = gate_path(tmp_path / "worker.db")
    for name in ("active", "wait_clear"):
        monkeypatch.setattr(hold, name, functools.partial(getattr(hold, name), path=gate))
    monkeypatch.setenv("CLM_EMBED_HEARTBEAT_FLAG", "")
    monkeypatch.setattr(semantic, "embed_text",
                        lambda *a: SimpleNamespace(tobytes=lambda: bytes(semantic.DIM * 4)))
    errors = []

    def worker():
        conn = semantic._connect_embed_db(tmp_path / "worker.db")
        try:
            _seed_pending(conn, "thread-claim")
            stats = semantic.index(conn, apply=True)
            assert stats["ok"] and stats["inserted"] == 1
        except BaseException as exc:
            errors.append(exc)
        finally:
            conn.close()

    thread = threading.Thread(target=worker)
    thread.start()
    thread.join(15)
    assert not thread.is_alive() and not errors
    data = json.loads(gate.read_text()) if gate.exists() else {}
    assert not ({"writers", "writing"} & data.keys())
    slot = _Slot(tmp_path / "worker.db")
    slot.acquire(time.monotonic() + .1)
    slot.release()


def test_busy_statement_retry_never_parks_with_its_row_claim(embed_case, monkeypatch):
    semantic, conn, gate = embed_case
    attempts = []

    class BusyOnce:
        def __getattr__(self, name):
            return getattr(conn, name)

        def execute(self, sql, *args):
            if "SELECT rc.point_id" in sql:
                attempts.append(True)
                if len(attempts) == 1:
                    raise sqlite3.OperationalError("database is locked")
            return conn.execute(sql, *args)

    def forbidden_wait():
        raise AssertionError("must release transaction and claim before waiting")

    monkeypatch.setattr(semantic, "_yield_if_interactive_hold", forbidden_wait)
    monkeypatch.setattr(semantic.time, "sleep", lambda _: None)
    stats = semantic.index(BusyOnce(), apply=True)
    assert len(attempts) == 2 and stats["ok"] and stats["inserted"] == 1
    assert_released(conn, gate)


def test_cleanup_cannot_release_another_database_slot(embed_case, tmp_path):
    semantic, conn, gate = embed_case
    peer_db = tmp_path / "peer.db"
    sqlite3.connect(peer_db).close()
    peer = _Slot(peer_db)
    peer.acquire(time.monotonic() + .1)
    try:
        stats = semantic.index(conn, apply=True)
        assert stats["ok"]
        assert_released(conn, gate)
        with pytest.raises(WriterBusy):
            _Slot(peer_db).acquire(time.monotonic() + .01)
    finally:
        peer.release()
