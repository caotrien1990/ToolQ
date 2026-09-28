"""P7a: a distill run always closes its distill_runs row -- with the real error when it
fails -- and the next run, holding the singleton lock, closes rows a dead run left open.

Measured 2026-09-28: 36 production rows kept finished_at NULL forever because an error
escaping the turn loop (insert_point meeting a writer that held the DB: "database is
locked") skipped the only UPDATE that closes the row."""
import argparse
import json
import sqlite3
import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))
import clm_librarian_distill as d

MULTI_POINT = "Need verified records.\nKeep the audit trail honest.\nAlways log the real error."


def seed(conn, body="Need verified records."):
    d.init_db(conn)
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,source_path,user_prompt,"
        "assistant_response,status,content_hash,created_at) "
        "VALUES(1,'claude','s','notes.md','question',?,'captured','h','now')", (body,))
    conn.commit()
    return conn


def args(**kw):
    values = dict(limit=10, max_points_per_turn=3, include_distilled=False,
                  dry_run=False, search="", search_limit=5)
    values.update(kw)
    return argparse.Namespace(**values)


def fake_module(name, **attrs):
    module = types.ModuleType(name)
    module.__dict__.update(attrs)
    return module


def open_runs(conn):
    return conn.execute("SELECT count(*) FROM distill_runs WHERE finished_at IS NULL").fetchone()[0]


def test_failed_run_closes_its_row_with_the_real_error(monkeypatch):
    conn = seed(sqlite3.connect(":memory:"))

    def locked(*_a, **_k):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(d, "insert_point", locked)
    with pytest.raises(sqlite3.OperationalError, match="database is locked"):
        d.distill(conn, args())
    assert open_runs(conn) == 0
    assert conn.execute("SELECT error FROM distill_runs").fetchone()[0] == \
        "OperationalError('database is locked')"
    # the failed turn is not half-written: it stays captured for the next run
    assert conn.execute("SELECT status FROM raw_turns WHERE id=1").fetchone()[0] == "captured"


def test_interrupt_mid_turn_closes_the_row_and_commits_no_half_turn(monkeypatch):
    # KeyboardInterrupt/SystemExit are not Exception: the per-point handler leaves its
    # savepoint open, so the close must roll the half-written turn back, not commit it.
    conn = seed(sqlite3.connect(":memory:"), MULTI_POINT)
    real = d.insert_point
    calls = []

    def first_then_interrupt(*a, **k):
        calls.append(1)
        if len(calls) > 1:
            raise KeyboardInterrupt
        return real(*a, **k)

    monkeypatch.setattr(d, "insert_point", first_then_interrupt)
    with pytest.raises(KeyboardInterrupt):
        d.distill(conn, args())
    assert len(calls) == 2
    assert open_runs(conn) == 0
    assert conn.execute("SELECT error FROM distill_runs").fetchone()[0] == "KeyboardInterrupt()"
    assert conn.execute("SELECT count(*) FROM distilled_points").fetchone()[0] == 0


class FailingClose:
    """Connection proxy whose distill_runs UPDATE fails, as when the DB stays locked."""

    def __init__(self, conn):
        self._conn = conn

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def execute(self, sql, *params):
        if "UPDATE distill_runs" in sql:
            raise sqlite3.OperationalError("database is locked")
        return self._conn.execute(sql, *params)


def test_close_failure_never_masks_the_original_error(monkeypatch, capsys):
    conn = seed(sqlite3.connect(":memory:"))

    def boom(*_a, **_k):
        raise ValueError("boom")

    monkeypatch.setattr(d, "insert_point", boom)
    with pytest.raises(ValueError, match="boom"):
        d.distill(FailingClose(conn), args())
    assert open_runs(conn) == 1  # left for the next run's sweep, and said so
    assert "could not close run 1" in capsys.readouterr().err


def test_clean_finish_clears_a_premature_orphan_mark(monkeypatch):
    # If the singleton lock ever fails open, a second run may sweep this live run's
    # row; the live run's clean finish must still leave an honest row.
    conn = seed(sqlite3.connect(":memory:"))
    real = d.distill_turn

    def sweep_then_distill(turn, limit):
        assert d.close_orphan_runs(conn) == 1
        return real(turn, limit)

    monkeypatch.setattr(d, "distill_turn", sweep_then_distill)
    d.distill(conn, args())
    assert conn.execute("SELECT finished_at IS NOT NULL, error FROM distill_runs").fetchall() == [(1, None)]


def test_sweep_closes_only_open_rows():
    conn = sqlite3.connect(":memory:")
    d.init_db(conn)
    conn.executemany("INSERT INTO distill_runs(started_at, finished_at, mode) VALUES(?,?,?)",
                     [("t1", None, "extractive"), ("t2", "t2-end", "extractive"), ("t3", None, "extractive")])
    conn.commit()
    assert d.close_orphan_runs(conn) == 2
    assert not conn.in_transaction
    rows = conn.execute("SELECT started_at, finished_at IS NOT NULL, error FROM distill_runs ORDER BY id").fetchall()
    assert rows == [("t1", 1, d.ORPHAN_RUN_ERROR), ("t2", 1, None), ("t3", 1, d.ORPHAN_RUN_ERROR)]
    assert conn.execute("SELECT finished_at FROM distill_runs WHERE started_at='t2'").fetchone()[0] == "t2-end"


def test_main_sweeps_orphans_under_the_lock_before_distilling(monkeypatch, tmp_path, capsys):
    db = tmp_path / "librarian.db"
    conn = seed(sqlite3.connect(db))
    conn.execute("INSERT INTO distill_runs(started_at, mode) VALUES('dead-run', 'extractive')")
    conn.commit()
    conn.close()
    monkeypatch.setitem(sys.modules, "clm_lib.disk_pressure", fake_module(
        "clm_lib.disk_pressure", writer_admission_decision=lambda *_a: {}))
    monkeypatch.setitem(sys.modules, "clm_lib.runlock", fake_module(
        "clm_lib.runlock", acquire_singleton_lock=lambda *_a: "held", foreign_writer_running=lambda *_a: None))
    monkeypatch.setattr(d, "parse_args", lambda: args(db=db))
    assert d.main() == 0
    assert json.loads(capsys.readouterr().out)["orphan_runs_closed"] == 1
    conn = sqlite3.connect(db)
    try:
        assert conn.execute("SELECT finished_at IS NOT NULL, error FROM distill_runs ORDER BY id").fetchall() == [
            (1, d.ORPHAN_RUN_ERROR), (1, None)]
    finally:
        conn.close()
