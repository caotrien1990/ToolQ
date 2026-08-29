"""P2A MEDIUM: pipeline._cx sets WAL + FK + sync NORMAL."""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from q_agent.pipeline import _cx


def test_cx_sets_writer_pragmas(tmp_path) -> None:
    path = tmp_path / "pipe.db"
    with _cx(path) as conn:
        journal = conn.execute("PRAGMA journal_mode").fetchone()[0]
        sync = conn.execute("PRAGMA synchronous").fetchone()[0]
        fk = conn.execute("PRAGMA foreign_keys").fetchone()[0]
        busy = conn.execute("PRAGMA busy_timeout").fetchone()[0]
    assert str(journal).lower() == "wal"
    assert int(sync) == 1
    assert int(fk) == 1
    assert int(busy) == 30000


def test_cx_commits_on_success(tmp_path) -> None:
    path = tmp_path / "pipe.db"
    with _cx(path) as conn:
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        conn.execute("INSERT INTO t(v) VALUES('ok')")
    check = sqlite3.connect(path)
    try:
        n = check.execute("SELECT COUNT(*) FROM t").fetchone()[0]
        assert n == 1
    finally:
        check.close()


def test_cx_rolls_back_on_error(tmp_path) -> None:
    path = tmp_path / "pipe.db"
    with _cx(path) as conn:
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    try:
        with _cx(path) as conn:
            conn.execute("INSERT INTO t(v) VALUES('lost')")
            raise RuntimeError("boom")
    except RuntimeError:
        pass
    check = sqlite3.connect(path)
    try:
        n = check.execute("SELECT COUNT(*) FROM t").fetchone()[0]
        assert n == 0
    finally:
        check.close()
