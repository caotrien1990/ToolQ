# pyright: reportAttributeAccessIssue=false
"""FIX277-A: connections are request-local; committed row snapshots are not."""
from contextlib import closing
import sqlite3

import pytest

from test_p1m1_matrix_snapshot import mod, db, connect, ids, seed


def test_fresh_requests_reuse_rows_and_matrix(mod, db, monkeypatch):
    path, _ = db
    scans, builds = [], []
    build = mod._build_sem_matrix
    monkeypatch.setattr(mod, "_build_sem_matrix", lambda rows: (builds.append(1), build(rows))[1])
    for _ in range(3):
        with closing(connect(path)) as conn:
            conn.set_trace_callback(lambda sql: scans.append(sql) if "SELECT vcs.chunk_id" in sql else None)
            assert ids(mod, conn) == [1, 2]
    assert len(scans) == 1
    assert len(builds) == 1
    assert not any(isinstance(v, sqlite3.Connection) for v in mod._LIVE_ROWS_CACHE["key"])


def test_expired_unchanged_rows_do_not_rebuild_matrix(mod, db, monkeypatch):
    path, _ = db
    builds = []
    build = mod._build_sem_matrix
    monkeypatch.setattr(mod, "_build_sem_matrix", lambda rows: (builds.append(1), build(rows))[1])
    with closing(connect(path)) as conn:
        ids(mod, conn)
    mod._LIVE_ROWS_CACHE["ts"] -= 121
    with closing(connect(path)) as conn:
        assert ids(mod, conn) == [1, 2]
    assert len(builds) == 1


def test_external_commit_invalidates_across_closed_connections(mod, db):
    path, writer = db
    with closing(connect(path)) as conn:
        assert ids(mod, conn) == [1, 2]
    writer.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=1")
    writer.commit()
    with closing(connect(path)) as conn:
        assert ids(mod, conn) == [2]


def test_open_read_snapshot_does_not_publish_committed_cache(mod, db):
    path, writer = db
    with closing(connect(path)) as conn:
        conn.execute("BEGIN")
        conn.execute("SELECT * FROM raw_turns").fetchall()
        seed(writer, mod, 3, [1, 0, 0, 0])
        assert ids(mod, conn) == [1, 2]
        with closing(connect(path)) as fresh:
            assert set(ids(mod, fresh)) == {1, 2, 3}
        conn.rollback()
