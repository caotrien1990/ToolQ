"""ST04ah: transient lock on park conn.rollback() must retry.

Invariant: park commit fails non-busy so fallback rollback runs.
First rollback "database is locked" must retry; hits>=2.
Do not wrap SAVEPOINT this round.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load


def test_transient_lock_on_park_rollback_retries(tmp_path, monkeypatch):
    sem = _load()
    import clm_lib.interactive_hold as hold
    monkeypatch.setattr(hold, "active", lambda: True)
    monkeypatch.setattr(hold, "wait_clear", lambda: None)
    monkeypatch.setattr(hold, "mark_writer_idle", lambda: None)
    monkeypatch.setattr(hold, "clear_writer_idle", lambda: None)
    monkeypatch.setattr(sem, "_yield_if_interactive_hold", lambda: None)

    conn = sqlite3.connect(tmp_path / "lock_park_rollback.db")
    conn.execute("CREATE TABLE t(x INTEGER)")
    conn.execute("INSERT INTO t VALUES (1)")

    class LockedRollbackOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def commit(self):
            raise sqlite3.OperationalError("disk I/O error")

        def rollback(self):
            self.hits += 1
            if self.hits == 1:
                raise sqlite3.OperationalError("database is locked")
            return self._inner.rollback()

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedRollbackOnce(conn)
    stats = {}
    assert sem._park_if_interactive_hold(locked, stats, True) is True
    assert locked.hits >= 2, locked.hits
    assert int(stats.get("commit_failures") or 0) == 1, stats
    conn.close()
