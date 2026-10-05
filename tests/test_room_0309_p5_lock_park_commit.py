"""ST04ag: transient lock on park conn.commit() must retry.

Invariant: first park commit "database is locked" must
not be swallowed as commit_failures +1. Retry; hits>=2;
WAL drops after retry. Do not wrap rollback this round.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load


def test_transient_lock_on_park_commit_retries(tmp_path, monkeypatch):
    sem = _load()
    import clm_lib.interactive_hold as hold
    monkeypatch.setattr(hold, "active", lambda: True)
    monkeypatch.setattr(hold, "wait_clear", lambda: None)
    monkeypatch.setattr(hold, "mark_writer_idle", lambda: None)
    monkeypatch.setattr(hold, "clear_writer_idle", lambda: None)
    monkeypatch.setattr(sem, "_yield_if_interactive_hold", lambda: None)

    conn = sqlite3.connect(tmp_path / "lock_park_commit.db")
    conn.execute("CREATE TABLE t(x INTEGER)")
    conn.execute("INSERT INTO t VALUES (1)")

    class LockedCommitOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def commit(self):
            self.hits += 1
            if self.hits == 1:
                raise sqlite3.OperationalError("database is locked")
            return self._inner.commit()

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedCommitOnce(conn)
    stats = {}
    assert sem._park_if_interactive_hold(locked, stats, True) is True
    assert locked.hits >= 2, locked.hits
    assert int(stats.get("commit_failures") or 0) == 0, stats
    conn.close()
