"""ST04aj: transient lock on ensure_table conn.commit() must retry.

Invariant: first commit "database is locked" must not abort
ensure_table. Outer loop already retries; this locks the property.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load


def test_transient_lock_on_ensure_commit_retries(tmp_path, monkeypatch):
    sem = _load()
    monkeypatch.setattr(sem, "_yield_if_interactive_hold", lambda: None)
    monkeypatch.setattr(sem, "ensure_schema", lambda conn: None)
    monkeypatch.setattr(sem.time, "sleep", lambda *_a, **_k: None)

    conn = sqlite3.connect(tmp_path / "lock_ensure_commit.db")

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
    sem.ensure_table(locked, attempts=6)
    assert locked.hits >= 2, locked.hits
    conn.close()
