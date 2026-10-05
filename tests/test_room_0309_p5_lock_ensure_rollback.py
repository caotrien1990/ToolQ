"""ST04ai: transient lock on ensure_table conn.rollback() must retry.

Invariant: ensure_schema+commit fails non-busy so fallback rollback runs.
First rollback "database is locked" must retry; hits>=2.
Do not wrap ensure_table commit this round.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load


def test_transient_lock_on_ensure_rollback_retries(tmp_path, monkeypatch):
    sem = _load()
    monkeypatch.setattr(sem, "_yield_if_interactive_hold", lambda: None)
    monkeypatch.setattr(sem, "ensure_schema", lambda conn: None)
    monkeypatch.setattr(sem.time, "sleep", lambda *_a, **_k: None)

    conn = sqlite3.connect(tmp_path / "lock_ensure_rollback.db")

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
    raised = None
    try:
        sem.ensure_table(locked, attempts=2)
    except sqlite3.OperationalError as exc:
        raised = exc
    assert raised is not None, "ensure_table must re-raise non-busy commit"
    assert "disk i/o" in str(raised).casefold()
    assert locked.hits >= 2, locked.hits
    conn.close()
