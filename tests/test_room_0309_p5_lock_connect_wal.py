"""ST04ad: transient lock on connect PRAGMA journal_mode=WAL must retry.

Invariant: first PRAGMA journal_mode=WAL "database is locked" is swallowed
today. Writer continues without WAL.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load


def test_transient_lock_on_connect_wal_retries(tmp_path, monkeypatch):
    sem = _load()
    db = tmp_path / "lock_connect_wal.db"
    real_connect = sem.sqlite3.connect

    class LockedWalOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact.startswith("PRAGMA JOURNAL_MODE"):
                self.hits += 1
                if self.hits == 1:
                    raise sqlite3.OperationalError("database is locked")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    holder = {}

    def fake_connect(*args, **kwargs):
        inner = real_connect(*args, **kwargs)
        locked = LockedWalOnce(inner)
        holder["locked"] = locked
        return locked

    monkeypatch.setattr(sem.sqlite3, "connect", fake_connect)
    conn = sem._connect_embed_db(db)
    locked = holder["locked"]
    assert locked.hits >= 2, locked.hits
    mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    assert str(mode).lower() == "wal", mode
    conn.close()
