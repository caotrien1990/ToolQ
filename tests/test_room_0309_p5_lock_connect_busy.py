"""ST04ac: transient lock on connect PRAGMA busy_timeout must retry.

Invariant: first PRAGMA busy_timeout "database is locked" aborts
_connect_embed_db today. Writer never reaches BEGIN.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load


def test_transient_lock_on_connect_busy_timeout_retries(tmp_path, monkeypatch):
    sem = _load()
    db = tmp_path / "lock_connect_busy.db"
    real_connect = sem.sqlite3.connect

    class LockedBusyTimeoutOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact.startswith("PRAGMA BUSY_TIMEOUT"):
                self.hits += 1
                if self.hits == 1:
                    raise sqlite3.OperationalError("database is locked")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    holder = {}

    def fake_connect(*args, **kwargs):
        inner = real_connect(*args, **kwargs)
        locked = LockedBusyTimeoutOnce(inner)
        holder["locked"] = locked
        return locked

    monkeypatch.setattr(sem.sqlite3, "connect", fake_connect)
    conn = sem._connect_embed_db(db)
    locked = holder["locked"]
    assert locked.hits >= 2, locked.hits
    assert conn is locked
    conn.close()
