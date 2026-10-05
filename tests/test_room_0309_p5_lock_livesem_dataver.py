"""ST04aa: transient lock on PRAGMA data_version must retry, not -1.

Invariant: first PRAGMA data_version "database is locked" is swallowed
as -1 today. Cache key then misses every call or collides across DBs.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row


def test_transient_lock_on_livesem_dataver_retries(tmp_path):
    sem = _load()
    conn = sqlite3.connect(tmp_path / "lock_livesem_dver.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "dver-sem")

    class LockedDataVerOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact.startswith("PRAGMA DATA_VERSION"):
                self.hits += 1
                if self.hits == 1:
                    raise sqlite3.OperationalError("database is locked")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedDataVerOnce(conn)
    data_ver, schema_ver = sem._live_rows_data_version(locked)
    assert locked.hits >= 2, locked.hits
    assert data_ver >= 0, data_ver
    assert schema_ver >= 0, schema_ver
    conn.close()
