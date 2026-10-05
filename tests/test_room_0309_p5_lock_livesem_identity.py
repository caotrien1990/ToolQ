"""ST04z: transient lock on PRAGMA database_list must retry, not :unknown:.

Invariant: first PRAGMA database_list "database is locked" is swallowed
as :unknown: today. Two file DBs can then share the retrieval cache key.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row


def test_transient_lock_on_livesem_identity_retries(tmp_path):
    sem = _load()
    conn = sqlite3.connect(tmp_path / "lock_livesem_ident.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "ident-sem")

    class LockedIdentPragmaOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact.startswith("PRAGMA DATABASE_LIST"):
                self.hits += 1
                if self.hits == 1:
                    raise sqlite3.OperationalError("database is locked")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedIdentPragmaOnce(conn)
    ident = sem._live_rows_db_identity(locked)
    assert locked.hits >= 2, locked.hits
    assert ident != ":unknown:", ident
    assert "lock_livesem_ident" in ident.replace("\\", "/").lower(), ident
    conn.close()
