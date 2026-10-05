"""ST04y: transient lock on select_live_semantic_rows SELECT must retry.

Invariant: first SELECT vcs.chunk_id (retrieval cache fill) "database is locked"
must not raise. Production conn.execute is bare; lock aborts retrieval.
"""
from __future__ import annotations

import sqlite3

from test_embed_em1_em3 import _load
from test_semantic_ttl_cache_identity import _seed_live_row


def test_transient_lock_on_livesem_select_retries(tmp_path, monkeypatch):
    sem = _load()
    monkeypatch.setenv("CLM_SEMANTIC_ROWS_TTL", "0")
    sem.invalidate_live_rows_cache()

    conn = sqlite3.connect(tmp_path / "lock_livesem_select.db")
    conn.row_factory = sqlite3.Row
    sem.ensure_table(conn)
    _seed_live_row(conn, "live-sem")

    class LockedLiveSemSelectOnce:
        def __init__(self, inner):
            self._inner = inner
            self.hits = 0

        def execute(self, sql, *args, **kwargs):
            text = sql if isinstance(sql, str) else ""
            compact = " ".join(text.split()).upper()
            if compact.startswith("SELECT VCS.CHUNK_ID, VCS.POINT_ID, VCS.EMBEDDING"):
                self.hits += 1
                if self.hits == 1:
                    raise sqlite3.OperationalError("database is locked")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    locked = LockedLiveSemSelectOnce(conn)
    rows = sem.select_live_semantic_rows(locked)
    assert locked.hits >= 2, locked.hits
    assert len(rows) == 1, rows
    conn.close()
