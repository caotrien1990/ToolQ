#!/usr/bin/env python3
"""Formal regression test for clm_librarian_api._rebuild_rag_fts (FTS5 incremental).

Codifies the ad-hoc probe from SCAN_DATA_REPORT 3.5/4.3 (AQ_UPGRADE 3Q.6):
full rebuild, incremental prune+insert delta, idempotent re-run, and the
CLM_FTS_FORCE_FULL=1 env override. Uses a synthetic in-temp sqlite DB matching
the real rag_chunks / rag_chunks_fts schema. The live librarian.db is never
opened: _rebuild_rag_fts accepts a caller-supplied connection.
"""
from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_librarian_api as api

_FTS_CREATE = (
    "CREATE VIRTUAL TABLE IF NOT EXISTS rag_chunks_fts USING fts5("
    "chunk_text, subject, subtopic, tags, "
    "tokenize='unicode61 remove_diacritics 2')"
)


def _make_db():
    fd, path = tempfile.mkstemp(suffix=".db", prefix="clm_fts_test_")
    os.close(fd)
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE rag_chunks ("
        "id INTEGER PRIMARY KEY, chunk_text TEXT, subject TEXT, "
        "subtopic TEXT, tags_json TEXT, deleted_at TEXT)"
    )
    conn.execute(_FTS_CREATE)
    conn.commit()
    return conn, path


def _insert_chunk(conn, cid, text, subject="s", subtopic="t", tags="[]", deleted_at=None):
    conn.execute(
        "INSERT INTO rag_chunks (id, chunk_text, subject, subtopic, tags_json, deleted_at) "
        "VALUES (?,?,?,?,?,?)",
        (cid, text, subject, subtopic, tags, deleted_at),
    )


def _fts_rowids(conn):
    return {r[0] for r in conn.execute("SELECT rowid FROM rag_chunks_fts").fetchall()}


def _surviving_ids(conn):
    return {r[0] for r in conn.execute("SELECT id FROM rag_chunks WHERE deleted_at IS NULL").fetchall()}


def _timed(fn, *a, **k):
    t0 = time.perf_counter()
    res = fn(*a, **k)
    return res, (time.perf_counter() - t0) * 1000.0


class RagFtsRebuildTests(unittest.TestCase):
    def setUp(self):
        self._conns = []
        self._paths = []

    def tearDown(self):
        for c in self._conns:
            c.close()
        for p in self._paths:
            if os.path.exists(p):
                try:
                    os.remove(p)
                except OSError:
                    pass

    def _new(self):
        c, p = _make_db()
        self._conns.append(c)
        self._paths.append(p)
        return c

    def test_full_rebuild_inserts_all_surviving_rows(self):
        conn = self._new()
        _insert_chunk(conn, 1, "alpha memory note", tags='["alpha"]')
        _insert_chunk(conn, 2, "beta second chunk", tags='["beta"]')
        _insert_chunk(conn, 3, "deleted one", deleted_at="2026-01-01 00:00:00")
        conn.commit()
        res, ms = _timed(api._rebuild_rag_fts, conn, force_full=True)
        conn.commit()
        self.assertEqual(res["mode"], "full")
        self.assertEqual(res["pruned"], -1)
        self.assertEqual(res["inserted"], 2)
        self.assertEqual(_fts_rowids(conn), {1, 2})
        self.assertEqual(_surviving_ids(conn), {1, 2})
        hits = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks_fts WHERE rag_chunks_fts MATCH 'memory'"
        ).fetchone()[0]
        self.assertEqual(hits, 1)
        print("  [full_rebuild] %.3f ms" % ms)

    def test_incremental_prunes_and_inserts_delta(self):
        conn = self._new()
        for cid in (1, 2, 3):
            _insert_chunk(conn, cid, "chunk %d text" % cid)
        conn.commit()
        seed, ms0 = _timed(api._rebuild_rag_fts, conn, force_full=True)
        conn.commit()
        self.assertEqual(seed["inserted"], 3)
        conn.execute("UPDATE rag_chunks SET deleted_at=? WHERE id=?", ("2026-01-02 00:00:00", 2))
        _insert_chunk(conn, 4, "chunk 4 text")
        _insert_chunk(conn, 5, "chunk 5 text")
        conn.commit()
        res, ms = _timed(api._rebuild_rag_fts, conn, force_full=False)
        conn.commit()
        self.assertEqual(res["mode"], "incremental")
        self.assertEqual(res["pruned"], 1)
        self.assertEqual(res["inserted"], 2)
        self.assertEqual(_fts_rowids(conn), {1, 3, 4, 5})
        self.assertEqual(_fts_rowids(conn), _surviving_ids(conn))
        print("  [incremental] %.3f ms (seed full %.3f ms)" % (ms, ms0))

    def test_incremental_refreshes_changed_content(self):
        conn = self._new()
        _insert_chunk(conn, 1, "old_unique_term")
        conn.commit()
        api._rebuild_rag_fts(conn, force_full=True)
        conn.execute(
            "UPDATE rag_chunks SET chunk_text=?, subject=? WHERE id=1",
            ("new_unique_term", "changed"),
        )
        res = api._rebuild_rag_fts(conn, force_full=False)
        conn.commit()
        self.assertEqual(res, {"mode": "incremental", "pruned": 1, "inserted": 1})
        old_hits = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks_fts WHERE rag_chunks_fts MATCH 'old_unique_term'"
        ).fetchone()[0]
        new_hits = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks_fts WHERE rag_chunks_fts MATCH 'new_unique_term'"
        ).fetchone()[0]
        self.assertEqual(old_hits, 0)
        self.assertEqual(new_hits, 1)

    def test_incremental_idempotent_rerun(self):
        conn = self._new()
        for cid in (1, 2, 3, 4, 5):
            _insert_chunk(conn, cid, "chunk %d text" % cid)
        conn.commit()
        api._rebuild_rag_fts(conn, force_full=True)
        conn.commit()
        first, ms1 = _timed(api._rebuild_rag_fts, conn, force_full=False)
        conn.commit()
        self.assertEqual(first, {"mode": "incremental", "pruned": 0, "inserted": 0})
        second, ms2 = _timed(api._rebuild_rag_fts, conn, force_full=False)
        conn.commit()
        self.assertEqual(second, {"mode": "incremental", "pruned": 0, "inserted": 0})
        self.assertEqual(_fts_rowids(conn), {1, 2, 3, 4, 5})
        print("  [idempotent] run1 %.3f ms run2 %.3f ms" % (ms1, ms2))

    def test_env_force_full_overrides_to_full_mode(self):
        conn = self._new()
        _insert_chunk(conn, 1, "alpha chunk")
        _insert_chunk(conn, 2, "beta chunk")
        conn.commit()
        api._rebuild_rag_fts(conn, force_full=False)
        conn.commit()
        _insert_chunk(conn, 3, "gamma chunk")
        conn.commit()
        prev = os.environ.get("CLM_FTS_FORCE_FULL")
        os.environ["CLM_FTS_FORCE_FULL"] = "1"
        try:
            res, ms = _timed(api._rebuild_rag_fts, conn, force_full=False)
            conn.commit()
        finally:
            if prev is None:
                os.environ.pop("CLM_FTS_FORCE_FULL", None)
            else:
                os.environ["CLM_FTS_FORCE_FULL"] = prev
        self.assertEqual(res["mode"], "full")
        self.assertEqual(res["pruned"], -1)
        self.assertEqual(res["inserted"], 3)
        self.assertEqual(_fts_rowids(conn), {1, 2, 3})
        print("  [env_force_full] %.3f ms" % ms)


if __name__ == "__main__":
    unittest.main(verbosity=2)