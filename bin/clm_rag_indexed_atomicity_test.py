#!/usr/bin/env python3
"""Regression tests for rag_indexed atomicity (muc #5 plan, drift shape).

WHY (encode the invariant):
  The coverage gate `bin/clm_distill_rag_coverage.py` flags
      rag_indexed=1 AND dp.deleted_at IS NULL AND no live rag_chunk
  as drift. On 2026-08-08 muc #5 traced 56 production dps matching this shape.

  Root cause: tombstone paths soft-deleted distilled_points and rag_chunks but
  left `rag_indexed=1` on the dp row. As long as the dp itself stayed
  tombstoned, the coverage filter (dp.deleted_at IS NULL) hid the drift. The
  moment the dp was later revived WITHOUT its chunk -- e.g., a partial
  folder_watcher.revive_derived run, a chunk tombstoned by a non-folder_watcher
  actor, or any manual SQL UPDATE on distilled_points.deleted_at -- the
  invariant `rag_indexed=1 -> live chunk exists` broke and coverage flagged.

  Defense: every tombstone path that marks distilled_points.deleted_at must
  also reset rag_indexed=0 IN THE SAME TRANSACTION. Then a later revive that
  does not restore the chunk leaves rag_indexed=0 (clean state, ready for
  QNight / reconcile to re-index), not drift.

  These tests pin that contract:
    1. soft_delete_subtree resets rag_indexed=0 on every dp it tombstones.
    2. soft_delete_subtree resets rag_indexed=0 for dps reached ONLY via
       raw_turn_ids (the cascade branch that collected point ids implicitly).
    3. A subsequent revive of the dp WITHOUT reviving the chunk does NOT
       surface as drift -- rag_indexed remains 0 (because of the reset) and
       the coverage gate's mismatch query returns 0 for that dp.
    4. folder_watcher.reconcile_orphans also resets rag_indexed=0 in the same
       transaction as its tombstone pass.
"""

from __future__ import annotations

import json
import shutil
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

TEST_DIR = Path(__file__).resolve().parent
if str(TEST_DIR) not in sys.path:
    sys.path.insert(0, str(TEST_DIR))

from clm_lib.schema import ensure_schema, soft_delete_subtree  # noqa: E402


NOW = "2026-08-08T00:00:00+00:00"


def _connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    # The reconcile_orphans path also touches this table
    conn.execute(
        "CREATE VIRTUAL TABLE IF NOT EXISTS rag_chunks_fts "
        "USING fts5(chunk_text, subject, subtopic, tags)"
    )
    return conn


def _seed_indexed_point(conn: sqlite3.Connection, *, rag_indexed: int = 1,
                        chunk_live: bool = True) -> tuple[int, int, int]:
    """Seed raw_turn + distilled_point (verify ok) + rag_chunk + FTS mirror.

    Mirrors the shape bin/clm_librarian_distill.py::index_chunk produces.
    Returns (rt_id, dp_id, chunk_id)."""
    cur = conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path,"
        " source_line_start, source_line_end, user_prompt, assistant_response,"
        " prompt_sha256, response_sha256, content_hash, status, created_at)"
        " VALUES('herm', 'sess_x', 'clm', '/p/a.md', 0, 10, 'u', 'a',"
        " 'ph', 'rh', ?, 'distilled', ?)",
        (f"hash_{id(conn)}_{conn.execute('SELECT COUNT(*) FROM raw_turns').fetchone()[0]}", NOW),
    )
    rt_id = int(cur.lastrowid or 0)
    cur = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id, subject, subtopic, point,"
        " point_type, confidence, evidence_snippet, verify_status,"
        " rag_indexed, created_at)"
        " VALUES(?, 'subj', 'sub', 'pt', 'extractive', 0.9, '', 'ok', ?, ?)",
        (rt_id, rag_indexed, NOW),
    )
    dp_id = int(cur.lastrowid or 0)
    chunk_deleted = None if chunk_live else "2026-01-01"
    cur = conn.execute(
        "INSERT INTO rag_chunks(point_id, raw_turn_id, writer, session_id,"
        " project, subject, subtopic, chunk_text, tags_json, source_path,"
        " source_line_start, source_line_end, token_estimate, created_at,"
        " deleted_at)"
        " VALUES(?, ?, 'herm', 'sess_x', 'clm', 'subj', 'sub', 'subj: pt',"
        " '[]', '/p/a.md', 0, 10, 3, ?, ?)",
        (dp_id, rt_id, NOW, chunk_deleted),
    )
    rc_id = int(cur.lastrowid or 0)
    conn.execute(
        "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags)"
        " VALUES(?, 'subj: pt', 'subj', 'sub', '')",
        (rc_id,),
    )
    return rt_id, dp_id, rc_id


def _coverage_drift_count(conn: sqlite3.Connection) -> int:
    """Same query bin/clm_distill_rag_coverage.py uses to flag drift."""
    return int(conn.execute(
        "SELECT COUNT(*) FROM distilled_points dp"
        " WHERE dp.deleted_at IS NULL"
        " AND COALESCE(dp.verify_status,'')='ok'"
        " AND COALESCE(dp.rag_indexed,0)=1"
        " AND NOT EXISTS ("
        "   SELECT 1 FROM rag_chunks rc"
        "   WHERE rc.point_id=dp.id AND rc.deleted_at IS NULL"
        " )"
    ).fetchone()[0])


class SoftDeleteResetsRagIndexedTest(unittest.TestCase):
    """soft_delete_subtree must reset rag_indexed=0 when it tombstones dps."""

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="rag_atomic_"))
        self.db_path = self.tmpdir / "fixture.db"
        self.conn = _connect(self.db_path)

    def tearDown(self) -> None:
        try:
            self.conn.close()
        finally:
            shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_point_ids_branch_resets_flag(self) -> None:
        rt, dp, rc = _seed_indexed_point(self.conn, rag_indexed=1, chunk_live=True)
        self.conn.commit()

        soft_delete_subtree(self.conn, point_ids=[dp], actor="t", reason="r")
        self.conn.commit()

        row = self.conn.execute(
            "SELECT rag_indexed, deleted_at FROM distilled_points WHERE id=?",
            (dp,),
        ).fetchone()
        self.assertIsNotNone(row["deleted_at"],
                             "dp must be tombstoned after soft_delete_subtree")
        self.assertEqual(int(row["rag_indexed"]), 0,
                         "rag_indexed must be reset to 0 in the same transaction; "
                         "otherwise a later revive without chunk creates drift")

    def test_raw_turn_ids_branch_resets_flag(self) -> None:
        """The cascade branch: caller passes raw_turn_ids only; point ids are
        discovered internally (schema.py:80). Those dps must still be reset."""
        rt, dp, rc = _seed_indexed_point(self.conn, rag_indexed=1, chunk_live=True)
        self.conn.commit()

        soft_delete_subtree(self.conn, raw_turn_ids=[rt], actor="t", reason="r")
        self.conn.commit()

        row = self.conn.execute(
            "SELECT rag_indexed, deleted_at FROM distilled_points WHERE id=?",
            (dp,),
        ).fetchone()
        self.assertIsNotNone(row["deleted_at"])
        self.assertEqual(int(row["rag_indexed"]), 0,
                         "rag_indexed must be reset for cascade-collected dps too")

    def test_revive_dp_without_chunk_does_not_recreate_drift(self) -> None:
        """End-to-end invariant: tombstone -> revive dp only -> coverage gate
        still returns 0 drift. This is the exact scenario that produced the
        56-dp drift in production (muc #5)."""
        rt, dp, rc = _seed_indexed_point(self.conn, rag_indexed=1, chunk_live=True)
        self.conn.commit()

        soft_delete_subtree(self.conn, point_ids=[dp], actor="folder_watcher",
                            reason="orphan")
        self.conn.commit()

        # Sanity: dp and chunk both tombstoned, rag_indexed reset
        dp_row = self.conn.execute(
            "SELECT rag_indexed, deleted_at FROM distilled_points WHERE id=?",
            (dp,),
        ).fetchone()
        self.assertIsNotNone(dp_row["deleted_at"])
        self.assertEqual(int(dp_row["rag_indexed"]), 0)
        # Drift hidden pre-revive (dp.deleted_at NOT NULL excluded from gate)
        self.assertEqual(_coverage_drift_count(self.conn), 0)

        # Partial revive: only the dp comes back (chunk has different
        # deleted_by, or revive_derived errored mid-loop). Production this is
        # the broken state that surfaced 56 drift entries.
        self.conn.execute(
            "UPDATE distilled_points SET deleted_at=NULL, deleted_by=NULL,"
            " deleted_reason=NULL WHERE id=?",
            (dp,),
        )
        self.conn.commit()

        # The invariant: rag_indexed=0 now, so the coverage gate reports 0
        # drift for this dp. Before the fix, rag_indexed was still 1 and this
        # exact state surfaced as 1 drift row.
        self.assertEqual(
            _coverage_drift_count(self.conn), 0,
            "revive-without-chunk must not surface as drift; rag_indexed"
            " reset at tombstone time protects this invariant",
        )
        dp_row = self.conn.execute(
            "SELECT rag_indexed FROM distilled_points WHERE id=?", (dp,),
        ).fetchone()
        self.assertEqual(int(dp_row["rag_indexed"]), 0)


class ReconcileOrphansResetsRagIndexedTest(unittest.TestCase):
    """folder_watcher.reconcile_orphans must also reset rag_indexed=0 in the
    same transaction as its tombstone sweep."""

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="rag_orph_"))
        self.db_path = self.tmpdir / "fixture.db"
        self.conn = _connect(self.db_path)

    def tearDown(self) -> None:
        try:
            self.conn.close()
        finally:
            shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_orphan_sweep_resets_flag(self) -> None:
        # Import here so the test file does not break if folder_watcher
        # optional deps are missing — failure to import is a real signal, not
        # a skip.
        import clm_folder_watcher as fw

        # Seed: live dp + live chunk attached to a to-be-tombstoned raw_turn.
        rt, dp, rc = _seed_indexed_point(self.conn, rag_indexed=1, chunk_live=True)
        # Tombstone the raw_turn (simulating a noise purge / external delete).
        self.conn.execute(
            "UPDATE raw_turns SET deleted_at=?, deleted_by='other', deleted_reason='orphan'"
            " WHERE id=?",
            (NOW, rt),
        )
        self.conn.commit()

        fw.reconcile_orphans(self.conn, reason="orphan of deleted raw_turn")
        self.conn.commit()

        dp_row = self.conn.execute(
            "SELECT rag_indexed, deleted_at FROM distilled_points WHERE id=?",
            (dp,),
        ).fetchone()
        self.assertIsNotNone(dp_row["deleted_at"],
                             "reconcile_orphans must tombstone the orphan dp")
        self.assertEqual(
            int(dp_row["rag_indexed"]), 0,
            "reconcile_orphans must reset rag_indexed=0 in the same sweep;"
            " otherwise a later revive-without-chunk surfaces as drift",
        )


if __name__ == "__main__":
    unittest.main()
