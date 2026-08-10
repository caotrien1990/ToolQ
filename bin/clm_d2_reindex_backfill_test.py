#!/usr/bin/env python3
"""Fixture tests for clm_d2_reindex_backfill.

Goals (the WHY):
  1. Dry-run must NOT mutate the DB — even though it SELECTs the same data the
     apply path will touch, the dry-run path opens the file with ?mode=ro and
     issues zero INSERT/UPDATE statements. This protects the production
     deployment where Anh only authorised "dry-run + classify".
  2. Apply must be idempotent: running it twice produces the same live chunk
     count. A failing invariant here would mean reruns double-insert chunks,
     and production reruns would silently corrupt the rag surface.
  3. llm_backfill points get chunks + rag_indexed=1 + vector_eligible=1.
     The backfill pipeline wrote rag_indexed=0 by design; D2 reconciles them
     into the RAG surface so they are searchable.
  4. Drift points (rag_indexed=1, no live chunk) get reconciled: valid content
     gets a chunk; invalid content gets flag reset to 0.
  5. The chunk_text template MUST go through the same `build_chunk_text` helper
     the live distill pipeline uses, so the back-filled chunk is byte-identical
     in shape to a fresh one (subject/header layout, evidence snippet, intent
     compaction, integrity validation).
"""

from __future__ import annotations

import json
import shutil
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

from clm_lib.schema import ensure_schema  # noqa: E402
import clm_d2_reindex_backfill as d2  # noqa: E402


# ---------------------------------------------------------------------------
# Fixture helpers
# ---------------------------------------------------------------------------


def _now() -> str:
    return "2026-08-11T00:00:00+00:00"


_RAW_COUNTER = [0]


def _insert_raw_turn(conn: sqlite3.Connection, rid: int | None = None, *,
                     writer: str = "A", session_id: str = "sess_x",
                     project: str = "fixture", source_path: str = "fixture.jsonl",
                     user_prompt: str = "how do I test X?",
                     assistant_response: str = "you use fixture Y",
                     deleted_at: str | None = None) -> int:
    _RAW_COUNTER[0] += 1
    unique = f"{_RAW_COUNTER[0]}_{rid}_{user_prompt[:24]}"
    cur = conn.execute(
        """
        INSERT INTO raw_turns(
            writer, session_id, project, source_path,
            source_line_start, source_line_end,
            source_user_id, source_assistant_id, turn_index,
            user_timestamp, assistant_timestamp,
            user_prompt, assistant_response,
            prompt_sha256, response_sha256, content_hash,
            redacted, status, created_at, deleted_at
        ) VALUES (?, ?, ?, ?, 1, 2,
                  'u', 'a', 0,
                  '2026-08-11T00:00:00', '2026-08-11T00:00:01',
                  ?, ?,
                  'ph', 'rh', ?,
                  0, 'distilled', ?, ?)
        """,
        (writer, session_id, project, source_path,
         user_prompt, assistant_response,
         f"hash_{unique}",
         _now(), deleted_at),
    )
    return int(cur.lastrowid or 0)


def _insert_point(conn: sqlite3.Connection, raw_turn_id: int, *,
                  subject: str = "fixture/topic",
                  subtopic: str = "fixture sub",
                  point: str = "fixture point — meaningful content above min chars",
                  evidence_snippet: str = "fixture evidence",
                  verify_status: str = "metadata_reviewed",
                  qwen_verify_status: str | None = None,
                  rag_indexed: int = 0,
                  vector_eligible: int = 0,
                  migration_batch_id: str | None = None,
                  deleted_at: str | None = None,
                  tags: list[str] | None = None) -> int:
    tags_json = json.dumps(tags or ["fixture"], ensure_ascii=False)
    cur = conn.execute(
        """
        INSERT INTO distilled_points(
            raw_turn_id, subject, subtopic, point, point_type,
            confidence, evidence_snippet,
            verify_status, rag_indexed, created_at,
            observation_count, session_ids, last_seen,
            tags, aliases, mood, priority,
            qwen_verify_status, vector_eligible, migration_batch_id, deleted_at
        ) VALUES (?, ?, ?, ?, 'candidate',
                  0.7, ?,
                  ?, ?, ?,
                  1, '[]', ?,
                  ?, '[]', 'neutral', 1,
                  ?, ?, ?, ?)
        """,
        (raw_turn_id, subject, subtopic, point, evidence_snippet,
         verify_status, rag_indexed, _now(),
         _now(), tags_json, qwen_verify_status, vector_eligible,
         migration_batch_id, deleted_at),
    )
    return int(cur.lastrowid or 0)


def _insert_chunk(conn: sqlite3.Connection, point_id: int, raw_turn_id: int, *,
                  chunk_text: str = "fixture chunk",
                  deleted_at: str | None = None) -> int:
    cur = conn.execute(
        """
        INSERT INTO rag_chunks(
            point_id, raw_turn_id, writer, session_id, project,
            subject, subtopic, chunk_text, tags_json,
            source_path, source_line_start, source_line_end,
            token_estimate, created_at, deleted_at
        ) VALUES (?, ?, 'A', 'sess_x', 'fixture',
                  'fixture/topic', 'fixture sub', ?, '[]',
                  'fixture.jsonl', 1, 2,
                  4, ?, ?)
        """,
        (point_id, raw_turn_id, chunk_text, _now(), deleted_at),
    )
    return int(cur.lastrowid or 0)


def _make_fixture_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    ensure_schema(conn)
    conn.commit()
    conn.close()


# ---------------------------------------------------------------------------
# Test cases
# ---------------------------------------------------------------------------


class D2DryRunTest(unittest.TestCase):
    """Dry-run must leave the DB byte-equivalent (zero writes committed)."""

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="d2_dryrun_"))
        self.db_path = self.tmpdir / "fixture.db"
        _make_fixture_db(self.db_path)
        conn = sqlite3.connect(self.db_path)
        # Seed: 1 llm_backfill candidate, 1 drift candidate, 1 already-indexed.
        rt1 = _insert_raw_turn(conn, user_prompt="llm_backfill candidate")
        self.dp1 = _insert_point(conn, rt1, migration_batch_id="llm_backfill",
                                 rag_indexed=0, vector_eligible=0)
        rt2 = _insert_raw_turn(conn, user_prompt="drift candidate")
        self.dp2 = _insert_point(conn, rt2, migration_batch_id="predevine_v0",
                                 rag_indexed=1, vector_eligible=0)
        rt3 = _insert_raw_turn(conn, user_prompt="already indexed")
        self.dp3 = _insert_point(conn, rt3, migration_batch_id="llm_backfill",
                                 rag_indexed=1, vector_eligible=1)
        _insert_chunk(conn, self.dp3, rt3)
        conn.commit()
        self._pre_state = self._snapshot_state(conn)
        conn.close()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    @staticmethod
    def _snapshot_state(conn: sqlite3.Connection) -> dict:
        return {
            "rag_chunks": conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0],
            "rag_chunks_fts": conn.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0],
            "dp_rag_indexed_1": conn.execute(
                "SELECT COUNT(*) FROM distilled_points WHERE rag_indexed=1"
            ).fetchone()[0],
            "dp_vector_eligible_1": conn.execute(
                "SELECT COUNT(*) FROM distilled_points WHERE vector_eligible=1"
            ).fetchone()[0],
        }

    def test_dry_run_classifies_correctly(self) -> None:
        conn = d2.open_db(str(self.db_path), readonly=True)
        summary = d2.run(conn, str(self.db_path), apply=False)
        conn.close()

        self.assertEqual(summary.mode, "dry-run")
        self.assertEqual(summary.applied_count, 0)
        self.assertEqual(summary.skipped_count, 0)
        # 2 candidates: dp1 (llm_backfill) + dp2 (drift).
        self.assertEqual(len(summary.candidates), 2)
        buckets = {c.dp_id: c.bucket for c in summary.candidates}
        self.assertEqual(buckets[self.dp1], "llm_backfill")
        self.assertEqual(buckets[self.dp2], "drift_reindex")

    def test_dry_run_does_not_mutate_db(self) -> None:
        conn = d2.open_db(str(self.db_path), readonly=True)
        _ = d2.run(conn, str(self.db_path), apply=False)
        post = self._snapshot_state(conn)
        conn.close()
        self.assertEqual(self._pre_state, post)


class D2ApplyTest(unittest.TestCase):
    """Apply mode must be idempotent AND honour all invariants."""

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="d2_apply_"))
        self.db_path = self.tmpdir / "fixture.db"
        _make_fixture_db(self.db_path)
        conn = sqlite3.connect(self.db_path)
        rt1 = _insert_raw_turn(conn, user_prompt="llm_backfill apply")
        self.dp1 = _insert_point(conn, rt1, migration_batch_id="llm_backfill",
                                 rag_indexed=0, vector_eligible=0)
        rt2 = _insert_raw_turn(conn, user_prompt="drift apply")
        self.dp2 = _insert_point(conn, rt2, migration_batch_id="predevine_v0",
                                 rag_indexed=1, vector_eligible=0)
        conn.commit()
        conn.close()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_apply_inserts_chunks_and_flips_flags(self) -> None:
        conn = d2.open_db(str(self.db_path), readonly=False)
        summary = d2.run(conn, str(self.db_path), apply=True)
        self.assertEqual(summary.applied_count, 2)
        self.assertEqual(summary.skipped_count, 0)
        # Both points now have live chunks.
        live = {r[0] for r in conn.execute(
            "SELECT point_id FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        )}
        self.assertEqual(live, {self.dp1, self.dp2})
        # rag_indexed and vector_eligible flipped.
        idx = {r[0]: (r[1], r[2]) for r in conn.execute(
            "SELECT id, rag_indexed, vector_eligible FROM distilled_points"
        )}
        self.assertEqual(idx[self.dp1], (1, 1))
        self.assertEqual(idx[self.dp2], (1, 1))
        # FTS mirror row count == live chunk count.
        fts_n = conn.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
        live_n = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0]
        self.assertEqual(fts_n, live_n)
        # Inverse ops recorded for rollback.
        self.assertEqual(len(summary.inverse_ops), 2)
        conn.close()

    def test_apply_is_idempotent(self) -> None:
        conn = d2.open_db(str(self.db_path), readonly=False)
        d2.run(conn, str(self.db_path), apply=True)
        first_live = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0]
        conn.close()

        conn = d2.open_db(str(self.db_path), readonly=False)
        second = d2.run(conn, str(self.db_path), apply=True)
        second_live = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0]
        conn.close()
        self.assertEqual(second.applied_count, 0)
        self.assertEqual(first_live, second_live)

    def test_chunk_text_shape_matches_distill_template(self) -> None:
        """The back-filled chunk MUST look like the live distill one — same headers,
        same intent compaction, same integrity validation."""
        conn = d2.open_db(str(self.db_path), readonly=False)
        d2.run(conn, str(self.db_path), apply=True)
        row = conn.execute(
            "SELECT chunk_text FROM rag_chunks WHERE point_id=?",
            (self.dp1,),
        ).fetchone()
        conn.close()
        self.assertIsNotNone(row)
        chunk_text = row[0]
        self.assertIn("Memory point:", chunk_text)
        self.assertIn("Evidence:", chunk_text)
        self.assertIn("Subject:", chunk_text)
        self.assertIn("Subtopic:", chunk_text)
        self.assertIn("Writer:", chunk_text)
        self.assertIn("Project:", chunk_text)
        self.assertIn("User intent:", chunk_text)

    def test_no_duplicate_chunks_per_point(self) -> None:
        """A point must never have more than one live chunk."""
        conn = d2.open_db(str(self.db_path), readonly=False)
        d2.run(conn, str(self.db_path), apply=True)
        d2.run(conn, str(self.db_path), apply=True)  # rerun
        dup = conn.execute(
            """
            SELECT point_id, COUNT(*) as n FROM rag_chunks
            WHERE COALESCE(deleted_at,'')=''
            GROUP BY point_id HAVING n > 1
            """
        ).fetchall()
        conn.close()
        self.assertEqual(len(dup), 0)

    def test_drift_invalid_content_flag_reset(self) -> None:
        """A drift point with empty content gets rag_indexed reset to 0, no chunk."""
        conn = sqlite3.connect(self.db_path)
        rt = _insert_raw_turn(conn, user_prompt="drift empty content")
        dp = _insert_point(conn, rt, migration_batch_id="predevine_v0",
                           point="", evidence_snippet="",
                           rag_indexed=1, vector_eligible=0)
        conn.commit()
        conn.close()

        conn = d2.open_db(str(self.db_path), readonly=False)
        summary = d2.run(conn, str(self.db_path), apply=True)
        # No chunk created for the empty point.
        live = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE point_id=? AND COALESCE(deleted_at,'')=''",
            (dp,),
        ).fetchone()[0]
        self.assertEqual(live, 0)
        # Flag reset to 0.
        flag = conn.execute(
            "SELECT rag_indexed FROM distilled_points WHERE id=?", (dp,)
        ).fetchone()[0]
        self.assertEqual(flag, 0)
        self.assertEqual(summary.flag_reset_count, 1)
        conn.close()


class D2InvariantTest(unittest.TestCase):
    """Post-apply invariant verification."""

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="d2_invariant_"))
        self.db_path = self.tmpdir / "fixture.db"
        _make_fixture_db(self.db_path)
        conn = sqlite3.connect(self.db_path)
        rt1 = _insert_raw_turn(conn, user_prompt="llm_backfill invariant")
        self.dp1 = _insert_point(conn, rt1, migration_batch_id="llm_backfill",
                                 rag_indexed=0, vector_eligible=0)
        rt2 = _insert_raw_turn(conn, user_prompt="drift invariant")
        self.dp2 = _insert_point(conn, rt2, migration_batch_id="predevine_v0",
                                 rag_indexed=1, vector_eligible=0)
        conn.commit()
        conn.close()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_invariants_pass_after_apply(self) -> None:
        conn = d2.open_db(str(self.db_path), readonly=False)
        d2.run(conn, str(self.db_path), apply=True)
        checks = d2.verify_invariants(conn)
        conn.close()
        self.assertEqual(checks["llm_backfill_no_chunk"], 0)
        self.assertEqual(checks["drift_count"], 0)
        self.assertEqual(checks["rag_indexed_mismatch"], 0)
        self.assertEqual(checks["duplicate_live_chunks"], 0)
        self.assertTrue(checks["d2_fts_match"])
        self.assertTrue(checks["drift_fts_match"])
        self.assertEqual(checks["llm_backfill_vector_eligible"], 0)


if __name__ == "__main__":
    unittest.main()
