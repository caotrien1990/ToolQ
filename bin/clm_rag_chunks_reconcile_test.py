#!/usr/bin/env python3
"""Fixture tests for clm_rag_chunks_reconcile.

Goals (the WHY):
  1. Dry-run must NOT mutate the DB — even though it SELECTs the same data the
     apply path will touch, the dry-run path opens the file with ?mode=ro and
     issues zero INSERT/UPDATE statements. This protects the production
     deployment where Anh only authorised "dry-run + classify".
  2. Apply must be idempotent: running it twice produces the same live chunk
     count. A failing invariant here would mean reruns double-insert chunks,
     and production reruns (e.g. after a manifest-driven rollback) would
     silently corrupt the rag surface.
  3. Exclusion buckets must hold: qwen-rejected/quarantine and any
     verify_status != 'ok' points stay un-touched. The librarian read path
     already filters those at query time; the reconcile MUST not undo that
     editorial gate.
  4. The chunk_text template MUST go through the same `build_chunk_text` helper
     the live distill pipeline uses, so the back-filled chunk is byte-identical
     in shape to a fresh one (subject/header layout, evidence snippet, intent
     compaction, integrity validation).

The fixture mirrors the production schema as introspected on 2026-08-08 —
raw_turns / distilled_points / rag_chunks with soft-delete columns, plus the
rag_chunks_fts FTS5 mirror — but at fixture scale.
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
import clm_rag_chunks_reconcile as recon  # noqa: E402


# ---------------------------------------------------------------------------
# Fixture helpers
# ---------------------------------------------------------------------------


def _now() -> str:
    return "2026-08-08T00:00:00+00:00"


_RAW_COUNTER = [0]


def _insert_raw_turn(conn: sqlite3.Connection, rid: int | None = None, *,
                     writer: str = "codex", session_id: str = "sess_x",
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
                  '2026-08-08T00:00:00', '2026-08-08T00:00:01',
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
                  verify_status: str = "ok",
                  qwen_verify_status: str | None = None,
                  rag_indexed: int = 0,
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
            qwen_verify_status, deleted_at
        ) VALUES (?, ?, ?, ?, 'candidate',
                  0.7, ?,
                  ?, ?, ?,
                  1, '[]', ?,
                  ?, '[]', 'neutral', 1,
                  ?, ?)
        """,
        (raw_turn_id, subject, subtopic, point, evidence_snippet,
         verify_status, rag_indexed, _now(),
         _now(), tags_json, qwen_verify_status, deleted_at),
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
        ) VALUES (?, ?, 'codex', 'sess_x', 'fixture',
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


class ReconcileDryRunTest(unittest.TestCase):
    """Dry-run must leave the DB byte-equivalent (zero writes committed)."""

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="recon_dryrun_"))
        self.db_path = self.tmpdir / "fixture.db"
        _make_fixture_db(self.db_path)
        # Seed: 1 candidate (never_indexed), 1 excluded (verify != ok),
        # 1 excluded (qwen quarantine), 1 already-live chunk (not a candidate).
        conn = sqlite3.connect(self.db_path)
        rt1 = _insert_raw_turn(conn, user_prompt="cand-A never indexed")
        dp1 = _insert_point(conn, rt1, verify_status="ok", rag_indexed=0)
        rt2 = _insert_raw_turn(conn, user_prompt="cand-B verify metadata_reviewed")
        dp2 = _insert_point(conn, rt2, verify_status="metadata_reviewed", rag_indexed=0)
        rt3 = _insert_raw_turn(conn, user_prompt="cand-C quarantine")
        dp3 = _insert_point(conn, rt3, verify_status="metadata_reviewed",
                            qwen_verify_status="quarantine", rag_indexed=0)
        # A point that ALREADY has a live chunk — must NOT appear as a candidate.
        rt4 = _insert_raw_turn(conn, user_prompt="cand-D already live")
        dp4 = _insert_point(conn, rt4, verify_status="ok", rag_indexed=1)
        _insert_chunk(conn, dp4, rt4)
        # A soft-deleted dp with verify='ok' — must also stay out of scope.
        rt5 = _insert_raw_turn(conn, user_prompt="cand-E dp tombstoned")
        _insert_point(conn, rt5, verify_status="ok", rag_indexed=0,
                      deleted_at="2026-08-08T01:00:00+00:00")
        # A live dp whose raw parent is tombstoned — out of scope.
        rt6 = _insert_raw_turn(conn, user_prompt="cand-F rt tombstoned",
                               deleted_at="2026-08-08T02:00:00+00:00")
        _insert_point(conn, rt6, verify_status="ok", rag_indexed=0)
        self._ids = dict(
            dp1=dp1, dp2=dp2, dp3=dp3, dp4=dp4,
            rt1=rt1, rt2=rt2, rt3=rt3, rt4=rt4, rt5=rt5, rt6=rt6,
        )
        # Commit BEFORE snapshot so the read-only connection opened by
        # discover_candidates sees the seeded rows (SQLite WAL/no-autocommit
        # would otherwise make them invisible).
        conn.commit()
        # Snapshot the pre-state for byte-level compare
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
        }

    def test_dry_run_classifies_correctly(self) -> None:
        conn = recon.open_db(str(self.db_path), readonly=True)
        summary = recon.run(conn, str(self.db_path), apply=False)
        conn.close()

        # Buckets: only rt1/dp1 meets strict scope (verify ok, not qwen).
        self.assertEqual(summary.mode, "dry-run")
        self.assertEqual(summary.applied_count, 0)
        self.assertEqual(summary.skipped_count, 0)
        # 4 candidates in scope (live dp+rt, no live chunk):
        #   dp1 (legit_never_indexed), dp2 (excluded verify), dp3 (excluded qwen),
        #   +rt6's dp (rt tombstoned — does NOT appear because JOIN rt + rt.deleted_at filter).
        # So we expect 3 candidates: dp1, dp2, dp3.
        ids = sorted(c.dp_id for c in summary.candidates)
        self.assertEqual(
            ids,
            sorted([self._ids["dp1"], self._ids["dp2"], self._ids["dp3"]]),
        )
        buckets = {c.dp_id: c.bucket for c in summary.candidates}
        self.assertEqual(buckets[self._ids["dp1"]], "legit_never_indexed")
        self.assertEqual(buckets[self._ids["dp2"]], "excluded")
        self.assertEqual(buckets[self._ids["dp3"]], "excluded")
        # Exclusion reason recorded.
        excl = {c.dp_id: c.exclusion for c in summary.candidates if c.exclusion}
        self.assertIn("verify_status", excl[self._ids["dp2"]])
        self.assertIn("qwen_verify_status", excl[self._ids["dp3"]])

    def test_dry_run_does_not_mutate_db(self) -> None:
        conn = recon.open_db(str(self.db_path), readonly=True)
        _ = recon.run(conn, str(self.db_path), apply=False)
        post = self._snapshot_state(conn)
        conn.close()
        self.assertEqual(self._pre_state, post)

    def test_dry_run_writes_manifest(self) -> None:
        manifest = self.tmpdir / "dr.json"
        conn = recon.open_db(str(self.db_path), readonly=True)
        summary = recon.run(conn, str(self.db_path), apply=False)
        recon.write_manifest(summary, manifest)
        conn.close()
        payload = json.loads(manifest.read_text(encoding="utf-8"))
        self.assertEqual(payload["mode"], "dry-run")
        self.assertEqual(payload["applied_count"], 0)
        self.assertIn("bucket_counts", payload)
        self.assertEqual(len(payload["candidates"]), len(summary.candidates))
        # Inverse ops only populated on apply.
        self.assertEqual(payload["inverse_ops"], [])


class ReconcileApplyTest(unittest.TestCase):
    """Apply mode must be idempotent AND honour exclusion buckets."""

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="recon_apply_"))
        self.db_path = self.tmpdir / "fixture.db"
        _make_fixture_db(self.db_path)
        conn = sqlite3.connect(self.db_path)
        rt1 = _insert_raw_turn(conn, user_prompt="apply candidate A")
        self.dp1 = _insert_point(conn, rt1, verify_status="ok", rag_indexed=0)
        # recoverable candidate: had a chunk, but tombstoned
        rt2 = _insert_raw_turn(conn, user_prompt="apply candidate B")
        self.dp2 = _insert_point(conn, rt2, verify_status="ok", rag_indexed=0)
        _insert_chunk(conn, self.dp2, rt2, deleted_at="2026-08-08T03:00:00+00:00")
        # excluded candidates
        rt3 = _insert_raw_turn(conn, user_prompt="apply excluded")
        self.dp3 = _insert_point(conn, rt3, verify_status="metadata_reviewed",
                                 rag_indexed=0)
        rt4 = _insert_raw_turn(conn, user_prompt="apply excluded quarantine")
        self.dp4 = _insert_point(conn, rt4, verify_status="ok",
                                 qwen_verify_status="rejected", rag_indexed=0)
        conn.commit()
        conn.close()
        # sanity: 0 live chunks, 1 tombstoned chunk
        conn = sqlite3.connect(self.db_path)
        self.assertEqual(conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0], 0)
        self.assertEqual(conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE deleted_at IS NOT NULL AND deleted_at <> ''"
        ).fetchone()[0], 1)
        conn.close()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_apply_inserts_for_actionable_only(self) -> None:
        conn = recon.open_db(str(self.db_path), readonly=False)
        summary = recon.run(conn, str(self.db_path), apply=True)
        # 2 actionable (dp1 legit_never_indexed + dp2 recoverable), 2 excluded.
        self.assertEqual(summary.applied_count, 2)
        self.assertEqual(summary.skipped_count, 0)
        # Exclude buckets stayed un-touched.
        live = {r[0] for r in conn.execute(
            "SELECT point_id FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        )}
        self.assertEqual(live, {self.dp1, self.dp2})
        # dp3 / dp4 still have no live chunk.
        self.assertNotIn(self.dp3, live)
        self.assertNotIn(self.dp4, live)
        # rag_indexed flipped on inserted rows only.
        idx = {r[0]: r[1] for r in conn.execute(
            "SELECT id, rag_indexed FROM distilled_points"
        )}
        self.assertEqual(idx[self.dp1], 1)
        self.assertEqual(idx[self.dp2], 1)
        self.assertEqual(idx[self.dp3], 0)
        self.assertEqual(idx[self.dp4], 0)
        # FTS mirror row count == live chunk count (contract from clm_librarian_distill).
        fts_n = conn.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
        live_n = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0]
        self.assertEqual(fts_n, live_n)
        # Inverse ops recorded for rollback.
        self.assertEqual(len(summary.inverse_ops), 2)
        conn.close()

    def test_apply_is_idempotent(self) -> None:
        conn = recon.open_db(str(self.db_path), readonly=False)
        recon.run(conn, str(self.db_path), apply=True)
        first_live = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0]
        conn.close()

        # Second apply run on the converged DB: 0 new inserts, everything skipped?
        # Actually discover_candidates should now find 0 candidates because dp1/dp2
        # now have live chunks; dp3/dp4 are still excluded-but-eligible rows so they
        # still appear (and stay excluded). No live insertions should happen.
        conn = recon.open_db(str(self.db_path), readonly=False)
        second = recon.run(conn, str(self.db_path), apply=True)
        second_live = conn.execute(
            "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
        ).fetchone()[0]
        conn.close()
        self.assertEqual(second.applied_count, 0)
        self.assertEqual(first_live, second_live)

    def test_chunk_text_shape_matches_distill_template(self) -> None:
        """The back-filled chunk MUST look like the live distill one — same headers,
        same intent compaction, same integrity validation. If this regresses,
        downstream embedders/re-rankers see drift between historical and reconciled
        chunks."""
        conn = recon.open_db(str(self.db_path), readonly=False)
        recon.run(conn, str(self.db_path), apply=True)
        row = conn.execute(
            "SELECT chunk_text FROM rag_chunks WHERE point_id=?",
            (self.dp1,),
        ).fetchone()
        conn.close()
        self.assertIsNotNone(row)
        chunk_text = row[0]
        # Mirror shape from build_chunk_text() in clm_librarian_distill (lines 514-529).
        self.assertIn("Memory point:", chunk_text)
        self.assertIn("Evidence:", chunk_text)
        self.assertIn("Subject:", chunk_text)
        self.assertIn("Subtopic:", chunk_text)
        self.assertIn("Writer:", chunk_text)
        self.assertIn("Project:", chunk_text)
        self.assertIn("User intent:", chunk_text)


class DiscoverCandidatesEdgeCasesTest(unittest.TestCase):
    """Edge cases for discover_candidates on weird-but-possible DB states."""

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="recon_edge_"))
        self.db_path = self.tmpdir / "fixture.db"
        _make_fixture_db(self.db_path)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_point_with_live_chunk_never_candidate(self) -> None:
        """If a live chunk already exists, the dp is NOT a candidate — otherwise
        rerun / concurrent writer would double-insert."""
        conn = sqlite3.connect(self.db_path)
        rt = _insert_raw_turn(conn, user_prompt="already has chunk")
        dp = _insert_point(conn, rt, verify_status="ok", rag_indexed=1)
        _insert_chunk(conn, dp, rt)
        conn.commit()
        conn.close()

        ro = recon.open_db(str(self.db_path), readonly=True)
        summary = recon.run(ro, str(self.db_path), apply=False)
        ro.close()
        self.assertEqual(summary.totals.get("candidates_in_scope"), 0)

    def test_tombstoned_rt_with_live_dp_excluded(self) -> None:
        """A live dp on a tombstoned raw_turn is an orphan-sweep concern, NOT a
        reconcile candidate. Reconcile would create a chunk whose user_prompt /
        assistant_response the user already deleted."""
        conn = sqlite3.connect(self.db_path)
        rt = _insert_raw_turn(conn, user_prompt="tombstoned parent",
                              deleted_at="2026-08-08T01:00:00+00:00")
        _insert_point(conn, rt, verify_status="ok", rag_indexed=0)
        conn.commit()
        conn.close()

        ro = recon.open_db(str(self.db_path), readonly=True)
        summary = recon.run(ro, str(self.db_path), apply=False)
        ro.close()
        self.assertEqual(summary.totals.get("candidates_in_scope"), 0)


if __name__ == "__main__":
    unittest.main()
