#!/usr/bin/env python3
# pyright: reportArgumentType=false, reportCallIssue=false, reportGeneralTypeIssues=false
"""Tests for clm_d3_dedup_meta — pin the WHY of D3a (REPORT ONLY) + D3b
metadata downgrade.

Invariants protected
--------------------
1. **Exact-dup identity (report only)**: two live distilled_points with the
   same raw_turn_id form a dup group. MIN(id) is the canonical. D3a reports
   the group; it does NOT mutate it.
2. **D3a has no mutation path**: there is no ``apply_d3a`` symbol, no
   ``d3_dedup_mapping`` DDL, and ``run_d3a(..., apply=True)`` raises. The CLI
   hard-fails on ``--phase a --apply``.
3. **D3a detection is read-only**: calling the report path mutates zero rows
   and creates zero tables.
4. **D3b predicate tightness**: only metadata_reviewed + legacy_heuristic rows
   are downgraded; human_override / qwen_auto / ok / needs_adjudication /
   suspect rows stay untouched.
5. **verify_source preserved**: downgraded rows keep verify_source so
   downstream re-verifiers know their provenance.
6. **Protected fields invariant**: the D3b downgrade changes ONLY
   ``verify_status``. ``subject``, ``point``, ``evidence_snippet``,
   ``rag_indexed``, ``vector_eligible`` and ``migration_batch_id`` MUST be
   bit-identical to the snapshot captured in the ledger at apply time.
7. **Ledger snapshot written**: every ``d3_meta_ledger`` row carries a
   ``protected_snapshot`` JSON column with the pre-apply protected fields.
8. **Idempotent apply**: second apply mutates zero rows.
9. **Dry-run is read-only**: no rows are mutated, no ledger rows written.
"""

from __future__ import annotations

import json
import sqlite3
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_d3_dedup_meta as d3


def _mk_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY,
            writer TEXT NOT NULL DEFAULT 'A',
            session_id TEXT NOT NULL DEFAULT 's',
            project TEXT,
            source_path TEXT NOT NULL DEFAULT '',
            source_line_start INTEGER NOT NULL DEFAULT 0,
            source_line_end INTEGER NOT NULL DEFAULT 0,
            source_user_id TEXT,
            source_assistant_id TEXT,
            turn_index INTEGER NOT NULL DEFAULT 0,
            user_timestamp TEXT,
            assistant_timestamp TEXT,
            user_prompt TEXT NOT NULL DEFAULT '',
            assistant_response TEXT NOT NULL DEFAULT '',
            prompt_sha256 TEXT NOT NULL DEFAULT '',
            response_sha256 TEXT NOT NULL DEFAULT '',
            content_hash TEXT NOT NULL DEFAULT '',
            redacted INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'captured',
            created_at TEXT NOT NULL DEFAULT '2026-08-11',
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT,
            zone TEXT DEFAULT 'Z3',
            source_type TEXT DEFAULT 'manual'
        );
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER NOT NULL,
            subject TEXT NOT NULL,
            subtopic TEXT,
            point TEXT NOT NULL,
            point_type TEXT NOT NULL DEFAULT 'candidate',
            confidence REAL NOT NULL DEFAULT 0.5,
            evidence_snippet TEXT,
            verify_status TEXT NOT NULL DEFAULT 'pending',
            rag_indexed INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            observation_count INTEGER NOT NULL DEFAULT 1,
            session_ids TEXT NOT NULL DEFAULT '[]',
            last_seen TEXT,
            tags TEXT NOT NULL DEFAULT '[]',
            mood TEXT NOT NULL DEFAULT 'neutral',
            priority INTEGER NOT NULL DEFAULT 1,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT,
            assist_score REAL,
            suggested_subjects TEXT,
            qwen_verify_status TEXT,
            vector_eligible INTEGER NOT NULL DEFAULT 0,
            verify_source TEXT,
            qwen_score REAL,
            qwen_scored_at TEXT,
            migration_batch_id TEXT DEFAULT 'predevine_v0',
            retrieval_hits INTEGER NOT NULL DEFAULT 0,
            last_retrieved_at TEXT,
            aliases TEXT NOT NULL DEFAULT '[]'
        );
        CREATE TABLE rag_chunks(
            id INTEGER PRIMARY KEY,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            writer TEXT NOT NULL,
            session_id TEXT NOT NULL,
            project TEXT,
            subject TEXT NOT NULL,
            subtopic TEXT,
            chunk_text TEXT NOT NULL,
            tags_json TEXT NOT NULL,
            source_path TEXT NOT NULL,
            source_line_start INTEGER NOT NULL,
            source_line_end INTEGER NOT NULL,
            token_estimate INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT,
            aliases_json TEXT NOT NULL DEFAULT '[]'
        );
        CREATE TABLE rag_chunks_fts(
            rowid INTEGER PRIMARY KEY,
            chunk_text TEXT, subject TEXT, subtopic TEXT, tags TEXT
        );
        CREATE TABLE vector_chunks(
            id INTEGER PRIMARY KEY,
            chunk_id INTEGER NOT NULL,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            model TEXT NOT NULL, dim INTEGER NOT NULL,
            vector_blob BLOB NOT NULL, text_sha256 TEXT NOT NULL,
            mood TEXT NOT NULL DEFAULT 'neutral',
            priority INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT,
            model_version TEXT DEFAULT 'v1'
        );
        CREATE TABLE vector_chunks_v2(
            id INTEGER PRIMARY KEY,
            chunk_id INTEGER NOT NULL,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            model TEXT NOT NULL, dim INTEGER NOT NULL,
            vector_blob BLOB NOT NULL, text_sha256 TEXT NOT NULL,
            mood TEXT NOT NULL DEFAULT 'neutral',
            priority INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT
        );
        CREATE TABLE vector_chunks_semantic(
            id INTEGER PRIMARY KEY,
            chunk_id INTEGER NOT NULL,
            point_id INTEGER,
            embedding BLOB NOT NULL,
            dim INTEGER NOT NULL,
            model_version TEXT,
            created_at TEXT NOT NULL,
            deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT,
            model TEXT, vector_blob BLOB
        );
        CREATE TABLE review_queue(
            queue_id TEXT PRIMARY KEY,
            cluster_id TEXT,
            candidate_type TEXT,
            payload_json TEXT,
            source_refs_json TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            ingested_at TEXT,
            decided_at TEXT,
            decided_by TEXT,
            applied_point_id INTEGER
        );
        """
    )
    return conn


def _insert_rt(conn: sqlite3.Connection, rid: int) -> None:
    conn.execute(
        "INSERT INTO raw_turns(id, user_prompt, assistant_response) VALUES(?,?,?)",
        (rid, f"q{rid}", f"a{rid}"),
    )


def _insert_dp(
    conn: sqlite3.Connection,
    dp_id: int,
    raw_turn_id: int,
    *,
    subject: str = "s",
    point: str = "p",
    verify_status: str = "metadata_reviewed",
    verify_source: str | None = "legacy_heuristic",
    migration_batch_id: str | None = "predevine_v0",
    evidence_snippet: str | None = "ev",
    rag_indexed: int = 0,
    vector_eligible: int = 0,
) -> None:
    conn.execute(
        "INSERT INTO distilled_points(id, raw_turn_id, subject, point, verify_status, "
        "verify_source, migration_batch_id, evidence_snippet, rag_indexed, vector_eligible, created_at) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (
            dp_id,
            raw_turn_id,
            subject,
            point,
            verify_status,
            verify_source,
            migration_batch_id,
            evidence_snippet,
            rag_indexed,
            vector_eligible,
            "2026-08-11",
        ),
    )


class TestD3aGrouping(unittest.TestCase):
    """WHY: exact-dup identity is raw_turn_id; canonical = MIN(id). Report only."""

    def test_single_group_min_id_canonical(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 100)
        _insert_dp(conn, 5, 100)
        _insert_dp(conn, 9, 100)
        _insert_dp(conn, 3, 100)  # MIN(id) -> canonical
        groups = d3.discover_dup_groups(conn)
        self.assertEqual(len(groups), 1)
        g = groups[0]
        self.assertEqual(g.raw_turn_id, 100)
        self.assertEqual(g.canonical_id, 3)
        self.assertEqual(sorted(g.dup_ids), [5, 9])
        self.assertEqual(g.dup_count, 3)

    def test_soft_deleted_rows_excluded_from_group(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 100)
        _insert_dp(conn, 1, 100)
        _insert_dp(conn, 2, 100)
        conn.execute(
            "UPDATE distilled_points SET deleted_at='2026-08-11' WHERE id=2"
        )
        groups = d3.discover_dup_groups(conn)
        self.assertEqual(groups, [])  # only 1 live row -> no dup group

    def test_no_dup_when_one_live_row_per_raw(self) -> None:
        conn = _mk_conn()
        for i in range(5):
            _insert_rt(conn, i)
            _insert_dp(conn, 100 + i, i)
        self.assertEqual(d3.discover_dup_groups(conn), [])


class TestD3aCollisions(unittest.TestCase):
    """WHY: collision detection reports divergent metadata for human adjudication."""

    def test_collision_detected_on_divergent_subject(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, subject="a")
        _insert_dp(conn, 2, 1, subject="b")  # conflict
        groups = d3.discover_dup_groups(conn)
        collisions = d3.detect_collisions(conn, groups)
        self.assertEqual(len(collisions), 1)
        self.assertIn("subject", collisions[0]["diff_columns"])

    def test_no_collision_when_identical(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)
        _insert_dp(conn, 2, 1)
        groups = d3.discover_dup_groups(conn)
        self.assertEqual(d3.detect_collisions(conn, groups), [])


class TestD3aNoMutationPath(unittest.TestCase):
    """WHY: D3a is strictly a detection/regression artifact; no apply path exists."""

    def test_apply_d3a_symbol_removed(self) -> None:
        # The mutation helper MUST NOT exist anymore. If it does, someone
        # re-introduced a soft-delete / relink / mapping write path.
        self.assertFalse(
            hasattr(d3, "apply_d3a"),
            "apply_d3a must not exist: D3a is REPORT ONLY, no mutation path",
        )

    def test_mapping_ddl_removed(self) -> None:
        # d3_dedup_mapping DDL MUST NOT exist: nothing should ever create it.
        self.assertFalse(
            hasattr(d3, "MAPPING_DDL"),
            "MAPPING_DDL must not exist: D3a never creates d3_dedup_mapping",
        )

    def test_run_d3a_apply_true_raises(self) -> None:
        # Calling run_d3a with apply=True must raise; D3a has no apply path.
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)
        _insert_dp(conn, 2, 1)
        with self.assertRaises(RuntimeError):
            d3.run_d3a(conn, ":memory:", apply=True)

    def test_cli_phase_a_apply_hard_fails(self) -> None:
        # CLI-level guard: --phase a --apply exits non-zero with a clear message.
        import subprocess

        proc = subprocess.run(
            [
                sys.executable,
                str(Path(__file__).resolve().parent / "clm_d3_dedup_meta.py"),
                "--db", ":memory:",
                "--phase", "a",
                "--apply",
            ],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(proc.returncode, 0)
        combined = (proc.stdout or "") + (proc.stderr or "")
        self.assertIn("NOT SUPPORTED", combined)
        self.assertIn("phase a", combined.lower())

    def test_report_mutates_nothing_and_creates_no_tables(self) -> None:
        # Detection (run_d3a apply=False) must be purely read-only.
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 10, 1)
        _insert_dp(conn, 11, 1)
        before_tables = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        before_live = conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE deleted_at IS NULL"
        ).fetchone()[0]

        summary = d3.run_d3a(conn, ":memory:", apply=False)

        after_tables = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        after_live = conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE deleted_at IS NULL"
        ).fetchone()[0]

        self.assertEqual(before_live, after_live)
        self.assertEqual(before_tables, after_tables)
        self.assertNotIn("d3_dedup_mapping", after_tables)
        self.assertEqual(summary.mode, "report")
        # D3a summary must not carry soft-delete/mapping counters anymore.
        self.assertFalse(hasattr(summary, "soft_deleted_count"))
        self.assertFalse(hasattr(summary, "mapping_inserted"))

    def test_verify_d3a_performs_no_writes(self) -> None:
        # verify_d3a is a read-only invariant probe.
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 10, 1)
        _insert_dp(conn, 11, 1)
        conn.execute(
            "INSERT INTO rag_chunks(point_id, raw_turn_id, writer, session_id, subject, chunk_text, "
            "tags_json, source_path, source_line_start, source_line_end, token_estimate, created_at) "
            "VALUES(11,1,'A','s','s','t','[]','',0,0,1,'2026-08-11')"
        )
        conn.execute("INSERT INTO rag_chunks_fts(rowid, chunk_text) VALUES(1,'t')")
        before_tables = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        before_live = conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE deleted_at IS NULL"
        ).fetchone()[0]

        checks = d3.verify_d3a(conn)

        after_tables = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        after_live = conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE deleted_at IS NULL"
        ).fetchone()[0]
        self.assertEqual(before_tables, after_tables)
        self.assertEqual(before_live, after_live)
        # Reports the dup group as a metric (NOT zero — these are a feature).
        self.assertEqual(checks["live_dup_groups"], 1)
        self.assertEqual(checks["smaller_soft_deleted_sibling_violations"], 0)
        self.assertEqual(checks["rag_chunks_orphaned_to_soft_deleted_dp"], 0)
        self.assertEqual(checks["rag_chunks_orphaned_no_dp"], 0)
        self.assertTrue(checks["fts_match"])


class TestD3bPredicate(unittest.TestCase):
    """WHY: only metadata_reviewed+legacy_heuristic rows are downgraded."""

    def test_discover_only_legacy_heuristic(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, verify_status="metadata_reviewed", verify_source="legacy_heuristic")
        _insert_dp(conn, 2, 1, verify_status="metadata_reviewed", verify_source="human_override")
        _insert_dp(conn, 3, 1, verify_status="metadata_reviewed", verify_source="qwen_auto")
        _insert_dp(conn, 4, 1, verify_status="ok", verify_source="legacy_heuristic")
        candidates = d3.discover_meta_candidates(conn)
        ids = [c.dp_id for c in candidates]
        self.assertEqual(ids, [1])

    def test_soft_deleted_excluded(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)
        conn.execute("UPDATE distilled_points SET deleted_at='2026-08-11' WHERE id=1")
        self.assertEqual(d3.discover_meta_candidates(conn), [])


class TestD3bApply(unittest.TestCase):
    """WHY: downgrade flips verify_status only; verify_source preserved; ledger written."""

    def test_downgrade_flips_status_only(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)
        _insert_dp(conn, 2, 1, verify_status="metadata_reviewed", verify_source="human_override")
        candidates = d3.discover_meta_candidates(conn)
        self.assertEqual(len(candidates), 1)
        downgraded, ledger = d3.apply_d3b(conn, candidates)
        self.assertEqual(downgraded, 1)
        self.assertEqual(ledger, 1)
        row = conn.execute(
            "SELECT verify_status, verify_source FROM distilled_points WHERE id=1"
        ).fetchone()
        self.assertEqual(row, ("pending", "legacy_heuristic"))
        # human_override untouched
        row2 = conn.execute(
            "SELECT verify_status, verify_source FROM distilled_points WHERE id=2"
        ).fetchone()
        self.assertEqual(row2, ("metadata_reviewed", "human_override"))

    def test_apply_idempotent(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)
        # second pass discovers no candidates
        candidates2 = d3.discover_meta_candidates(conn)
        self.assertEqual(candidates2, [])
        d2, l2 = d3.apply_d3b(conn, candidates2)
        self.assertEqual((d2, l2), (0, 0))
        # ledger still 1 row
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM d3_meta_ledger").fetchone()[0], 1
        )

    def test_dry_run_mutates_nothing(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)
        summary = d3.run_d3b(conn, ":memory:", apply=False)
        self.assertEqual(summary.mode, "dry-run")
        self.assertEqual(summary.downgraded_count, 0)
        row = conn.execute(
            "SELECT verify_status FROM distilled_points WHERE id=1"
        ).fetchone()
        self.assertEqual(row[0], "metadata_reviewed")
        tables = {
            r[0]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        self.assertNotIn("d3_meta_ledger", tables)

    def test_ledger_carries_protected_snapshot(self) -> None:
        """WHY: verify_d3b needs the pre-apply protected fields to compare."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(
            conn, 1, 1,
            subject="subj_x",
            point="point_x",
            evidence_snippet="ev_x",
            rag_indexed=1,
            vector_eligible=1,
            migration_batch_id="batch_x",
        )
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)
        row = conn.execute(
            "SELECT protected_snapshot FROM d3_meta_ledger WHERE dp_id=1"
        ).fetchone()
        self.assertIsNotNone(row)
        snap = json.loads(row[0])
        self.assertEqual(snap["subject"], "subj_x")
        self.assertEqual(snap["point"], "point_x")
        self.assertEqual(snap["evidence_snippet"], "ev_x")
        self.assertEqual(snap["rag_indexed"], 1)
        self.assertEqual(snap["vector_eligible"], 1)
        self.assertEqual(snap["migration_batch_id"], "batch_x")


class TestD3bVerify(unittest.TestCase):
    """WHY: post-downgrade invariants detect leftover candidates, ledger drift,
    and any unauthorised change to protected fields or non-candidate buckets."""

    def test_verify_clean_after_apply(self) -> None:
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)
        _insert_dp(conn, 2, 1, verify_status="metadata_reviewed", verify_source="human_override")
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)
        checks = d3.verify_d3b(conn)
        self.assertEqual(checks["candidates_remaining"], 0)
        self.assertEqual(checks["non_candidate_metadata_reviewed_human_override_intact"], 1)
        self.assertEqual(checks["ledger_rows"], 1)
        self.assertEqual(checks["downgraded_to_pending"], 1)
        self.assertEqual(checks["verify_source_preserved"], 1)
        self.assertEqual(checks["protected_fields_mismatch_count"], 0)
        self.assertEqual(checks["protected_fields_rows_checked"], 1)

    def test_verify_reports_all_non_candidate_buckets(self) -> None:
        """WHY: every non-candidate status/source the prompt calls out must be
        reported by verify_d3b so callers can assert they were not touched."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        # Candidate (will be downgraded)
        _insert_dp(conn, 1, 1)
        # Non-candidates (must be intact)
        _insert_dp(conn, 2, 1, verify_status="metadata_reviewed", verify_source="qwen_auto")
        _insert_dp(conn, 3, 1, verify_status="metadata_reviewed", verify_source="human_override")
        _insert_dp(conn, 4, 1, verify_status="ok", verify_source="legacy_heuristic")
        _insert_dp(conn, 5, 1, verify_status="needs_adjudication", verify_source="legacy_heuristic")
        _insert_dp(conn, 6, 1, verify_status="suspect", verify_source="legacy_heuristic")

        # Snapshot pre-apply counts for non-candidate buckets
        pre = {}
        for status, source in d3.D3B_NON_CANDIDATE_PAIRS:
            if source is None:
                pre[(status, source)] = conn.execute(
                    "SELECT COUNT(*) FROM distilled_points WHERE COALESCE(deleted_at,'')='' AND verify_status=?",
                    (status,),
                ).fetchone()[0]
            else:
                pre[(status, source)] = conn.execute(
                    "SELECT COUNT(*) FROM distilled_points WHERE COALESCE(deleted_at,'')='' AND verify_status=? AND verify_source=?",
                    (status, source),
                ).fetchone()[0]

        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)
        checks = d3.verify_d3b(conn)

        # Each bucket key exists and matches the pre-apply count
        self.assertEqual(
            checks["non_candidate_metadata_reviewed_qwen_auto_intact"],
            pre[("metadata_reviewed", "qwen_auto")],
        )
        self.assertEqual(
            checks["non_candidate_metadata_reviewed_human_override_intact"],
            pre[("metadata_reviewed", "human_override")],
        )
        self.assertEqual(
            checks["non_candidate_ok_any_source_intact"],
            pre[("ok", None)],
        )
        self.assertEqual(
            checks["non_candidate_needs_adjudication_any_source_intact"],
            pre[("needs_adjudication", None)],
        )
        self.assertEqual(
            checks["non_candidate_suspect_any_source_intact"],
            pre[("suspect", None)],
        )

        # Live row values for non-candidates are unchanged
        self.assertEqual(
            conn.execute("SELECT verify_status, verify_source FROM distilled_points WHERE id=2").fetchone(),
            ("metadata_reviewed", "qwen_auto"),
        )
        self.assertEqual(
            conn.execute("SELECT verify_status, verify_source FROM distilled_points WHERE id=3").fetchone(),
            ("metadata_reviewed", "human_override"),
        )
        self.assertEqual(
            conn.execute("SELECT verify_status, verify_source FROM distilled_points WHERE id=4").fetchone(),
            ("ok", "legacy_heuristic"),
        )
        self.assertEqual(
            conn.execute("SELECT verify_status, verify_source FROM distilled_points WHERE id=5").fetchone(),
            ("needs_adjudication", "legacy_heuristic"),
        )
        self.assertEqual(
            conn.execute("SELECT verify_status, verify_source FROM distilled_points WHERE id=6").fetchone(),
            ("suspect", "legacy_heuristic"),
        )

    def test_verify_detects_protected_field_mismatch(self) -> None:
        """WHY: if any code path alters rag_indexed/vector_eligible/subject/
        point/evidence_snippet/migration_batch_id after the ledger snapshot,
        verify_d3b MUST flag it. This is the B-D3-02 regression guard."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(
            conn, 1, 1,
            subject="subj_y",
            point="point_y",
            evidence_snippet="ev_y",
            rag_indexed=1,
            vector_eligible=1,
            migration_batch_id="batch_y",
        )
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)

        # Simulate an external/unauthorised mutation of a protected field
        conn.execute("UPDATE distilled_points SET subject='HACKED' WHERE id=1")
        conn.execute("UPDATE distilled_points SET rag_indexed=0 WHERE id=1")

        checks = d3.verify_d3b(conn)
        self.assertGreaterEqual(checks["protected_fields_mismatch_count"], 2)
        fields = {m["field"] for m in checks["protected_fields_mismatches_sample"]}
        self.assertIn("subject", fields)
        self.assertIn("rag_indexed", fields)

    def test_verify_detects_point_and_evidence_snippet_mismatch(self) -> None:
        """Same guard, different protected fields: point + evidence_snippet."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, point="orig_point", evidence_snippet="orig_ev")
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)

        conn.execute("UPDATE distilled_points SET point='CHANGED' WHERE id=1")
        conn.execute("UPDATE distilled_points SET evidence_snippet='CHANGED' WHERE id=1")

        checks = d3.verify_d3b(conn)
        fields = {m["field"] for m in checks["protected_fields_mismatches_sample"]}
        self.assertIn("point", fields)
        self.assertIn("evidence_snippet", fields)

    def test_verify_detects_migration_batch_id_mismatch(self) -> None:
        """migration_batch_id drift must also be flagged."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, migration_batch_id="orig_batch")
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)

        conn.execute(
            "UPDATE distilled_points SET migration_batch_id='OTHER' WHERE id=1"
        )
        checks = d3.verify_d3b(conn)
        fields = {m["field"] for m in checks["protected_fields_mismatches_sample"]}
        self.assertIn("migration_batch_id", fields)


# ---------------------------------------------------------------------------
# B-D3-R01 regression tests (Option 3: additive migration + version-aware
# verifier). Pin the WHY: production d3_meta_ledger has ~13,576 rows written
# BEFORE the protected_snapshot column existed. The pre-fix verifier crashed
# with ``sqlite3.OperationalError: no such column: protected_snapshot``. The
# fix MUST NOT backfill those rows, MUST NOT crash against a pre-schema
# ledger, MUST classify them as ``legacy_unverifiable``, and MUST return
# PASS_WITH_LEGACY_UNVERIFIABLE (default) so existing apply history remains
# valid without pretending legacy rows were verified.
# ---------------------------------------------------------------------------


def _mk_pre_schema_ledger(conn: sqlite3.Connection) -> None:
    """Build the pre-fix d3_meta_ledger shape: no protected_snapshot column.

    This is the exact DDL that produced the 13,576-row production ledger. We
    recreate it in-memory so the version-aware verifier and migration helper
    can be exercised against a realistic pre-migration schema.
    """
    conn.execute(
        """
        CREATE TABLE d3_meta_ledger (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            dp_id        INTEGER NOT NULL,
            from_status  TEXT    NOT NULL,
            to_status    TEXT    NOT NULL,
            from_source  TEXT,
            to_source    TEXT,
            reason       TEXT    NOT NULL,
            applied_at   TEXT    NOT NULL,
            rolled_back_at TEXT
        )
        """
    )


def _insert_legacy_ledger_row(conn: sqlite3.Connection, dp_id: int) -> None:
    """Insert a pre-migration ledger row (no snapshot columns)."""
    conn.execute(
        "INSERT INTO d3_meta_ledger(dp_id, from_status, to_status, from_source, "
        "to_source, reason, applied_at) VALUES(?,?,?,?,?,?,?)",
        (
            dp_id,
            "metadata_reviewed",
            "pending",
            "legacy_heuristic",
            "legacy_heuristic",
            d3.D3B_REASON,
            "2026-08-10T00:00:00+00:00",
        ),
    )


class TestD3bSchemaMigration(unittest.TestCase):
    """WHY: B-D3-R01 — additive idempotent migration + version-aware verifier."""

    def test_migration_adds_protected_snapshot_column(self) -> None:
        """WHY: the production ledger lacks protected_snapshot; the migration
        MUST add it NULLably WITHOUT touching existing rows (no backfill)."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, verify_status="pending", verify_source="legacy_heuristic")
        _mk_pre_schema_ledger(conn)
        _insert_legacy_ledger_row(conn, 1)

        # Sanity: column really is missing.
        cols = {r[1] for r in conn.execute("PRAGMA table_info(d3_meta_ledger)")}
        self.assertNotIn("protected_snapshot", cols)
        self.assertFalse(d3.d3b_ledger_has_protected_snapshot(conn))

        report = d3.ensure_d3b_ledger_schema(conn, apply_if_missing=True)

        self.assertIn("protected_snapshot", report["added_columns"])
        self.assertTrue(d3.d3b_ledger_has_protected_snapshot(conn))
        # Existing row keeps NULL — legacy_unverifiable, NOT backfilled.
        row = conn.execute(
            "SELECT protected_snapshot FROM d3_meta_ledger WHERE dp_id=1"
        ).fetchone()
        self.assertIsNone(row[0])

    def test_migration_idempotent_second_call_noop(self) -> None:
        """WHY: apply_d3b calls ensure_d3b_ledger_schema on every run; a
        second call MUST NOT raise, MUST NOT re-ALTER, MUST NOT modify rows."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)  # migration runs internally
        snap_before = conn.execute(
            "SELECT protected_snapshot FROM d3_meta_ledger WHERE dp_id=1"
        ).fetchone()[0]

        report = d3.ensure_d3b_ledger_schema(conn, apply_if_missing=True)
        self.assertEqual(report["added_columns"], [])
        self.assertFalse(report["created_table"])
        snap_after = conn.execute(
            "SELECT protected_snapshot FROM d3_meta_ledger WHERE dp_id=1"
        ).fetchone()[0]
        self.assertEqual(snap_before, snap_after)

    def test_migration_creates_table_when_absent(self) -> None:
        """WHY: on a fresh DB the helper MUST create the table with the full
        modern schema (including protected_snapshot)."""
        conn = _mk_conn()
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
        self.assertNotIn("d3_meta_ledger", tables)
        report = d3.ensure_d3b_ledger_schema(conn, apply_if_missing=True)
        self.assertTrue(report["created_table"])
        self.assertTrue(d3.d3b_ledger_has_protected_snapshot(conn))

    def test_migration_apply_if_missing_false_is_readonly(self) -> None:
        """WHY: --verify-only opens the DB readonly; the probe must report
        missing columns but MUST NOT execute DDL on a readonly connection."""
        conn = _mk_conn()
        _mk_pre_schema_ledger(conn)
        report = d3.ensure_d3b_ledger_schema(conn, apply_if_missing=False)
        self.assertFalse(report["created_table"])
        self.assertEqual(report["added_columns"], [])
        self.assertIn("protected_snapshot", report["missing_columns"])
        self.assertFalse(d3.d3b_ledger_has_protected_snapshot(conn))


class TestD3bVerifierVersionAware(unittest.TestCase):
    """WHY: verify_d3b must not crash on a pre-schema ledger and must bucket
    rows into legacy_unverifiable / future_verified / future_mismatch."""

    def test_pre_schema_ledger_does_not_crash_and_marks_legacy(self) -> None:
        """WHY: the B-D3-R01 crash — ``no such column: protected_snapshot`` —
        MUST be gone. With the column absent, every ledger row is legacy."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, verify_status="pending", verify_source="legacy_heuristic")
        _mk_pre_schema_ledger(conn)
        _insert_legacy_ledger_row(conn, 1)

        checks = d3.verify_d3b(conn)

        self.assertFalse(checks["ledger_has_protected_snapshot_column"])
        self.assertEqual(checks["legacy_unverifiable_rows"], 1)
        self.assertEqual(checks["future_verified_rows"], 0)
        self.assertEqual(checks["future_mismatch_count"], 0)
        # No candidates remaining, no mismatches -> PASS_WITH_LEGACY_UNVERIFIABLE
        self.assertEqual(checks["overall_verdict"], "PASS_WITH_LEGACY_UNVERIFIABLE")

    def test_13k_style_legacy_cohort_classification(self) -> None:
        """WHY: simulate the 13,576-row production cohort shape (scaled down):
        legacy rows keep snapshot NULL after migration and are classified as
        legacy_unverifiable, NOT verified, NOT mismatch."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        # Pre-migration: 5 downgraded rows + 5 ledger entries without snapshot.
        _mk_pre_schema_ledger(conn)
        for i in range(1, 6):
            _insert_dp(conn, i, 1, verify_status="pending", verify_source="legacy_heuristic")
            _insert_legacy_ledger_row(conn, i)

        # Run migration: adds the column, leaves existing rows NULL.
        d3.ensure_d3b_ledger_schema(conn, apply_if_missing=True)
        self.assertTrue(d3.d3b_ledger_has_protected_snapshot(conn))

        checks = d3.verify_d3b(conn)
        self.assertEqual(checks["legacy_unverifiable_rows"], 5)
        self.assertEqual(checks["future_verified_rows"], 0)
        self.assertEqual(checks["future_mismatch_count"], 0)
        self.assertEqual(checks["overall_verdict"], "PASS_WITH_LEGACY_UNVERIFIABLE")

    def test_future_apply_writes_snapshot_and_verifies(self) -> None:
        """WHY: new downgrades after the fix MUST be counted as
        future_verified, proving the snapshot pipeline still works."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, subject="subj_future", point="pt_future")
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)
        checks = d3.verify_d3b(conn)
        self.assertEqual(checks["legacy_unverifiable_rows"], 0)
        self.assertEqual(checks["future_verified_rows"], 1)
        self.assertEqual(checks["future_mismatch_count"], 0)
        self.assertEqual(checks["overall_verdict"], "PASS")

    def test_mixed_legacy_and_future_cohort(self) -> None:
        """WHY: production reality is mixed — 13,576 legacy + new rows from
        future applies. Both buckets must be counted independently."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        # 2 legacy (pre-migration)
        _mk_pre_schema_ledger(conn)
        _insert_dp(conn, 1, 1, verify_status="pending", verify_source="legacy_heuristic")
        _insert_dp(conn, 2, 1, verify_status="pending", verify_source="legacy_heuristic")
        _insert_legacy_ledger_row(conn, 1)
        _insert_legacy_ledger_row(conn, 2)
        # Migrate to add the column (legacy rows stay NULL).
        d3.ensure_d3b_ledger_schema(conn, apply_if_missing=True)
        # 1 future candidate applied AFTER migration.
        _insert_dp(conn, 3, 1)
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)

        checks = d3.verify_d3b(conn)
        self.assertEqual(checks["legacy_unverifiable_rows"], 2)
        self.assertEqual(checks["future_verified_rows"], 1)
        self.assertEqual(checks["future_mismatch_count"], 0)
        self.assertEqual(checks["overall_verdict"], "PASS_WITH_LEGACY_UNVERIFIABLE")

    def test_future_mismatch_detected_and_fails(self) -> None:
        """WHY: an intentional protected-field mutation on a future (snapshotted)
        row MUST be flagged as future_mismatch AND force overall_verdict=FAIL."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, subject="orig")
        candidates = d3.discover_meta_candidates(conn)
        d3.apply_d3b(conn, candidates)
        # Simulate unauthorised mutation.
        conn.execute("UPDATE distilled_points SET subject='HACKED' WHERE id=1")

        checks = d3.verify_d3b(conn)
        self.assertEqual(checks["legacy_unverifiable_rows"], 0)
        self.assertEqual(checks["future_verified_rows"], 0)
        self.assertGreaterEqual(checks["future_mismatch_count"], 1)
        self.assertEqual(checks["overall_verdict"], "FAIL")
        fields = {m["field"] for m in checks["protected_fields_mismatches_sample"]}
        self.assertIn("subject", fields)

    def test_strict_mode_fails_on_legacy_rows(self) -> None:
        """WHY: callers that need hard verification of EVERY ledger row can
        opt into strict=True; legacy rows then force FAIL."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, verify_status="pending", verify_source="legacy_heuristic")
        _mk_pre_schema_ledger(conn)
        _insert_legacy_ledger_row(conn, 1)
        d3.ensure_d3b_ledger_schema(conn, apply_if_missing=True)

        checks_default = d3.verify_d3b(conn, strict=False)
        checks_strict = d3.verify_d3b(conn, strict=True)
        self.assertEqual(checks_default["overall_verdict"], "PASS_WITH_LEGACY_UNVERIFIABLE")
        self.assertEqual(checks_strict["overall_verdict"], "FAIL")
        self.assertTrue(checks_strict["strict_mode"])

    def test_candidates_remaining_forces_fail_regardless_of_legacy(self) -> None:
        """WHY: a leftover candidate is a hard failure even when every ledger
        row is cleanly classifiable."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1)  # still a candidate; never applied
        checks = d3.verify_d3b(conn)
        self.assertEqual(checks["candidates_remaining"], 1)
        self.assertEqual(checks["overall_verdict"], "FAIL")

    def test_non_candidate_buckets_still_intact_with_legacy_ledger(self) -> None:
        """WHY: the pre-existing non-candidate invariants must keep working
        alongside the new legacy classification — they are independent."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, verify_status="pending", verify_source="legacy_heuristic")
        _insert_dp(conn, 2, 1, verify_status="metadata_reviewed", verify_source="human_override")
        _insert_dp(conn, 3, 1, verify_status="ok", verify_source="legacy_heuristic")
        _mk_pre_schema_ledger(conn)
        _insert_legacy_ledger_row(conn, 1)
        d3.ensure_d3b_ledger_schema(conn, apply_if_missing=True)

        checks = d3.verify_d3b(conn)
        self.assertEqual(checks["non_candidate_metadata_reviewed_human_override_intact"], 1)
        self.assertEqual(checks["non_candidate_ok_any_source_intact"], 1)
        self.assertEqual(checks["legacy_unverifiable_rows"], 1)
        self.assertEqual(checks["overall_verdict"], "PASS_WITH_LEGACY_UNVERIFIABLE")

    def test_rollback_rows_excluded_from_buckets(self) -> None:
        """WHY: rolled-back ledger rows MUST NOT be counted as legacy or
        verified — they are historical, not active assertions."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, verify_status="pending", verify_source="legacy_heuristic")
        _mk_pre_schema_ledger(conn)
        _insert_legacy_ledger_row(conn, 1)
        # Roll back the only row.
        conn.execute(
            "UPDATE d3_meta_ledger SET rolled_back_at='2026-08-11T00:00:00+00:00'"
        )
        d3.ensure_d3b_ledger_schema(conn, apply_if_missing=True)
        checks = d3.verify_d3b(conn)
        self.assertEqual(checks["ledger_rows"], 0)
        self.assertEqual(checks["legacy_unverifiable_rows"], 0)
        self.assertEqual(checks["future_verified_rows"], 0)
        self.assertEqual(checks["future_mismatch_count"], 0)
        self.assertEqual(checks["overall_verdict"], "PASS")

    def test_verify_d3b_performs_no_writes_on_pre_schema(self) -> None:
        """WHY: the verifier is read-only; calling it on a pre-schema ledger
        must not silently migrate or otherwise mutate the database."""
        conn = _mk_conn()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, 1, verify_status="pending", verify_source="legacy_heuristic")
        _mk_pre_schema_ledger(conn)
        _insert_legacy_ledger_row(conn, 1)

        before_cols = {r[1] for r in conn.execute("PRAGMA table_info(d3_meta_ledger)")}
        before_ledger = conn.execute("SELECT COUNT(*) FROM d3_meta_ledger").fetchone()[0]

        d3.verify_d3b(conn)

        after_cols = {r[1] for r in conn.execute("PRAGMA table_info(d3_meta_ledger)")}
        after_ledger = conn.execute("SELECT COUNT(*) FROM d3_meta_ledger").fetchone()[0]
        self.assertEqual(before_cols, after_cols)
        self.assertNotIn("protected_snapshot", after_cols)
        self.assertEqual(before_ledger, after_ledger)


if __name__ == "__main__":
    unittest.main()
