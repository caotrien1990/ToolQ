#!/usr/bin/env python3
from __future__ import annotations

import sqlite3
import unittest
from pathlib import Path
import sys


sys.path.insert(0, str(Path(__file__).resolve().parent))

from clm_distill_rag_coverage import coverage_report, validate_schema


def make_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER NOT NULL,
            subject TEXT,
            subtopic TEXT,
            point TEXT NOT NULL,
            verify_status TEXT NOT NULL DEFAULT 'ok',
            rag_indexed INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY,
            point_id INTEGER NOT NULL UNIQUE,
            raw_turn_id INTEGER NOT NULL,
            chunk_text TEXT NOT NULL
        );
        """
    )
    return conn


def make_conn_with_deleted_at() -> sqlite3.Connection:
    # STT-11: both tables carry optional deleted_at columns so the coverage
    # gate must honour the soft-delete filters.
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER NOT NULL,
            subject TEXT,
            subtopic TEXT,
            point TEXT NOT NULL,
            verify_status TEXT NOT NULL DEFAULT 'ok',
            rag_indexed INTEGER NOT NULL DEFAULT 0,
            deleted_at TEXT
        );
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY,
            point_id INTEGER NOT NULL UNIQUE,
            raw_turn_id INTEGER NOT NULL,
            chunk_text TEXT NOT NULL,
            deleted_at TEXT
        );
        """
    )
    return conn


class ValidateSchemaTests(unittest.TestCase):
    def test_stt12_missing_id_reported_once(self) -> None:
        # STT-12: a distilled_points table lacking the `id` column must report
        # missing_column:distilled_points.id exactly once (no duplicate append).
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.executescript(
            """
            CREATE TABLE distilled_points (
                raw_turn_id INTEGER NOT NULL,
                point TEXT NOT NULL
            );
            CREATE TABLE rag_chunks (
                point_id INTEGER NOT NULL
            );
            """
        )
        issues = validate_schema(conn)
        self.assertEqual(
            issues.count("missing_column:distilled_points.id"),
            1,
            issues,
        )
        # sorted(set(...)) contract preserved: list is sorted and deduped.
        self.assertEqual(issues, sorted(set(issues)))


class CoverageReportTests(unittest.TestCase):
    def test_schema_hint_point_with_chunk_counts_as_covered(self) -> None:
        conn = make_conn()
        conn.execute(
            """
            INSERT INTO distilled_points(id, raw_turn_id, subject, point, verify_status, rag_indexed)
            VALUES(1, 10, '[A]/schema', '[A] SCHEMA_VIOLATION GET /api/tools payload_example ca_next_action', 'ok', 1)
            """
        )
        conn.execute(
            "INSERT INTO rag_chunks(id, point_id, raw_turn_id, chunk_text) VALUES(100, 1, 10, 'GET /api/tools schema hint')"
        )
        report = coverage_report(conn)
        self.assertEqual(report["schema_issues"], [])
        self.assertEqual(report["coverage"]["eligible_distilled_points"], 1)
        self.assertEqual(report["coverage"]["missing_rag_chunk"], 0)
        self.assertEqual(report["coverage"]["coverage_ratio"], 1.0)

    def test_eligible_point_without_chunk_is_reported(self) -> None:
        conn = make_conn()
        conn.execute(
            """
            INSERT INTO distilled_points(id, raw_turn_id, subject, point, verify_status, rag_indexed)
            VALUES(2, 20, 'bugfix/debug', 'NoneType traceback literal evidence must be captured', 'ok', 0)
            """
        )
        report = coverage_report(conn)
        self.assertEqual(report["coverage"]["missing_rag_chunk"], 1)
        self.assertEqual(report["missing_examples"][0]["distilled_point_id"], 2)
        self.assertIn("eligible_distilled_points_missing_rag_chunks", report["warnings"])

    def test_rag_indexed_flag_without_chunk_is_mismatch(self) -> None:
        conn = make_conn()
        conn.execute(
            """
            INSERT INTO distilled_points(id, raw_turn_id, subject, point, verify_status, rag_indexed)
            VALUES(3, 30, 'bugfix/debug', 'rag_indexed flag can lie when chunk insert fails', 'ok', 1)
            """
        )
        report = coverage_report(conn)
        self.assertEqual(report["coverage"]["rag_indexed_but_missing_chunk"], 1)
        self.assertEqual(report["rag_index_mismatch_examples"][0]["distilled_point_id"], 3)
        self.assertIn("rag_indexed_flag_mismatch", report["warnings"])

    def test_zero_eligible_is_not_misleading_full_coverage(self) -> None:
        # STT-42: with no eligible points, coverage_ratio must NOT be 1.0
        # (which reads as "fully covered"); it must be None plus a warning.
        conn = make_conn()
        report = coverage_report(conn)
        self.assertEqual(report["coverage"]["eligible_distilled_points"], 0)
        self.assertIsNone(report["coverage"]["coverage_ratio"])
        self.assertIn("no_eligible_distilled_points", report["warnings"])

    def test_query_only_flag_is_reported(self) -> None:
        conn = make_conn()
        conn.execute("PRAGMA query_only=ON")
        report = coverage_report(conn)
        self.assertEqual(report["query_only"], 1)

    def test_deleted_distilled_point_is_ignored(self) -> None:
        # STT-11: soft-deleted distilled_points must not count as eligible.
        conn = make_conn_with_deleted_at()
        conn.execute(
            """
            INSERT INTO distilled_points(id, raw_turn_id, subject, point, verify_status, rag_indexed, deleted_at)
            VALUES(1, 10, 'gone', 'this distilled point was soft-deleted', 'ok', 0, '2026-06-01T00:00:00Z')
            """
        )
        report = coverage_report(conn)
        self.assertEqual(report["schema_issues"], [])
        self.assertEqual(report["coverage"]["eligible_distilled_points"], 0)
        self.assertEqual(report["coverage"]["missing_rag_chunk"], 0)
        self.assertIsNone(report["coverage"]["coverage_ratio"])

    def test_deleted_rag_chunk_is_ignored(self) -> None:
        # STT-11: a soft-deleted rag_chunk must not satisfy coverage; the live
        # eligible point is then reported as missing its chunk.
        conn = make_conn_with_deleted_at()
        conn.execute(
            """
            INSERT INTO distilled_points(id, raw_turn_id, subject, point, verify_status, rag_indexed, deleted_at)
            VALUES(2, 20, 'live', 'eligible point whose only chunk was deleted', 'ok', 1, NULL)
            """
        )
        conn.execute(
            "INSERT INTO rag_chunks(id, point_id, raw_turn_id, chunk_text, deleted_at) "
            "VALUES(200, 2, 20, 'stale chunk', '2026-06-02T00:00:00Z')"
        )
        report = coverage_report(conn)
        self.assertEqual(report["coverage"]["eligible_distilled_points"], 1)
        self.assertEqual(report["coverage"]["with_rag_chunk"], 0)
        self.assertEqual(report["coverage"]["missing_rag_chunk"], 1)
        self.assertEqual(report["coverage"]["coverage_ratio"], 0.0)
        self.assertIn("eligible_distilled_points_missing_rag_chunks", report["warnings"])


if __name__ == "__main__":
    unittest.main()
