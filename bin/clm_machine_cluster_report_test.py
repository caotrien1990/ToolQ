#!/usr/bin/env python3
from __future__ import annotations

import sqlite3
import sys
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_machine_cluster_report as M


def make_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY,
            writer TEXT,
            session_id TEXT,
            project TEXT,
            source_path TEXT,
            source_line_start INTEGER,
            source_line_end INTEGER,
            turn_index INTEGER,
            user_prompt TEXT,
            assistant_response TEXT,
            deleted_at TEXT,
            zone TEXT
        );
        CREATE TABLE zones(name TEXT PRIMARY KEY, rank INTEGER);
        CREATE TABLE zone_index(raw_turn_id INTEGER, zone TEXT, subzone TEXT, ingested_at TEXT);
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            subtopic TEXT,
            point TEXT,
            evidence_snippet TEXT,
            verify_status TEXT,
            rag_indexed INTEGER,
            mood TEXT,
            priority INTEGER,
            deleted_at TEXT
        );
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY,
            point_id INTEGER,
            raw_turn_id INTEGER,
            writer TEXT,
            session_id TEXT,
            project TEXT,
            subject TEXT,
            subtopic TEXT,
            chunk_text TEXT,
            tags_json TEXT,
            source_path TEXT,
            source_line_start INTEGER,
            source_line_end INTEGER,
            token_estimate INTEGER,
            deleted_at TEXT
        );
        CREATE TABLE vector_chunks (
            id INTEGER PRIMARY KEY,
            chunk_id INTEGER,
            point_id INTEGER,
            raw_turn_id INTEGER,
            model TEXT,
            dim INTEGER,
            vector_blob BLOB,
            text_sha256 TEXT,
            mood TEXT,
            priority INTEGER,
            deleted_at TEXT
        );
        """
    )
    conn.execute(
        """
        INSERT INTO raw_turns(id, writer, session_id, project, source_path, source_line_start, source_line_end, turn_index, user_prompt, assistant_response)
        VALUES(1, 'codex', 's1', 'p', 'source.jsonl', 10, 20, 1, 'Gemma4 không phải gatekeeper', 'Không dùng Gemma4 làm gatekeeper realtime.')
        """
    )
    conn.execute(
        """
        INSERT INTO distilled_points(id, raw_turn_id, subject, subtopic, point, evidence_snippet, verify_status, rag_indexed, mood, priority)
        VALUES(10, 1, 'clau-mem/librarian', 'negation', 'Không dùng Gemma4 làm gatekeeper realtime.', 'Không dùng Gemma4 làm gatekeeper realtime.', 'ok', 1, 'neutral', 5)
        """
    )
    conn.execute(
        """
        INSERT INTO distilled_points(id, raw_turn_id, subject, subtopic, point, evidence_snippet, verify_status, rag_indexed, mood, priority)
        VALUES(11, 1, 'bugfix/debug', 'NoneType', 'NoneType traceback literal evidence must be captured', 'TypeError NoneType traceback', 'ok', 1, 'neutral', 5)
        """
    )
    conn.execute(
        """
        INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, session_id, project, subject, subtopic, chunk_text, source_path, source_line_start, source_line_end, token_estimate)
        VALUES(100, 10, 1, 'codex', 's1', 'p', 'clau-mem/librarian', 'negation', 'Mood: angry only lead before verdict', 'source.jsonl', 10, 20, 12)
        """
    )
    conn.execute(
        """
        INSERT INTO vector_chunks(id, chunk_id, point_id, raw_turn_id, model, dim, vector_blob, text_sha256, mood, priority)
        VALUES(1000, 100, 10, 1, 'hashing-vectorizer', 384, x'0001', 'abc', 'neutral', 5)
        """
    )
    conn.execute("INSERT INTO zones(name, rank) VALUES('Z1', 1), ('Z3', 3)")
    return conn


class MachineClusterReportTests(unittest.TestCase):
    def test_known_cluster_report_schema_and_warnings(self) -> None:
        conn = make_conn()
        conn.execute("PRAGMA query_only=ON")
        report = M.build_report(conn, cluster_id="test", raw_ids=[1])
        M.validate_report_contract(report)
        self.assertTrue(report["candidate_only"])
        self.assertTrue(report["read_only"])
        self.assertEqual(report["query_only"], 1)
        self.assertEqual(report["cluster_id"], "test")
        self.assertEqual(report["raw_ids"], [1])
        self.assertEqual(report["distilled_point_ids"], [10, 11])
        self.assertEqual(report["rag_chunk_ids"], [100])
        self.assertEqual(report["vector_chunk_ids"], [1000])
        self.assertEqual(report["coverage"]["points_missing_rag_chunk"], 1)
        self.assertEqual(report["coverage"]["scope"], "cluster_local")
        self.assertEqual(report["coverage"]["orphan_chunk_scope"], "cluster_local")
        self.assertIn(11, report["coverage"]["missing_chunk_point_ids"])
        self.assertEqual(report["selection_policy"]["query_mode"], "best_effort_or_terms")
        self.assertEqual(report["selection_policy"]["truth_status"], "candidate_only_not_exact_match")
        self.assertIn("distilled_to_rag_gap", report["warnings"])
        self.assertIn("chunk_text_mood_only_lead", report["warnings"])
        self.assertIn("literal_error_or_schema_evidence", report["warnings"])
        self.assertIn("negation_sensitive", report["warnings"])
        for key in (
            "literal_error_capture",
            "utf8_integrity",
            "distilled_to_rag_coverage",
            "schema_hint_fast_path",
            "weak_hit_gate",
            "chunk_text_verdict_first",
            "term_noise_specificity",
            "negation_sensitive_gate",
        ):
            self.assertIn(key, report["issue_class_coverage"])

    def test_issue_class_coverage_values_are_pinned_nonempty_strings(self) -> None:
        coverage = M.issue_class_coverage()
        self.assertEqual(set(coverage), M.ISSUE_CLASS_COVERAGE_KEYS)
        self.assertTrue(all(isinstance(value, str) and value for value in coverage.values()))

    def test_query_selects_cluster_without_raw_ids(self) -> None:
        conn = make_conn()
        conn.execute("PRAGMA query_only=ON")
        report = M.build_report(conn, query="NoneType traceback", limit=3)
        self.assertEqual(report["raw_ids"], [1])
        self.assertTrue(report["cluster_id"].startswith("raw-1-"))
        self.assertEqual(len(report["cluster_id"].split("-")[-1]), 10)

    def test_default_cluster_id_uses_hash_to_avoid_first_five_collision(self) -> None:
        left = M.default_cluster_id([1, 2, 3, 4, 5, 6], "")
        right = M.default_cluster_id([1, 2, 3, 4, 5, 7], "")
        self.assertNotEqual(left, right)
        self.assertTrue(left.startswith("raw-1-2-3-4-5-"))

    def test_excerpt_handles_long_unbroken_strings(self) -> None:
        out = M.excerpt("x" * 300, limit=20)
        self.assertEqual(out, "x" * 20 + " ...")

    def test_normalize_ids_dedupes_and_ignores_bad_values(self) -> None:
        self.assertEqual(M.normalize_ids(["1", "bad", "1", "-2", 3]), [1, 3])

    def test_warning_list_detects_core_issue_classes(self) -> None:
        cov = {
            "raw_count": 0,
            "distilled_point_count": 0,
            "points_missing_rag_chunk": 1,
            "chunks_missing_vector": 1,
            "orphan_chunk_ids": [9],
            "orphan_vector_ids": [],
        }
        quality = {"mood_only_lead_chunk_ids": [100], "duplicate_chunk_groups": [[1, 2]]}
        warnings = M.warning_list(cov, quality, [{"user_prompt": "Traceback not allowed"}], [], [])
        self.assertIn("missing_context", warnings)
        self.assertIn("literal_error_or_schema_evidence", warnings)
        self.assertIn("negation_sensitive", warnings)
        self.assertIn("duplicate_candidates", warnings)

    def test_ids_for_query_filters_stopwords_caps_terms_and_dedupes(self) -> None:
        conn = make_conn()
        conn.execute("PRAGMA query_only=ON")
        ids = M.ids_for_query(conn, "please query the NoneType traceback with extra extra extra extra extra extra extra", 1)
        self.assertEqual(ids, [1])

    def test_missing_source_ref_is_null_not_none_literal(self) -> None:
        self.assertIsNone(M.compact_raw({"id": 1})["source_ref"])
        self.assertIsNone(M.compact_chunk({"id": 1})["source_ref"])

    def test_missing_schema_is_candidate_only_not_crash(self) -> None:
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        report = M.build_report(conn, raw_ids=[1])
        M.validate_report_contract(report)
        self.assertTrue(report["candidate_only"])
        self.assertEqual(report["apply_status"], "candidate_only")
        self.assertEqual(report["query_only"], 1)
        self.assertIn("schema_issues", report["warnings"])
        self.assertTrue(report["schema_issues"])

    def test_missing_deleted_at_is_schema_issue_not_silent_filter_weakening(self) -> None:
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.execute("CREATE TABLE raw_turns(id INTEGER PRIMARY KEY)")
        conn.execute("PRAGMA query_only=ON")
        report = M.build_report(conn, raw_ids=[1])
        self.assertIn("missing_column:raw_turns.deleted_at", report["schema_issues"])
        self.assertIn("schema_issues", report["warnings"])

    def test_zone_scope_prefers_zone_index_over_legacy_raw_zone(self) -> None:
        conn = make_conn()
        conn.execute("UPDATE raw_turns SET zone='Z3' WHERE id=1")
        conn.execute("INSERT INTO zone_index(raw_turn_id, zone, subzone) VALUES(1, 'Z1', 'meta')")
        conn.execute("PRAGMA query_only=ON")
        included = M.build_report(conn, raw_ids=[1], zone="z1")
        excluded = M.build_report(conn, raw_ids=[1], zone="Z3")
        self.assertEqual(included["raw_ids"], [1])
        self.assertEqual(included["scope"]["zone"], "Z1")
        self.assertTrue(included["scope"]["scoped"])
        self.assertEqual(excluded["raw_ids"], [])

    def test_report_contract_rejects_missing_required_key(self) -> None:
        conn = make_conn()
        conn.execute("PRAGMA query_only=ON")
        report = M.build_report(conn, raw_ids=[1])
        report.pop("candidate_only")
        with self.assertRaises(ValueError):
            M.validate_report_contract(report)


if __name__ == "__main__":
    unittest.main()
