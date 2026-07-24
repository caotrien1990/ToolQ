#!/usr/bin/env python3
"""P2-B1 API hardening tests (STT-6/8/15/22/24/38)."""
from __future__ import annotations

import io
import json
import os
import sys
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_librarian_api as api


class GatekeeperTighteningTests(unittest.TestCase):
    def test_substring_false_positive_not_search(self) -> None:
        # STT-6: "already"/"login"/"logic" must NOT trip search via substrings.
        gate = api.local_librarian_gatekeeper(
            "I already finished the login logic and config here", ""
        )
        self.assertNotEqual(gate.get("decision"), "search")

    def test_true_positive_still_search(self) -> None:
        # STT-6: a real request with whole-word verb + data noun still searches.
        gate = api.local_librarian_gatekeeper(
            "search the latest session history for codex", "session history"
        )
        self.assertTrue(gate.get("available"))
        self.assertEqual(gate.get("decision"), "search")

    def test_vietnamese_true_positive(self) -> None:
        gate = api.local_librarian_gatekeeper("tìm lịch sử phiên mới nhất", "phien")
        self.assertEqual(gate.get("decision"), "search")


class QuoteIdentTests(unittest.TestCase):
    def test_valid_identifier_quoted(self) -> None:
        self.assertEqual(api.quote_ident("raw_turns"), '"raw_turns"')

    def test_unsafe_identifier_rejected(self) -> None:
        for bad in ("raw turns", "t;DROP", 'a"b', "1table", ""):
            with self.assertRaises(ValueError):
                api.quote_ident(bad)

    def test_dynamic_table_write_sql_uses_quote_ident(self) -> None:
        src = Path(api.__file__).read_text(encoding="utf-8")
        self.assertNotIn("UPDATE {table} SET", src)
        self.assertNotIn("DELETE FROM {table} WHERE", src)
        self.assertIn("UPDATE {table_sql} SET", src)
        self.assertIn("DELETE FROM {table_sql} WHERE", src)


class NormActorTests(unittest.TestCase):
    def test_actor_defaults_and_truncates(self) -> None:
        self.assertEqual(api.norm_actor(None), "unknown")
        self.assertEqual(len(api.norm_actor("x" * 500)), api.ACTOR_MAX_CHARS)

    def test_agent_empty_stays_empty(self) -> None:
        self.assertEqual(api.norm_agent(None), "")
        self.assertEqual(api.norm_agent("  clauC  "), "clauC")


class ReadJsonContentTypeTests(unittest.TestCase):
    def _read(self, headers: dict, body: bytes) -> dict:
        fake = type("F", (), {})()
        fake.headers = headers
        fake.rfile = io.BytesIO(body)
        return api.Handler._read_json(fake)

    def test_json_content_type_ok(self) -> None:
        body = json.dumps({"q": "x"}).encode("utf-8")
        out = self._read(
            {"Content-Type": "application/json", "Content-Length": str(len(body))}, body
        )
        self.assertEqual(out["q"], "x")

    def test_missing_content_type_lenient(self) -> None:
        body = json.dumps({"q": "y"}).encode("utf-8")
        out = self._read({"Content-Length": str(len(body))}, body)
        self.assertEqual(out["q"], "y")

    def test_wrong_content_type_rejected(self) -> None:
        body = b"q=1"
        with self.assertRaises(ValueError):
            self._read(
                {"Content-Type": "text/plain", "Content-Length": str(len(body))}, body
            )


class HelpConstantsTests(unittest.TestCase):
    def test_help_exposes_threshold_from_constant(self) -> None:
        # STT-38: /help must echo the live hit-gate threshold constant.
        src = Path(api.__file__).read_text(encoding="utf-8")
        self.assertIn("WEAK_HIT_SCORE_THRESHOLD", src)
        self.assertIn("weak_hit_score_threshold", src)
        self.assertIn("VECTOR_SCORE_MIN", src)
        self.assertIn("vector_score_min", src)
        self.assertIn("SCHEMA_HINT_BASE_SCORE", src)
        self.assertIn("schema_hint_base_score", src)

    def test_health_exposes_runtime_source_hash(self) -> None:
        src = Path(api.__file__).read_text(encoding="utf-8")
        self.assertIn("RUNTIME_SOURCE_SHA256 = source_sha256()", src)
        self.assertIn('"runtime_source_sha256": RUNTIME_SOURCE_SHA256', src)


class QueryResponseShapeTests(unittest.TestCase):
    def test_query_response_includes_memory_ids_and_hints(self) -> None:
        hit = {
            "id": 42,
            "raw_turn_id": 7,
            "score": 0.91,
            "source": "unit",
            "writer": "codex",
            "project": "q",
            "subject": "schema",
            "subtopic": "shape",
            "snippet": "body",
            "source_ref": "x:1",
            "mood": "neutral",
            "priority": 1,
        }

        class DummyConn:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

        orig_connect = api.connect
        orig_connect_readonly = api.connect_readonly
        orig_refresh = api.refresh_rule_bridge_throttled
        orig_schema = api.schema_hint_fast_path
        orig_fts = api.fts_query
        orig_vector = api.vector_query
        try:
            api.connect = lambda: DummyConn()
            api.connect_readonly = lambda: DummyConn()
            api.refresh_rule_bridge_throttled = lambda _conn: {"seen": 0, "updated": 0, "purged": 0}
            api.schema_hint_fast_path = lambda _conn, _query, _top_k: [hit]
            api.fts_query = lambda _conn, _query, _top_k: []
            api.vector_query = lambda _conn, _query, _top_k: []

            response = api.handle_query({"q": "schema hint", "top_k": 3})
        finally:
            api.connect = orig_connect
            api.connect_readonly = orig_connect_readonly
            api.refresh_rule_bridge_throttled = orig_refresh
            api.schema_hint_fast_path = orig_schema
            api.fts_query = orig_fts
            api.vector_query = orig_vector

        self.assertEqual(response["result"], "hit")
        self.assertEqual(response["memory_ids"], [42])
        self.assertEqual(response["hints"][0]["id"], 42)
        self.assertEqual(response["hints"][0]["score"], response["hits"][0]["score"])
        self.assertEqual(response["hit_gate"]["top_score"], response["hits"][0]["score"])

    def test_read_handlers_split_refresh_from_readonly_query(self) -> None:
        src = Path(api.__file__).read_text(encoding="utf-8")
        self.assertIn("with connect_readonly() as conn:\n            targets, raw_ids, query = resolve_filter_targets", src)
        self.assertIn("with connect_readonly() as conn:\n            if query_is_latest_responses(query):", src)


class RulePathConfigTests(unittest.TestCase):
    def test_rule_paths_json_override(self) -> None:
        original = os.environ.get("CLM_RULE_PATHS_JSON")
        try:
            os.environ["CLM_RULE_PATHS_JSON"] = json.dumps([["C:/tmp/rule.md", "unit"]])
            self.assertEqual(api.default_rule_paths(), [(Path("C:/tmp/rule.md"), "unit")])
        finally:
            if original is None:
                os.environ.pop("CLM_RULE_PATHS_JSON", None)
            else:
                os.environ["CLM_RULE_PATHS_JSON"] = original

    def test_rule_project_root_override(self) -> None:
        original = os.environ.get("CLM_RULE_PROJECT_A_ROOT")
        original_json = os.environ.get("CLM_RULE_PATHS_JSON")
        try:
            os.environ.pop("CLM_RULE_PATHS_JSON", None)
            os.environ["CLM_RULE_PROJECT_A_ROOT"] = "C:/unit/project-a"
            paths = api.default_rule_paths()
        finally:
            if original is None:
                os.environ.pop("CLM_RULE_PROJECT_A_ROOT", None)
            else:
                os.environ["CLM_RULE_PROJECT_A_ROOT"] = original
            if original_json is None:
                os.environ.pop("CLM_RULE_PATHS_JSON", None)
            else:
                os.environ["CLM_RULE_PATHS_JSON"] = original_json

        self.assertEqual(paths[0], (Path("C:/unit/project-a") / ".council" / "council_config.json", "council"))


if __name__ == "__main__":
    unittest.main()
