#!/usr/bin/env python3
from __future__ import annotations

import inspect
import sqlite3
import sys
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_librarian_api as api
import clm_librarian_vector as vector
from clm_lib.schema import ensure_schema


NOW = "2026-09-23T00:00:00+00:00"


def make_db() -> sqlite3.Connection:
    # Built from the production DDL. The hand-rolled copy this replaced had no
    # distilled_points/raw_turns, so every JOIN-gated read raised on the fixture
    # and these tests failed for a reason that was not theirs.
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    return conn


def insert_chunk(
    conn: sqlite3.Connection,
    *,
    chunk_id: int,
    raw_turn_id: int,
    writer: str,
    project: str,
    subject: str,
    subtopic: str,
    text: str,
    source_path: str,
    line: int,
) -> None:
    """One live chain: raw turn -> point -> chunk, plus its FTS row."""
    conn.execute(
        """
        INSERT INTO raw_turns(id, writer, session_id, project, source_path, content_hash, created_at)
        VALUES(?, ?, 's', ?, ?, ?, ?)
        """,
        (raw_turn_id, writer, project, source_path, f"turn-{raw_turn_id}", NOW),
    )
    conn.execute(
        """
        INSERT INTO distilled_points(id, raw_turn_id, subject, subtopic, point, created_at)
        VALUES(?, ?, ?, ?, ?, ?)
        """,
        (chunk_id, raw_turn_id, subject, subtopic, text, NOW),
    )
    conn.execute(
        """
        INSERT INTO rag_chunks(
            id, point_id, raw_turn_id, writer, project, subject, subtopic, chunk_text,
            source_path, source_line_start, created_at
        ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (chunk_id, chunk_id, raw_turn_id, writer, project, subject, subtopic, text, source_path, line, NOW),
    )
    conn.execute(
        "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) VALUES(?, ?, ?, ?, '')",
        (chunk_id, text, subject, subtopic),
    )


def make_conn() -> sqlite3.Connection:
    conn = make_db()
    insert_chunk(
        conn,
        chunk_id=1,
        raw_turn_id=266,
        writer="claude",
        project="project-orchestrator",
        subject="[A]/schema",
        subtopic="schema hint exact",
        text="GET /api/tools and GET /api/tools/<tool>/schema return payload_example and ca_next_action for SCHEMA_VIOLATION.",
        source_path="schema.jsonl",
        line=10,
    )
    insert_chunk(
        conn,
        chunk_id=2,
        raw_turn_id=999,
        writer="codex",
        project="other",
        subject="general",
        subtopic="generic tools",
        text="A generic note about tools without schema remediation fields.",
        source_path="other.jsonl",
        line=20,
    )
    return conn


def make_vector_conn() -> sqlite3.Connection:
    return make_db()


def insert_vector_chunk(
    conn: sqlite3.Connection,
    *,
    chunk_id: int,
    text: str,
    mood: str = "neutral",
    legacy: bool = False,
    qwen_v2: bool = False,
) -> None:
    raw_turn_id = 9000 + chunk_id
    insert_chunk(
        conn,
        chunk_id=chunk_id,
        raw_turn_id=raw_turn_id,
        writer="codex",
        project="toolq",
        subject="qwen gate",
        subtopic="vector api",
        text=text,
        source_path="memory.md",
        line=1,
    )
    blob = vector.vec_to_blob(vector.embed(text))
    for enabled, table, model, priority in (
        (legacy, "vector_chunks", vector.MODEL, 1),
        (qwen_v2, "vector_chunks_v2", vector.MODEL_V2, 9),
    ):
        if enabled:
            conn.execute(
                f"""
                INSERT INTO {table}(chunk_id, point_id, raw_turn_id, model, dim, vector_blob,
                                    text_sha256, mood, priority, created_at)
                VALUES(?, ?, ?, ?, ?, ?, 'sha', ?, ?, ?)
                """,
                (chunk_id, chunk_id, raw_turn_id, model, vector.DIM, blob, mood, priority, NOW),
            )


class SchemaHintFastPathTests(unittest.TestCase):
    def test_api_tools_schema_hint_is_promoted(self) -> None:
        conn = make_conn()
        hits = api.schema_hint_fast_path(
            conn,
            "[A] SCHEMA_VIOLATION GET /api/tools payload_example ca_next_action",
            5,
        )
        self.assertGreaterEqual(len(hits), 1)
        self.assertEqual(hits[0]["id"], 1)
        self.assertEqual(hits[0]["source"], "schema_hint_fast_path")
        self.assertGreaterEqual(hits[0]["priority"], 50)
        self.assertTrue(hits[0]["schema_hint"]["fast_path"])

    def test_unrelated_query_does_not_trigger(self) -> None:
        conn = make_conn()
        hits = api.schema_hint_fast_path(conn, "ordinary memory query", 5)
        self.assertEqual(hits, [])

    def test_payload_fields_without_endpoint_still_trigger(self) -> None:
        conn = make_conn()
        hits = api.schema_hint_fast_path(conn, "payload_example ca_next_action unsupported field", 5)
        self.assertGreaterEqual(len(hits), 1)
        self.assertEqual(hits[0]["id"], 1)
        self.assertIn("payload_example", hits[0]["schema_hint"]["matched_terms"])


class SchemaHintTermsTests(unittest.TestCase):
    # STT-25: isolated unit tests for schema_hint_terms (no DB needed).
    def test_schema_violation_expands_core_terms(self) -> None:
        terms = api.schema_hint_terms("[A] SCHEMA_VIOLATION on this call")
        for expected in ("schema", "tool_schema", "unsupported", "field"):
            self.assertIn(expected, terms)

    def test_api_tools_endpoint_terms(self) -> None:
        terms = api.schema_hint_terms("call GET /api/tools please")
        self.assertIn("/api/tools", terms)
        self.assertIn("tools/names", terms)

    def test_payload_and_next_action_fields(self) -> None:
        terms = api.schema_hint_terms("need payload_example and ca_next_action")
        self.assertIn("payload_example", terms)
        self.assertIn("ca_next_action", terms)

    def test_terms_are_unique_and_capped(self) -> None:
        terms = api.schema_hint_terms(
            "SCHEMA_VIOLATION tool_schema /api/tools payload_example ca_next_action unsupported field"
        )
        self.assertEqual(len(terms), len(set(terms)))
        self.assertLessEqual(len(terms), 10)

    def test_unrelated_query_returns_no_forced_core_terms(self) -> None:
        terms = api.schema_hint_terms("just an ordinary memory question")
        self.assertNotIn("tool_schema", terms)


class SplitQueryChunksTests(unittest.TestCase):
    # STT-26: split_query_chunks behaviour.
    def test_empty_query_returns_empty(self) -> None:
        self.assertEqual(api.split_query_chunks(""), [])
        self.assertEqual(api.split_query_chunks("   "), [])

    def test_short_query_is_single_chunk(self) -> None:
        self.assertEqual(api.split_query_chunks("hello world"), ["hello world"])

    def test_long_query_is_split_and_capped(self) -> None:
        sentence = "Sentence number {} with enough words to matter.".format
        text = " ".join(sentence(i) for i in range(50))
        chunks = api.split_query_chunks(text, limit=60)
        self.assertGreater(len(chunks), 1)
        self.assertLessEqual(len(chunks), 8)
        for chunk in chunks:
            self.assertLessEqual(len(chunk), 60)

    def test_oversized_single_token_is_hard_split(self) -> None:
        chunks = api.split_query_chunks("x" * 250, limit=50)
        self.assertTrue(all(len(c) <= 50 for c in chunks))
        self.assertEqual("".join(chunks), "x" * 250)


class ImportantQueryTermsTests(unittest.TestCase):
    # STT-26: important_query_terms behaviour.
    def test_short_tokens_and_stopwords_dropped(self) -> None:
        terms = api.important_query_terms("a an the of librarian schema")
        self.assertNotIn("a", terms)
        self.assertNotIn("an", terms)
        self.assertIn("librarian", terms)
        self.assertIn("schema", terms)

    def test_terms_capped_at_twelve(self) -> None:
        query = " ".join("token{}".format(i) for i in range(40))
        self.assertLessEqual(len(api.important_query_terms(query)), 12)

    def test_path_like_token_preserved(self) -> None:
        terms = api.important_query_terms("error at /api/tools/schema endpoint")
        self.assertTrue(any("/api/tools" in t for t in terms))

    def test_generic_code_token_dropped_when_specific_terms_exist(self) -> None:
        terms = api.important_query_terms("NoneType pre_search bytes")
        self.assertIn("nonetype", terms)
        self.assertIn("pre_search", terms)
        self.assertNotIn("bytes", terms)

    def test_generic_code_token_kept_when_alone(self) -> None:
        self.assertEqual(api.important_query_terms("bytes"), ["bytes"])

    # STT-48: Google-like exact quoted search forces meaningful 2-char terms.
    def test_quoted_two_char_term_is_forced(self) -> None:
        terms = api.important_query_terms('tìm "CA" rule')
        self.assertIn("ca", terms)

    def test_quoted_one_char_term_still_blocked(self) -> None:
        terms = api.important_query_terms('tìm "Q" rule')
        self.assertNotIn("q", terms)

    def test_unquoted_short_token_remains_dropped(self) -> None:
        terms = api.important_query_terms("CA rule")
        self.assertNotIn("ca", terms)

    def test_quoted_two_char_term_leads_and_dedupes(self) -> None:
        terms = api.important_query_terms('"CA" rule about CA librarian schema')
        self.assertIn("ca", terms)
        self.assertEqual(terms.count("ca"), 1)

    # STT-48 / C5-C8: direct quoted_query_terms coverage and edge cases.
    def test_quoted_query_terms_direct(self) -> None:  # C5
        forced = api.quoted_query_terms('tìm "CA" rule')
        self.assertEqual(forced, ["ca"])

    def test_quoted_query_terms_one_char_blocked_direct(self) -> None:  # C5
        self.assertEqual(api.quoted_query_terms('"Q" librarian'), [])

    def test_multiple_quoted_phrases(self) -> None:  # C6
        forced = api.quoted_query_terms('"CA" and "UI"')
        self.assertEqual(forced, ["ca", "ui"])
        terms = api.important_query_terms('"CA" and "UI" rule')
        self.assertIn("ca", terms)
        self.assertIn("ui", terms)

    def test_quoted_stopword_generic_bypass_intentional(self) -> None:  # C7
        # Quoted stopword "the" (2+ chars) is intentionally forced through.
        self.assertEqual(api.quoted_query_terms('"the"'), ["the"])
        self.assertIn("the", api.important_query_terms('"the" schema'))
        # Quoted generic code term is forced into specific, not demoted to generic.
        terms = api.important_query_terms('"bytes" librarian schema')
        self.assertIn("bytes", terms)

    def test_multi_word_quoted_phrase_inner_split(self) -> None:  # C8
        forced = api.quoted_query_terms('"CA rule"')
        self.assertEqual(forced, ["ca", "rule"])
        terms = api.important_query_terms('"CA rule" librarian')
        self.assertIn("ca", terms)
        self.assertIn("rule", terms)

    def test_vietnamese_query_framing_words_do_not_consume_subject_budget(self) -> None:
        terms = api.important_query_terms(
            "Vấn đề liên quan đến temp qsleep classifier đã được giải quyết chưa và kết quả ra sao?"
        )
        self.assertIn("temp", terms)
        self.assertIn("qsleep", terms)
        self.assertIn("classifier", terms)
        self.assertNotIn("vấn", terms)
        self.assertNotIn("liên", terms)
        self.assertNotIn("giải", terms)
        self.assertLessEqual(len(terms), 12)
class MergeHitsOrderTests(unittest.TestCase):
    # STT-13: regression for STT-10 display-order displacement.
    # A high-priority but lower-score hit must NOT displace a higher-score hit at index 0,
    # so that hits[0] matches evaluate_hit_gate top_score.
    def _hit(self, hid: int, score: float, priority: int) -> dict:
        return {
            "id": hid,
            "raw_turn_id": hid,
            "score": score,
            "source": "test",
            "writer": "claude",
            "project": "p",
            "subject": "s",
            "subtopic": "sub",
            "snippet": "snip",
            "source_ref": "f:1",
            "mood": None,
            "priority": priority,
        }

    def test_higher_score_wins_over_higher_priority(self) -> None:
        high_priority_low_score = self._hit(1, 0.40, 50)
        low_priority_high_score = self._hit(2, 0.90, 1)
        merged = api.merge_hits([high_priority_low_score], [low_priority_high_score], top_k=5)
        self.assertEqual(merged[0]["id"], 2)
        self.assertEqual(merged[0]["score"], 0.90)

    def test_top_score_matches_first_hit(self) -> None:
        high_priority_low_score = self._hit(1, 0.40, 50)
        low_priority_high_score = self._hit(2, 0.90, 1)
        merged = api.merge_hits([high_priority_low_score], [low_priority_high_score], top_k=5)
        gate = api.evaluate_hit_gate(merged)
        self.assertEqual(gate["top_score"], merged[0]["score"])

    def test_priority_breaks_score_tie(self) -> None:
        low_priority = self._hit(1, 0.70, 1)
        high_priority = self._hit(2, 0.70, 50)
        merged = api.merge_hits([low_priority], [high_priority], top_k=5)
        self.assertEqual(merged[0]["id"], 2)


class VectorQueryNamespaceTests(unittest.TestCase):
    def test_qwen_v2_namespace_wins_when_legacy_coexists(self) -> None:
        conn = make_vector_conn()
        text = "qwen semantic verified memory should use vector namespace v2"
        insert_vector_chunk(conn, chunk_id=10, text=text, legacy=True, qwen_v2=True)

        hits = api.vector_query(conn, text, top_k=5)

        self.assertEqual([hit["id"] for hit in hits], [10])
        self.assertEqual(hits[0]["vector_namespace"], "qwen_v2")

    def test_legacy_namespace_still_serves_when_v2_absent(self) -> None:
        conn = make_vector_conn()
        text = "legacy vector remains available during qwen gate migration"
        insert_vector_chunk(conn, chunk_id=20, text=text, legacy=True, qwen_v2=False)

        hits = api.vector_query(conn, text, top_k=5)

        self.assertEqual([hit["id"] for hit in hits], [20])
        self.assertEqual(hits[0]["vector_namespace"], "legacy")

    def test_vector_query_uses_shared_angry_detector_for_boost(self) -> None:
        conn = make_vector_conn()
        text = "wtf this retrieval path is broken"
        insert_vector_chunk(conn, chunk_id=30, text=text, mood="angry", qwen_v2=True)

        hits = api.vector_query(conn, text, top_k=5)

        self.assertEqual([hit["id"] for hit in hits], [30])
        self.assertEqual(hits[0]["vector_namespace"], "qwen_v2")
        self.assertGreater(hits[0]["score"], 1.0)


class OpenRouterQwenDriftGuardTests(unittest.TestCase):
    def test_openrouter_gatekeeper_is_deepseek_librarian_not_qwen_verify(self) -> None:
        source = inspect.getsource(api.openrouter_gatekeeper)
        lowered = source.casefold()
        self.assertIn("deepseek/deepseek-v4-flash", source)
        self.assertIn("openrouter.ai/api/v1/chat/completions", source)
        self.assertNotIn("local_llama_qwen", lowered)
        self.assertNotIn("qwen_verify_status", lowered)
        self.assertNotIn("qwen_semantic_scores", lowered)


class NegationGateTests(unittest.TestCase):
    def test_obvious_negation_is_flagged(self) -> None:
        gate = api.negation_gate("Gemma4 khong phai gatekeeper", [{"id": 10, "score": 0.9}])
        self.assertTrue(gate["flagged"])
        self.assertEqual(gate["reason_code"], "query_contains_obvious_negation")
        self.assertEqual(gate["adjudication"], "candidate_only_not_verified")

    def test_english_is_not_is_flagged(self) -> None:
        gate = api.negation_gate("Gemma4 is not gatekeeper", [{"id": 10, "score": 0.9}])
        self.assertTrue(gate["flagged"])

    def test_vietnamese_diacritic_negation_is_flagged(self) -> None:
        gate = api.negation_gate("Gemma4 không phải gatekeeper", [{"id": 10, "score": 0.9}])
        self.assertTrue(gate["flagged"])

    def test_english_common_contractions_are_flagged(self) -> None:
        for query in ("don't use Gemma4", "doesn't work", "can't be gatekeeper"):
            with self.subTest(query=query):
                gate = api.negation_gate(query, [{"id": 10, "score": 0.9}])
                self.assertTrue(gate["flagged"])

    def test_vietnamese_imperative_negation_is_flagged(self) -> None:
        for query in ("đừng làm Gemma4 gatekeeper", "chớ dùng Gemma4 gatekeeper"):
            with self.subTest(query=query):
                gate = api.negation_gate(query, [{"id": 10, "score": 0.9}])
                self.assertTrue(gate["flagged"])

    def test_bare_no_index_phrase_is_not_flagged(self) -> None:
        gate = api.negation_gate("no. 1 tool for schema", [{"id": 10, "score": 0.9}])
        self.assertFalse(gate["flagged"])

    def test_none_query_is_not_flagged(self) -> None:
        gate = api.negation_gate(None, [{"id": 10, "score": 0.9}])
        self.assertFalse(gate["flagged"])
        self.assertEqual(gate["reason_code"], "invalid_or_empty_query")

    def test_non_negated_query_is_not_flagged(self) -> None:
        gate = api.negation_gate("Gemma4 gatekeeper pipeline", [{"id": 10, "score": 0.9}])
        self.assertFalse(gate["flagged"])


class ServablePointFilterTests(unittest.TestCase):
    # F4: the fts, hash-vector and schema-hint reads are serving producers. A
    # rejected/quarantine verdict on EITHER column must hide the chunk from each.
    # Every case asserts the chunk IS served first: vector_query swallows errors
    # into [], so an empty answer alone would pass on a broken fixture.
    NON_SERVABLE = [
        (column, status)
        for column in ("verify_status", "qwen_verify_status")
        for status in ("rejected", "quarantine")
    ]

    @staticmethod
    def _hide(conn: sqlite3.Connection, point_id: int, column: str, status: str) -> None:
        conn.execute(f"UPDATE distilled_points SET {column}=? WHERE id=?", (status, point_id))

    def test_schema_hint_skips_non_servable_point(self) -> None:
        query = "[A] SCHEMA_VIOLATION GET /api/tools payload_example ca_next_action"
        for column, status in self.NON_SERVABLE:
            with self.subTest(column=column, status=status):
                conn = make_conn()
                self.assertIn(1, [hit["id"] for hit in api.schema_hint_fast_path(conn, query, 5)])
                self._hide(conn, 1, column, status)
                self.assertNotIn(1, [hit["id"] for hit in api.schema_hint_fast_path(conn, query, 5)])

    def test_fts_skips_non_servable_point(self) -> None:
        for column, status in self.NON_SERVABLE:
            with self.subTest(column=column, status=status):
                conn = make_conn()
                self.assertIn(1, [hit["id"] for hit in api.fts_query(conn, "payload_example", 5)])
                self._hide(conn, 1, column, status)
                self.assertNotIn(1, [hit["id"] for hit in api.fts_query(conn, "payload_example", 5)])

    def test_vector_query_skips_non_servable_point(self) -> None:
        text = "a quarantined point must never be served from either hash vector namespace"
        for column, status in self.NON_SERVABLE:
            for legacy in (True, False):
                with self.subTest(column=column, status=status, legacy=legacy):
                    conn = make_vector_conn()
                    insert_vector_chunk(conn, chunk_id=40, text=text, legacy=legacy, qwen_v2=not legacy)
                    self.assertEqual([hit["id"] for hit in api.vector_query(conn, text, top_k=5)], [40])
                    self._hide(conn, 40, column, status)
                    self.assertEqual(api.vector_query(conn, text, top_k=5), [])


if __name__ == "__main__":
    unittest.main()
