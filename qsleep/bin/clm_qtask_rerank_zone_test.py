#!/usr/bin/env python3
"""Focused tests for zone-aware qtask rerank."""

from __future__ import annotations

import hashlib
import sqlite3
import unittest
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import clm_qtask_rerank as rerank


class ZoneAwareRerankTests(unittest.TestCase):
    def test_apply_zone_weights_promotes_higher_trust_zone(self) -> None:
        ranked = {101: 1, 102: 2, 103: 3}
        zones = {101: "Z3", 102: "Z1", 103: "Z2"}
        self.assertEqual(rerank.apply_zone_weights(ranked, zones), {102: 1, 101: 2, 103: 3})

    def test_apply_zone_weights_preserves_order_when_zone_unavailable(self) -> None:
        ranked = {101: 1, 102: 2, 103: 3}
        zones = {101: None, 102: None, 103: None}
        self.assertEqual(rerank.apply_zone_weights(ranked, zones), ranked)

    def test_candidates_prefers_zone_index_when_available(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(
                """
                CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT);
                CREATE TABLE zone_index(raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, subzone TEXT, ingested_at TEXT);
                CREATE TABLE rag_chunks(
                    id INTEGER PRIMARY KEY,
                    raw_turn_id INTEGER NOT NULL,
                    chunk_text TEXT NOT NULL,
                    deleted_at TEXT
                );
                CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text);
                INSERT INTO raw_turns(id, zone) VALUES(1, 'Z3'), (2, 'Z3'), (3, 'Z3');
                INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES
                    (1, 'Z1', 'rules', 'now'),
                    (2, 'Z2', 'schema', 'now'),
                    (3, 'Z3', 'manual', 'now');
                INSERT INTO rag_chunks(id, raw_turn_id, chunk_text, deleted_at) VALUES
                    (101, 1, 'alpha project memory', NULL),
                    (102, 2, 'alpha capture memory', NULL),
                    (103, 3, 'alpha manual memory', NULL);
                INSERT INTO rag_chunks_fts(rowid, chunk_text) VALUES
                    (101, 'alpha project memory'),
                    (102, 'alpha capture memory'),
                    (103, 'alpha manual memory');
                """
            )
            rows = rerank.candidates(conn, "alpha", 10)
        finally:
            conn.close()
        metadata = {chunk_id: (zone, subzone) for chunk_id, _text, zone, subzone in rows}
        self.assertEqual(metadata, {101: ("Z1", "rules"), 102: ("Z2", "schema"), 103: ("Z3", "manual")})

    def test_candidates_falls_back_to_raw_turn_zone(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(
                """
                CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT);
                CREATE TABLE rag_chunks(
                    id INTEGER PRIMARY KEY,
                    raw_turn_id INTEGER NOT NULL,
                    chunk_text TEXT NOT NULL,
                    deleted_at TEXT
                );
                CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text);
                INSERT INTO raw_turns(id, zone) VALUES(1, 'Z1'), (2, 'Z2'), (3, 'Z3');
                INSERT INTO rag_chunks(id, raw_turn_id, chunk_text, deleted_at) VALUES
                    (101, 1, 'alpha project memory', NULL),
                    (102, 2, 'alpha capture memory', NULL),
                    (103, 3, 'alpha manual memory', NULL);
                INSERT INTO rag_chunks_fts(rowid, chunk_text) VALUES
                    (101, 'alpha project memory'),
                    (102, 'alpha capture memory'),
                    (103, 'alpha manual memory');
                """
            )
            rows = rerank.candidates(conn, "alpha", 10)
        finally:
            conn.close()
        metadata = {chunk_id: (zone, subzone) for chunk_id, _text, zone, subzone in rows}
        self.assertEqual(metadata, {101: ("Z1", None), 102: ("Z2", None), 103: ("Z3", None)})
    def test_candidates_deduplicates_multiple_zone_index_rows_per_raw_turn(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(
                """
                CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT);
                CREATE TABLE zone_index(raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, subzone TEXT, ingested_at TEXT);
                CREATE TABLE rag_chunks(
                    id INTEGER PRIMARY KEY,
                    raw_turn_id INTEGER NOT NULL,
                    chunk_text TEXT NOT NULL,
                    deleted_at TEXT
                );
                CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text);
                INSERT INTO raw_turns(id, zone) VALUES(1, 'Z3');
                INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES
                    (1, 'Z3', 'manual', 'now'),
                    (1, 'Z2', 'rules', 'now'),
                    (1, 'Z1', 'meta', 'now');
                INSERT INTO rag_chunks(id, raw_turn_id, chunk_text, deleted_at) VALUES
                    (101, 1, 'alpha project memory', NULL);
                INSERT INTO rag_chunks_fts(rowid, chunk_text) VALUES
                    (101, 'alpha project memory');
                """
            )
            rows = rerank.candidates(conn, "alpha", 10)
        finally:
            conn.close()
        self.assertEqual([chunk_id for chunk_id, _text, _zone, _subzone in rows], [101])
        self.assertEqual(rows[0][2:], ("Z1", "meta"))

    def test_make_process_fn_handles_candidate_subzone_tuple(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(
                """
                CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT);
                CREATE TABLE zone_index(raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, subzone TEXT, ingested_at TEXT);
                CREATE TABLE rag_chunks(
                    id INTEGER PRIMARY KEY,
                    raw_turn_id INTEGER NOT NULL,
                    chunk_text TEXT NOT NULL,
                    deleted_at TEXT
                );
                CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text);
                INSERT INTO raw_turns(id, zone) VALUES(1, 'Z3'), (2, 'Z3');
                INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES
                    (1, 'Z2', 'rules', 'now'),
                    (2, 'Z3', 'manual', 'now');
                INSERT INTO rag_chunks(id, raw_turn_id, chunk_text, deleted_at) VALUES
                    (101, 1, 'alpha rules memory', NULL),
                    (102, 2, 'alpha manual memory', NULL);
                INSERT INTO rag_chunks_fts(rowid, chunk_text) VALUES
                    (101, 'alpha rules memory'),
                    (102, 'alpha manual memory');
                """
            )
            cid = hashlib.sha256(b"alpha").hexdigest()
            old_rank_qwen = rerank.rank_qwen
            rerank.rank_qwen = lambda _url, _q, frags: {int(frags[0][0]): 1, int(frags[1][0]): 2}
            class Job:
                def log(self, _msg: str) -> None:
                    pass
            try:
                process = rerank.make_process_fn("http://unused", {cid: "alpha"}, 10, Job())
                rows, stats = process(conn, cid)
            finally:
                rerank.rank_qwen = old_rank_qwen
            cached = conn.execute("SELECT chunk_id, rank FROM rerank_cache ORDER BY rank").fetchall()
        finally:
            conn.close()
        self.assertEqual(stats, {"ranked": 2})
        self.assertEqual(rows[0]["ranked"], 2)
        self.assertEqual([row[0] for row in cached], [101, 102])

if __name__ == "__main__":
    raise SystemExit(unittest.main())