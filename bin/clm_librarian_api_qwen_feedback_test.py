#!/usr/bin/env python3
from __future__ import annotations

import os
import sqlite3
import tempfile
import unittest

import clm_librarian_api as api


def make_db(path: str) -> None:
    con = sqlite3.connect(path)
    con.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT);
        CREATE TABLE zone_index(raw_turn_id INTEGER PRIMARY KEY, zone TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            qwen_verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            verify_source TEXT,
            qwen_scored_at TEXT
        );
        INSERT INTO raw_turns(id, zone) VALUES(1, 'Z1');
        INSERT INTO zone_index(raw_turn_id, zone) VALUES(1, 'Z1');
        INSERT INTO distilled_points(id, raw_turn_id, qwen_verify_status, vector_eligible, verify_source)
            VALUES(10, 1, 'needs_review', 0, 'qwen_auto');
        """
    )
    con.close()


class LibrarianApiQwenFeedbackTest(unittest.TestCase):
    def test_feedback_endpoint_records_rating_and_promotes(self):
        old_connect = api.connect
        fd, path = tempfile.mkstemp(suffix=".sqlite")
        os.close(fd)
        try:
            make_db(path)
            api.connect = lambda: sqlite3.connect(path)
            response = api.handle_qwen_feedback(
                {
                    "point_id": 10,
                    "feedback_type": "rating",
                    "rating": 5,
                    "agent_session_id": "ca-query-1",
                }
            )
            self.assertTrue(response["ok"])
            self.assertEqual(response["effect"]["transition"], "agent_feedback_promote")
            with sqlite3.connect(path) as con:
                row = con.execute(
                    "SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=10"
                ).fetchone()
            self.assertEqual(row, ("semantic_verified", 1, "agent_feedback_promote"))
        finally:
            api.connect = old_connect
            try:
                os.remove(path)
            except OSError:
                pass

    def test_feedback_endpoint_rejects_bad_point_id(self):
        response = api.handle_qwen_feedback({"point_id": 0, "rating": 5})
        self.assertFalse(response["ok"])
        self.assertEqual(response["error_name"], "BAD_POINT_ID")


if __name__ == "__main__":
    unittest.main()
