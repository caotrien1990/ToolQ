#!/usr/bin/env python3
from __future__ import annotations

import sys
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_librarian_api as api


class WeakHitGateTests(unittest.TestCase):
    def test_low_scores_are_not_accepted_hits(self) -> None:
        gate = api.evaluate_hit_gate([{"id": 1, "score": 0.33}, {"id": 2, "score": 0.27}])
        self.assertFalse(gate["accepted"])
        self.assertEqual(gate["reason_code"], "weak_top_score")

    def test_empty_hits_are_no_hits(self) -> None:
        gate = api.evaluate_hit_gate([])
        self.assertFalse(gate["accepted"])
        self.assertEqual(gate["reason_code"], "no_hits")

    def test_strong_score_is_accepted(self) -> None:
        gate = api.evaluate_hit_gate([{"id": 1, "score": 0.6}])
        self.assertTrue(gate["accepted"])
        self.assertEqual(gate["reason_code"], "accepted")

    def test_high_priority_low_score_does_not_mask_high_score(self) -> None:
        # STT-3/STT-37: priority-50 score 0.2 first by display order,
        # priority-1 score 0.9 second; gate must use highest score.
        gate = api.evaluate_hit_gate(
            [{"id": 1, "score": 0.2, "priority": 50}, {"id": 2, "score": 0.9, "priority": 1}]
        )
        self.assertTrue(gate["accepted"])
        self.assertEqual(gate["top_score"], 0.9)

    def test_score_exactly_at_threshold_is_accepted(self) -> None:
        # STT-17: boundary — score == WEAK_HIT_SCORE_THRESHOLD must pass
        # (gate rejects only strictly-below scores).
        thr = api.WEAK_HIT_SCORE_THRESHOLD
        gate = api.evaluate_hit_gate([{"id": 1, "score": thr}])
        self.assertTrue(gate["accepted"])
        self.assertEqual(gate["reason_code"], "accepted")

    def test_score_just_below_threshold_is_weak(self) -> None:
        # STT-17: boundary — just under the threshold must be rejected as weak.
        thr = api.WEAK_HIT_SCORE_THRESHOLD
        gate = api.evaluate_hit_gate([{"id": 1, "score": thr - 0.0001}])
        self.assertFalse(gate["accepted"])
        self.assertEqual(gate["reason_code"], "weak_top_score")

    def test_boundary_and_priority_interaction(self) -> None:
        # STT-17: a high-priority weak score must not drag down a separate
        # at-threshold hit; the gate uses the max score regardless of priority.
        thr = api.WEAK_HIT_SCORE_THRESHOLD
        gate = api.evaluate_hit_gate(
            [{"id": 1, "score": thr - 0.05, "priority": 99}, {"id": 2, "score": thr, "priority": 1}]
        )
        self.assertTrue(gate["accepted"])
        self.assertEqual(gate["top_score"], round(thr, 4))


if __name__ == "__main__":
    unittest.main()
