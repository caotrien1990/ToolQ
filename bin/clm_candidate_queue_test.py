import unittest

from clm_candidate_queue import build_queue_items, validate_queue_item


def adjudication():
    return {
        "cluster_id": "cluster-q",
        "approved_candidates": [
            {
                "issue_type": "missing_context",
                "source_ids": ["10"],
                "candidate_only": True,
                "apply_status": "candidate_only",
            }
        ],
        "improvement_candidates": {
            "schema_hints": [
                {"type": "schema_hint_candidate", "reason": "schema warning"}
            ],
            "harness_tests": [
                {"type": "harness_test_candidate", "source_id": "20"}
            ],
            "canonical_memory": [],
            "guardrails": [],
            "prompts": [],
        },
        "candidate_only": True,
        "apply_status": "candidate_only",
    }


class CandidateQueueTest(unittest.TestCase):
    def test_builds_candidate_only_queue_items(self):
        items = build_queue_items(adjudication())
        self.assertEqual(len(items), 3)
        self.assertEqual({item["status"] for item in items}, {"pending_review"})
        self.assertTrue(all(item["candidate_only"] for item in items))
        self.assertIn("reindex_candidate", {item["candidate_type"] for item in items})
        self.assertIn("schema_hint_candidate", {item["candidate_type"] for item in items})
        self.assertIn("harness_test_candidate", {item["candidate_type"] for item in items})

    def test_requires_source_refs(self):
        item = build_queue_items(adjudication())[0]
        item["source_refs"] = []
        with self.assertRaises(ValueError):
            validate_queue_item(item)

    def test_rejects_non_candidate_adjudication(self):
        data = adjudication()
        data["candidate_only"] = False
        with self.assertRaises(ValueError):
            build_queue_items(data)

    def test_dedupes_duplicate_candidates(self):
        data = adjudication()
        data["approved_candidates"].append(dict(data["approved_candidates"][0]))
        items = build_queue_items(data)
        self.assertEqual(len(items), 3)


if __name__ == "__main__":
    unittest.main()
