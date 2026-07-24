import unittest

import clm_librarian_api as api


def adjudication():
    return {
        "cluster_id": "cluster-api-queue",
        "approved_candidates": [
            {
                "issue_type": "missing_context",
                "source_ids": ["10"],
                "candidate_only": True,
                "apply_status": "candidate_only",
            }
        ],
        "improvement_candidates": {
            "schema_hints": [{"type": "schema_hint_candidate", "source_id": "10"}],
            "guardrails": [],
            "prompts": [],
            "harness_tests": [],
            "canonical_memory": [],
        },
        "candidate_only": True,
        "apply_status": "candidate_only",
    }


class LibrarianApiCandidateQueueTest(unittest.TestCase):
    def test_candidate_queue_preview_is_candidate_only(self):
        response = api.handle_candidate_queue_preview({"adjudication": adjudication()})
        self.assertTrue(response["ok"])
        self.assertEqual(response["result"], "candidate_queue_preview")
        self.assertEqual(response["count"], 2)
        self.assertTrue(response["candidate_only"])
        self.assertTrue(response["read_only"])
        self.assertTrue(all(item["status"] == "pending_review" for item in response["items"]))

    def test_candidate_queue_preview_error_is_candidate_only(self):
        response = api.handle_candidate_queue_preview({"adjudication": []})
        self.assertFalse(response["ok"])
        self.assertTrue(response["candidate_only"])
        self.assertTrue(response["read_only"])

    def test_candidate_queue_preview_non_dict_body_is_candidate_only(self):
        response = api.handle_candidate_queue_preview([])
        self.assertFalse(response["ok"])
        self.assertTrue(response["candidate_only"])
        self.assertEqual(response["apply_status"], "candidate_only")
        self.assertTrue(response["read_only"])
        self.assertEqual(response["error_name"], "ValueError")


if __name__ == "__main__":
    unittest.main()
