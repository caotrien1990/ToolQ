import sys
import unittest

import clm_librarian_api as api


def machine_report():
    return {
        "cluster_id": "cluster-api",
        "raw_ids": [1],
        "distilled_point_ids": [10],
        "rag_chunk_ids": [20],
        "vector_chunk_ids": [],
        "coverage": {
            "missing_chunk_point_ids": [],
            "missing_vector_chunk_ids": [],
            "orphan_chunk_ids": [],
            "orphan_vector_ids": [],
        },
        "warnings": [],
        "objects": {
            "raw_turns": [{"id": 1, "source_ref": "raw.jsonl:1"}],
            "distilled_points": [{"id": 10, "raw_turn_id": 1}],
            "rag_chunks": [{"id": 20, "raw_turn_id": 1, "point_id": 10}],
        },
        "candidate_only": True,
        "apply_status": "candidate_only",
        "read_only": True,
    }


class LibrarianApiAdjudicationTest(unittest.TestCase):
    def test_ensure_bin_path_prefers_api_source_directory(self):
        original = list(sys.path)
        try:
            api.ensure_bin_path()
            self.assertEqual(sys.path[0], api.SOURCE_BIN_PATH)
            if api.BIN_PATH != api.SOURCE_BIN_PATH:
                self.assertNotEqual(sys.path[0], api.BIN_PATH)
        finally:
            sys.path[:] = original

    def test_handle_librarian_adjudication_rejects_hallucinated_ref(self):
        response = api.handle_librarian_adjudication({
            "machine_report": machine_report(),
            "qwen_final": {
                "cluster_id": "cluster-api",
                "candidate_only": True,
                "apply_status": "candidate_only",
                "findings": [
                    {
                        "issue_type": "missing_context",
                        "confidence": 0.9,
                        "source_ids": ["999"],
                        "evidence_excerpt": "not grounded",
                        "suggested_action": "review",
                    }
                ],
            },
        })
        self.assertTrue(response["ok"])
        self.assertEqual(response["result"], "librarian_adjudication")
        self.assertEqual(response["hallucination_risk"], "high")
        self.assertEqual(response["rejected_candidates"][0]["reason"], "hallucinated_source_id")
        self.assertTrue(response["candidate_only"])
        self.assertTrue(response["read_only"])

    def test_librarian_adjudication_error_is_candidate_only(self):
        response = api.handle_librarian_adjudication({"machine_report": {}, "qwen_final": []})
        self.assertFalse(response["ok"])
        self.assertTrue(response["candidate_only"])
        self.assertEqual(response["apply_status"], "candidate_only")
        self.assertTrue(response["read_only"])

    def test_librarian_adjudication_non_dict_body_is_candidate_only(self):
        response = api.handle_librarian_adjudication([])
        self.assertFalse(response["ok"])
        self.assertTrue(response["candidate_only"])
        self.assertEqual(response["apply_status"], "candidate_only")
        self.assertTrue(response["read_only"])
        self.assertEqual(response["error_name"], "ValueError")

    def test_librarian_adjudication_accepts_qwen3_final_alias(self):
        response = api.handle_librarian_adjudication({
            "machine_report": machine_report(),
            "qwen3_final": {
                "cluster_id": "cluster-api",
                "candidate_only": True,
                "apply_status": "candidate_only",
                "findings": [],
            },
        })
        self.assertTrue(response["ok"])
        self.assertEqual(response["result"], "librarian_adjudication")
        self.assertTrue(response["candidate_only"])

    def test_librarian_adjudication_accepts_local_llm_final_alias(self):
        response = api.handle_librarian_adjudication({
            "machine_report": machine_report(),
            "local_llm_final": {
                "cluster_id": "cluster-api",
                "candidate_only": True,
                "apply_status": "candidate_only",
                "findings": [],
            },
        })
        self.assertTrue(response["ok"])
        self.assertEqual(response["result"], "librarian_adjudication")
        self.assertIn("raw_vs_local_llm_gaps", response)
        self.assertIn("raw_vs_Qwen3_gaps", response)
        self.assertEqual(response["raw_vs_local_llm_gaps"], response["raw_vs_Qwen3_gaps"])

    def test_librarian_adjudication_does_not_fallback_from_present_empty_alias(self):
        response = api.handle_librarian_adjudication({
            "machine_report": machine_report(),
            "local_llm_final": [],
            "qwen_final": {
                "cluster_id": "cluster-api",
                "candidate_only": True,
                "apply_status": "candidate_only",
                "findings": [],
            },
        })
        self.assertFalse(response["ok"])
        self.assertIn("local_llm_final", response["error"])

    def test_help_contract_lists_librarian_adjudication_returns(self):
        contract = api.librarian_adjudication_help_contract()
        self.assertIn("machine_report", contract["required"])
        self.assertIn("qwen_final", contract["required"])
        self.assertEqual(contract["accepted_aliases"]["local_llm_final"], "qwen_final")
        self.assertIn("raw_vs_local_llm_gaps", contract["returns"])
        self.assertIn("hallucination_risk", contract["returns"])
        self.assertTrue(contract["candidate_only"])


if __name__ == "__main__":
    unittest.main()
