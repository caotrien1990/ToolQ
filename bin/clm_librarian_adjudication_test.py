import copy
import json
import tempfile
import unittest
from pathlib import Path

from clm_librarian_adjudication import adjudicate, machine_gaps, main, object_ids, validate_adjudication


def machine_report():
    return {
        "cluster_id": "cluster-a",
        "raw_ids": [1],
        "distilled_point_ids": [10],
        "rag_chunk_ids": [20],
        "vector_chunk_ids": [30],
        "coverage": {
            "missing_chunk_point_ids": [],
            "missing_vector_chunk_ids": [],
            "orphan_chunk_ids": [],
            "orphan_vector_ids": [],
        },
        "warnings": ["literal_error_or_schema_evidence"],
        "objects": {
            "raw_turns": [{"id": 1, "source_ref": "raw.jsonl:1"}],
            "distilled_points": [{"id": 10, "raw_turn_id": 1}],
            "rag_chunks": [{"id": 20, "raw_turn_id": 1, "point_id": 10}],
        },
        "candidate_only": True,
        "apply_status": "candidate_only",
        "read_only": True,
    }


def qwen_final():
    return {
        "cluster_id": "cluster-a",
        "candidate_only": True,
        "apply_status": "candidate_only",
        "findings": [
            {
                "candidate_id": "q-1",
                "issue_type": "missing_context",
                "confidence": 0.8,
                "source_ids": ["10"],
                "evidence_excerpt": "point needs review",
                "suggested_action": "review",
            }
        ],
    }


class LibrarianAdjudicationTest(unittest.TestCase):
    def test_approves_grounded_qwen_candidate(self):
        result = adjudicate(machine_report(), qwen_final())
        self.assertTrue(result["candidate_only"])
        self.assertEqual(result["apply_status"], "candidate_only")
        self.assertEqual(result["hallucination_risk"], "low")
        self.assertEqual(len(result["approved_candidates"]), 1)
        self.assertEqual(result["rejected_candidates"], [])
        self.assertIn("schema_hints", result["improvement_candidates"])

    def test_rejects_hallucinated_qwen_source_id(self):
        final = qwen_final()
        final["findings"][0]["source_ids"] = ["9999"]
        result = adjudicate(machine_report(), final)
        self.assertEqual(result["hallucination_risk"], "high")
        self.assertEqual(result["approved_candidates"], [])
        self.assertEqual(result["rejected_candidates"][0]["reason"], "hallucinated_source_id")
        self.assertEqual(result["raw_vs_local_llm_gaps"][0]["source_ids"], ["9999"])
        self.assertEqual(result["raw_vs_Qwen3_gaps"][0]["source_ids"], ["9999"])
        self.assertEqual(result["raw_vs_local_llm_gaps"], result["raw_vs_Qwen3_gaps"])
        self.assertIsNot(result["raw_vs_local_llm_gaps"], result["raw_vs_Qwen3_gaps"])
        result["raw_vs_local_llm_gaps"][0]["source_ids"].append("mutated")
        self.assertEqual(result["raw_vs_Qwen3_gaps"][0]["source_ids"], ["9999"])

    def test_mixed_grounded_and_hallucinated_sources_stays_high_risk(self):
        final = qwen_final()
        final["findings"].append({
            "candidate_id": "q-2",
            "issue_type": "missing_context",
            "confidence": 0.8,
            "source_ids": ["9999"],
            "evidence_excerpt": "not grounded",
            "suggested_action": "review",
        })
        result = adjudicate(machine_report(), final)
        self.assertEqual(result["hallucination_risk"], "high")
        self.assertEqual(len(result["approved_candidates"]), 1)
        self.assertEqual(len(result["rejected_candidates"]), 1)

    def test_mixed_non_object_rejection_without_qwen_gap_is_medium_risk(self):
        final = qwen_final()
        final["findings"].append("not an object")
        result = adjudicate(machine_report(), final)
        self.assertEqual(result["hallucination_risk"], "medium")
        self.assertEqual(result["rejected_candidates"][0]["reason"], "finding_not_object")

    def test_rejects_non_list_findings(self):
        final = qwen_final()
        final["findings"] = 42
        with self.assertRaises(ValueError):
            adjudicate(machine_report(), final)

    def test_machine_missing_rag_becomes_improvement_candidate(self):
        report = machine_report()
        report["coverage"] = copy.deepcopy(report["coverage"])
        report["coverage"]["missing_chunk_point_ids"] = [10]
        result = adjudicate(report, qwen_final())
        canonical = result["improvement_candidates"]["canonical_memory"]
        self.assertEqual(canonical[0]["type"], "reindex_candidate")
        self.assertEqual(canonical[0]["source_id"], "10")

    def test_empty_findings_are_allowed_candidate_only(self):
        final = qwen_final()
        final["findings"] = []
        result = adjudicate(machine_report(), final)
        self.assertEqual(result["hallucination_risk"], "low")
        self.assertEqual(result["approved_candidates"], [])
        self.assertEqual(result["rejected_candidates"], [])
        self.assertTrue(result["candidate_only"])

    def test_machine_gaps_reports_non_empty_coverage_gaps(self):
        report = machine_report()
        report["coverage"] = copy.deepcopy(report["coverage"])
        report["coverage"]["missing_chunk_point_ids"] = [10]
        gaps = machine_gaps(report)
        self.assertEqual(gaps[0]["type"], "distilled_without_rag_chunk")
        self.assertEqual(gaps[0]["ids"], ["10"])

    def test_object_ids_handles_missing_objects_key(self):
        report = machine_report()
        report.pop("objects")
        ids = object_ids(report)
        self.assertIn("1", ids)
        self.assertIn("10", ids)
        self.assertIn("20", ids)

    def test_adjudicate_flags_non_candidate_only_local_final(self):
        final = qwen_final()
        final["candidate_only"] = False
        result = adjudicate(machine_report(), final)
        self.assertEqual(result["raw_vs_local_llm_gaps"][0]["type"], "local_llm_final_not_candidate_only")
        self.assertEqual(result["hallucination_risk"], "high")

    def test_cli_main_accepts_qwen3_final_alias(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            machine_path = root / "machine.json"
            final_path = root / "final.json"
            out_path = root / "adjudication.json"
            machine_path.write_text(json.dumps(machine_report()), encoding="utf-8")
            final_path.write_text(json.dumps(qwen_final()), encoding="utf-8")
            self.assertEqual(main([
                "--machine-report", str(machine_path),
                "--qwen3-final", str(final_path),
                "--out", str(out_path),
            ]), 0)
            saved = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertTrue(saved["candidate_only"])
            self.assertEqual(saved["cluster_id"], "cluster-a")

    def test_unhandled_machine_warning_is_reported(self):
        report = machine_report()
        report["warnings"] = ["future_warning_type"]
        result = adjudicate(report, qwen_final())
        unhandled = result["improvement_candidates"]["unhandled_warning_types"]
        self.assertEqual(unhandled[0]["type"], "unhandled_machine_warning")
        self.assertEqual(unhandled[0]["warning"], "future_warning_type")
        self.assertTrue(unhandled[0]["candidate_only"])

    def test_validate_rejects_non_candidate_only(self):
        result = adjudicate(machine_report(), qwen_final())
        result["candidate_only"] = False
        with self.assertRaises(ValueError):
            validate_adjudication(result)


if __name__ == "__main__":
    unittest.main()
