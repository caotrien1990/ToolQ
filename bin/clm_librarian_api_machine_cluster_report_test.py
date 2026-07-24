#!/usr/bin/env python3
from __future__ import annotations

import sys
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_librarian_api as A


class LibrarianApiMachineClusterReportTests(unittest.TestCase):
    def test_handle_machine_cluster_report_error_shape_is_candidate_only(self) -> None:
        original = A.connect_readonly

        def fail_connect():
            raise RuntimeError("read failed")

        A.connect_readonly = fail_connect
        try:
            response = A.handle_machine_cluster_report({"query": "NoneType traceback", "agent_id": "test"})
        finally:
            A.connect_readonly = original
        self.assertFalse(response["ok"])
        self.assertEqual(response["result"], "error")
        self.assertEqual(response["error_name"], "RuntimeError")
        self.assertTrue(response["candidate_only"])
        self.assertTrue(response["read_only"])

    def test_machine_cluster_report_help_contract_has_actual_fields(self) -> None:
        contract = A.machine_cluster_report_help_contract()
        for key in ("ok", "result", "version", "generated_at", "cluster_id", "query", "selection_policy", "candidate_only", "apply_status", "read_only", "query_only", "schema_issues", "elapsed_ms"):
            self.assertIn(key, contract["returns"])
        self.assertTrue(contract["read_only"])
        self.assertTrue(contract["candidate_only"])


if __name__ == "__main__":
    unittest.main()
