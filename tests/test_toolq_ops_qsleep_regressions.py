from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
CONTROLLER = ROOT / "qsleep" / "controller"
SCHEMA = ROOT / "qsleep" / "schema"
QNIGHT_BIN = ROOT / "qsleep" / "bin"
for import_dir in (str(CONTROLLER), str(SCHEMA), str(ROOT / "qsleep" / "ledger"), str(ROOT / "qsleep"), str(QNIGHT_BIN)):
    if import_dir not in sys.path:
        sys.path.insert(0, import_dir)

import loop_orchestrator as loop  # noqa: E402
import clm_qnight_runner as qnight  # noqa: E402
from lease_manager import LeaseManager  # noqa: E402
from state_io import atomic_write_json, read_json, state_envelope  # noqa: E402


class StartupContractTests(unittest.TestCase):
    def test_restart_action_is_single_flight_and_releases_mutex(self) -> None:
        text = (ROOT / "bin" / "Q_S_task_action.ps1").read_text(encoding="utf-8")
        self.assertIn("Global\\ToolQ.QS.TaskAction.8082", text)
        self.assertIn("WaitOne(0)", text)
        self.assertIn("ReleaseMutex()", text)
        self.assertIn("finally", text)
        self.assertIn("Invoke-RestMethod", text)

    def test_q_s_has_one_lifecycle_owner_and_composite_status(self) -> None:
        q_s = (ROOT / "Q_S.bat").read_text(encoding="utf-8")
        startup = (ROOT / "toolq_startup.bat").read_text(encoding="utf-8")
        self.assertNotIn("schtasks /end", q_s.lower())
        self.assertEqual(q_s.lower().count("start_qwen.bat"), 1)
        self.assertEqual(q_s.lower().count("start_bge_m3.bat"), 1)
        self.assertIn("API_RC", q_s)
        self.assertIn("QWEN_RC", q_s)
        self.assertIn("BGE_RC", q_s)
        self.assertIn('call "%~dp0Q_S.bat"', startup)
        self.assertNotIn("start_qwen.bat", startup.lower())
        self.assertNotIn("start_bge_m3.bat", startup.lower())

    def test_model_launchers_validate_expected_identity(self) -> None:
        # FixQ-2619 (ISSUE-05): the expected Qwen identity was still the retired
        # Q3_K_M quantisation. The launcher, the file on disk and :8088 all serve
        # MXFP4_MOE, so this fixture — not the launcher — was stale. The contract
        # under test is unchanged: a launcher must assert model identity.
        cases = (
            ("start_qwen.bat", "Qwen3.6-35B-A3B-MXFP4_MOE.gguf", "8088"),
            ("start_bge_m3.bat", "bge-m3-Q8_0.gguf", "8089"),
        )
        for filename, expected_model, port in cases:
            with self.subTest(filename=filename):
                text = (ROOT / "qsleep" / "bin" / filename).read_text(encoding="utf-8")
                self.assertIn("/v1/models", text)
                self.assertIn(expected_model, text)
                self.assertIn("Invoke-RestMethod", text)
                self.assertIn(port, text)
                self.assertNotIn("already in use, skipping start", text.lower())

    def test_query_only_wrapper_never_forwards_non_json_child_stdout(self) -> None:
        text = (ROOT / "bin" / "claude-mem-query-only-mcp.cjs").read_text(encoding="utf-8")
        self.assertIn('child.on("error"', text)
        self.assertIn("discarded non-JSON child stdout", text)
        self.assertIn("process.stderr.write", text)
        self.assertNotIn('process.stdout.write(line + "\\n")', text)

    def test_query_only_wrapper_bootstraps_matching_worker_runtime(self) -> None:
        text = (ROOT / "bin" / "claude-mem-query-only-mcp.cjs").read_text(encoding="utf-8")
        self.assertIn("resolveZodPackage", text)
        self.assertIn("missing zod/v3 runtime dependency", text)
        self.assertIn("NODE_PATH: nodePath", text)
        self.assertIn("TOOLQ_CLAUDE_CONFIG_DIR", text)
        self.assertIn("CLAUDE_CONFIG_DIR: isolatedConfigDir", text)

class DurableStateTests(unittest.TestCase):
    def test_state_envelope_is_versioned_and_atomic(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "state.json"
            atomic_write_json(path, state_envelope("run-1", "qremer", "running"))
            state = read_json(path)
            self.assertEqual(state["schema_version"], 1)
            self.assertEqual(state["run_id"], "run-1")
            self.assertEqual(state["phase"], "qremer")
            self.assertIn("heartbeat_at", state)
            self.assertEqual(list(path.parent.glob(".*.tmp")), [])

    def test_concurrent_lease_acquire_has_one_winner(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manager = LeaseManager(tmp)
            barrier = threading.Barrier(8)
            results = []

            def acquire(index: int) -> None:
                barrier.wait()
                results.append(manager.acquire("cluster-race", "run-%d" % index, ttl=60))

            threads = [threading.Thread(target=acquire, args=(i,)) for i in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(sum(results), 1)

    def test_release_retries_transient_windows_lock(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manager = LeaseManager(tmp)
            self.assertTrue(manager.acquire("cluster-locked", "run-1", ttl=60))
            lease = manager._lease_path("cluster-locked")
            real_unlink = Path.unlink
            attempts = {"count": 0}

            def flaky_unlink(path: Path, *args, **kwargs):
                if path == lease and attempts["count"] < 2:
                    attempts["count"] += 1
                    raise PermissionError(32, "file is being used")
                return real_unlink(path, *args, **kwargs)

            with mock.patch.object(Path, "unlink", flaky_unlink):
                self.assertTrue(manager.release("cluster-locked"))
            self.assertEqual(attempts["count"], 2)
            self.assertFalse(lease.exists())

    def test_busy_cluster_lease_is_incomplete_not_success(self) -> None:
        class BusyLease:
            def acquire(self, *_args, **_kwargs):
                return False

            def release(self, *_args, **_kwargs):
                raise AssertionError('busy lease must not be released by this job')

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = root / 'test.db'
            sqlite3.connect(db).close()
            job = __import__('clm_qnight_common').QNightJob('metadata', db=str(db), ledger=root / 'ledger', queue=root / 'queue')
            job.lease = BusyLease()
            try:
                result = job.run_clusters(['cluster-1'], lambda _conn, _cid: ([], {}),
                                          track_processed=False)
            finally:
                job.cleanup()
            self.assertFalse(result['ok'])
            self.assertEqual(result['error_name'], 'LEASE_BUSY')
            self.assertEqual(result['lease_busy'], 1)
            self.assertTrue(result['incomplete'])
class QNightModelRoutingTests(unittest.TestCase):
    def test_metadata_routes_api_by_target_but_cli_by_explicit_model(self) -> None:
        import importlib.util
        module_path = ROOT / 'qsleep' / 'bin' / 'clm_qtask_metadata.py'
        spec = importlib.util.spec_from_file_location('clm_qtask_metadata_test', module_path)  # type: ignore[reportArgumentType]
        assert spec is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)  # type: ignore[reportOptionalMemberAccess]
        api_headers = module._model_request('deepseek-v4-flash', 'api')
        self.assertEqual(api_headers['X-QGen-Target'], 'qnight')
        self.assertNotIn('X-QGen-Model', api_headers)
        cli_headers = module._model_request('laguna-s-2.1-free', 'cli')
        self.assertEqual(cli_headers['X-QGen-Model'], 'laguna-s-2.1-free')

    def test_apply_result_parser_fails_loud(self) -> None:
        good = qnight._parse_apply_result(json.dumps({'ok': True, 'failed': 0, 'rejected': 2}))
        self.assertEqual(good['rejected'], 2)
        with self.assertRaises(RuntimeError):
            qnight._parse_apply_result(json.dumps({'ok': False, 'failed': 1}))
        with self.assertRaises(RuntimeError):
            qnight._parse_apply_result('not-json')
    def test_rerank_refuses_the_cloud_route_before_dispatch(self) -> None:
        """Pipeline rerank rejects the cloud route before HTTP dispatch."""
        import importlib.util
        # rank_qwen lives in clm_qtask_rerank; this body was copied from the metadata
        # test above without its module_path, so it died on NameError and never ran.
        module_path = QNIGHT_BIN / 'clm_qtask_rerank.py'
        spec = importlib.util.spec_from_file_location('clm_qtask_rerank_test', module_path)  # type: ignore[reportArgumentType]
        assert spec is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)  # type: ignore[reportOptionalMemberAccess]
        with mock.patch("urllib.request.urlopen") as request:
            with self.assertRaisesRegex(RuntimeError, "CLOUD_NOT_ALLOWED_FOR_PIPELINE"):
                module.rank_qwen("http://127.0.0.1:8090/v1/chat/completions",
                                 "query", [(7, "fragment", "Z1", "")])
            request.assert_not_called()


class QSleepRoutingAndSchedulerTests(unittest.TestCase):
    def test_qsleep_backend_migrates_from_qnight_and_qgen_once(self) -> None:
        """The route guard and model lookup must consult the same ledger."""
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp)
            cloud = json.dumps({"backend": "api", "model": "cloud-model"})
            (ledger / "qnight_backend.json").write_text(cloud, encoding="utf-8")
            with mock.patch.object(qnight, "LEDGER", ledger):
                with mock.patch.object(qnight, "_resolve_local_model_provenance") as provenance:
                    with self.assertRaisesRegex(RuntimeError, "CLOUD_NOT_ALLOWED_FOR_PIPELINE"):
                        qnight._resolve_distill_env({"KEEP": "1"})
                    provenance.assert_not_called()
                self.assertEqual((ledger / "qnight_backend.json").read_text(encoding="utf-8"), cloud)
                self.assertFalse((ledger / "qsleep_backend.json").exists())

                (ledger / "qnight_backend.json").write_text('{"backend":"local"}', encoding="utf-8")
                local = {"model": "fixture-local-model", "provider_id": "local-llamacpp",
                         "endpoint": "http://127.0.0.1:8088/v1"}
                with mock.patch.object(qnight, "_resolve_local_model_provenance", return_value=local):
                    env, backend, model = qnight._resolve_distill_env({"KEEP": "1"})
                self.assertEqual((backend, model), ("local", "fixture-local-model"))
                self.assertEqual(env["KEEP"], "1")
                self.assertEqual(env["QSLEEP_MODEL_URL"], "http://127.0.0.1:8088/v1/chat/completions")
                self.assertEqual(env["QSLEEP_DISTILL_BACKEND"], "local")
                self.assertEqual(env["QSLEEP_AUDIT_MODEL"], model)
                persisted = json.loads((ledger / "qsleep_backend.json").read_text(encoding="utf-8"))
                self.assertEqual(persisted["backend"], "local")
                self.assertEqual(persisted["model"], model)

    def test_zone_fair_scheduler_targets_undistilled_file_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "librarian.db"
            con = sqlite3.connect(db)
            con.executescript(
                """
                CREATE TABLE raw_turns(
                    id INTEGER PRIMARY KEY, zone TEXT, source_type TEXT, deleted_at TEXT
                );
                CREATE TABLE distilled_points(
                    id INTEGER PRIMARY KEY, raw_turn_id INTEGER, deleted_at TEXT
                );
                """
            )
            con.executemany(
                "INSERT INTO raw_turns(id, zone, source_type, deleted_at) VALUES(?,?,?,NULL)",
                [(idx, "Z1", "chat") for idx in range(1, 7)]
                + [(10, "Z4", "file"), (11, "Z4", "file")]
                + [(20, "Z2", "file"), (21, "Z2", "file")],
            )
            con.execute("INSERT INTO distilled_points(id, raw_turn_id, deleted_at) VALUES(1,2,NULL)")
            con.execute("INSERT INTO distilled_points(id, raw_turn_id, deleted_at) VALUES(2,11,'gone')")
            con.commit()
            con.close()

            plan = qnight._select_qsleep_groups(
                str(db), processed_raw=set(), deferred_raw=set(),
                max_groups=2, group_size=2, zone_quota="*=1",
            )

            self.assertEqual([group["zone"] for group in plan["groups"]], ["Z1", "Z4"])
            self.assertEqual(plan["groups"][0]["raw_ids"], [1, 3])
            self.assertEqual(plan["groups"][1]["raw_ids"], [10, 11])
            self.assertEqual(plan["eligible_by_zone"]["Z4"], 2)
            self.assertNotIn(2, [rid for group in plan["groups"] for rid in group["raw_ids"]])



class HermesStdoutRecoveryTests(unittest.TestCase):
    @staticmethod
    def _validator(data: dict):
        ok = isinstance(data.get("value"), int)
        return ok, ([] if ok else ["value must be int"])

    def test_recovers_fenced_json_and_writes_atomically(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "candidate.v001.json"
            proc = subprocess.CompletedProcess(
                ["hermes"], 0, 'preface\n\x60\x60\x60json\n{"value": 7}\n\x60\x60\x60\n', ""
            )
            result = loop._load_or_recover_hermes_output(
                proc, output, "qremer", self._validator
            )
            self.assertEqual(result, {"value": 7})
            self.assertEqual(json.loads(output.read_text(encoding="utf-8")), {"value": 7})
            self.assertEqual(list(output.parent.glob(".*.tmp")), [])

    def test_valid_file_output_remains_compatible_and_wins_over_stdout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "candidate.v001.json"
            output.write_text('{"value": 1}', encoding="utf-8")
            proc = subprocess.CompletedProcess(["hermes"], 0, '{"value": 2}', "")
            result = loop._load_or_recover_hermes_output(
                proc, output, "qremer", self._validator
            )
            self.assertEqual(result, {"value": 1})

    def test_invalid_stdout_fails_before_persisting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "candidate.v001.json"
            proc = subprocess.CompletedProcess(["hermes"], 0, '{"value": "bad"}', "")
            with self.assertRaisesRegex(RuntimeError, "json_corrupt"):
                loop._load_or_recover_hermes_output(
                    proc, output, "qremer", self._validator
                )
            self.assertFalse(output.exists())

    def test_step_qremer_recovers_stdout_and_stamps_cluster_id(self) -> None:
        candidate = {
            "findings": [
                {
                    "source_ids": ["raw-1"],
                    "subject": "subject",
                    "point": "point",
                    "point_type": "extractive",
                    "confidence": 1.0,
                    "evidence_snippet": "evidence",
                }
            ],
            "version": "v001",
            "cluster_id": "model-echo",
            "generated_at": "2026-07-16T00:00:00Z",
        }
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            run_dir = base / "runs" / "run-1"
            skill_dir = base / "skills"
            run_dir.mkdir(parents=True)
            skill_dir.mkdir()
            raw_path = run_dir / "raw_packet.json"
            raw_path.write_text("{}", encoding="utf-8")
            (run_dir / "machine_report.json").write_text(
                json.dumps({"raw_ids": ["raw-1"]}), encoding="utf-8"
            )
            (skill_dir / "qremer.skill.md").write_text("Return JSON.", encoding="utf-8")
            fenced = "model log\n\x60\x60\x60json\n" + json.dumps(candidate) + "\n\x60\x60\x60"
            proc = subprocess.CompletedProcess(["hermes"], 0, fenced, "")
            with mock.patch.object(loop, "_run_hermes", return_value=proc):
                output = loop.step_qremer(
                    run_dir, raw_path, skill_dir, "cluster-deterministic"
                )
            persisted = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(persisted["cluster_id"], "cluster-deterministic")
            self.assertEqual(list(run_dir.glob(".*.tmp")), [])


if __name__ == "__main__":
    unittest.main()
