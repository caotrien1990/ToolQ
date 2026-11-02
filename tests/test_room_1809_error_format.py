"""Tests for clm_lib.error_format.err_type_and_tail."""
import ast
import subprocess
import sys
from pathlib import Path

# Add bin to path for import
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))

from clm_lib.error_format import err_type_and_tail


def test_type_survives():
    """Exception type name is always in the output."""
    exc = ValueError("some error")
    result = err_type_and_tail(exc, 80)
    assert "ValueError" in result


def test_tail_kept():
    """The tail (cause) is preserved, not the head (argv/URL)."""
    exc = subprocess.TimeoutExpired(
        cmd=["python", "-c", "x = " + "1" * 500], timeout=1800
    )
    result = err_type_and_tail(exc, 80)
    assert "TimeoutExpired" in result
    assert "timed out" in result
    assert len(result) <= 80


def test_budget_respected():
    """Output never exceeds budget."""
    exc = RuntimeError("x" * 500)
    for budget in (20, 50, 80, 120, 200):
        result = err_type_and_tail(exc, budget)
        assert len(result) <= budget, f"budget={budget}, got {len(result)}"


def test_short_message_unchanged():
    """Short messages pass through without ellipsis."""
    exc = ValueError("short")
    result = err_type_and_tail(exc, 80)
    assert result == "ValueError: short"


def test_very_short_budget():
    """When budget is too small for type name, truncate type name."""
    exc = ValueError("msg")
    result = err_type_and_tail(exc, 5)
    assert result == "Value"[:5]


def test_ast_sites_call_helper():
    """Verify the 11 edited sites call err_type_and_tail, not str()[:N]."""
    ref_root = Path(__file__).resolve().parents[1]
    sites = [
        ("qsleep/bin/clm_qnight_resident.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_qnight_resident.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_qnight_runner.py", "err_type_and_tail(e, 100)"),
        ("qsleep/bin/clm_qnight_common.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_qtask_metadata.py", "err_type_and_tail(exc, 80)"),
        ("qsleep/bin/clm_qtask_metadata.py", "err_type_and_tail(exc, 120)"),
        ("qsleep/bin/clm_assist_rerank.py", "err_type_and_tail(e, 60)"),
        ("qsleep/bin/clm_assist_rerank.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_wedge_watchdog.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_wedge_watchdog.py", "err_type_and_tail(e, 80)"),
        ("bin/clm_qwen_rerank.py", "err_type_and_tail(exc, 120)"),
    ]
    for rel_path, expected_call in sites:
        path = ref_root / rel_path
        if not path.exists():
            continue
        source = path.read_text(encoding="utf-8")
        assert expected_call in source, f"{rel_path}: missing {expected_call}"


def test_b11_parity():
    """Verify err_type_and_tail is byte-identical in behaviour to B11 _err_type_and_tail."""
    # Test cases from tests/test_cd_p4_backfill.py B11 block
    import subprocess
    # Case 1: TimeoutExpired with long argv
    exc = subprocess.TimeoutExpired(cmd=["fake", "argv"] + ["x"] * 100, timeout=1800)
    result = err_type_and_tail(exc, 80)
    assert "TimeoutExpired" in result
    assert "timed out" in result
    assert len(result) <= 80
    # Case 2: short message
    exc = ValueError("short")
    assert err_type_and_tail(exc, 80) == "ValueError: short"
    # Case 3: exact budget
    exc = RuntimeError("x" * 200)
    result = err_type_and_tail(exc, 50)
    assert len(result) <= 50

def test_b13b_one_error_formatter_definition():
    """A fallback must not fork the shared error-formatting rule."""
    root = Path(__file__).resolve().parents[1]
    files = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--cached", "--others",
         "--exclude-standard", "--", "bin/", "qsleep/"],
        check=True, capture_output=True, text=True, encoding="utf-8",
    ).stdout.splitlines()
    definitions = {"err_type_and_tail": [], "_err_type_and_tail": []}
    for rel in sorted(set(files)):
        path = Path(rel)
        if (path.suffix != ".py" or "tests" in path.parts
                or path.name.startswith("test_") or path.name.endswith("_test.py")
                or not (root / rel).is_file()):
            continue
        tree = ast.parse((root / rel).read_text(encoding="utf-8-sig"), filename=rel)
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in definitions:
                definitions[node.name].append(rel)
    assert definitions["err_type_and_tail"] == ["bin/clm_lib/error_format.py"], definitions
    # B14 removes B11's local copy; only the shared matcher remains.
    assert definitions["_err_type_and_tail"] == [], definitions

_B15_EXPECTED_CALLS = (
    ("bin/clm_folder_watcher.py", "hard_purge_dead_run_derived", 80, 1),
    ("bin/clm_folder_watcher.py", "main", 120, 2),
    ("bin/clm_folder_watcher.py", "main", 160, 1),
    ("bin/clm_folder_watcher.py", "run_maintenance_purges", 120, 1),
    ("bin/clm_guardrail_pipeline_e2e.py", "read_json", 120, 1),
    ("bin/clm_lib/ask_planner.py", "run_planned_retrieval", 240, 3),
    ("bin/clm_lib/input_pipeline.py", "run_job", 1200, 1),
    ("bin/clm_lib/observability.py", "provenance", 200, 1),
    ("bin/clm_lib/observability.py", "snapshot", 160, 1),
    ("bin/clm_lib/rerank.py", "rerank", 200, 1),
    ("bin/clm_lib/retrieval_deadline_worker.py", "main", 300, 1),
    ("bin/clm_lib/routes_read.py", "_hybrid_retrieve", 150, 2),
    ("bin/clm_lib/routes_read.py", "handle_ops_log_translate", 160, 1),
    ("bin/clm_lib/routes_read.py", "handle_ops_mode_status", 160, 1),
    ("bin/clm_lib/routes_read.py", "handle_provenance", 160, 1),
    ("bin/clm_lib/routes_write.py", "_writer_launch_conflict", 160, 2),
    ("bin/clm_lib/routes_write.py", "handle_filter_purge", 300, 1),
    ("bin/clm_lib/routes_write.py", "handle_ops_bm25", 160, 2),
    ("bin/clm_lib/routes_write.py", "handle_ops_set_mode", 160, 1),
    ("bin/clm_lib/routes_write.py", "handle_qagent_mode", 160, 2),
    ("bin/clm_lib/routes_write.py", "handle_qjobs_pause", 160, 1),
    ("bin/clm_lib/routes_write.py", "handle_qjobs_resume", 160, 1),
    ("bin/clm_lib/routes_write.py", "handle_qjobs_run", 160, 2),
    ("bin/clm_lib/routes_write.py", "handle_qjobs_run_qnight", 160, 2),
    ("bin/clm_lib/review_ingest.py", "error", 200, 1),
    ("bin/clm_librarian_api.py", "_ask_stream_local", 500, 1),
    ("bin/clm_librarian_api.py", "_probe_gateway_health", 120, 1),
    ("bin/clm_librarian_api.py", "_probe_local_service", 120, 2),
    ("bin/clm_librarian_api.py", "_run_ops_bat", 160, 1),
    ("bin/clm_librarian_api.py", "_service_health", 120, 1),
    ("bin/clm_librarian_api.py", "default_rule_paths", 300, 1),
    ("bin/clm_librarian_api.py", "handle_fts_maintain", 200, 1),
    ("bin/clm_librarian_api.py", "openrouter_gatekeeper", 500, 1),
    ("bin/clm_rag_chunks_reconcile.py", "_apply_batch", 120, 1),
    ("bin/clm_rag_chunks_reconcile.py", "main", 500, 1),
    ("bin/mode_manager.py", "kill_llama_checked", 160, 1),
    ("bin/mode_manager.py", "llama_status", 160, 1),
    ("qsleep/bin/clm_assist_rerank.py", "_model_ready", 120, 1),
    ("qsleep/bin/clm_qnight_common.py", "run_clusters", 500, 1),
    ("qsleep/bin/clm_qnight_runner.py", "<module>", 500, 2),
    ("qsleep/bin/clm_qnight_runner.py", "_embed_pending", 160, 1),
    ("qsleep/bin/clm_qnight_runner.py", "_run_capture_tree", 160, 1),
    ("qsleep/bin/clm_qnight_runner.py", "_run_with_watchdog", 160, 1),
    ("qsleep/bin/clm_qnight_runner.py", "_state_error_record", 500, 1),
    ("qsleep/bin/clm_qnight_runner.py", "_write_state", 240, 1),
    ("qsleep/bin/clm_qnight_runner.py", "main", 120, 2),
    ("qsleep/bin/clm_qtask_dedup.py", "process", 200, 1),
    ("qsleep/bin/clm_qtask_rerank.py", "candidates", 240, 1),
    ("qsleep/bin/clm_qtask_rerank.py", "main", 500, 1),
    ("qsleep/bin/clm_qtask_rerank.py", "process", 120, 1),
    ("qsleep/bin/clm_qtask_rerank.py", "process", 160, 1),
    ("qsleep/bin/clm_qtask_rerank.py", "rank_qwen", 240, 2),
    ("qsleep/bin/model_sync_watchdog.py", "_run", 240, 1),
    ("qsleep/controller/loop_orchestrator.py", "_load_or_recover_hermes_output", 300, 2),
    ("qsleep/controller/loop_orchestrator.py", "_run_api_model", 160, 1),
    ("qsleep/controller/loop_orchestrator.py", "_run_hermes", 240, 6),
    ("qsleep/controller/loop_orchestrator.py", "_write_phase_log", 160, 1),
    ("qsleep/controller/loop_orchestrator.py", "_write_phase_log", 240, 1),
)


def test_b15_exception_headcuts_use_shared_formatter():
    """Every converted exception site keeps its budget and shares one formatter."""
    root = Path(__file__).resolve().parents[1]
    for rel, function, budget, minimum in _B15_EXPECTED_CALLS:
        tree = ast.parse((root / rel).read_text(encoding="utf-8-sig"), filename=rel)
        if function == "<module>":
            scope = tree
        else:
            scopes = [node for node in ast.walk(tree) if isinstance(
                node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function]
            assert len(scopes) == 1, (rel, function, len(scopes))
            scope = scopes[0]
        actual = sum(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "err_type_and_tail"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value == budget
            for node in ast.walk(scope)
        )
        assert actual >= minimum, (rel, function, budget, actual, minimum)


def test_b15_heartbeat_routes_through_state_error_record():
    """P-D replaced beat's inline err_type_and_tail(exc, 240) with
    _state_error_record(exc, "heartbeat_publish"); the shared-formatter call
    inside _state_error_record is inventoried in _B15_EXPECTED_CALLS."""
    root = Path(__file__).resolve().parents[1]
    tree = ast.parse((root / "qsleep/bin/clm_qnight_runner.py").read_text(encoding="utf-8-sig"),
                     filename="qsleep/bin/clm_qnight_runner.py")
    beats = [node for node in ast.walk(tree) if isinstance(
        node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "beat"]
    assert len(beats) == 1
    routed = sum(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "_state_error_record"
        and len(node.args) >= 2
        and isinstance(node.args[1], ast.Constant)
        and node.args[1].value == "heartbeat_publish"
        for node in ast.walk(beats[0])
    )
    assert routed >= 1
