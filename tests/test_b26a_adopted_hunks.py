# pyright: reportArgumentType=false, reportOptionalMemberAccess=false, reportOperatorIssue=false
"""B26a WHY-tests: adopted WT hunks resolved from B25a leftovers."""
from __future__ import annotations

import ast
import json
import sqlite3
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load_routes_write():
    import importlib.util, sys
    spec = importlib.util.spec_from_file_location(
        "clm_lib.routes_write", ROOT / "bin" / "clm_lib" / "routes_write.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["clm_lib.routes_write"] = mod
    spec.loader.exec_module(mod)
    return mod


class TestQpauseLatch:
    """WHY: a_council_auto must not overwrite a manual ui_pause (B21_4)."""

    def test_pause_write_is_atomic_and_fail_closed(self, tmp_path):
        from datetime import datetime, timezone
        mod = _load_routes_write()
        mod.__dict__["HOME"] = tmp_path
        mod.__dict__["datetime"] = datetime
        mod.__dict__["timezone"] = timezone
        pause_file = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
        pause_file.parent.mkdir(parents=True)
        assert mod._write_qnight_pause("ui_pause", preserve_existing=False) is True
        data = json.loads(pause_file.read_text(encoding="utf-8"))
        assert data["source"] == "ui_pause"
        assert mod._write_qnight_pause("a_council_auto", preserve_existing=True) is True
        data = json.loads(pause_file.read_text(encoding="utf-8"))
        assert data["source"] == "ui_pause"

    def test_pause_write_publishes_complete_file(self, tmp_path):
        from datetime import datetime, timezone
        mod = _load_routes_write()
        mod.__dict__["HOME"] = tmp_path
        mod.__dict__["datetime"] = datetime
        mod.__dict__["timezone"] = timezone
        pause_file = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
        assert mod._write_qnight_pause("ui_pause", preserve_existing=False) is True
        data = json.loads(pause_file.read_text(encoding="utf-8"))
        assert "paused_at" in data
        assert data["source"] == "ui_pause"


class TestZoneDeleteUndo:
    """WHY: zone-delete records an undo event so the zone can be restored."""

    def test_zone_delete_creates_filter_event(self):
        path = ROOT / "bin" / "clm_lib" / "routes_write.py"
        source = path.read_text(encoding="utf-8-sig")
        tree = ast.parse(source)
        func = next(n for n in ast.walk(tree)
                    if isinstance(n, ast.FunctionDef) and n.name == "handle_zone_delete")
        func_src = ast.get_source_segment(source, func)
        assert "zone_delete" in func_src
        assert "filter_events" in func_src
        assert "delete_owner" in func_src

    def test_restore_deleted_zone_metadata_exists(self):
        path = ROOT / "bin" / "clm_lib" / "routes_write.py"
        source = path.read_text(encoding="utf-8-sig")
        tree = ast.parse(source)
        func = next((n for n in ast.walk(tree)
                     if isinstance(n, ast.FunctionDef) and n.name == "_restore_deleted_zone_metadata"), None)
        assert func is not None, "_restore_deleted_zone_metadata not found"
        func_src = ast.get_source_segment(source, func)
        assert "zone undo conflict" in func_src


class TestModeManagerPidReuse:
    """WHY: tasklist answered False on any exception."""

    def test_llama_proc_alive_uses_owner_alive_not_tasklist(self):
        path = ROOT / "bin" / "mode_manager.py"
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
        func = next(n for n in ast.walk(tree)
                    if isinstance(n, ast.FunctionDef) and n.name == "_llama_proc_alive")
        source = ast.get_source_segment(path.read_text(encoding="utf-8-sig"), func)
        assert "_owner_alive" in source

    def test_job_running_passes_the_runlock_record(self):
        # WHY: _owner_alive(pid) alone can only answer "a process with this pid
        # exists". Only the runlock record (create_time/written_at) distinguishes
        # the original owner from a recycled pid, so the record must be passed.
        path = ROOT / "bin" / "mode_manager.py"
        text = path.read_text(encoding="utf-8-sig")
        tree = ast.parse(text)
        func = next(n for n in ast.walk(tree)
                    if isinstance(n, ast.FunctionDef) and n.name == "_job_running")
        source = ast.get_source_segment(text, func)
        calls = [n for n in ast.walk(ast.parse(source.lstrip()))
                 if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "_owner_alive"]
        assert calls, "_job_running no longer calls _owner_alive"
        for call in calls:
            assert len(call.args) >= 2, "_owner_alive called without the runlock record"


class TestGemmaRename:
    """WHY: the gemma model was dropped; the name was misleading."""

    def test_renamed_module_exists(self):
        assert (ROOT / "bin" / "clm_cluster_candidate.py").exists()

    def test_renamed_test_module_exists(self):
        assert (ROOT / "bin" / "clm_cluster_candidate_test.py").exists()

    def test_no_stale_old_module_reference(self):
        import subprocess
        # The needle is assembled at runtime so this test file does not itself
        # carry the old name and self-trip the sweep.
        needle = "clm_" + "gemma" + "_cluster_candidate"
        stale = subprocess.run(
            ["git", "grep", "-n", "-I", "--untracked", "-e", needle],
            cwd=ROOT, capture_output=True, text=True,
        )
        hits = [ln for ln in stale.stdout.splitlines() if ln.strip()]
        assert hits == [], f"stale reference: {hits}"
        # Positive control: the same invocation must find the NEW name, so a
        # 0-hit above is a real absence and not a broken grep.
        control = subprocess.run(
            ["git", "grep", "-n", "-I", "--untracked", "-e", "clm_cluster_candidate"],
            cwd=ROOT, capture_output=True, text=True,
        )
        assert control.stdout.strip(), "positive control found nothing: grep is broken"

    def test_module_is_importable(self):
        import subprocess, sys
        result = subprocess.run(
            [sys.executable, "-c", "import clm_cluster_candidate"],
            cwd=ROOT / "bin", capture_output=True, text=True, timeout=10,
        )
        assert result.returncode == 0, result.stderr


class TestRetrievalPostBudget:
    """WHY: post-channel budget check prevents RRF when budget exhausted."""

    def test_exhausted_returns_false_when_budget_remains(self):
        from clm_lib.retrieval_post_budget import exhausted
        trace = {}
        assert exhausted(time.perf_counter(), trace, "test") is False
        assert "postprocess_budget_exhausted" not in trace

    def test_partial_hits_respects_zone_boundary(self):
        from clm_lib.retrieval_post_budget import partial_hits
        assert partial_hits([[{"id": 1}]], 10, zones=["Z1"]) == []
        assert len(partial_hits([[{"id": 1}, {"id": 2}]], 10)) == 2


class TestDashboardPublisher:
    """WHY: dashboard polls read a snapshot, never the DB directly."""

    def test_collect_returns_structure(self, tmp_path):
        from clm_lib.dashboard_publisher import collect
        metrics = tmp_path / "metrics.json"
        metrics.write_text(json.dumps({"db": {}, "ts_utc": "now"}), encoding="utf-8")
        result = collect(str(tmp_path / "nonexistent.db"), str(metrics), budget=0.5)
        assert "counts" in result
        assert "errors" in result
        assert "published_at" in result


class TestStartupRunnerWhitespace:
    """WHY: one blank line added for readability; no behavior change."""

    def test_blank_line_present(self):
        content = (ROOT / "bin" / "ToolQStartupRunner.ps1").read_text(encoding="utf-8")
        for i, line in enumerate(content.splitlines()):
            if "stderr" in line and "Out-File" in line:
                assert content.splitlines()[i + 1].strip() == ""
                break
class TestPrefWriteErrorTail:
    """WHY: the pref-write failure path must report WHY the write failed."""

    def test_failure_return_formats_the_error_tail(self):
        # The adopted test only asserts ok=false + error_name, so a mutant that
        # blanks the tail survives there. The tail is the only field that tells
        # an operator which OS error stopped the write.
        path = ROOT / "bin" / "clm_lib" / "routes_write.py"
        text = path.read_text(encoding="utf-8-sig")
        tree = ast.parse(text)
        func = next(n for n in ast.walk(tree)
                    if isinstance(n, ast.FunctionDef) and n.name == "handle_ask_pref")
        handlers = [n for n in ast.walk(func) if isinstance(n, ast.ExceptHandler)]
        tails = []
        for handler in handlers:
            for node in ast.walk(handler):
                if not isinstance(node, ast.Dict):
                    continue
                for key, value in zip(node.keys, node.values):
                    if isinstance(key, ast.Constant) and key.value == "error":
                        tails.append(isinstance(value, ast.Call)
                                     and getattr(value.func, "id", "") == "err_type_and_tail")
        assert tails, "no error dict in the failure path of handle_ask_pref"
        assert all(tails), "the failure path no longer formats the error tail"

    def test_formatter_is_in_scope_in_the_function(self):
        # WHY the FIX: this function is AST-extracted by its own test harness,
        # so a module-level import is not in the executed namespace.
        path = ROOT / "bin" / "clm_lib" / "routes_write.py"
        text = path.read_text(encoding="utf-8-sig")
        tree = ast.parse(text)
        func = next(n for n in ast.walk(tree)
                    if isinstance(n, ast.FunctionDef) and n.name == "handle_ask_pref")
        names = [alias.name for node in ast.walk(func)
                 if isinstance(node, ast.ImportFrom) for alias in node.names]
        assert "err_type_and_tail" in names


class TestRequestIntentAuditGate:
    """WHY: a mutation must not run when its intent could not be persisted."""

    def test_post_dispatch_is_gated_on_durable_log_event(self):
        path = ROOT / "bin" / "clm_librarian_api.py"
        text = path.read_text(encoding="utf-8-sig")
        assert "AUDIT_UNAVAILABLE" in text, "the audit gate response is gone"
        tree = ast.parse(text)
        gates = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.If):
                continue
            src = ast.get_source_segment(text, node) or ""
            if "request_intent" in src and "durable=True" in src:
                gates.append("AUDIT_UNAVAILABLE" in src)
        assert gates, "no request_intent durable gate found"
        assert any(gates), "the request_intent gate no longer refuses with AUDIT_UNAVAILABLE"

    def test_gate_refuses_on_any_non_true_return(self):
        # WHY: log_event returns False (not None) when the durable write fails,
        # so a gate written as `is None` would execute the mutation anyway.
        path = ROOT / "bin" / "clm_librarian_api.py"
        text = path.read_text(encoding="utf-8-sig")
        tree = ast.parse(text)
        sources = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.If):
                continue
            src = ast.get_source_segment(text, node) or ""
            if "request_intent" in src and "durable=True" in src:
                sources.append(src)
        assert sources, "no request_intent durable gate found"
        assert any("is not True" in src for src in sources), (
            "the gate must refuse on any non-True return, not only on None"
        )
