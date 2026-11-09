"""WHY: runtime clocks must not jump with UTC; model-server imports/GPU are not needed."""
import ast
import threading
from pathlib import Path
from typing import Any

import pytest

from test_p26_runtime_clocks import Clock

ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ONLY = [["bin/mode_manager.py","kill_llama_checked"],["bin/mode_manager.py","set_mode"],["qsleep/bin/bge_m3_sparse_index.py","main"],["qsleep/bin/bge_m3_sparse_index_v2.py","main"],["qsleep/bin/bge_m3_sparse_recall.py","main"],["qsleep/bin/bge_m3_sparse_server.py","load"],["qsleep/bin/bge_m3_sparse_server.py","do_POST"],["qsleep/bin/bge_reranker_server.py","load_model"],["qsleep/bin/bge_reranker_server.py","do_POST"],["qsleep/bin/bge_reranker_server.py","_stats_snapshot"],["qsleep/bin/kimi_run_qsleep_only.py","main"],["qsleep/controller/qwake.py","teardown_model_server"],["bin/clm_guardrail_pipeline_e2e.py","run_child"]]


@pytest.mark.parametrize("relative,scope", RUNTIME_ONLY)
def test_runtime_scope_has_no_wall_clock_source(relative, scope):
    tree = ast.parse((ROOT / relative).read_text(encoding="utf-8-sig"))
    nodes = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == scope]
    assert len(nodes) == 1
    wall = [n.lineno for n in ast.walk(nodes[0]) if isinstance(n, ast.Call)
            and ast.unparse(n.func) in {"time.time", "datetime.now", "datetime.utcnow"}]
    assert wall == [], f"{relative}:{scope}: UTC source in runtime-only scope: {wall}"


@pytest.mark.parametrize("wall_jump", [-100_000.0, 100_000.0])
def test_reranker_stats_duration_is_monotonic_with_epoch_stamps(wall_jump):
    clock = Clock()
    source = ROOT / "qsleep/bin/bge_reranker_server.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    wanted = {"_stats", "_stats_lock", "_stats_started_mono"}
    nodes: list[ast.stmt] = [n for n in tree.body if
             isinstance(n, ast.FunctionDef) and n.name in {"_stats_snapshot", "_record_rerank_stats"}
             or isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in wanted for t in n.targets)]
    ns: dict[str, Any] = {"time": clock, "threading": threading, "Any": Any, "MODEL_ID": "fixture"}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec"), ns)
    clock.mono += 7
    clock.wall += wall_jump
    ns["_record_rerank_stats"](3, 125.0, False)
    snapshot = ns["_stats_snapshot"]()
    assert snapshot["uptime_s"] == 7
    assert snapshot["started_at"] == 1_000_000
    assert snapshot["last_at"] == clock.wall
    assert snapshot["avg_latency_ms"] == 125


def test_e2e_child_duration_ignores_utc_jump():
    from types import SimpleNamespace
    clock = Clock()
    class BadWall:
        calls = 0
        @classmethod
        def now(cls, _):
            from datetime import datetime, timezone
            cls.calls += 1
            return datetime.fromtimestamp(1_000_000 - cls.calls * 1000, timezone.utc)
    def run(*args, **kwargs):
        clock.mono += 1.25
        return SimpleNamespace(returncode=0, stdout="", stderr="")
    source = ROOT / "bin/clm_guardrail_pipeline_e2e.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "run_child")
    ns: dict[str, Any] = {"time": clock, "datetime": BadWall, "timezone": SimpleNamespace(utc=None),
                          "subprocess": SimpleNamespace(run=run), "Any": Any}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), ns)
    assert ns["run_child"]("fixture", ["fake"])["duration_s"] == 1.25
