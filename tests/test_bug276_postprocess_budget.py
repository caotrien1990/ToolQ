# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""BUG-C: retrieval budget preserves safe hits before optional postprocessing."""
import ast
import importlib.util
from pathlib import Path
import sys
import time
import pytest
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_lib import retrieval_deadline as wall
from clm_lib import retrieval_post_budget as post

@pytest.fixture
def rr(monkeypatch):
    spec = importlib.util.spec_from_file_location("bugc_routes", ROOT / "bin/clm_lib/routes_read.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # WHY: this isolated core test has no API process; bind only the scope policy.
    monkeypatch.setattr(module, "filter_hits_by_zone", lambda c, h, z, s: h, raising=False)
    monkeypatch.setattr(wall, "budget_seconds", lambda: 12.0)
    monkeypatch.setattr(wall, "_WORKER_DEADLINE", None)
    for name in ("schema_hint_fast_path", "fts_query", "vector_query", "sparse_query"):
        monkeypatch.setattr(module, name, lambda *a: [], raising=False)
    return module

@pytest.mark.parametrize("channel", ["schema", "fts", "hash_vector", "semantic", "sparse"])
def test_each_channel_cuts_optional_python_postprocess(rr, monkeypatch, channel):
    calls, expired = [], [False]
    monkeypatch.setattr(post, "budget_left", lambda start: 0.49 if expired[0] else 12.0)
    monkeypatch.setattr(rr, "_env_flag", lambda name, default=False: name == "CLM_SPARSE")
    def run(conn, left, stage, fn, *args, **kwargs):
        calls.append(stage)
        if stage.endswith("." + channel):
            expired[0] = True
        hits = [{"id": 7, "snippet": "retained"}]
        return ((hits, None) if stage.endswith((".semantic", ".sparse")) else hits), None
    monkeypatch.setattr(rr, "run_channel_bounded", run)
    trace = {}
    result = rr._hybrid_retrieve(object(), "fixture", 5, [], None, 10, trace)
    assert result[0]["id"] == 7
    assert calls[-1] == "raw." + channel
    assert trace["deadline_events"][-1]["stage"] == "raw." + channel + ".post"

def test_partial_candidates_never_bypass_policy():
    hits = [[{"id": 7}]]
    assert post.partial_hits(hits, 5, zones=["private"]) == []
    assert post.partial_hits(hits, 5, class_filter=True) == []
    assert post.partial_hits(hits + hits, 5) == [{"id": 7}]

def test_python_after_sqlite_interrupt_respects_owned_wall(tmp_path):
    fixture = tmp_path / "python_after_fetch.py"
    fixture.write_text("\n".join([
        "import sqlite3, time",
        "from clm_lib.retrieval_deadline import checkpoint",
        "def handle_query(body):",
        " c=sqlite3.connect(\":memory:\")",
        " rows=c.execute(\"SELECT 7\").fetchall()",
        " checkpoint(\"raw.fts\", {}, [{\"id\":rows[0][0]}])",
        " c.interrupt()",
        " checkpoint(\"raw.semantic\", {})",
        " until=time.monotonic()+4",
        " while time.monotonic()<until: pass",
        " return {\"ok\":True}",
    ]))
    started = time.monotonic()
    result = wall.execute_route(fixture, "handle_query", {}, 2.0)
    elapsed = time.monotonic() - started
    print("BUGC_WALL", {"budget": 2.0, "slack": 0.35, "wall": elapsed})
    assert elapsed <= 2.35
    assert result["hits"] == [{"id": 7}]
    assert result["reason"] == "deadline_exceeded"
    assert result["retrieval_trace"]["worker_reaped"]

def test_finalize_and_public_postprocessing_have_budget_guards():
    tree = ast.parse((ROOT / "bin/clm_lib/routes_read.py").read_text(encoding="utf-8-sig"))
    funcs = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    def guarded_stages(node, name):
        return {arg.value for call in ast.walk(node) if isinstance(call, ast.Call)
                and isinstance(call.func, ast.Name) and call.func.id == name
                for arg in call.args if isinstance(arg, ast.Constant) and isinstance(arg.value, str)}
    assert "finalize" in guarded_stages(funcs["_hybrid_retrieve"], "_post_exhausted")
    for name in ("handle_query", "handle_pre_search"):
        assert {"enrich", "graph_presearch"} <= guarded_stages(funcs[name], "exhausted")