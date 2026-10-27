"""Exercise the actual hybrid core inside the public route process boundary."""
import importlib.util
import os
from pathlib import Path
import sys
import time

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_lib import retrieval_deadline as wall

from tests.helpers.route_deadline_setup import SETUP


@pytest.fixture
def configured(monkeypatch,tmp_path):
    monkeypatch.setenv("CLM_QUERY_DEADLINE_MS","2000")
    monkeypatch.setenv("CLM_QUERY_EXPAND","1")
    monkeypatch.setenv("CLM_SPARSE","1")
    monkeypatch.setenv("CLM_RERANK_DISABLED","1")
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED","0")
    def make(rel,name, *, block_vector=False):
        path=tmp_path/name
        # Isolate hard-wall reaping from quality allocation (covered in A3).
        # The skip case gets a 1s slice, below semantic's 1.15s admission floor.
        setup = SETUP + """
from clm_lib import retrieval_deadline as deadline_policy
deadline_policy.split_budget = lambda total: {
 "total_s":total, "retrieval_s":SLICE, "rerank_s":0., "assembly_s":0.}
""".replace("SLICE", "total" if block_vector else "min(1., total)")
        if block_vector:
            # WHY: semantic can skip under 6s; an always-admitted channel
            # still proves arbitrary Python work is reaped at the hard wall.
            setup = setup.replace("rr._semantic_hits=semantic", """rr._semantic_hits=semantic
 def slow_vector(*args):
  time.sleep(body.get("delay",0))
  return []
 rr.vector_query=slow_vector""")
        path.write_text("ROUTES="+repr(str(ROOT/rel))+"\n"+setup)
        return path
    return make


def test_old_shared_repro_is_unbounded(configured):
    """The old repro now enters a bounded public handler after deployment."""
    for rel in ["bin/clm_lib/routes_read.py", "tests/fixtures/fix277_routes_read.py"]:
        path=ROOT/rel
        spec=importlib.util.spec_from_file_location("public_wall_probe",path)
        assert spec is not None and spec.loader is not None
        mod=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        assert hasattr(mod.handle_query, "__wrapped__")
        assert hasattr(mod.handle_pre_search, "__wrapped__")


@pytest.mark.parametrize("rel", ["bin/clm_lib/routes_read.py", "tests/fixtures/fix277_routes_read.py"])
@pytest.mark.parametrize("delay",[2.4,4.0])
def test_candidate_hybrid_stops_on_process_wall(configured,delay,rel):
    path=configured(rel,"candidate.py", block_vector=True)
    start=time.monotonic()
    result=wall.execute_route(path,"handle_query",{"delay":delay},2.0)
    elapsed=time.monotonic()-start
    print("CANDIDATE_ELAPSED",delay,elapsed,result["events"])
    assert elapsed<=2.35
    assert result["reason"]=="deadline_exceeded"
    assert result["hits"][0]["id"]==7
    assert result["retrieval_trace"]["worker_reaped"]
    assert all(e.get("event") for e in result["events"])


def test_candidate_policy_filter_does_not_leak_unfiltered_checkpoint(configured,monkeypatch):
    path=configured("tests/fixtures/fix277_routes_read.py","policy.py")
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED","1")
    result=wall.execute_route(path,"handle_query",{"delay":4},2)
    assert result["reason"]=="deadline_exceeded"
    assert result["hits"]==[]


def test_tight_budget_skips_semantic_without_claiming_request_timeout(configured):
    """WHY: skipping optional work is success; the hard wall remains a separate guard."""
    path = configured("bin/clm_lib/routes_read.py", "skip_semantic.py")
    started = time.monotonic()
    result = wall.execute_route(path, "handle_query", {"delay": 4}, 2.0)
    assert time.monotonic() - started <= 2.35
    assert result["ok"] is True
    assert result.get("reason") != "deadline_exceeded"
    assert result["hits"][0]["id"] == 7
    assert any(e.get("event") == "budget_skipped_semantic"
               for e in result["retrieval_trace"]["deadline_events"])
