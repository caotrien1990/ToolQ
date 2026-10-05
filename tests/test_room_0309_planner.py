"""Malformed retrieval boundaries must retain evidence and expose failures."""
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_lib import ask_planner as ap


def run(pre, body=None, **kw):
    return ap.run_planned_retrieval("question", body or {}, handle_pre_search=pre,
        planner_text=json.dumps({"queries": ["q"], "zones": ["Z5"], **kw.pop("plan", {})}), **kw)


@pytest.mark.parametrize("value", ["false", "False", "0", "no", "off", [], {}, 2])
def test_graph_flag_does_not_accept_truthiness(value):
    assert ap.validate_plan({"queries": ["q"], "use_graph": value}, "q")["use_graph"] is False


@pytest.mark.parametrize("value", [True, 1, "true", "yes", "1"])
def test_graph_flag_accepts_explicit_true(value):
    assert ap.validate_plan({"queries": ["q"], "use_graph": value}, "q")["use_graph"] is True


@pytest.mark.parametrize("value", [float("inf"), float("-inf"), True])
def test_invalid_top_k_uses_default(value):
    assert ap._clamp_top_k(value) == ap.ASK_TOP_K_DEFAULT
    out = run(lambda _: {"ok": True, "hits": []}, {"top_k": value})
    assert out["plan"]["top_k"] == 16


@pytest.mark.parametrize("value", [0, False, {}, None])
def test_falsey_zone_type_is_rejected(value):
    seen = []
    out = run(lambda b: seen.append(b), {"zones": value})
    assert out["ok"] is False
    assert out["pre"]["error_name"] == "BAD_ZONE_TYPE"
    assert seen == []


def test_explicit_all_zones_overrides_planner():
    seen = []
    out = run(lambda b: seen.append(b) or {"ok": True, "hits": []}, {"zones": []})
    assert out["plan"]["zones"] == []
    assert all("zones" not in b for b in seen)


def test_query_objects_are_not_searched_as_python_repr():
    plan = ap.validate_plan({"queries": [{"private": "value"}, False, 9]}, "original")
    assert plan["queries"] == ["original"]


@pytest.mark.parametrize("value", [None, [], "oops", 9, {"ok": True, "hits": 7}, {"ok": True, "hits": [None]}])
def test_all_malformed_pre_responses_fail_loud(value):
    out = run(lambda _: value)
    assert out["ok"] is False
    assert out["pre"]["error_name"] == "QUERY_RESPONSE_INVALID"
    assert out["pre"]["query_errors"]


def test_malformed_query_does_not_lose_valid_other_query():
    out = run(lambda b: {"ok": True, "hits": [{"id": 1, "point": "evidence"}]}
              if b["query"] == "keep" else {"ok": True, "hits": 9},
              plan={"queries": ["keep", "bad"]})
    assert out["ok"] is True
    assert out["hits"][0]["id"] == 1
    assert out["pre"]["query_errors"]


def test_nonfinite_score_cannot_dominate_valid_evidence():
    result = ap.merge_hit_lists([[{"id": 1, "score": float("inf")}, {"id": 2, "score": .5}]], 8)
    assert [h["id"] for h in result] == [2, 1]


def test_shared_point_prefix_cannot_collapse_distinct_facts():
    prefix = "a" * 100
    hits = [{"source_ref": "same", "point": prefix + ending} for ending in ("one", "two")]
    assert len(ap.merge_hit_lists([hits], 8)) == 2


def test_context_skips_malformed_entries_without_breaking_citations():
    lines, sources = ap.build_ask_context([None, {"id": 1, "point": "fact"}],
                                          [None, {"name": "fn"}])
    assert lines[0].startswith("[1]")
    assert sources[0]["chunk_id"] == 1
    assert sources[1]["n"] == "G1"


def test_graph_malformed_members_do_not_crash_good_chunk_context():
    out = run(lambda _: {"ok": True, "hits": [{"id": 1, "point": "fact"}]},
              plan={"use_graph": True},
              graph_presearch=lambda *_: {"graph_status": "ok", "graph_hits": [None, {"name": "fn"}]})
    assert out["ok"]
    assert len(out["sources"]) == 2
    assert out["graph_hits"] == [{"name": "fn"}]


def test_malformed_trace_does_not_crash_successful_fallback():
    out = run(lambda b: {"ok": True, "hits": [{"id": 1, "point": "fact"}]} if b.get("fts_only")
              else {"ok": True, "hits": [], "retrieval_trace": 9})
    assert out["ok"] and out["fallback_used"]
    assert out["pre"]["retrieval_trace"]["mode"] == "fts_fallback"
