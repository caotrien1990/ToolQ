from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib.ask_planner import (  # noqa: E402
    build_ask_context,
    extract_json_obj,
    heuristic_plan,
    merge_hit_lists,
    parse_planner_text,
    planner_prompts,
    run_planned_retrieval,
    validate_plan,
)


def test_extract_json_obj_fenced_and_noise():
    assert extract_json_obj('{"queries":["a"]}')["queries"] == ["a"]
    fenced = parse_planner_text(
        "```json\n{\"queries\":[\"qnight phases\"],\"zones\":[\"Z5\"],\"use_graph\":false,\"top_k\":16}\n```",
        "qnight gom nhung phase nao",
    )
    assert fenced is not None
    assert fenced["queries"][0] == "qnight phases"
    assert fenced["zones"] == ["Z5"]
    assert fenced["top_k"] == 16
    noisy = extract_json_obj('sure {"queries":["x"],"zones":[]} ok')
    assert noisy["queries"] == ["x"]
    assert extract_json_obj("not json") is None
    assert validate_plan(None, "q") is None


def test_validate_plan_clamps_and_filters_zones():
    plan = validate_plan(
        {"queries": ["one", "two", "three", "four"], "zones": ["z5", "Z9", "Z1", "z6"],
         "use_graph": 1, "top_k": 99, "intent": "list phases"},
        "orig",
    )
    assert plan["queries"] == ["one", "two", "three"]
    assert plan["zones"] == ["Z5", "Z1", "Z6"]
    assert plan["use_graph"] is True
    assert plan["top_k"] == 32
    empty_q = validate_plan({"queries": [], "zones": []}, "fallback q")
    assert empty_q["queries"] == ["fallback q"]


def test_heuristic_plan_qnight_expands_phases():
    plan = heuristic_plan("QNight gom nhung phase nao?")
    blob = " ".join(plan["queries"]).lower()
    assert "p1_metadata" in blob
    assert "p5_embed" in blob
    assert plan["top_k"] == 16
    assert plan["zones"] == []  # do not pin; gold may live in Z5 or Z1
    ident = heuristic_plan("where is handle_pre_search used")
    assert ident["use_graph"] is True
    assert "handle_pre_search" in ident["queries"]


def test_merge_hit_lists_dedup_keeps_higher_score():
    a = {"id": 1, "score": 0.2, "point": "old"}
    b = {"id": 1, "score": 0.9, "point": "new"}
    c = {"id": 2, "score": 0.5, "point": "other"}
    out = merge_hit_lists([[a, c], [b]], top_k=8)
    assert [h["id"] for h in out] == [1, 2]
    assert out[0]["point"] == "new"


def test_build_ask_context_keeps_source_ref():
    hits = [{
        "id": 9,
        "point": "fact",
        "snippet": "evidence body",
        "source_ref": "D:/repo/foo.py:42",
        "zone": "Z5",
        "score": 0.8,
    }]
    ctx, sources = build_ask_context(hits, [{
        "qualified_name": "clm_qnight_runner.run_p5",
        "kind": "function",
        "file_path": "qsleep/bin/clm_qnight_runner.py",
        "start_line": 10,
    }])
    assert ctx[0].startswith("[1]")
    assert sources[0]["source_ref"] == "D:/repo/foo.py:42"
    assert sources[0]["source_path"] == "D:/repo/foo.py"
    assert sources[0]["source_line_start"] == 42
    assert any(str(s.get("n")).startswith("G") for s in sources)


def test_planner_prompts_are_json_only():
    sys_p, user_p = planner_prompts("qnight gom nhung phase nao")
    assert "JSON" in sys_p
    assert "Z5" in sys_p
    assert "qnight" in user_p.lower()


def test_run_planned_retrieval_merges_queries_and_falls_back():
    seen: list[dict] = []

    def fake_pre(body):
        seen.append(dict(body))
        q = body["query"]
        if "p1_metadata" in q:
            return {"ok": True, "hits": [
                {"id": 5, "score": 0.9, "point": "gold", "zone": "Z5",
                 "source_ref": "D:/repo/runner.py:10"},
            ]}
        return {"ok": True, "hits": [
            {"id": 1, "score": 0.4, "point": "chat", "zone": "Z1",
             "source_ref": "D:/repo/chat.md:2"},
        ]}

    out = run_planned_retrieval(
        "qnight gom nhung phase nao",
        {"agent_id": "ask"},
        handle_pre_search=fake_pre,
    )
    assert out["ok"] is True
    assert out["plan_source"] == "heuristic"
    assert len(seen) >= 2
    assert out["hits"][0]["id"] == 5
    assert out["sources"][0]["source_ref"] == "D:/repo/runner.py:10"
    assert not any("zones" in b for b in seen)

    parsed = run_planned_retrieval(
        "qnight phases",
        {"zone": "Z5", "top_k": 12},
        handle_pre_search=lambda body: {"ok": True, "hits": [
            {"id": 7, "score": 0.8, "point": "x", "source_ref": "D:/a.py:1"},
        ]},
        planner_text='{"queries":["qnight p5_embed"],"zones":["Z1"],"top_k":8}',
    )
    assert parsed["plan_source"] == "llm"
    assert parsed["plan"]["zones"] == ["Z5"]  # user zone wins
    assert parsed["plan"]["top_k"] == 12
    assert parsed["hits"][0]["id"] == 7

    mixed = run_planned_retrieval(
        "qnight phases",
        {"zones": ["Z9", "z5", "Z9", ""], "top_k": 8},
        handle_pre_search=lambda body: {"ok": True, "hits": [
            {"id": 8, "score": 0.7, "point": "y", "source_ref": "D:/b.py:2"},
        ]},
        planner_text='{"queries":["qnight"],"zones":["Z1"],"top_k":8}',
    )
    assert mixed["plan"]["zones"] == ["Z5"]  # invalid Z9 dropped; z5 uppercased
    assert mixed["pre"].get("graph_error") is None

    seen_junk: list[dict] = []

    def capture_junk(body):
        seen_junk.append(dict(body))
        return {"ok": True, "hits": [
            {"id": 9, "score": 0.6, "point": "z", "source_ref": "D:/c.py:3"},
        ]}

    junk = run_planned_retrieval(
        "qnight phases",
        {"zone": "Z9"},
        handle_pre_search=capture_junk,
        planner_text='{"queries":["qnight"],"zones":["Z1"],"top_k":8}',
    )
    assert junk["ok"] is False
    assert (junk.get("pre") or {}).get("error_name") == "ZONE_NOT_ALLOWED"
    assert junk["plan"]["zones"] == []  # invalid-only override does not pin Z1 or Z9
    assert (junk.get("plan") or {}).get("rejected_zones") == ["Z9"]
    assert seen_junk == []

    def boom(_q, _k):
        raise RuntimeError("graph down")

    graphed = run_planned_retrieval(
        "where is handle_pre_search used",
        {"agent_id": "ask"},
        handle_pre_search=lambda body: {"ok": True, "hits": [
            {"id": 3, "score": 0.5, "point": "g", "source_ref": "D:/d.py:4"},
        ]},
        graph_presearch=boom,
        planner_text='{"queries":["handle_pre_search"],"zones":[],"use_graph":true,"top_k":8}',
    )
    assert graphed["ok"] is True
    assert graphed["graph_hits"] == []
    assert graphed["pre"].get("graph_status") == "error"
    assert "RuntimeError" in str(graphed["pre"].get("graph_error") or "")


def test_empty_hybrid_recovers_via_fts_only_fallback():
    seen: list[dict] = []

    def fake_pre(body):
        seen.append(dict(body))
        if body.get("fts_only"):
            return {"ok": True, "hits": [
                {"id": 42, "score": 0.7, "point": "lex", "source_ref": "D:/repo/lex.py:3"},
            ]}
        return {"ok": True, "hits": []}

    out = run_planned_retrieval(
        "obscure token xyzzy",
        {"agent_id": "ask", "top_k": 8},
        handle_pre_search=fake_pre,
        planner_text='{"queries":["obscure token xyzzy"],"zones":[],"use_graph":false,"top_k":8}',
    )
    assert out["ok"] is True
    assert out["fallback_used"] is True
    assert out["hits"][0]["id"] == 42
    assert any(b.get("fts_only") is True for b in seen)
    assert (out.get("pre") or {}).get("fallback_used") is True
    assert (out.get("pre") or {}).get("retrieval_trace", {}).get("mode") == "fts_fallback"

    hybrid_ok = run_planned_retrieval(
        "has hits",
        {"agent_id": "ask"},
        handle_pre_search=lambda body: {"ok": True, "hits": [
            {"id": 1, "score": 0.9, "point": "h", "source_ref": "D:/a.py:1"},
        ]},
        planner_text='{"queries":["has hits"],"zones":[],"use_graph":false,"top_k":8}',
    )
    assert hybrid_ok["fallback_used"] is False

    seen_zone: list[dict] = []

    def capture_zone(body):
        seen_zone.append(dict(body))
        return {"ok": True, "hits": []}

    rejected = run_planned_retrieval(
        "qnight phases",
        {"zone": "Z9"},
        handle_pre_search=capture_zone,
        planner_text='{"queries":["qnight"],"zones":["Z1"],"top_k":8}',
    )
    assert rejected["ok"] is False
    assert (rejected.get("pre") or {}).get("error_name") == "ZONE_NOT_ALLOWED"
    assert seen_zone == []


def test_ap01_namespaced_ids_do_not_collide():
    a = {"chunk_id": 17, "score": 0.4, "point": "code"}
    b = {"raw_turn_id": 17, "score": 0.5, "point": "chat"}
    out = merge_hit_lists([[a, b]], top_k=8)
    assert len(out) == 2
    points = {h["point"] for h in out}
    assert points == {"code", "chat"}


def test_ap02_hash_fallback_keeps_distinct_snippets():
    a = {"snippet": "alpha body", "score": 0.1}
    b = {"snippet": "beta body", "score": 0.2}
    out = merge_hit_lists([[a, b]], top_k=8)
    assert len(out) == 2


def test_ap06_non_numeric_score_keeps_hit():
    a = {"id": 1, "score": "n/a", "point": "weird"}
    b = {"id": 2, "score": 0.4, "point": "ok"}
    out = merge_hit_lists([[a, b]], top_k=8)
    assert [h["id"] for h in out] == [2, 1]
    assert out[1]["point"] == "weird"


def test_ap05_snippet_clean_string_does_not_crash():
    hits = [{"id": 1, "point": "fact", "snippet_clean": "washed", "source_ref": "D:/a.py:1"}]
    ctx, sources = build_ask_context(hits)
    assert ctx[0].startswith("[1]")
    assert "washed" in ctx[0]
    assert sources[0]["snippet"] == "washed"


def test_ap25_dedupes_identical_point_and_text():
    hits = [{"id": 1, "point": "fact", "snippet": "fact", "source_ref": "D:/a.py:1"}]
    ctx, sources = build_ask_context(hits)
    assert ctx == ["[1] fact"]
    assert sources[0]["snippet"] == "fact"


def test_ap07_bad_zone_type_does_not_search():
    seen: list[dict] = []

    def capture(body):
        seen.append(dict(body))
        return {"ok": True, "hits": []}

    out = run_planned_retrieval(
        "qnight phases",
        {"zone": 5},
        handle_pre_search=capture,
        planner_text='{"queries":["qnight"],"zones":["Z5"],"top_k":8}',
    )
    assert out["ok"] is False
    assert (out.get("pre") or {}).get("error_name") == "BAD_ZONE_TYPE"
    assert out["plan"]["zones"] == ["Z5"]
    assert seen == []


def test_ap04_one_query_exception_keeps_other_hits():
    def fake(body):
        if "boom" in body["query"]:
            raise TimeoutError("sqlite busy")
        return {"ok": True, "hits": [{"id": 5, "score": 0.9, "point": "gold"}]}

    out = run_planned_retrieval(
        "q",
        {"agent_id": "ask"},
        handle_pre_search=fake,
        planner_text='{"queries":["keep", "boom"],"zones":[],"top_k":8}',
    )
    assert out["ok"] is True
    assert out["hits"][0]["id"] == 5
    errs = (out.get("pre") or {}).get("query_errors") or []
    assert any("TimeoutError" in str(e.get("error")) for e in errs)


def test_ap03_last_pre_is_a_copy():
    cached = {"ok": True, "hits": [{"id": 1, "score": 0.5, "point": "x"}], "graph_status": "skipped"}

    def fake(_body):
        return cached

    out = run_planned_retrieval(
        "where is handle_pre_search used",
        {"agent_id": "ask"},
        handle_pre_search=fake,
        graph_presearch=lambda _q, _k: (_ for _ in ()).throw(RuntimeError("graph down")),
        planner_text='{"queries":["handle_pre_search"],"zones":[],"use_graph":true,"top_k":8}',
    )
    assert out["ok"] is True
    assert "graph_error" in (out.get("pre") or {})
    assert "graph_error" not in cached
    assert cached.get("graph_status") == "skipped"


def test_ap12_overwrites_stale_graph_status():
    def fake(_body):
        return {
            "ok": True,
            "hits": [{"id": 1, "score": 0.5, "point": "x"}],
            "graph_status": "skipped",
            "graph_hits": [],
        }

    def graph(_q, _k):
        return {"graph_status": "ok", "graph_hits": [{"qualified_name": "fn", "kind": "function"}]}

    out = run_planned_retrieval(
        "where is handle_pre_search used",
        {"agent_id": "ask"},
        handle_pre_search=fake,
        graph_presearch=graph,
        planner_text='{"queries":["handle_pre_search"],"zones":[],"use_graph":true,"top_k":8}',
    )
    assert out["graph_hits"][0]["qualified_name"] == "fn"
    assert (out.get("pre") or {}).get("graph_status") == "ok"
    assert len((out.get("pre") or {}).get("graph_hits") or []) == 1


def test_ap09_pre_list_keeps_all_query_traces():
    def fake(body):
        q = body["query"]
        if q == "keep":
            return {"ok": True, "hits": [{"id": 1, "score": 0.8, "point": "a"}]}
        return {"ok": False, "error_name": "EMPTY"}

    out = run_planned_retrieval(
        "q",
        {"agent_id": "ask"},
        handle_pre_search=fake,
        planner_text='{"queries":["keep", "miss"],"zones":[],"top_k":8}',
    )
    assert out["ok"] is True
    pre_list = (out.get("pre") or {}).get("pre_list") or []
    assert len(pre_list) == 2
    assert pre_list[0].get("ok") is True
    assert pre_list[1].get("ok") is False
    assert (out.get("pre") or {}).get("ok") is True


def test_ap20_fallback_attempted_when_fts_empty():
    seen: list[dict] = []

    def fake(body):
        seen.append(dict(body))
        return {"ok": True, "hits": []}

    out = run_planned_retrieval(
        "obscure token xyzzy",
        {"agent_id": "ask", "top_k": 8},
        handle_pre_search=fake,
        planner_text='{"queries":["obscure token xyzzy"],"zones":[],"use_graph":false,"top_k":8}',
    )
    assert out["ok"] is True
    assert out["fallback_used"] is False
    assert out.get("fallback_attempted") is True
    assert (out.get("pre") or {}).get("fallback_attempted") is True
    assert any(b.get("fts_only") is True for b in seen)
