# WHY: TQ9-B — invalid user zone must fail loud; graph-only Ask must keep context.
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib.ask_planner import run_planned_retrieval  # noqa: E402
from clm_lib import routes_read as rr  # noqa: E402


def test_custom_zone_fail_loud_not_silent_drop():
    seen = []

    def pre(body):
        seen.append(dict(body))
        return {"ok": True, "hits": [], "graph_status": "ok"}

    out = run_planned_retrieval(
        "where is handler",
        {"zone": "CUSTOM"},
        handle_pre_search=pre,
    )
    assert out["ok"] is False
    assert (out.get("pre") or {}).get("error_name") == "ZONE_NOT_ALLOWED"
    assert "CUSTOM" in str((out.get("pre") or {}).get("error") or "")
    assert seen == []
    assert out.get("plan", {}).get("zones") == []
    assert "CUSTOM" in (out.get("plan", {}).get("rejected_zones") or [])


def test_valid_user_zone_still_forwarded():
    seen = []

    def pre(body):
        seen.append(dict(body))
        return {"ok": True, "hits": [{"id": 1, "score": 0.5, "point": "x", "source_ref": "D:/a.py:1"}]}

    out = run_planned_retrieval(
        "where is handler",
        {"zone": "Z5"},
        handle_pre_search=pre,
    )
    assert out["ok"] is True
    assert seen and seen[0].get("zones") == ["Z5"]


def test_mixed_invalid_keeps_valid_and_notes():
    seen = []

    def pre(body):
        seen.append(dict(body))
        return {"ok": True, "hits": [{"id": 2, "score": 0.4, "point": "y", "source_ref": "D:/b.py:2"}]}

    out = run_planned_retrieval(
        "qnight phases",
        {"zones": ["Z9", "z5", ""]},
        handle_pre_search=pre,
        planner_text='{"queries":["qnight"],"zones":["Z1"],"top_k":8}',
    )
    assert out["ok"] is True
    assert out["plan"]["zones"] == ["Z5"]
    assert out["plan"].get("rejected_zones") == ["Z9"]
    assert "Z9" in str(out["plan"].get("zone_note") or "")
    assert seen and seen[0].get("zones") == ["Z5"]


def test_ask_prepare_graph_only_not_no_context():
    rr._bind_api_globals = lambda: None
    rr.clean_space = lambda s: " ".join(str(s).split())

    def pre(_body):
        return {"ok": True, "hits": [], "graph_status": "ok"}

    rr.handle_pre_search = pre
    rr.graph_presearch = lambda q, k: {
        "graph_status": "ok",
        "graph_hits": [{
            "name": "handle_pre_search",
            "kind": "function",
            "file_path": "audit.py",
            "start_line": 1,
        }],
    }
    body = {
        "question": "where is handle_pre_search",
        "planner_text": json.dumps({
            "queries": ["handle_pre_search"],
            "use_graph": True,
            "top_k": 8,
        }),
    }
    prep = rr.ask_prepare(body)
    assert prep["result"] != "no_context"
    assert prep["result"] == "prepared"
    assert prep.get("sources")
    assert any(str(s.get("n", "")).startswith("G") or s.get("writer") == "graph" for s in prep["sources"])


def test_ask_prepare_empty_still_no_context():
    rr._bind_api_globals = lambda: None
    rr.clean_space = lambda s: " ".join(str(s).split())
    rr.handle_pre_search = lambda _b: {"ok": True, "hits": []}
    rr.graph_presearch = lambda q, k: {"graph_status": "ok", "graph_hits": []}
    prep = rr.ask_prepare({
        "question": "nothing here",
        "planner_text": json.dumps({"queries": ["nothing here"], "use_graph": True, "top_k": 8}),
    })
    assert prep["result"] == "no_context"
