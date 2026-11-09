# -*- coding: utf-8 -*-
# pyright: reportAttributeAccessIssue=false
"""TQ10: DS-08 pause skips mutate POST; DS-11 apply ignores deleted raw_turns."""
from __future__ import annotations

import ast
import importlib.util
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "bin") not in sys.path:
    sys.path.insert(0, str(ROOT / "bin"))

def _is_pause_gate(test):
    """`if paused:` or `if qpause_requested():`, the two ways the runner asks."""
    if isinstance(test, ast.Name):
        return test.id == "paused"
    return (isinstance(test, ast.Call) and isinstance(test.func, ast.Name)
            and test.func.id == "qpause_requested")


def _named_calls(statements, name):
    return {id(node) for statement in statements for node in ast.walk(statement)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            and node.func.id == name}


def test_ds08_pause_skips_mutate_posts():
    # The mutation POSTs live in _drain_published_queues, which a pass calls
    # before selection and again after its groups (FIX_TOOLQ_1809 #44). Every
    # call must sit behind a pause gate, and the helper rechecks pause before
    # apply_all (R31-04).
    src = (ROOT / "qsleep" / "bin" / "clm_qnight_runner.py").read_text(encoding="utf-8-sig")
    tree = ast.parse(src)
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    fn = functions["run_qsleep_loop"]
    drain = functions["_drain_published_queues"]
    mutating_routes = {"/review_ingest", "/qjobs/apply_all"}

    def post_routes(statements):
        routes = {}
        for statement in statements:
            for call in ast.walk(statement):
                if not (
                    isinstance(call, ast.Call)
                    and isinstance(call.func, ast.Name)
                    and call.func.id in ("_ka_post", "_admitted_post")
                    and call.args
                ):
                    continue
                # _ka_post(url, body, timeout); _admitted_post(phase, url,
                # body, timeout). Part B routed the drain POSTs through the
                # admission wrapper, so the contract covers both call shapes
                # and takes the URL from each shape's own position.
                if call.func.id == "_ka_post":
                    endpoint = call.args[0]
                elif len(call.args) > 1:
                    endpoint = call.args[1]
                else:
                    continue
                if not isinstance(endpoint, ast.Constant) or not isinstance(endpoint.value, str):
                    continue
                for route in mutating_routes:
                    if endpoint.value.endswith(route):
                        routes[id(call)] = (route, call.lineno)
        return routes

    assert not post_routes(fn.body), "mutation call outside _drain_published_queues"
    helper_posts = post_routes(drain.body)
    assert mutating_routes <= {route for route, _ in helper_posts.values()}
    rechecks = [node for node in ast.walk(drain) if isinstance(node, ast.If) and _is_pause_gate(node.test)]
    assert all(not post_routes(node.body) for node in rechecks), "paused branch must not call mutation endpoints"
    apply_line = min(line for route, line in helper_posts.values() if route == "/qjobs/apply_all")
    assert any(
        node.lineno < apply_line and any(isinstance(s, ast.Return) for s in node.body)
        for node in rechecks
    ), "_drain_published_queues must recheck pause before apply_all"

    gates = [node for node in ast.walk(fn) if isinstance(node, ast.If) and _is_pause_gate(node.test)]
    assert gates, "pause gate missing in run_qsleep_loop"
    assert all(not _named_calls(gate.body, "_drain_published_queues") for gate in gates), \
        "paused branch must not drain"
    drains = _named_calls(fn.body, "_drain_published_queues")
    guarded = set().union(*(_named_calls(gate.orelse, "_drain_published_queues") for gate in gates))
    assert drains and drains == guarded, "drain call outside the pause gate"


def _load_rw(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_ds11_deleted_raw_is_not_anchor(tmp_path):
    from clm_lib.schema import ensure_schema

    db = tmp_path / "ds11.db"
    now = datetime.now(timezone.utc).isoformat()
    c = sqlite3.connect(db)
    ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,user_prompt,"
        "assistant_response,content_hash,created_at,deleted_at) "
        "VALUES('codex','s','p','x','u','a','h1',?,?)",
        (now, now),
    )
    payload = {"point": "should not apply", "point_type": "extractive"}
    c.execute(
        "INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,"
        "status,ingested_at) VALUES(?,?,?,?,'pending',?)",
        ("qdel", "redistill_candidate", json.dumps(payload), "[1]", now),
    )
    c.commit()
    c.close()

    mod = _load_rw("rw_ds11", "bin/clm_lib/routes_write.py")
    mod._bind_api_globals = lambda: None
    mod._ensure_review_table = lambda c: None
    mod.json = json
    mod.datetime = datetime
    mod.timezone = timezone
    mod._table_columns = lambda conn, t: {str(row[1]) for row in conn.execute(f"PRAGMA table_info({t})")}
    mod.connect = lambda: sqlite3.connect(db)
    out = mod.handle_review_apply({"queue_id": "qdel", "actor": "self_adjudicate"})
    assert out.get("ok") is False
    assert out.get("error_name") == "NO_RAW_ANCHOR"
    conn = sqlite3.connect(db)
    status = conn.execute("SELECT status FROM review_queue WHERE queue_id='qdel'").fetchone()[0]
    points = conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
    conn.close()
    assert status == "pending"
    assert points == 0
