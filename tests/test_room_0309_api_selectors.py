# pyright: reportArgumentType=false
"""API selectors and purge contracts. Pure function extraction and TEMP DBs only."""
from __future__ import annotations

import ast
import json
import re
import sqlite3
from pathlib import Path

import pytest
from clm_lib.schema import soft_delete_subtree

from tests.helpers.filter_events import TABLES, env, inspect  # noqa: F401


def api_functions():
    path = Path(__file__).resolve().parents[1] / "bin" / "clm_librarian_api.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    names = {"_int_list", "resolve_filter_targets"}
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    ns = {"json": json, "re": re, "sqlite3": sqlite3, "Any": object,
          "FILTER_TABLES": TABLES[:4], "clean_space": lambda s: " ".join(str(s or "").split())}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), ns)
    return ns


@pytest.mark.parametrize("value", [True, False, 1.5, 0, -1, "bad", [1, True], {"id": 1}])
def test_destructive_selector_rejects_invalid_ids(value):
    with pytest.raises(ValueError):
        api_functions()["_int_list"](value)


def test_selector_csv_ids_are_supported_and_unique():
    assert api_functions()["_int_list"]("1, 2,1") == [1, 2]


@pytest.mark.parametrize("query", ["%", "_", "!%", "!_"])
def test_query_selector_uses_literal_substrings(env, query):
    _, db, _, _ = env
    with sqlite3.connect(db) as conn:
        targets, raw_ids, text = api_functions()["resolve_filter_targets"](conn, {"query": query})
    assert sum(map(len, targets.values())) == 0
    assert raw_ids == [] and text == query


def test_query_selector_retains_literal_percent_match(env):
    _, db, _, _ = env
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE raw_turns SET user_prompt='cost 10% discount'")
        targets, raw_ids, _ = api_functions()["resolve_filter_targets"](conn, {"query": "10%"})
    assert targets["raw_turns"] == raw_ids == [1]


def test_selector_handles_more_ids_than_sqlite_parameter_limit(env):
    _, db, _, _ = env
    with sqlite3.connect(db) as conn:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 64)
        targets, raw_ids, _ = api_functions()["resolve_filter_targets"](conn, {"raw_turn_ids": list(range(1, 501))})
    assert targets["raw_turns"] == [1]


def test_cascade_handles_more_ids_than_sqlite_parameter_limit(env):
    _, db, _, _ = env
    with sqlite3.connect(db) as conn:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 64)
        affected = {}
        soft_delete_subtree(conn, raw_turn_ids=list(range(1, 501)), actor="owner", reason="test", affected=affected)
        assert affected["raw_turns"] == [1]


@pytest.mark.parametrize("state", ["undone", "later"])
def test_event_purge_cannot_remove_restored_or_later_owned_data(env, state):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    assert deleted["ok"], deleted
    if state == "undone":
        assert mod.handle_filter_undo({"event_id": deleted["event_id"]})["ok"]
    else:
        with sqlite3.connect(db) as conn:
            for table in TABLES:
                conn.execute(f"UPDATE {table} SET deleted_at='later',deleted_by='later'")
    mod._rebuild_rag_fts = lambda conn: {}
    mod.exception_event = lambda *a, **kw: {}
    result = mod.handle_filter_purge({"event_id": deleted["event_id"], "confirm": "PURGE"})
    assert result.get("total", 0) == 0, result
    for table in TABLES:
        assert inspect(db, f"SELECT count(*) FROM {table}") == [(1,)], table


def test_purge_only_selected_tombstones_closes_connection(env):
    mod, db, ids, opened = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    mod._rebuild_rag_fts = lambda conn: {}
    mod.exception_event = lambda *a, **kw: {}
    result = mod.handle_filter_purge({"event_id": deleted["event_id"], "confirm": "PURGE"})
    assert result["ok"] and result["total"] == 6, result
    for conn in opened:
        with pytest.raises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1")


def test_large_undo_uses_bounded_parameter_count(env):
    mod, db, ids, _ = env
    with sqlite3.connect(db) as conn:
        for i in range(80):
            pid = conn.execute("INSERT INTO distilled_points(raw_turn_id,point,created_at) VALUES(?,?,?)",
                               (ids[0], f"extra point {i}", "now")).lastrowid
            conn.execute("INSERT INTO rag_chunks(point_id,raw_turn_id,chunk_text,created_at) VALUES(?,?,?,?)",
                         (pid, ids[0], f"extra chunk {i}", "now"))
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    assert deleted["ok"], deleted
    original = mod.connect
    def limited():
        conn = original()
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 64)
        return conn
    mod.connect = limited
    result = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert result["ok"] and result["total"] == 166, result


def test_legacy_undo_does_not_claim_success_without_ownership(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE filter_events SET match_json='{}' WHERE event_id=?", (deleted["event_id"],))
    result = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert result["result"] == "legacy_event_requires_review", result
    assert inspect(db, "SELECT undone_at FROM filter_events WHERE event_id=?", (deleted["event_id"],)) == [(None,)]


def test_event_purge_retains_parent_of_other_owned_vector(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE vector_chunks_v2 SET deleted_at='later',deleted_by='later'")
    mod._rebuild_rag_fts = lambda conn: {}
    result = mod.handle_filter_purge({"event_id": deleted["event_id"], "confirm": "PURGE"})
    assert result["ok"], result
    for table in ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks_v2"):
        assert inspect(db, f"SELECT count(*) FROM {table}") == [(1,)]
