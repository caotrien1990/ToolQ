# pyright: reportAttributeAccessIssue=false
"""Remaining route boundaries: complete preview, resource ownership, pause fail-closed."""
import sqlite3
import sys
import types
import pytest
from test_room_0309_filter_events import env, inspect, TABLES
from test_room_0309_api_selectors import api_functions
from test_dra05_apply_all_pause_generation import load_module

@pytest.mark.parametrize("selector", [{"raw_turn_ids": [1]}, {"chunk_ids": [1]}])
def test_preview_includes_every_vector_namespace_the_delete_touches(env, selector):
    mod, db, ids, _ = env
    with sqlite3.connect(db) as conn:
        targets, _, _ = api_functions()["resolve_filter_targets"](conn, selector)
    for table in TABLES[2:]:
        assert targets.get(table) == [1], (table, targets)

def test_preview_finds_live_vectors_even_when_parents_already_tombstoned(env):
    mod, db, _, _ = env
    with sqlite3.connect(db) as conn:
        for table in TABLES[:4]:
            conn.execute(f"UPDATE {table} SET deleted_at='old'")
        targets, _, _ = api_functions()["resolve_filter_targets"](conn, {"raw_turn_ids": [1]})
    assert targets.get("vector_chunks_v2") == [1] and targets.get("vector_chunks_semantic") == [1], targets

def test_qwen_feedback_closes_connection_on_success(env, monkeypatch):
    mod, db, _, opened = env
    mod.ensure_bin_path = lambda: None
    fake = types.ModuleType("clm_qwen_feedback")
    fake.record_feedback = lambda *a, **k: {"ok": True}
    monkeypatch.setitem(sys.modules, "clm_qwen_feedback", fake)
    assert mod.handle_qwen_feedback({"point_id": 1, "type": "correct"})["ok"]
    with pytest.raises(sqlite3.ProgrammingError):
        opened[-1].execute("SELECT 1")

@pytest.mark.parametrize("value", [True, 1.5, "1.5", 9223372036854775808])
def test_qwen_feedback_never_coerces_wrong_point_identity(env, monkeypatch, value):
    mod, db, _, _ = env
    calls = []
    mod.ensure_bin_path = lambda: None
    mod.exception_event = lambda *a, **k: {}
    fake = types.ModuleType("clm_qwen_feedback")
    fake.record_feedback = lambda *a, **k: calls.append(a) or {"ok": True}
    monkeypatch.setitem(sys.modules, "clm_qwen_feedback", fake)
    result = mod.handle_qwen_feedback({"point_id": value, "type": "correct"})
    assert not result["ok"] and calls == [], result

def test_pause_check_does_not_guess_cwd_without_home(monkeypatch):
    mod = load_module("room_pause_no_home", "clm_lib/routes_write.py")
    monkeypatch.delenv("CLAUDE_MEM_HOME", raising=False)
    assert mod._qpause_requested() is True

def test_pause_check_does_not_continue_when_file_probe_fails():
    mod = load_module("room_pause_probe", "clm_lib/routes_write.py")
    class Broken:
        def exists(self):
            raise PermissionError("fixture")
    mod._qnight_pause_path = lambda: Broken()
    assert mod._qpause_requested() is True
