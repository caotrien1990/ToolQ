# pyright: reportAttributeAccessIssue=false
"""Write-route integrity: deletion intent and namespace ownership survive retries."""
from __future__ import annotations
import json
import sqlite3
import types
from pathlib import Path

import pytest

from test_review_apply_integrity_narrow import route, seed
from test_room_0309_filter_events import env, inspect, TABLES
from test_dra05_apply_all_pause_generation import load_module


def test_capture_retry_skips_tombstoned_identity_but_accepts_new_turn(env):
    mod, db, ids, _ = env
    body = {"session_id": "capture-regression", "turns": [{"user_prompt": "same", "assistant_response": "answer"}]}
    first = mod.handle_capture(body)
    rid = first["inserted_ids"][0]
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE raw_turns SET deleted_at='deleted-by-user' WHERE id=?", (rid,))
    body["turns"].append({"user_prompt": "new", "assistant_response": "new answer"})
    result = mod.handle_capture(body)
    assert result["ok"] and result["inserted"] == 1 and result["skipped_deleted"] == 1, result
    assert inspect(db, "SELECT deleted_at FROM raw_turns WHERE id=?", (rid,)) == [("deleted-by-user",)]


@pytest.mark.parametrize("actor", ["self_adjudicate", "human"])
def test_duplicate_apply_never_implicitly_undoes_point_deletion(tmp_path, actor):
    db = tmp_path / "apply.db"
    seed(db, "first", {"point": "original memory"})
    mod = route(db)
    assert mod.handle_review_apply({"queue_id": "first"})["ok"]
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE distilled_points SET deleted_at='removed',deleted_by='owner'")
        conn.execute("UPDATE rag_chunks SET deleted_at='removed',deleted_by='owner'")
        conn.execute("INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,status) VALUES('second','redistill_candidate',?,'[1]','pending')",
                     (json.dumps({"point": "original memory"}),))
    result = mod.handle_review_apply({"queue_id": "second", "actor": actor})
    assert not result["ok"] and result["error_name"] == "TARGET_TOMBSTONED", result
    assert inspect(db, "SELECT deleted_at FROM distilled_points") == [("removed",)]


def test_reuse_live_point_does_not_revive_other_tombstoned_chunk(tmp_path):
    db = tmp_path / "chunks.db"
    seed(db, "first", {"point": "original"})
    mod = route(db)
    assert mod.handle_review_apply({"queue_id": "first"})["ok"]
    with sqlite3.connect(db) as conn:
        cid = conn.execute("INSERT INTO rag_chunks(point_id,raw_turn_id,chunk_text,created_at,deleted_at) VALUES(1,1,'removed chunk','now','removed')").lastrowid
        conn.execute("INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,status) VALUES('second','redistill_candidate',?,'[1]','pending')",
                     (json.dumps({"point": "original"}),))
    assert mod.handle_review_apply({"queue_id": "second"})["ok"]
    assert inspect(db, "SELECT deleted_at FROM rag_chunks WHERE id=?", (cid,)) == [("removed",)]


@pytest.mark.parametrize("duplicates", [[1], [True], [1.5], ["bad"]])
def test_dedup_cannot_delete_its_survivor_or_coerce_invalid_ids(tmp_path, duplicates):
    db = tmp_path / "dedup.db"
    seed(db, "first", {"point": "survivor"})
    mod = route(db)
    assert mod.handle_review_apply({"queue_id": "first"})["ok"]
    with sqlite3.connect(db) as conn:
        conn.execute("INSERT INTO review_queue(queue_id,candidate_type,payload_json,status) VALUES('dedup','dedup_merge',?,'pending')",
                     (json.dumps({"survivor_id": 1, "duplicate_ids": duplicates}),))
    result = mod.handle_review_apply({"queue_id": "dedup"})
    assert not result["ok"], result
    assert inspect(db, "SELECT deleted_at FROM distilled_points") == [(None,)]


@pytest.mark.parametrize("conf", [True, "nan", "inf", -0.1, 1.1, "bad"])
def test_review_apply_rejects_invalid_confidence_before_writing(tmp_path, conf):
    db = tmp_path / "confidence.db"
    seed(db, "candidate", {"point": "point", "confidence": conf})
    result = route(db).handle_review_apply({"queue_id": "candidate"})
    assert not result["ok"] and result["error_name"] == "INVALID_PAYLOAD", result
    assert inspect(db, "SELECT count(*) FROM distilled_points") == [(0,)]


def test_route_binding_preserves_module_identity_and_own_functions():
    mod = load_module("room_binding", "clm_lib/routes_write.py")
    origin, own, resolver = mod.__file__, mod.handle_filter_delete, mod._active_api_module
    api = types.ModuleType("fake_api")
    api.__file__ = "C:/fake/clm_librarian_api.py"
    api._active_api_module = lambda: (_ for _ in ()).throw(AssertionError("overwritten resolver"))
    api.handle_filter_delete = lambda body: None
    api.HOME = Path("C:/first")
    mod._active_api_module = lambda: api
    mod._bind_api_globals()
    assert mod.__file__ == origin and mod.handle_filter_delete is own
    assert mod._active_api_module() is api and mod.HOME == Path("C:/first")
    api.HOME = Path("C:/second")
    mod._bind_api_globals()
    assert mod.HOME == Path("C:/second")


def test_cold_mode_handler_binds_guard_before_any_gateway_stop(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", "1")
    monkeypatch.setenv("CLM_QAGENT_CONTROL_TOKEN", "x" * 32)
    mod = load_module("room_cold_mode", "clm_lib/routes_write.py")
    marker = tmp_path / "qsleep" / "ledger" / "qbackend_cloud.flag"
    marker.parent.mkdir(parents=True)
    marker.write_text("cloud")
    api = types.ModuleType("fake_api")
    api.HOME = tmp_path
    mod._active_api_module = lambda: api
    calls = []
    mod._qagent_forward = lambda *a, **kw: calls.append(a) or {"ok": True}
    # This test owns cloud-mode safety after operator authorization.
    result = mod.handle_qagent_mode({"mode": "local"}, control_token="x" * 32)
    assert result["error_name"] == "MODE_CLOUD_ONLY" and calls == [], result


def test_undo_restores_original_custom_subzone(env):
    mod, db, ids, _ = env
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE zone_index SET subzone='billing'")
    mod._upsert_zone_index = lambda c, rid, zone, sub, stamp: c.execute(
        "INSERT OR REPLACE INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,?,?)", (rid,zone,sub,stamp))
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    result = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert result["ok"], result
    assert inspect(db, "SELECT subzone FROM zone_index") == [("billing",)]


def test_undo_after_purge_reports_irreversible_not_restored(env):
    mod, db, ids, _ = env
    deleted = mod.handle_filter_delete({"raw_turn_ids": [ids[0]]})
    mod._rebuild_rag_fts = lambda c: {}
    assert mod.handle_filter_purge({"event_id": deleted["event_id"], "confirm": "PURGE"})["ok"]
    result = mod.handle_filter_undo({"event_id": deleted["event_id"]})
    assert not result["ok"] and result["result"] == "already_purged", result
