# -*- coding: utf-8 -*-
"""Isolated witnesses for N31-05 GC + R31-03/04/05 lease/pause/risk. Temp dirs only."""
from __future__ import annotations

import ast
import importlib.util
import json
import os
import sys
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

ROOT = Path(__file__).resolve().parents[1]
for path in (
    str(ROOT / "qsleep" / "controller"),
    str(ROOT / "qsleep" / "ledger"),
    str(ROOT / "qsleep" / "bin"),
    str(ROOT / "qsleep" / "schema"),
):
    if path not in sys.path:
        sys.path.insert(0, path)

import adjudication_client as ac
import kick_qsleep as kick
import qwake
from lease_manager import LeaseManager

RUNNER_PATH = ROOT / "qsleep" / "bin" / "clm_qnight_runner.py"


def _load_runner():
    spec = importlib.util.spec_from_file_location("n31_runner", RUNNER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["n31_runner"] = module
    spec.loader.exec_module(module)
    return module


def _selection(groups, pending_total):
    return {
        "groups": groups,
        "eligible_groups_total": pending_total,
        "eligible_raw_total": pending_total * 5,
        "eligible_by_zone": {"Z4": pending_total * 5},
        "selected_by_zone": {"Z4": len(groups) * 5},
        "zone_quota_default": 1,
        "zone_quotas": {"Z4": 1},
        "group_size": 5,
        "deferred_raw_total": 0,
    }


def test_n31_05_fresh_heartbeat_old_folder_not_moved(tmp_path):
    runs = tmp_path / "runs"
    active = runs / "active"
    active.mkdir(parents=True)
    meta = active / "cluster_meta.json"
    meta.write_text(json.dumps({
        "status": "running",
        "pid": os.getpid(),
        "heartbeat_at": time.time(),
    }), encoding="utf-8")
    os.utime(active, (time.time() - 7200, time.time() - 7200))
    meta.write_text(json.dumps({
        "status": "running",
        "pid": os.getpid(),
        "heartbeat_at": time.time(),
        "step": "inference",
    }), encoding="utf-8")
    moved = []
    with patch.object(qwake.shutil, "move", side_effect=lambda src, dst: moved.append((src, dst))):
        gc = qwake.gc_orphan_runs(str(runs), max_age_seconds=3600)
    assert moved == []
    assert gc["archived"] == []
    assert gc["kept_recent"] >= 1
    assert active.is_dir()


def test_n31_05_unknown_identity_fail_closed(tmp_path):
    runs = tmp_path / "runs"
    orphan = runs / "orphan"
    orphan.mkdir(parents=True)
    (orphan / "cluster_meta.json").write_text("{not-json", encoding="utf-8")
    os.utime(orphan, (time.time() - 7200, time.time() - 7200))
    moved = []
    with patch.object(qwake.shutil, "move", side_effect=lambda src, dst: moved.append((src, dst))):
        gc = qwake.gc_orphan_runs(str(runs), max_age_seconds=3600)
    assert moved == []
    assert gc["archived"] == []


def test_n31_05_dead_old_run_archives_via_mocked_move(tmp_path):
    runs = tmp_path / "runs"
    dead = runs / "dead"
    dead.mkdir(parents=True)
    (dead / "cluster_meta.json").write_text(json.dumps({
        "status": "stopped",
        "pid": -1,
        "heartbeat_at": time.time() - 10_000,
    }), encoding="utf-8")
    os.utime(dead, (time.time() - 7200, time.time() - 7200))
    moved = []

    def fake_move(src, dst):
        moved.append((src, dst))

    with patch.object(qwake.shutil, "move", side_effect=fake_move):
        gc = qwake.gc_orphan_runs(str(runs), max_age_seconds=3600)
    assert len(moved) == 1
    assert gc["archived"]


def test_n31_05_kick_gc_after_gate():
    src = (ROOT / "qsleep" / "controller" / "kick_qsleep.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "run_one_cluster")
    text = ast.get_source_segment(src, fn) or ""
    gate_idx = text.find("gate_all")
    gc_idx = text.find("gc_orphan_runs")
    assert gate_idx != -1 and gc_idx != -1
    assert gate_idx < gc_idx


def test_r31_03_owner_fence_blocks_foreign_delete_race(tmp_path):
    mgr = object.__new__(LeaseManager)
    state = {"owner": "A"}
    removed = []

    def read_lease(_cid):
        old = {"run_id": state["owner"]}
        state["owner"] = "B"
        return old

    def delete(_cid):
        removed.append(state["owner"])
        return True

    with patch.object(mgr, "_read_lease_unsafe", side_effect=read_lease), \
            patch.object(mgr, "_delete_lease", side_effect=delete), \
            patch.object(mgr, "_append_manifest"), \
            patch.object(mgr, "_leases_dir", tmp_path / "cluster_leases", create=True):
        (tmp_path / "cluster_leases").mkdir(exist_ok=True)
        won = mgr.release("X", run_id="A")
    assert won is False
    assert removed == []


def test_r31_03_release_owner_ok_then_delete(tmp_path):
    mgr = LeaseManager(str(tmp_path))
    assert mgr.acquire("cid", "run-A", ttl=600)
    assert mgr.release("cid", status="done", run_id="run-A") is True
    assert mgr.is_leased("cid") is False
    assert mgr.release("cid", status="done", run_id="run-A") is False


def test_r31_03_foreign_owner_release_denied(tmp_path):
    mgr = LeaseManager(str(tmp_path))
    assert mgr.acquire("cid", "run-A", ttl=600)
    assert mgr.release("cid", status="done", run_id="run-B") is False
    assert mgr.is_leased("cid") is True


def _kick_happy_patches(tmp_path, lm):
    run2 = tmp_path / "runs" / "kick"
    (run2 / "artifacts").mkdir(parents=True)
    fp = run2 / "final.json"
    fp.write_text(json.dumps({"findings": [{"id": 1}]}), encoding="utf-8")
    return {
        "run2": run2,
        "fp": fp,
        "ctx": [
            patch.object(kick.qwake, "reclaim_expired_leases"),
            patch.object(kick.qwake, "gc_orphan_runs"),
            patch.object(kick.qsleep_core, "gate_all", return_value={"gate": "ok"}),
            patch.object(kick.qsleep_core, "check_lock", return_value=(True, "")),
            patch.object(kick.qsleep_core, "write_lock"),
            patch.object(kick.qsleep_core, "remove_lock"),
            patch.object(kick.cluster_runner, "run_cluster_scope", return_value={
                "artifacts_dir": str(run2 / "artifacts"),
                "cluster_id": "X",
                "run_id": "A",
                "machine_report": {},
            }),
            patch.object(kick, "LeaseManager", return_value=lm),
            patch.object(kick.loop_orchestrator, "loop_until_clean",
                         return_value={"status": "audit_clean", "final_candidate": str(fp)}),
            patch.object(kick.adjudication_client, "adjudicate",
                         return_value={"ok": True, "hallucination_risk": "low",
                                       "approved_candidates": [{"id": 1}]}),
        ],
    }


def test_r31_03_lost_renew_does_not_publish(tmp_path):
    lm = MagicMock()
    lm.acquire.return_value = True
    lm.renew.return_value = False
    lm.release.return_value = False
    lm.rollback_pending.return_value = True
    pack = _kick_happy_patches(tmp_path, lm)
    with pack["ctx"][0], pack["ctx"][1], pack["ctx"][2], pack["ctx"][3], pack["ctx"][4], \
            pack["ctx"][5], pack["ctx"][6], pack["ctx"][7], pack["ctx"][8], pack["ctx"][9], \
            patch.object(kick.queue_builder, "build_queue_items", return_value=[{}]) as build, \
            patch.object(kick.queue_builder, "write_queue", return_value="fake-queue") as queue:
        kr = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(tmp_path))
    assert kr.get("ok") is not True
    assert queue.call_count == 0
    assert build.call_count == 0
    assert "lease" in str(kr.get("error") or kr.get("rejected") or "").lower() or kr.get("ok") is False


def test_r31_03_lost_release_does_not_ok(tmp_path):
    """Release failure (lost lease) must not report ok even though queue published."""
    lm = MagicMock()
    lm.acquire.return_value = True
    lm.renew.return_value = True
    lm.release.return_value = False
    pack = _kick_happy_patches(tmp_path, lm)
    with pack["ctx"][0], pack["ctx"][1], pack["ctx"][2], pack["ctx"][3], pack["ctx"][4], \
            pack["ctx"][5], pack["ctx"][6], pack["ctx"][7], pack["ctx"][8], pack["ctx"][9], \
            patch.object(kick.queue_builder, "build_queue_items", return_value=[{}]), \
            patch.object(kick.queue_builder, "write_queue_staging",
                         return_value=str(tmp_path / ".X.A.A.queue.jsonl.staging")) as stage, \
            patch.object(kick.queue_builder, "publish_staged_queue",
                         return_value=str(tmp_path / "X.queue.jsonl")) as publish, \
            patch.object(kick.queue_builder, "discard_staged_queue") as discard, \
            patch.object(kick.queue_builder, "write_queue", return_value="fake-queue") as queue:
        kr = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(tmp_path))
    assert kr.get("ok") is not True
    assert kr.get("error") == "lease_release_failed"
    assert queue.call_count == 0
    assert stage.call_count == 1
    assert publish.call_count == 1
    assert discard.call_count == 0


def test_r31_04_pause_between_ingest_and_apply_skips_apply(tmp_path, monkeypatch):
    runner = _load_runner()
    flag = {"pause": False}
    posts = []
    selection = _selection([{"raw_ids": [1], "zone": "Z4"}], 1)
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "LEDGER", tmp_path / "ledger")
    monkeypatch.setattr(runner, "_load_deferred_raw", lambda path: set())
    monkeypatch.setattr(runner, "_select_qsleep_groups", lambda *a, **k: selection)
    monkeypatch.setattr(runner, "_resolve_distill_env", lambda: ({}, "api", "m"))
    monkeypatch.setattr(runner, "wait_interactive_hold", lambda: None)
    monkeypatch.setattr(runner, "qpause_requested", lambda: flag["pause"])
    monkeypatch.setattr(
        runner, "_run_capture_tree",
        lambda *a, **k: (0, '{"ok":true,"approved":1,"cluster_id":"X"}', "", None),
    )

    def post(url, body, timeout):
        posts.append(url.rsplit("/", 1)[-1])
        if url.endswith("/review_ingest"):
            flag["pause"] = True
            return b'{"ok":true,"ingested":0}'
        return b'{"ok":true,"applied":0}'

    monkeypatch.setattr(runner, "_ka_post", post)
    rr = runner.run_qsleep_loop(1)
    assert posts == ["review_ingest"]
    assert rr["paused"] is True
    assert rr.get("redistill_apply", {}).get("skipped") == "paused"


def test_r31_04_early_pause_before_loop_stays_blocked(tmp_path, monkeypatch):
    runner = _load_runner()
    selection = _selection([{"raw_ids": [1], "zone": "Z4"}], 3)
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "LEDGER", tmp_path / "ledger")
    monkeypatch.setattr(runner, "_load_deferred_raw", lambda path: set())
    monkeypatch.setattr(runner, "_select_qsleep_groups", lambda *a, **k: selection)
    monkeypatch.setattr(runner, "_resolve_distill_env", lambda: ({}, "api", "m"))
    monkeypatch.setattr(runner, "wait_interactive_hold", lambda: None)
    monkeypatch.setattr(runner, "qpause_requested", lambda: True)
    posts = []
    monkeypatch.setattr(runner, "_ka_post", lambda url, body, timeout: posts.append(url) or b"{}")
    monkeypatch.setattr(
        runner, "_run_capture_tree",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("kick must not run")),
    )
    rr = runner.run_qsleep_loop(1)
    assert rr["paused"] is True
    assert rr["new"] == 0
    assert posts == []


def test_r31_05_missing_risk_fail_closed():
    with patch.object(ac, "_ka_post_json", return_value={"ok": True, "approved_candidates": [1]}):
        x = ac.adjudicate({}, {})
    assert x["ok"] is False
    assert x["hallucination_risk"] == "unknown"
    assert x.get("error_name") == "ADJUDICATION_RISK_UNKNOWN"


def test_r31_05_malformed_risk_fail_closed():
    with patch.object(ac, "_ka_post_json", return_value={"ok": True, "hallucination_risk": 12}):
        x = ac.adjudicate({}, {})
    assert x["ok"] is False
    assert x["hallucination_risk"] == "unknown"


def test_r31_05_http_not_ok_rejected():
    with patch.object(ac, "_ka_post_json", return_value={"ok": False, "hallucination_risk": "low"}):
        x = ac.adjudicate({}, {})
    assert x["ok"] is False
    with patch.object(ac, "_ka_post_json", side_effect=ac.HTTPError(
            "http://x", 503, "HTTP 503", hdrs=None, fp=None)):
        y = ac.adjudicate({}, {})
    assert y["ok"] is False
    assert y["hallucination_risk"] == "unknown"


@pytest.mark.parametrize("risk", ["low", "medium"])
def test_r31_05_valid_low_medium_pass(risk):
    with patch.object(ac, "_ka_post_json", return_value={
            "ok": True, "hallucination_risk": risk, "approved_candidates": [1]}):
        x = ac.adjudicate({}, {})
    assert x["ok"] is True
    assert x["hallucination_risk"] == risk


def test_r31_05_kick_rejects_unknown_risk(tmp_path):
    lm = MagicMock()
    lm.acquire.return_value = True
    lm.renew.return_value = True
    lm.release.return_value = True
    pack = _kick_happy_patches(tmp_path, lm)
    with pack["ctx"][0], pack["ctx"][1], pack["ctx"][2], pack["ctx"][3], pack["ctx"][4], \
            pack["ctx"][5], pack["ctx"][6], pack["ctx"][7], pack["ctx"][8], \
            patch.object(kick.adjudication_client, "adjudicate",
                         return_value={"ok": True, "hallucination_risk": "unknown",
                                       "approved_candidates": [1]}), \
            patch.object(kick.queue_builder, "write_queue", return_value="q") as queue:
        kr = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(tmp_path))
    assert kr.get("ok") is not True
    assert kr.get("rejected") == "unknown"
    assert queue.call_count == 0
