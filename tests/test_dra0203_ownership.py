# -*- coding: utf-8 -*-
# pyright: reportAttributeAccessIssue=false
"""DRA-02 / DRA-03 isolated witnesses: staging publish fence + reclaim snapshot."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
for path in (
    str(ROOT / "qsleep" / "controller"),
    str(ROOT / "qsleep" / "ledger"),
    str(ROOT / "qsleep" / "schema"),
):
    if path not in sys.path:
        sys.path.insert(0, path)

import kick_qsleep as kick
import queue_builder
import qwake
from lease_manager import LeaseManager


def _kick_happy_patches(tmp_path, lm):
    run2 = tmp_path / "runs" / "kick"
    (run2 / "artifacts").mkdir(parents=True)
    (tmp_path / "ledger").mkdir(parents=True)
    fp = run2 / "final.json"
    fp.write_text(json.dumps({"findings": [{"id": 1}]}), encoding="utf-8")
    return [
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
    ]


def test_dra02_release_fail_does_not_publish_canonical(tmp_path):
    """Publish-while-leased: release False after publish still keeps canonical.

    N31-03 fix: a lost lease must not report ok=True. The canonical stays
    published (not unpublished), but the result reports the lease failure.
    """
    lm = MagicMock()
    lm.acquire.return_value = True
    lm.renew.return_value = True
    lm.release.return_value = False
    queue_dir = tmp_path / "queue"
    queue_dir.mkdir()
    ctx = _kick_happy_patches(tmp_path, lm)
    extra = patch.object(
        kick.queue_builder, "build_queue_items", return_value=[{"queue_id": "q1"}]
    )
    started = []
    for p in list(ctx) + [extra]:
        p.start()
        started.append(p)
    try:
        kr = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(queue_dir))
    finally:
        for p in reversed(started):
            p.stop()
    assert kr.get("ok") is not True
    assert kr.get("error") == "lease_release_failed"
    canonical = queue_dir / "X.queue.jsonl"
    assert canonical.exists()


def test_dra02_staging_helpers_owner_tagged_then_atomic_publish(tmp_path):
    queue_dir = tmp_path / "q"
    items = [{"queue_id": "n", "cluster_id": "c1"}]
    staging = queue_builder.write_queue_staging(
        items, str(queue_dir), "c1", run_id="runA", generation="g1"
    )
    staging_path = Path(staging)
    assert staging_path.exists()
    assert staging_path.name.startswith(".c1.")
    assert staging_path.name.endswith(".staging")
    assert not (queue_dir / "c1.queue.jsonl").exists()
    published = queue_builder.publish_staged_queue(staging, str(queue_dir), "c1")
    assert Path(published) == queue_dir / "c1.queue.jsonl"
    assert (queue_dir / "c1.queue.jsonl").exists()
    assert not staging_path.exists()


def test_dra02_discard_staging_leaves_no_canonical(tmp_path):
    queue_dir = tmp_path / "q"
    staging = queue_builder.write_queue_staging(
        [{"x": 1}], str(queue_dir), "c1", run_id="runA", generation="g1"
    )
    queue_builder.discard_staged_queue(staging)
    assert not Path(staging).exists()
    assert not (queue_dir / "c1.queue.jsonl").exists()


def test_dra03_reclaim_snapshot_run_id_spares_interleaved_lease(tmp_path):
    """F03: scan expired c1, acquire new lease same cid, rollback must not wipe it."""
    mgr = LeaseManager(str(tmp_path))
    cid = "c1"
    assert mgr.acquire(cid, "old-run", ttl=-1)
    expired = mgr.scan_expired_leases()
    assert any(row.get("cluster_id") == cid for row in expired)
    snapshot = next(row for row in expired if row.get("cluster_id") == cid)
    snapshot_run = snapshot.get("run_id")
    assert snapshot_run == "old-run"
    # Interleave: new owner takes the same cluster after scan.
    assert mgr.acquire(cid, "new-run", ttl=600)
    assert mgr.is_leased(cid) is True
    rolled = mgr.rollback_pending(cid, run_id=snapshot_run, require_expired=True)
    assert rolled is False
    assert mgr.is_leased(cid) is True
    live = mgr._read_lease_unsafe(cid)
    assert live is not None
    assert live.get("run_id") == "new-run"


def test_dra03_reclaim_expired_leases_uses_snapshot(tmp_path):
    mgr = LeaseManager(str(tmp_path))
    cid = "c1"
    assert mgr.acquire(cid, "old-run", ttl=-1)
    expired = mgr.scan_expired_leases()
    assert expired
    assert mgr.acquire(cid, "new-run", ttl=600)
    reclaimed = qwake.reclaim_expired_leases(str(tmp_path))
    assert cid not in reclaimed
    assert mgr.is_leased(cid) is True
    live = mgr._read_lease_unsafe(cid)
    assert live.get("run_id") == "new-run"


def test_dra03_reclaim_still_rolls_true_expired(tmp_path):
    mgr = LeaseManager(str(tmp_path))
    cid = "dead"
    assert mgr.acquire(cid, "old-run", ttl=-1)
    reclaimed = qwake.reclaim_expired_leases(str(tmp_path))
    assert cid in reclaimed
    assert mgr.is_leased(cid) is False


def test_dra02_publish_fail_discards_and_no_canonical(tmp_path):
    lm = MagicMock()
    lm.acquire.return_value = True
    lm.renew.return_value = True
    lm.release.return_value = True
    queue_dir = tmp_path / "queue"
    queue_dir.mkdir()
    ctx = _kick_happy_patches(tmp_path, lm)
    extra = patch.object(
        kick.queue_builder, "build_queue_items", return_value=[{"queue_id": "q1"}]
    )
    boom = patch.object(
        kick.queue_builder, "publish_staged_queue", side_effect=OSError("publish boom")
    )
    started = []
    for p in list(ctx) + [extra, boom]:
        p.start()
        started.append(p)
    try:
        kr = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(queue_dir))
    finally:
        for p in reversed(started):
            p.stop()
    assert kr.get("ok") is False
    assert kr.get("error") == "queue_publish_failed"
    assert not (queue_dir / "X.queue.jsonl").exists()
    leftovers = list(queue_dir.glob("*.queue.jsonl"))
    assert leftovers == []


def test_dra02_ingest_skips_wrong_queue_version(tmp_path):
    import importlib.util
    import sqlite3
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        "dra02_ingest", root / "bin" / "clm_lib" / "routes_write.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    db = tmp_path / "review.db"
    qdir = tmp_path / "qsleep" / "queue"
    qdir.mkdir(parents=True)
    bad = qdir / "bad.jsonl"
    good = qdir / "good.jsonl"
    bad.write_text(json.dumps({
        "queue_id": "bad-1",
        "queue_version": "legacy.0",
        "cluster_id": "c1",
        "candidate_type": "metadata_enrich",
        "payload": {"target_id": 1},
        "source_refs": [],
    }) + "\n", encoding="utf-8")
    good.write_text(json.dumps({
        "queue_id": "good-1",
        "queue_version": "candidate-queue.1",
        "cluster_id": "c1",
        "candidate_type": "metadata_enrich",
        "payload": {"target_id": 2},
        "source_refs": [],
    }) + "\n", encoding="utf-8")
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE review_queue (queue_id TEXT PRIMARY KEY, cluster_id TEXT, "
        "candidate_type TEXT, payload_json TEXT, source_refs_json TEXT, status TEXT, "
        "ingested_at TEXT, decided_at TEXT, decided_by TEXT, applied_point_id INTEGER)"
    )
    conn.commit()
    conn.close()
    from datetime import datetime, timezone
    import json as json_mod
    mod.HOME = tmp_path
    mod._bind_api_globals = lambda: None
    mod._default_queue_dir = lambda: str(qdir)
    mod.connect = lambda: sqlite3.connect(db)
    mod.connect_readonly = lambda: sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)
    mod.datetime = datetime
    mod.timezone = timezone
    mod.json = json_mod
    mod._ensure_review_table = lambda _conn: None
    result = mod.handle_review_ingest({"queue_dir": str(qdir)})
    assert result["ok"] is True
    assert result["ingested"] == 1
    assert result["skipped_invalid"] == 1
    assert result["skipped_dup"] == 0
    conn = sqlite3.connect(db)
    ids = [r[0] for r in conn.execute("SELECT queue_id FROM review_queue").fetchall()]
    conn.close()
    assert ids == ["good-1"]


def test_dra03_owner_fence_oserror_fail_closed(tmp_path, monkeypatch):
    mgr = LeaseManager(str(tmp_path))
    cid = "c-os"
    assert mgr.acquire(cid, "run-a", ttl=600)

    def _boom(*_a, **_k):
        raise OSError(5, "access denied")

    monkeypatch.setattr(os, "open", _boom)
    assert mgr.release(cid, run_id="run-a") is False
    assert mgr.is_leased(cid) is True


def test_dra02_publish_does_not_clobber_existing_canonical(tmp_path):
    queue_dir = tmp_path / "q"
    dest = queue_dir / "c1.queue.jsonl"
    dest.parent.mkdir(parents=True)
    dest.write_text('{"keep":1}\n', encoding="utf-8")
    staging = queue_builder.write_queue_staging(
        [{"queue_id": "n", "cluster_id": "c1"}], str(queue_dir), "c1",
        run_id="runB", generation="g2",
    )
    try:
        queue_builder.publish_staged_queue(staging, str(queue_dir), "c1")
        raise AssertionError("expected FileExistsError")
    except FileExistsError:
        pass
    assert dest.read_text(encoding="utf-8") == '{"keep":1}\n'
    assert Path(staging).exists()
