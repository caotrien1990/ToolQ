# -*- coding: utf-8 -*-
# pyright: reportAttributeAccessIssue=false
"""DRA-05 isolated: apply_all pause + generation fence."""
from __future__ import annotations

import importlib.util
import json
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def load_module(name: str, relative: str):
    spec = importlib.util.spec_from_file_location(name, BIN / relative)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _seed_pending(db: Path, extras=None):
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE review_queue (queue_id TEXT PRIMARY KEY, cluster_id TEXT, "
        "candidate_type TEXT, payload_json TEXT, source_refs_json TEXT, status TEXT, "
        "ingested_at TEXT, decided_at TEXT, decided_by TEXT, applied_point_id INTEGER)"
    )
    conn.execute(
        "INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,"
        "status,ingested_at) VALUES(?,?,?,?,?,?)",
        ("qid-1", "metadata_enrich", json.dumps({"target_id": 1}), "[]", "pending", "2026-01-01"),
    )
    extra = extras or []
    for row in extra:
        conn.execute(
            "INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,"
            "status,ingested_at) VALUES(?,?,?,?,?,?)",
            row,
        )
    conn.commit()
    conn.close()
def _wire(mod, db: Path, home: Path):
    applied = []
    mod.HOME = home
    mod.json = json
    mod.SERVER_GENERATION = "live-gen-1"
    mod._bind_api_globals = lambda: None
    mod.connect = lambda: sqlite3.connect(db)
    mod._ensure_review_table = lambda _conn: None
    mod._apply_log = lambda _msg: None
    mod.handle_review_apply = lambda body: applied.append(body) or {
        "ok": True, "applied_point_id": 9, "mode": "test"
    }
    return applied


def test_apply_all_pause_file_skips_without_mutate(tmp_path):
    db = tmp_path / "review.db"
    _seed_pending(db)
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_pause.json").write_text(
        json.dumps({"source": "a_council_auto"}), encoding="utf-8"
    )
    mod = load_module("dra05_pause", "clm_lib/routes_write.py")
    applied = _wire(mod, db, tmp_path)
    result = mod.handle_qjobs_apply_all({"candidate_type": "metadata_enrich", "limit": 10})
    assert result["ok"] is False
    assert result.get("skipped") == "paused"
    assert result.get("result") == "skipped"
    assert result.get("applied") == 0
    assert applied == []
    conn = sqlite3.connect(db)
    status = conn.execute("SELECT status FROM review_queue WHERE queue_id=?", ("qid-1",)).fetchone()
    conn.close()
    assert status[0] == "pending"


def test_apply_all_generation_mismatch_refuses_without_apply(tmp_path):
    db = tmp_path / "review.db"
    _seed_pending(db)
    (tmp_path / "qsleep" / "ledger").mkdir(parents=True)
    mod = load_module("dra05_gen", "clm_lib/routes_write.py")
    applied = _wire(mod, db, tmp_path)
    result = mod.handle_qjobs_apply_all({
        "candidate_type": "metadata_enrich",
        "limit": 10,
        "generation": "stale-gen",
    })
    assert result["ok"] is False
    assert result.get("error_name") == "GENERATION_MISMATCH"
    assert result.get("skipped") == "generation_mismatch"
    assert result.get("applied") == 0
    assert applied == []
    conn = sqlite3.connect(db)
    status = conn.execute("SELECT status FROM review_queue WHERE queue_id=?", ("qid-1",)).fetchone()
    conn.close()
    assert status[0] == "pending"


def test_apply_all_matching_generation_reaches_apply(tmp_path):
    db = tmp_path / "review.db"
    _seed_pending(db)
    (tmp_path / "qsleep" / "ledger").mkdir(parents=True)
    mod = load_module("dra05_ok", "clm_lib/routes_write.py")
    applied = _wire(mod, db, tmp_path)
    result = mod.handle_qjobs_apply_all({
        "candidate_type": "metadata_enrich",
        "limit": 10,
        "generation": "live-gen-1",
    })
    assert result["ok"] is True
    assert result.get("applied") == 1
    assert len(applied) == 1


def test_apply_all_omit_generation_refuses(tmp_path):
    db = tmp_path / "review.db"
    _seed_pending(db)
    (tmp_path / "qsleep" / "ledger").mkdir(parents=True)
    mod = load_module("dra05_omit", "clm_lib/routes_write.py")
    applied = _wire(mod, db, tmp_path)
    result = mod.handle_qjobs_apply_all({"candidate_type": "metadata_enrich", "limit": 10})
    assert result["ok"] is False
    assert result.get("error_name") == "GENERATION_MISSING"
    assert result.get("skipped") == "generation_missing"
    assert applied == []


def test_apply_all_mid_batch_pause_keeps_remaining(tmp_path):
    db = tmp_path / "review.db"
    extra = [("qid-2", "metadata_enrich", json.dumps({"target_id": 2}), "[]", "pending", "2026-01-02")]
    _seed_pending(db, extras=extra)
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    mod = load_module("dra05_mid", "clm_lib/routes_write.py")
    applied = []

    def _apply(body):
        applied.append(body)
        (ledger / "qnight_pause.json").write_text("{}", encoding="utf-8")
        return {"ok": True, "applied_point_id": 9, "mode": "test"}

    mod.HOME = tmp_path
    mod.SERVER_GENERATION = "live-gen-1"
    mod._bind_api_globals = lambda: None
    mod.connect = lambda: sqlite3.connect(db)
    mod._ensure_review_table = lambda _conn: None
    mod._apply_log = lambda _msg: None
    mod.handle_review_apply = _apply
    result = mod.handle_qjobs_apply_all({
        "candidate_type": "metadata_enrich",
        "limit": 10,
        "generation": "live-gen-1",
    })
    assert result["ok"] is False
    assert result.get("skipped") == "paused"
    assert result.get("applied") == 1
    assert len(applied) == 1
    conn = sqlite3.connect(db)
    leftover = conn.execute(
        "SELECT status FROM review_queue WHERE queue_id=?", ("qid-2",)
    ).fetchone()
    conn.close()
    assert leftover[0] == "pending"


def test_apply_all_reject_path_pause_leaves_pending(tmp_path):
    db = tmp_path / "review.db"
    extra = [(
        "qid-r", "redistill_candidate",
        json.dumps({"point": "x", "source_ids": [1], "confidence": 0}),
        "[]", "pending", "2026-01-02",
    )]
    _seed_pending(db, extras=extra)
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    mod = load_module("dra05_rej_pause", "clm_lib/routes_write.py")
    applied = []

    def _score(_conn, _content, _sids, _conf, _extra):
        (ledger / "qnight_pause.json").write_text("{}", encoding="utf-8")
        return {"approve": False, "reason": "low_faith", "faithfulness": 0.1}

    def _apply(body):
        applied.append(body)
        return {"ok": True, "applied_point_id": 9, "mode": "test"}

    mod.HOME = tmp_path
    mod.SERVER_GENERATION = "live-gen-1"
    mod._bind_api_globals = lambda: None
    mod.connect = lambda: sqlite3.connect(db)
    mod._ensure_review_table = lambda _conn: None
    mod._apply_log = lambda _msg: None
    mod.handle_review_apply = _apply
    import sys, types
    adj = types.ModuleType("clm_lib.auto_adjudicate")
    adj.score_redistill_candidate = _score
    sys.modules["clm_lib.auto_adjudicate"] = adj
    result = mod.handle_qjobs_apply_all({
        "candidate_type": "redistill_candidate",
        "limit": 10,
        "generation": "live-gen-1",
    })
    assert result["ok"] is False
    assert result.get("skipped") == "paused"
    assert applied == []
    conn = sqlite3.connect(db)
    leftover = conn.execute(
        "SELECT status FROM review_queue WHERE queue_id=?", ("qid-r",)
    ).fetchone()
    conn.close()
    assert leftover[0] == "pending"
