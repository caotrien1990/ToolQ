# -*- coding: utf-8 -*-
"""Isolated witnesses: audit_clean meta stamp + QSLEEP_LEASE_TTL_SEC."""
from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
KICK = ROOT / "qsleep" / "controller" / "kick_qsleep.py"
for path in (str(ROOT / "qsleep" / "controller"), str(ROOT / "qsleep" / "schema"), str(ROOT / "qsleep" / "ledger")):
    if path not in sys.path:
        sys.path.insert(0, path)

import artifact_schemas as sc
import kick_qsleep as kick
import loop_orchestrator as lo


def _src() -> str:
    return KICK.read_text(encoding="utf-8-sig")


def _write(path: Path, data) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def _fixture_run(tmp_path: Path, *, stamp_marker: bool, stamp_meta_clean: bool) -> Path:
    run = tmp_path / "run"
    run.mkdir()
    raw = {
        "raw_turns": [{"id": 1, "text": "actual source"}],
        "distilled_points": [],
        "rag_chunks": [],
    }
    _write(run / "raw_packet.json", raw)
    _write(run / "machine_report.json", {
        "cluster_id": "raw-1-abc123def0",
        "raw_ids": [1],
        "distilled_point_ids": [],
        "rag_chunk_ids": [],
        "vector_chunk_ids": [],
    })
    cand = sc.make_mock_candidate()
    cand["candidate_only"] = True
    cp = run / "candidate.v001.json"
    _write(cp, cand)
    audit = sc.make_mock_audit("v001")
    ap = run / "audit.v001.json"
    _write(ap, audit)
    meta = {
        "cluster_id": "raw-1-abc123def0",
        "loop_count": 1,
        "latest_candidate": str(cp),
        "latest_audit": str(ap),
        "final_candidate": str(cp) if stamp_meta_clean else None,
        "status": "audit_clean" if stamp_meta_clean else "qdre2_running",
        "stopped_reason": None,
        "bail_out": False,
    }
    _write(run / "cluster_meta.json", meta)
    if stamp_marker:
        marker = {
            "status": "audit_clean",
            "final_candidate": str(cp),
            "final_audit": str(ap),
            "version": "001",
            "candidate_hash": hashlib.sha256(cp.read_bytes()).hexdigest(),
            "source_hash": hashlib.sha256((run / "raw_packet.json").read_bytes()).hexdigest(),
            "policy_hash": lo._audit_policy_hash(),
        }
        _write(run / "audit_clean.marker", marker)
    return run


def test_lease_ttl_default_and_clamp(monkeypatch):
    monkeypatch.delenv("QSLEEP_LEASE_TTL_SEC", raising=False)
    assert kick._lease_ttl_sec() == 1800
    monkeypatch.setenv("QSLEEP_LEASE_TTL_SEC", "599")
    assert kick._lease_ttl_sec() == 600
    monkeypatch.setenv("QSLEEP_LEASE_TTL_SEC", "7201")
    assert kick._lease_ttl_sec() == 7200
    monkeypatch.setenv("QSLEEP_LEASE_TTL_SEC", "2400")
    assert kick._lease_ttl_sec() == 2400
    monkeypatch.setenv("QSLEEP_LEASE_TTL_SEC", "nope")
    assert kick._lease_ttl_sec() == 1800


def test_kick_wires_the_lease_ttl_knob():
    # This file owns the QSLEEP_LEASE_TTL_SEC knob. Which argument each lease call
    # carries (the scope's run_id, ttl=lease_ttl) is pinned once, by AST, in
    # test_tq10_ds010307::test_ds07_kick_passes_run_id; a second spelling pin here
    # demanded scope["run_id"] on acquire, which kick does not spell, and was red.
    src = _src()
    assert "lease_ttl = _lease_ttl_sec()" in src
    assert "qsleep-lease-beat" in src


def test_step_qdreamer2_pass_stamps_meta(tmp_path):
    run = _fixture_run(tmp_path, stamp_marker=False, stamp_meta_clean=False)
    cp = run / "candidate.v001.json"
    ap = run / "audit.v001.json"
    with patch.object(lo, "_load_skill", return_value=""):
        out = lo.step_qdreamer2(run, cp, ap, run / "raw_packet.json", run)
    assert out == run / "audit_clean.marker"
    meta = json.loads((run / "cluster_meta.json").read_text(encoding="utf-8"))
    assert meta["status"] == "audit_clean"
    assert meta["final_candidate"] == str(cp)
    assert meta["latest_audit"] == str(ap)
    marker = json.loads(out.read_text(encoding="utf-8"))
    assert marker["status"] == "audit_clean"
    assert marker["final_candidate"] == str(cp)


def test_loop_until_clean_stamps_meta_when_marker_exists(tmp_path):
    run = _fixture_run(tmp_path, stamp_marker=True, stamp_meta_clean=False)
    meta = lo.loop_until_clean(run, run)
    assert meta["status"] == "audit_clean"
    assert meta["final_candidate"] == str(run / "candidate.v001.json")
    on_disk = json.loads((run / "cluster_meta.json").read_text(encoding="utf-8"))
    assert on_disk["status"] == "audit_clean"
    assert on_disk["final_candidate"] == str(run / "candidate.v001.json")
