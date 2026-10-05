# -*- coding: utf-8 -*-
"""Isolated witnesses for N31-01 persist, R31-02 version bind, R31-01 local HTTP."""
from __future__ import annotations

import ast
import hashlib
import json
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
LOOP = ROOT / "qsleep" / "controller" / "loop_orchestrator.py"
for path in (str(ROOT / "qsleep" / "controller"), str(ROOT / "qsleep" / "schema")):
    if path not in sys.path:
        sys.path.insert(0, path)

import artifact_schemas as sc
import loop_orchestrator as lo


def _src() -> str:
    return LOOP.read_text(encoding="utf-8-sig")


def test_r31_01_local_routes_http_not_hermes_base():
    src = _src()
    tree = ast.parse(src)
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_run_hermes")
    text = ast.get_source_segment(src, fn) or ""
    assert "_run_api_model" in text
    assert "in ('local', 'hermes', '')" in text or 'in ("local", "hermes", "")' in text
    local_idx = text.find("in ('local', 'hermes', '')")
    if local_idx < 0:
        local_idx = text.find('in ("local", "hermes", "")')
    api_idx = text.find("_run_api_model", local_idx)
    hermes_idx = text.find("HERMES_BASE", local_idx)
    assert api_idx != -1
    assert hermes_idx == -1 or api_idx < hermes_idx


def test_n31_01_wrong_evidence_persists_fail(tmp_path):
    run = tmp_path
    raw = run / "raw_packet.json"
    raw.write_text(json.dumps({
        "raw_turns": [{"id": 1, "text": "actual source"}],
        "distilled_points": [],
        "rag_chunks": [],
    }), encoding="utf-8")
    cand = sc.make_mock_candidate()
    cand["candidate_only"] = True
    cand["findings"][0]["evidence_snippet"] = "not in source"
    cp = run / "candidate.v001.json"
    cp.write_text(json.dumps(cand), encoding="utf-8")
    audit = sc.make_mock_audit()
    ap = run / "audit.v001.json"
    ap.write_text(json.dumps(audit), encoding="utf-8")
    with patch.object(lo, "_load_skill", return_value=""), \
            patch.object(lo, "_update_meta"), \
            patch.object(lo, "_get_grounded_ids", return_value=["1"]), \
            patch.object(lo, "_run_hermes", return_value=lo.subprocess.CompletedProcess(
                ["mock"], 0, json.dumps(audit), "")), \
            patch.object(lo, "_load_meta", return_value={"cluster_id": "fixture"}):
        out = lo.step_qdreamer1(run, cp, raw, run)
        on_disk = json.loads(ap.read_text(encoding="utf-8"))
    assert out == ap
    assert on_disk["overall"] == "needs_fix"
    ok, errs = sc.validate_audit(on_disk)
    assert ok, errs
    assert on_disk["findings_audit"][0]["audit_status"] == "fail"
    assert on_disk["findings_audit"][0]["source_ids_grounded"] is True
    assert on_disk["findings_audit"][0]["evidence_matches"] is False


def test_n31_01_synthesized_missing_entry_validates(tmp_path):
    run = tmp_path
    raw = run / "raw_packet.json"
    raw.write_text(json.dumps({
        "raw_turns": [{"id": 1, "text": "actual source"}],
        "distilled_points": [],
        "rag_chunks": [],
    }), encoding="utf-8")
    cand = sc.make_mock_candidate()
    cp = run / "candidate.v001.json"
    cp.write_text(json.dumps(cand), encoding="utf-8")
    a = sc.make_mock_audit()
    a["findings_audit"] = []
    with patch.object(lo, "_load_skill", return_value=""), \
            patch.object(lo, "_update_meta"), \
            patch.object(lo, "_get_grounded_ids", return_value=["1"]), \
            patch.object(lo, "_run_hermes"), \
            patch.object(lo, "_load_or_recover_hermes_output", return_value=a):
        out = lo.step_qdreamer1(run, cp, raw, run)
    persisted = json.loads(out.read_text(encoding="utf-8"))
    ok, errs = sc.validate_audit(persisted)
    assert ok, errs
    assert persisted["overall"] == "needs_fix"
    assert persisted["terminal_reason"] == "incomplete_findings_audit"
    entry = persisted["findings_audit"][0]
    assert entry["source_ids_grounded"] is False
    assert entry["evidence_matches"] is False
    assert entry["audit_status"] == "fail"


def test_n31_01_semantic_fail_not_revived(tmp_path):
    run = tmp_path
    raw = run / "raw_packet.json"
    raw.write_text(json.dumps({
        "raw_turns": [{"id": 1, "text": "actual source evidence here"}],
        "distilled_points": [],
        "rag_chunks": [],
    }), encoding="utf-8")
    cand = sc.make_mock_candidate()
    cand["findings"][0]["evidence_snippet"] = "actual source evidence here"
    cp = run / "candidate.v001.json"
    cp.write_text(json.dumps(cand), encoding="utf-8")
    audit = sc.make_mock_audit()
    audit["findings_audit"][0]["audit_status"] = "fail"
    audit["findings_audit"][0]["notes"] = "semantic fail"
    with patch.object(lo, "_load_skill", return_value=""), \
            patch.object(lo, "_update_meta"), \
            patch.object(lo, "_get_grounded_ids", return_value=["1"]), \
            patch.object(lo, "_run_hermes"), \
            patch.object(lo, "_load_or_recover_hermes_output", return_value=audit):
        out = lo.step_qdreamer1(run, cp, raw, run)
    persisted = json.loads(out.read_text(encoding="utf-8"))
    assert persisted["findings_audit"][0]["semantic_audit_status"] == "fail"
    assert persisted["findings_audit"][0]["audit_status"] == "fail"
    assert persisted["overall"] == "needs_fix"


def test_r31_02_stale_v999_over_v001_rejected(tmp_path):
    run = tmp_path
    cand = sc.make_mock_candidate()
    cp = run / "candidate.v001.json"
    cp.write_text(json.dumps(cand), encoding="utf-8")
    raw = run / "raw_packet.json"
    raw.write_text(json.dumps({
        "raw_turns": [{"id": 1, "text": "actual source"}],
        "distilled_points": [],
        "rag_chunks": [],
    }), encoding="utf-8")
    bad = sc.make_mock_audit("v999")
    ap = run / "audit.v001.json"
    ap.write_text(json.dumps(bad), encoding="utf-8")
    marker = run / "audit_clean.marker"
    marker.write_text(json.dumps({
        "status": "audit_clean",
        "final_candidate": str(cp),
        "final_audit": str(ap),
        "version": "001",
        "candidate_hash": hashlib.sha256(cp.read_bytes()).hexdigest(),
        "source_hash": hashlib.sha256(raw.read_bytes()).hexdigest(),
        "policy_hash": lo._audit_policy_hash(),
    }), encoding="utf-8")
    r = lo._resume_artifacts(run, ["1"])
    assert r[2] is False
