import importlib.util
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONTROLLER = ROOT / "qsleep" / "controller"
SCHEMA = ROOT / "qsleep" / "schema"
for path in (str(CONTROLLER), str(SCHEMA)):
    if path not in sys.path:
        sys.path.insert(0, path)

import cluster_runner
import loop_orchestrator


def test_front_tier_qsleep_defaults_are_triple():
    assert cluster_runner.MAX_RAW_TURNS == 15
    assert cluster_runner.MAX_DISTILLED == 24
    assert cluster_runner.MAX_RAG == 24
    assert cluster_runner._DEFAULT_PACKET_MAX_TOKENS == 9000
    assert loop_orchestrator._DEFAULT_FRONT_TIER_CONTEXT_MULTIPLIER == 3


def test_api_prompt_inlines_artifacts_with_triple_budget(tmp_path, monkeypatch):
    raw = tmp_path / "raw_packet.json"
    candidate = tmp_path / "candidate.v001.json"
    audit = tmp_path / "audit.v001.json"
    raw.write_text(json.dumps({"raw_turns": [{"id": "r1", "text": "RAW_SENTINEL"}]}), encoding="utf-8")
    candidate.write_text(json.dumps({"findings": ["CANDIDATE_SENTINEL"]}), encoding="utf-8")
    audit.write_text(json.dumps({"findings_audit": ["AUDIT_SENTINEL"]}), encoding="utf-8")
    monkeypatch.delenv("QSLEEP_FRONT_TIER_CONTEXT_MULTIPLIER", raising=False)
    monkeypatch.delenv("QSLEEP_API_CONTEXT_BASE_TOKENS", raising=False)
    prompt = loop_orchestrator._api_prompt_with_context("skill", {
        "raw_packet_path": str(raw),
        "candidate_path": str(candidate),
        "audit_path": str(audit),
    }, tmp_path)
    assert "front-tier x3; max_tokens=9000" in prompt
    assert "RAW_SENTINEL" in prompt
    assert "CANDIDATE_SENTINEL" in prompt
    assert "AUDIT_SENTINEL" in prompt


def test_empty_candidate_is_terminal_audit_clean(tmp_path, monkeypatch):
    run_dir = tmp_path
    skills = ROOT / "qsleep" / "skills"
    raw = run_dir / "raw_packet.json"
    raw.write_text(json.dumps({"raw_turns": [], "distilled_points": [], "rag_chunks": []}), encoding="utf-8")
    (run_dir / "machine_report.json").write_text(json.dumps({
        "raw_ids": [], "distilled_point_ids": [], "rag_chunk_ids": [], "vector_chunk_ids": []
    }), encoding="utf-8")
    (run_dir / "cluster_meta.json").write_text(json.dumps({"cluster_id": "empty-cluster"}), encoding="utf-8")
    candidate = run_dir / "candidate.v001.json"
    candidate.write_text(json.dumps({
        "version": "v001", "cluster_id": "empty-cluster", "generated_at": "2026-07-25T00:00:00Z",
        "candidate_only": True, "findings": []
    }), encoding="utf-8")

    audit_payload = {
        "audit_version": "v001", "candidate_version": "v001",
        "findings_audit": [], "overall": "needs_fix"
    }

    def fake_run(prompt, output_dir, timeout=900, phase="hermes"):
        task = loop_orchestrator._extract_task_from_prompt(prompt)
        (output_dir / task["output_file"]).write_text(json.dumps(audit_payload), encoding="utf-8")
        return loop_orchestrator.subprocess.CompletedProcess(["fake"], 0, json.dumps(audit_payload), "")

    monkeypatch.setattr(loop_orchestrator, "_run_hermes", fake_run)
    audit_path = loop_orchestrator.step_qdreamer1(run_dir, candidate, raw, skills)
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    assert audit["overall"] == "pass"
    assert audit["terminal_reason"] == "no_actionable_findings"
    marker = loop_orchestrator.step_qdreamer2(run_dir, candidate, audit_path, raw, skills)
    assert marker.name == "audit_clean.marker"
    final_candidate = json.loads(candidate.read_text(encoding="utf-8"))
    assert final_candidate["status"] == "audit_clean"


def test_operation_log_clock_uses_local_timezone(tmp_path, monkeypatch):
    run_dir = tmp_path / "runs" / "run-1"
    run_dir.mkdir(parents=True)
    (tmp_path / "ledger").mkdir()
    class FakeLocal:
        def strftime(self, fmt):
            assert fmt == "%H:%M:%S"
            return "16:42:00"
    monkeypatch.setattr(loop_orchestrator, "_display_now", lambda: FakeLocal())
    loop_orchestrator._log_event(run_dir, "timezone_probe")
    line = (tmp_path / "ledger" / "qsleep.log").read_text(encoding="utf-8")
    assert line.startswith("[16:42:00]")
    assert "event=timezone_probe" in line
