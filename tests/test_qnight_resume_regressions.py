"""Regression tests for resumable bounded QNight passes.

A phase backlog is intentionally processed in bounded sweeps. The resident must
schedule the next sweep from durable partial state even when no new raw or
metadata work arrives, and a resumed run must not inherit an old failure label.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
QSLEEP = ROOT / "qsleep"
BIN = QSLEEP / "bin"
sys.path.insert(0, str(BIN))
sys.path.insert(0, str(QSLEEP))


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


runner = _load("clm_qnight_runner", BIN / "clm_qnight_runner.py")
resident = _load("test_qnight_resume_resident", BIN / "clm_qnight_resident.py")


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ({"status": "partial", "incomplete": True, "stopped_before": "p4_purge"}, True),
        ({"status": "partial", "incomplete": False}, False),
        ({"status": "partial", "incomplete": True, "paused": True}, False),
        ({"status": "failed", "incomplete": True, "failed": True}, False),
        ({"status": "running", "incomplete": True}, False),
    ],
)
def test_resume_pending_requires_unpaused_partial_backlog(monkeypatch, tmp_path, state, expected):
    state_path = tmp_path / "qnight_state.json"
    state_path.write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(resident, "STATE", state_path)

    assert resident.resume_pending() is expected


def test_cycle_resumes_partial_without_new_ingest(monkeypatch):
    calls = []
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 0)
    monkeypatch.setattr(resident, "has_work", lambda: False)
    monkeypatch.setattr(resident, "resume_pending", lambda: True)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "_log", lambda message: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: None)
    monkeypatch.setattr(
        resident,
        "run_qnight_low",
        lambda with_qsleep=False: calls.append(with_qsleep) or True,
    )

    assert resident.cycle() == "ran"
    assert calls == [True]


def test_new_run_clears_stale_failure_telemetry(monkeypatch, tmp_path):
    state_path = tmp_path / "qnight_state.json"
    state_path.write_text(
        json.dumps({
            "run_id": "qnight-old",
            "status": "partial",
            "last_failed": "p3_rerank",
            "failed_phases": ["p3_rerank"],
            "phase_error": "old failure",
            "partial": True,
            "incomplete": True,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(runner, "STATE", state_path)
    monkeypatch.setattr(runner, "_RUN_ID", None)
    monkeypatch.setattr(runner, "_read_pipeline_config", lambda *args, **kwargs: {}, raising=False)

    runner._state({"running": True, "current": "start", "done": [], "results": {}})
    state = json.loads(state_path.read_text(encoding="utf-8"))

    assert state["status"] == "running"
    assert state["phase"] == "start"
    assert "last_failed" not in state
    assert "failed_phases" not in state
    assert "phase_error" not in state
    assert "partial" not in state
    assert "incomplete" not in state
