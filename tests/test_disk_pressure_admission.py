from __future__ import annotations

import importlib.util
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "bin" / "clm_lib" / "disk_pressure.py"


def load_module():
    spec = importlib.util.spec_from_file_location("disk_pressure_under_test", MODULE_PATH)
    # Check the spec BEFORE module_from_spec: a None spec must fail as a clear assert,
    # not as an AttributeError inside importlib.
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def clear_samples(_disk_number, _interval_s):
    return {"queue_estimate": 0.1, "avg_read_ms": 2.0, "avg_write_ms": 3.0,
            "avg_latency_ms": 2.5, "busy_pct": 10.0}


def hot_samples(_disk_number, _interval_s):
    return {"queue_estimate": 3.0, "avg_read_ms": 30.0, "avg_write_ms": 28.0,
            "avg_latency_ms": 29.0, "busy_pct": 95.0}


def test_multi_sample_pressure_writes_durable_reason(tmp_path, monkeypatch):
    module = load_module()
    monkeypatch.setenv("CLM_DISK_PRESSURE_SAMPLES", "3")
    monkeypatch.setenv("CLM_DISK_PRESSURE_INTERVAL_SEC", "0.1")
    status_path = tmp_path / "status.json"
    evidence_path = tmp_path / "deferred.jsonl"

    result = module.disk_pressure_decision(
        "metadata", tmp_path / "librarian.db", now=1000.0,
        disk_number=1, sample_fn=hot_samples,
        status_path=status_path, evidence_path=evidence_path)

    assert result["defer"] is True
    assert result["reason"] == "DISK_PRESSURE_DEFERRED"
    assert len(result["samples"]) == 3
    assert json.loads(status_path.read_text(encoding="utf-8"))["reason"] == "DISK_PRESSURE_DEFERRED"
    assert json.loads(evidence_path.read_text(encoding="utf-8").splitlines()[0])["job"] == "metadata"


def test_single_hot_sample_does_not_trip_consecutive_gate(tmp_path, monkeypatch):
    module = load_module()
    monkeypatch.setenv("CLM_DISK_PRESSURE_SAMPLES", "3")
    rows = iter([hot_samples(1, 1), clear_samples(1, 1), clear_samples(1, 1)])
    result = module.disk_pressure_decision(
        "capture", tmp_path / "librarian.db", now=1000.0,
        disk_number=1, sample_fn=lambda *_: next(rows),
        status_path=tmp_path / "status.json", evidence_path=tmp_path / "events.jsonl")
    assert result["defer"] is False
    assert result["reason"] == "DISK_PRESSURE_CLEAR"


def test_boot_stagger_precedes_sampling_and_is_job_ordered(tmp_path, monkeypatch):
    module = load_module()
    monkeypatch.setenv("CLM_BOOT_WRITER_STAGGER_SEC", "180")
    calls = []
    result = module.writer_admission_decision(
        "metadata", tmp_path / "librarian.db", now=1000.0,
        boot_time_fn=lambda: 900.0, disk_number=1,
        sample_fn=lambda *_: calls.append(True) or clear_samples(1, 1),
        status_path=tmp_path / "status.json", evidence_path=tmp_path / "events.jsonl")
    assert result["defer"] is True
    assert result["reason"] == "BOOT_WRITER_STAGGER_DEFERRED"
    assert result["stagger_until_s"] == 360.0
    assert calls == []


def test_api_restart_contract_does_not_touch_model_ports():
    text = (ROOT / "bin" / "Q_S_task_action.ps1").read_text(encoding="utf-8")
    assert "$restartPorts = @(8082)" in text
    assert "'(8082|8088|8090|8092)" not in text
    assert "-m q_agent" not in text
    assert "http://127.0.0.1:8090/health" not in text


def _missing_psutil(_disk_number, _interval_s):
    raise ModuleNotFoundError("No module named 'psutil'")


def test_psutil_missing_defers_but_reports_it_never_measured(tmp_path, monkeypatch):
    """fail_closed still blocks the writer, but the decision must not claim a reading.

    A missing dependency is a CONFIGURATION fault, not a hot disk. Blocking is the
    deliberate behaviour; calling it DISK_PRESSURE_DEFERRED is the defect, because the
    operator then goes looking for disk contention that no sample ever showed.
    """
    module = load_module()
    monkeypatch.setenv("CLM_DISK_PRESSURE_SAMPLES", "3")
    status_path = tmp_path / "status.json"

    result = module.disk_pressure_decision(
        "capture", tmp_path / "librarian.db", now=1000.0,
        disk_number=1, sample_fn=_missing_psutil,
        status_path=status_path, evidence_path=tmp_path / "events.jsonl")

    assert result["defer"] is True
    assert result["pressure"] is True
    assert result["measured"] is False
    assert result["unmeasured"] is True
    assert result["samples"] == []
    assert result["reason"] == module.UNMEASURED_REASON
    assert "ModuleNotFoundError" in (result["error"] or "")
    # pressure=True with samples==[] is the shape that must stay distinguishable from
    # pressure=True computed FROM samples. Asserting defer alone cannot tell them apart.
    assert json.loads(status_path.read_text(encoding="utf-8"))["measured"] is False


def test_unmeasured_job_does_not_move_the_shared_recovery_clock(tmp_path, monkeypatch):
    """One status file serves four jobs, so an unmeasured job must not defer the others.

    Measured: a psutil-less `capture` stamped last_pressure_at every ~5 minutes for
    7.008 days (3992 of 4015 ledger rows). That forced recovering=True on `metadata`,
    whose own 3 samples were clean by three orders of magnitude (busy_pct 0.1 against a
    90.0 threshold). Nothing was ever wrong with the disk.
    """
    module = load_module()
    monkeypatch.setenv("CLM_DISK_PRESSURE_SAMPLES", "3")
    monkeypatch.setenv("CLM_DISK_PRESSURE_RECOVERY_SEC", "120")
    status_path = tmp_path / "status.json"
    evidence_path = tmp_path / "events.jsonl"

    blocked = module.disk_pressure_decision(
        "capture", tmp_path / "librarian.db", now=1000.0,
        disk_number=1, sample_fn=_missing_psutil,
        status_path=status_path, evidence_path=evidence_path)
    assert blocked["defer"] is True
    assert blocked["last_pressure_at"] == 0.0

    neighbour = module.disk_pressure_decision(
        "metadata", tmp_path / "librarian.db", now=1001.0,
        disk_number=1, sample_fn=clear_samples,
        status_path=status_path, evidence_path=evidence_path)
    assert neighbour["measured"] is True
    assert neighbour["recovering"] is False
    assert neighbour["defer"] is False
    assert neighbour["reason"] == "DISK_PRESSURE_CLEAR"


def test_measured_pressure_does_move_the_clock(tmp_path, monkeypatch):
    """Positive control for the test above.

    Without this, "the clock did not move" would also pass on a build where the clock
    never moves at all -- and the recovery window, which is the real protection, would
    be silently dead.
    """
    module = load_module()
    monkeypatch.setenv("CLM_DISK_PRESSURE_SAMPLES", "3")
    monkeypatch.setenv("CLM_DISK_PRESSURE_RECOVERY_SEC", "120")
    status_path = tmp_path / "status.json"
    evidence_path = tmp_path / "events.jsonl"

    hot = module.disk_pressure_decision(
        "capture", tmp_path / "librarian.db", now=1000.0,
        disk_number=1, sample_fn=hot_samples,
        status_path=status_path, evidence_path=evidence_path)
    assert hot["measured"] is True and hot["pressure"] is True
    assert hot["last_pressure_at"] == 1000.0

    soon = module.disk_pressure_decision(
        "metadata", tmp_path / "librarian.db", now=1010.0,
        disk_number=1, sample_fn=clear_samples,
        status_path=status_path, evidence_path=evidence_path)
    assert soon["pressure"] is False
    assert soon["recovering"] is True
    assert soon["defer"] is True
    assert soon["reason"] == "DISK_PRESSURE_DEFERRED"
