"""Regression tests for read-only job status observation."""

from __future__ import annotations

import importlib.util
import json
import time
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[1]
MODE_MANAGER = ROOT / "bin" / "mode_manager.py"
ROUTES_READ = ROOT / "bin" / "clm_lib" / "routes_read.py"


def _load_mode_manager() -> ModuleType:
    spec = importlib.util.spec_from_file_location("mode_manager_purity_test", MODE_MANAGER)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ("name", "payload"),
    (
        ("qsleep.lock", {"pid": 999999}),
        ("bm25.running", {"pid": 999999}),
        ("qsleep.lock", "{not-json"),
    ),
)
def test_snapshot_never_reclaims_stale_markers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    payload: dict | str,
) -> None:
    module = _load_mode_manager()
    monkeypatch.setattr(module, "LEDGER", tmp_path)
    monkeypatch.setattr(module, "_owner_alive", lambda _pid, *_record: False)
    monkeypatch.setattr(module, "_proc_name", lambda _pid: "")
    marker = tmp_path / name
    if isinstance(payload, dict):
        marker.write_text(json.dumps(payload), encoding="utf-8")
    else:
        marker.write_text(payload, encoding="utf-8")
    original = marker.read_bytes()

    assert module.job_running_snapshot() is False
    assert marker.read_bytes() == original

    assert module.job_running() is False
    assert not marker.exists()


@pytest.mark.parametrize("name", ("qsleep.lock", "bm25.running"))
def test_active_pid_marker_is_preserved(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
) -> None:
    module = _load_mode_manager()
    monkeypatch.setattr(module, "LEDGER", tmp_path)
    monkeypatch.setattr(module, "_owner_alive", lambda pid, *_record: pid == 12345)
    monkeypatch.setattr(module, "_proc_name", lambda pid: "python.exe" if pid == 12345 else "")
    marker = tmp_path / name
    marker.write_text(json.dumps({"pid": 12345}), encoding="utf-8")

    assert module.job_running_snapshot() is True
    assert module.job_running() is True
    assert marker.exists()


def test_active_lease_is_observed_without_mutation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_mode_manager()
    monkeypatch.setattr(module, "LEDGER", tmp_path)
    leases = tmp_path / "cluster_leases"
    leases.mkdir()
    lease = leases / "metadata.lease"
    lease.write_text(
        json.dumps({"leased_at": time.time(), "ttl": 600}),
        encoding="utf-8",
    )
    original = lease.read_bytes()

    assert module.job_running_snapshot() is True
    assert lease.read_bytes() == original


def test_read_routes_and_cli_use_only_pure_snapshot() -> None:
    routes = ROUTES_READ.read_text(encoding="utf-8")
    mode_manager = MODE_MANAGER.read_text(encoding="utf-8")

    assert routes.count("_mm.job_running_snapshot()") == 3
    assert "_mm.job_running()" not in routes
    cli_status = mode_manager.split('if act == "status":', 1)[1].split(
        'elif act == "set":',
        1,
    )[0]
    assert "job_running_snapshot()" in cli_status
    assert '"job_running": job_running()' not in cli_status
