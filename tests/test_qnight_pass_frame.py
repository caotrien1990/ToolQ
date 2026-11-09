"""WHY: a dead pass must not reserve clusters for a heartbeat TTL."""
import importlib.util
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_qnight_admission_resident import resident  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def lease():
    return load("_pass_frame_lease", "qsleep/ledger/lease_manager.py")


def test_dead_child_lease_is_immediately_reclaimable(lease, tmp_path):
    # The child exits without finally/release, like a killed pass; no live service.
    code = (
        "import os,sys; from qsleep.ledger.lease_manager import LeaseManager; "
        "m=LeaseManager(sys.argv[1]); assert m.acquire('cluster','dead-pass',ttl=1800); "
        "os._exit(0)"
    )
    subprocess.run([sys.executable, "-c", code, str(tmp_path)], cwd=ROOT,
                   check=True, timeout=30)
    record = json.loads((tmp_path / "cluster_leases/cluster.lease").read_text())
    assert time.time() - record["leased_at"] < record["ttl"]
    manager = lease.LeaseManager(str(tmp_path))
    assert not manager.is_leased("cluster"), "dead owner must not wait 1800 seconds"
    assert manager.acquire("cluster", "successor", ttl=1800)
    assert not manager.release("cluster", run_id="dead-pass"), "old pass cannot release successor"


def test_mode_guard_agrees_with_lease_manager_after_child_exit(lease, tmp_path):
    code = (
        "import os,sys; from qsleep.ledger.lease_manager import LeaseManager; "
        "assert LeaseManager(sys.argv[1]).acquire('cluster','dead-pass',ttl=1800); os._exit(0)"
    )
    subprocess.run([sys.executable, "-c", code, str(tmp_path)], cwd=ROOT,
                   check=True, timeout=30)
    mm = load("_pass_frame_mode", "bin/mode_manager.py")
    setattr(mm, "LEDGER", tmp_path)
    assert mm.job_running_snapshot() is False, "resident admission must share lease liveness"
    assert (tmp_path / "cluster_leases/cluster.lease").exists(), "snapshot is read-only"


def test_reused_pid_is_not_the_lease_owner(lease, tmp_path):
    manager = lease.LeaseManager(str(tmp_path))
    assert manager.acquire("cluster", "owner", ttl=1800)
    path = manager._lease_path("cluster")
    record = json.loads(path.read_text())
    # Actual live PID, different birth: never infer ownership from the number.
    record.update(pid=os.getpid(), create_time=1.0, owner_written_at=1.0)
    path.write_text(json.dumps(record))
    assert manager.acquire("cluster", "successor", ttl=1800)


def test_live_and_legacy_leases_remain_exclusive(lease, tmp_path):
    manager = lease.LeaseManager(str(tmp_path))
    assert manager.acquire("live", "owner", ttl=1800)
    assert not lease.LeaseManager(str(tmp_path)).acquire("live", "other", ttl=1800)
    path = manager._lease_path("legacy")
    path.write_text(json.dumps({"cluster_id": "legacy", "run_id": "old",
                                "leased_at": time.time(), "ttl": 1800}))
    assert manager.is_leased("legacy")
    assert not manager.acquire("legacy", "other", ttl=1800)


def test_unknown_identity_is_not_permission_to_reclaim(lease, tmp_path, monkeypatch):
    manager = lease.LeaseManager(str(tmp_path))
    assert manager.acquire("cluster", "owner", ttl=1800)
    monkeypatch.setattr(lease._process_guard(), "owner_state", lambda *args: None)
    assert manager.is_leased("cluster")
    assert not manager.acquire("cluster", "other", ttl=1800)


def test_waiting_job_logs_cluster_owner_expiry_and_next_poll(resident, lease, tmp_path, monkeypatch):
    import clm_qnight_common as common
    monkeypatch.setattr(common, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "LED", tmp_path)
    monkeypatch.setattr(resident, "mm", SimpleNamespace(job_running=lambda: True))
    manager = lease.LeaseManager(str(tmp_path))
    assert manager.acquire("cluster", "owner-pass", ttl=1800)
    lines = []
    monkeypatch.setattr(resident, "_log", lines.append)
    for _ in range(2):
        assert resident.cycle() == "deferred(writer)"
    assert len(lines) == 2, "one explanation per blocked poll"
    assert all(all(s in line for s in ("deferred(writer) admission=job", "cluster", "owner-pass",
                                       "expires_at", "next_poll_at")) for line in lines)


def test_backoff_wait_is_visible_and_does_not_reset_retry(resident, tmp_path, monkeypatch):
    monkeypatch.setattr(resident, "LED", tmp_path)
    monkeypatch.setattr(resident, "HOME", tmp_path)
    state = {"failures": 4, "next_retry_at": time.time() + 900}
    path = tmp_path / "resident_retry.json"
    path.write_text(json.dumps(state))
    lines = []
    monkeypatch.setattr(resident, "_log", lines.append)
    assert resident._cycle_with_backoff() == "deferred(backoff)"
    actual = json.loads(path.read_text())
    assert {key: actual[key] for key in state} == state, "retry timing/history survives schema extension"
    assert lines and "next_retry_at" in lines[0] and "failures=4" in lines[0]


def test_recovery_scan_cannot_remove_a_successor(lease, tmp_path):
    manager = lease.LeaseManager(str(tmp_path))
    assert manager.acquire("cluster", "old-pass", ttl=1800)
    path = manager._lease_path("cluster")
    record = json.loads(path.read_text())
    record.update(create_time=1.0, owner_written_at=1.0)
    path.write_text(json.dumps(record))
    expired = manager.scan_expired_leases()
    assert len(expired) == 1
    successor = lease.LeaseManager(str(tmp_path))
    assert successor.acquire("cluster", "new-pass", ttl=1800)
    assert not manager.rollback_pending("cluster", run_id=expired[0]["run_id"],
                                        require_expired=True)
    assert successor.is_leased("cluster")


def test_renew_preserves_original_process_identity(lease, tmp_path):
    manager = lease.LeaseManager(str(tmp_path))
    assert manager.acquire("cluster", "owner")
    path = manager._lease_path("cluster")
    before = json.loads(path.read_text())
    assert manager.renew("cluster", run_id="owner", ttl=1800)
    after = json.loads(path.read_text())
    for key in ("pid", "create_time", "owner_written_at"):
        assert key in before and before[key] == after[key]
    assert after["leased_at"] >= before["leased_at"]


@pytest.mark.parametrize("record", ["broken json", "[]"])
def test_corrupt_legacy_lease_does_not_pin_resident_forever(tmp_path, record, monkeypatch):
    leases = tmp_path / "cluster_leases"
    leases.mkdir()
    (leases / "bad.lease").write_text(record)
    mm = load("_pass_frame_bad_mode", "bin/mode_manager.py")
    monkeypatch.setattr(mm, "LEDGER", tmp_path)
    assert not mm.job_running_snapshot()
