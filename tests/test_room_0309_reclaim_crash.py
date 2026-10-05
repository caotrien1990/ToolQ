# pyright: reportArgumentType=false
"""A killed Windows worker must not leave a new reclaim marker forever."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from test_room_0309_lease_state import lm

pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows kernel delete-on-close contract")


def test_worker_crash_releases_new_reclaim_marker(tmp_path):
    source = str(Path(lm.__file__).resolve())
    code = """
import importlib.util,sys,os
s=importlib.util.spec_from_file_location('lease',sys.argv[1]);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
manager=m.LeaseManager(sys.argv[2])
assert manager.acquire('cluster','owner',ttl=-1)
# Simulate a worker exiting while its reclaim mutation is in progress.
manager._read_lease_unsafe=lambda cid: os._exit(23)
manager.acquire('cluster','new')
"""
    result = subprocess.run([sys.executable, "-c", code, source, str(tmp_path)], capture_output=True, timeout=15)
    assert result.returncode == 23, result.stderr
    assert not (tmp_path / "cluster_leases/.cluster.reclaim").exists()
    manager = lm.LeaseManager(str(tmp_path))
    assert manager.acquire("cluster", "after-crash")


def test_active_reclaim_blocks_other_and_marker_disappears(tmp_path, monkeypatch):
    owner = lm.LeaseManager(str(tmp_path))
    other = lm.LeaseManager(str(tmp_path))
    assert owner.acquire("cluster", "owner", ttl=-1)
    read = owner._read_lease_unsafe
    attempts = []
    def interleaved(cid):
        attempts.append(other.acquire(cid, "intruder"))
        return read(cid)
    monkeypatch.setattr(owner, "_read_lease_unsafe", interleaved)
    assert owner.acquire("cluster", "new")
    assert attempts and not any(attempts)
    assert not (tmp_path / "cluster_leases/.cluster.reclaim").exists()


def test_legacy_marker_without_owner_is_not_guessed_stale(tmp_path):
    manager = lm.LeaseManager(str(tmp_path))
    marker = tmp_path / "cluster_leases/.cluster.reclaim"
    marker.write_text("", encoding="utf-8")
    os.utime(marker, (1, 1))
    assert manager.acquire("cluster", "owner") is False
    assert marker.exists()


@pytest.mark.parametrize("ttl", [True, float("inf"), float("nan"), "invalid"])
def test_renew_rejects_bad_ttl_without_poisoning_lease(tmp_path, ttl):
    manager = lm.LeaseManager(str(tmp_path))
    assert manager.acquire("cluster", "owner")
    path = manager._lease_path("cluster")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="ttl"):
        manager.renew("cluster", "owner", ttl=ttl)
    assert path.read_bytes() == before
    assert json.loads(before)["run_id"] == "owner"
