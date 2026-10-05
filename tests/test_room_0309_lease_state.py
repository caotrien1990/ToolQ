"""Room 0309: lease publication/ownership and truthful lifecycle state."""
import builtins
import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[1]


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    assert spec is not None and spec.loader is not None, path
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


lm = module("_room_lease", "qsleep/ledger/lease_manager.py")
st = module("_room_state", "qsleep/state_io.py")


def test_read_io_error_cannot_steal_a_live_lease(tmp_path, monkeypatch):
    manager = lm.LeaseManager(str(tmp_path))
    assert manager.acquire("cluster", "owner")
    lease = manager._lease_path("cluster")
    before = lease.read_bytes()
    original = builtins.open
    def denied(path, mode="r", *a, **kw):
        if Path(path) == lease and mode == "r":
            raise PermissionError("reader denied")
        return original(path, mode, *a, **kw)
    monkeypatch.setattr(builtins, "open", denied)
    with pytest.raises(PermissionError):
        manager.acquire("cluster", "intruder")
    assert lease.read_bytes() == before


def test_new_manager_cannot_release_without_owner(tmp_path):
    owner = lm.LeaseManager(str(tmp_path))
    assert owner.acquire("cluster", "owner")
    stranger = lm.LeaseManager(str(tmp_path))
    assert stranger.release("cluster") is False
    assert stranger.renew("cluster") is False
    assert stranger.rollback_pending("cluster") is False
    assert owner.is_leased("cluster")
    assert owner.release("cluster") is True


def test_lease_is_never_visible_before_json_complete(tmp_path, monkeypatch):
    manager = lm.LeaseManager(str(tmp_path))
    target = manager._lease_path("cluster")
    original = json.dump
    def slow_dump(data, handle, *a, **kw):
        assert not target.exists(), "exclusive placeholder exposed before complete JSON"
        return original(data, handle, *a, **kw)
    monkeypatch.setattr(lm.json, "dump", slow_dump)
    assert manager.acquire("cluster", "owner")


@pytest.mark.parametrize("value", [[], None, {"ttl": "bad"}, {"run_id": "a", "ttl": float("nan"), "leased_at": 1}])
def test_bad_lease_shape_does_not_crash_or_get_stolen_immediately(tmp_path, value):
    manager = lm.LeaseManager(str(tmp_path))
    target = manager._lease_path("cluster")
    target.write_text(json.dumps(value), encoding="utf-8")
    assert manager.acquire("cluster", "new") is False
    assert manager.scan_expired_leases()[0]["status"] == "corrupt"


@pytest.mark.parametrize("cid", ["../escape", "a/b", "a\\b", "x:stream", ""])
def test_lease_key_cannot_escape_directory(tmp_path, cid):
    manager = lm.LeaseManager(str(tmp_path))
    with pytest.raises(ValueError):
        manager.acquire(cid, "owner")


@pytest.mark.parametrize("status", sorted(st.TERMINAL_STATUSES))
def test_terminal_state_wins_over_stale_running_boolean(status):
    result = st.apply_derived({"status": status, "running": True, "pid": 123}, pid_alive_fn=lambda _: True)
    assert result["running"] is False
    assert result["status"] == status


@pytest.mark.parametrize("stamp", [float("nan"), float("inf"), True, "NaN"])
def test_invalid_heartbeat_is_stale(stamp):
    assert st.heartbeat_is_stale({"status": "running", "heartbeat_at": stamp}, 30, now=100)


@pytest.mark.parametrize("pid", [True, float("inf"), 1.5])
def test_invalid_pid_is_not_a_live_identity(pid):
    assert st.worker_pid({"pid": pid}) is None


def test_envelope_identity_is_server_owned():
    result = st.state_envelope("run", "phase", "running", schema_version=999, running=False)
    assert result["schema_version"] == st.SCHEMA_VERSION
    assert result["running"] is True


def test_two_processes_cannot_both_win_lease_on_ntfs():
    scratch = ROOT / ".orchestrator_cache" / "ntfs_lease_race"
    scratch.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="lease-ntfs-", dir=scratch))
    # Portable: exclusive-create lease atomicity needs an NTFS volume, not a
    # specific drive letter. Probe the volume the work dir actually sits on and
    # skip cleanly when not on Windows/NTFS instead of hard-asserting drive D:.
    import ctypes
    if sys.platform != "win32":
        pytest.skip("NTFS two-process lease race is Windows-only")
    filesystem = ctypes.create_unicode_buffer(32)
    anchor = work.anchor
    if not ctypes.windll.kernel32.GetVolumeInformationW(anchor, None, 0, None, None, None, filesystem, len(filesystem)):
        pytest.skip("cannot query filesystem for %s" % (anchor,))
    if filesystem.value.upper() != "NTFS":
        pytest.skip("requires NTFS, got %s" % (filesystem.value,))
    try:
        script = work / "racer.py"
        script.write_text(
            "import sys\n"
            "sys.path.insert(0, r'%s')\n"
            "from lease_manager import LeaseManager\n"
            "ok = LeaseManager(sys.argv[1]).acquire('cluster', sys.argv[2])\n"
            "print('1' if ok else '0')\n" % (ROOT / "qsleep" / "ledger"),
            encoding="utf-8",
        )
        ledger = work / "ledger"
        procs = [
            subprocess.Popen(
                [sys.executable, str(script), str(ledger), "owner-%d" % i],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for i in range(2)
        ]
        votes = []
        for proc in procs:
            out, err = proc.communicate(timeout=20)
            assert proc.returncode == 0, err
            votes.append(out.strip())
        assert votes.count("1") == 1, votes
        lease = ledger / "cluster_leases" / "cluster.lease"
        payload = json.loads(lease.read_text(encoding="utf-8"))
        assert payload["cluster_id"] == "cluster"
        assert payload["run_id"] in {"owner-0", "owner-1"}
        leftovers = list(ledger.rglob("*.tmp"))
        assert leftovers == []
    finally:
        shutil.rmtree(work, ignore_errors=True)
