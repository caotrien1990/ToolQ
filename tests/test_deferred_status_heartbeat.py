# pyright: reportArgumentType=false, reportAttributeAccessIssue=false, reportOptionalMemberAccess=false, reportPossiblyUnboundVariable=false
"""Deferred C/D: liveness is not work progress; orphan display never edits state."""
import importlib.util
import json
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
for directory in (ROOT / "bin", ROOT / "qsleep", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(directory))

def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod

@pytest.fixture
def routes(monkeypatch, tmp_path):
    rr = load_module("deferred_routes", ROOT / "bin/clm_lib/routes_read.py")
    rr.HOME = tmp_path
    rr._bind_api_globals = lambda: None
    rr.ensure_bin_path = lambda: None
    rr._distill_progress = lambda: None
    rr._qgen_heartbeat = lambda led: None
    # handle_ops_progress also calls _embed_throughput(), a fail-open urlopen to
    # 127.0.0.1:8088/slots (and :8093). Stub it: no assertion inspects out["embed"].
    rr._embed_throughput = lambda: {}
    # A live display fixture needs both verified PID and heartbeat evidence.
    import clm_lib.runlock as runlock
    monkeypatch.setattr(runlock, "_pid_alive", lambda pid: pid == 44)
    rr._p5_from_embed_flag = lambda led: {
        "running": True, "pid": 44, "heartbeat_at": time.time()}
    rr._p5_pid_identity = lambda pid: {}
    monkeypatch.setitem(sys.modules, "mode_manager", SimpleNamespace(
        llama_status=lambda: {"state": "ready"}, read_mode=lambda: {},
        job_running_snapshot=lambda: False))
    led = tmp_path / "qsleep/ledger"
    led.mkdir(parents=True)
    return rr, led

@pytest.mark.parametrize("endpoint", ["handle_ops_progress", "handle_qjobs_status"])
def test_orphan_metadata_not_running_and_disk_unchanged(routes, endpoint):
    rr, led = routes
    path = led / "metadata_progress.json"
    raw = {"running": True, "done": 2, "total": 55, "updated_at": time.time()-21*3600}
    path.write_text(json.dumps(raw), encoding="utf-8")
    before = path.read_bytes()
    result = getattr(rr, endpoint)({})
    assert result["metadata"]["running"] is False
    assert result["metadata"]["reason"] == "orphan_progress"
    assert result["metadata"]["done"] == 2
    assert path.read_bytes() == before
    if endpoint == "handle_ops_progress":
        assert result["qnight_active"] == "p5_embed"

@pytest.mark.parametrize("job", ["metadata", "dedup", "rerank", "purge"])
def test_live_flag_preserved_even_if_progress_is_old(routes, monkeypatch, job):
    rr, led = routes
    import clm_lib.runlock as runlock
    monkeypatch.setattr(runlock, "_pid_alive", lambda pid: True)
    (led / (job+".running")).write_text(json.dumps({"pid": 42}))
    out = rr._phase_from_progress({"running": True, "updated_at": 1}, job, led)
    assert out["running"] is True
    assert out["reason"] == "live_pid"

@pytest.mark.parametrize("alive,identity,reason", [
    (False, {}, "dead_pid"),
    (True, {"create_time": 900}, "pid_recycle"),
])
def test_positive_owner_loss_is_not_running(routes, monkeypatch, alive, identity, reason):
    rr, led = routes
    import clm_lib.runlock as runlock
    monkeypatch.setattr(runlock, "_pid_alive", lambda pid: alive)
    rr._p5_pid_identity = lambda pid: identity
    raw = {"running": True, "pid": 42, "pid_create_time": 100, "updated_at": time.time()}
    out = rr._phase_from_progress(raw, "metadata", led)
    assert out["running"] is False and out["reason"] == reason

@pytest.mark.parametrize("stamp", [None, "invalid", float("nan"), True, time.time(), time.time()+10000])
def test_unknown_or_young_ownerless_progress_not_abandoned(routes, stamp):
    rr, led = routes
    out = rr._phase_from_progress({"running": True, "updated_at": stamp}, "metadata", led)
    assert out["running"] is True

def test_unreadable_flag_is_unknown_not_orphan(routes):
    rr, led = routes
    (led / "metadata.running").write_text("{")
    out = rr._phase_from_progress({"running": True, "updated_at": 1}, "metadata", led)
    assert out["running"] is True and out["reason"] == "probe_unknown"

def test_owner_probe_failure_is_unknown(routes, monkeypatch):
    rr, led = routes
    import clm_lib.runlock as runlock
    def fail(pid):
        raise PermissionError("probe denied")
    monkeypatch.setattr(runlock, "_pid_alive", fail)
    out = rr._phase_from_progress({"running": True, "pid": 42, "updated_at": 1}, "metadata", led)
    assert out["running"] is True and out["reason"] == "probe_unknown"

def test_old_live_runner_reports_stale_without_fabricating_heartbeat(routes):
    rr, _ = routes
    raw = {"running": True, "heartbeat_at": "2020-01-01T00:00:00Z"}
    rr._load_state_io = lambda: SimpleNamespace(apply_derived=lambda state: dict(state))
    got = rr._qnight_from_state(raw)
    assert got["heartbeat_stale"] is True
    assert got["heartbeat_at"] == raw["heartbeat_at"] and got["running"] is True

@pytest.fixture
def runner(monkeypatch, tmp_path):
    mod = load_module("deferred_runner", ROOT / "qsleep/bin/clm_qnight_runner.py")
    monkeypatch.setattr(mod, "STATE", tmp_path / "qnight_state.json")
    monkeypatch.setattr(mod, "_RUN_ID", "test-owned-run")
    monkeypatch.setattr(mod, "_read_pipeline_config", lambda *a, **k: {})
    mod._state({"running": True, "current": "p5_embed", "started": 123, "done": ["maintenance"]})
    return mod

def test_heartbeat_during_blocked_phase_preserves_progress_and_stops(runner):
    before = runner.read_json(runner.STATE)
    with runner._RunnerHeartbeat(interval=0.01):
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            after = runner.read_json(runner.STATE)
            if after["heartbeat_at"] != before["heartbeat_at"]:
                break
            time.sleep(0.01)
        assert after["heartbeat_at"] != before["heartbeat_at"]
        assert after["current_worker"]["heartbeat_at"] == after["heartbeat_at"]
        assert after["heartbeat_kind"] == "runner_liveness"
        for key in ("done", "updated_at", "current", "run_id", "started_at"):
            assert after[key] == before[key]
    assert not any(t.name == "qnight-runner-heartbeat" for t in threading.enumerate())

@pytest.mark.parametrize("change", [
    {"running": False, "status": "completed", "current_worker": None},
    {"run_id": "other"},
    {"current_worker": {"pid": 999999, "run_id": "test-owned-run"}},
    {"current_worker": {"pid": os.getpid(), "run_id": "other"}},
])
def test_heartbeat_cannot_revive_or_steal_owner(runner, change):
    raw = runner.read_json(runner.STATE)
    raw.update(change)
    runner.atomic_write_json(runner.STATE, raw)
    before = runner.STATE.read_bytes()
    assert runner._heartbeat_once() is False
    assert runner.STATE.read_bytes() == before

def test_terminal_update_wins_over_heartbeat(runner):
    with runner._RunnerHeartbeat(interval=0.005):
        runner._state({"running": False, "finished": True, "done": ["maintenance", "p5_embed"]})
        before = runner.STATE.read_bytes()
        time.sleep(0.04)
        assert runner.STATE.read_bytes() == before

def test_heartbeat_write_failure_is_visible_and_thread_exits(runner, monkeypatch, capsys):
    def fail(*args):
        raise OSError("disk-full-test")
    monkeypatch.setattr(runner, "atomic_write_json", fail)
    with runner._RunnerHeartbeat(interval=0.005):
        time.sleep(0.04)
    assert "qnight_heartbeat_write_failed" in capsys.readouterr().err
    assert not any(t.name == "qnight-runner-heartbeat" for t in threading.enumerate())
