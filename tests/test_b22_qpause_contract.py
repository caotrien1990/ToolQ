"""B22: pause/stop/drain/owner-fenced rollback with isolated files and fake processes."""
from __future__ import annotations

import ast
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
RW = "bin/clm_lib/routes_write.py"
QW = "qsleep/controller/qwake.py"
CAUSE = "argv=" + "x" * 500 + " ROOT_CAUSE"


def functions(rel: str, names: list[str], home: Path) -> dict[str, Any]:
    tree = ast.parse((ROOT / rel).read_text(encoding="utf-8-sig"))
    defs = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    ns: dict[str, Any] = dict(Path=Path, Any=Any, json=json, os=os, sys=sys, time=time,
                             tempfile=tempfile, threading=threading, datetime=datetime,
                             timezone=timezone, HOME=home, __file__=str(ROOT / rel),
                             _bind_api_globals=lambda: None, ensure_bin_path=lambda: None)
    helper = ROOT / "bin/clm_lib/error_format.py"
    if helper.exists():
        exec(compile(helper.read_text(), str(helper), "exec"), ns)
    nodes: list[ast.stmt] = []
    nodes.extend(defs[name] for name in names)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(ROOT / rel), "exec",
                 flags=__import__("__future__").annotations.compiler_flag), ns)
    return ns


def lease_module():
    spec = importlib.util.spec_from_file_location("_b22_real_lease", ROOT / "qsleep/ledger/lease_manager.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def handler(tmp_path, monkeypatch, *, case="ok"):
    ns = functions(RW, ["_write_qnight_pause", "handle_ops_qpause"], tmp_path)
    events = []
    ledger = tmp_path / "qsleep/ledger"
    (ledger / "cluster_leases").mkdir(parents=True)
    (ledger / "cluster_leases/c1.lease").write_text("{}")

    def pause(*_args, **_kwargs):
        events.append("pause")
        return case != "pause_fail"

    def kill():
        events.append("kill")
        if case == "kill_raise":
            raise OSError(CAUSE)
        if case == "kill_refused":
            return {"ok": False, "stopped": False, "error_name": "OWNER_UNKNOWN"}
        if case == "kill_invalid":
            return None
        if case == "kill_unconfirmed":
            return {"ok": True}
        if case == "not_running":
            return {"ok": True, "stopped": False, "result": "not_running"}
        return {"ok": True, "stopped": True}

    def drain(path, *, timeout_seconds):
        events.append("drain")
        assert path == ledger and timeout_seconds == 15.0
        if case == "busy":
            raise TimeoutError(CAUSE)
        return False if case == "bad_drain_ack" else None

    def load_gate(_home):
        if case == "gate_unavailable":
            raise ImportError(CAUSE)
        return drain

    class LeaseManager:
        def __init__(self, path):
            if case == "manager_init":
                raise OSError(CAUSE)
            assert Path(path) == ledger
        def _read_lease_unsafe(self, cid):
            return {} if case == "unknown_owner" else {"run_id": "owner-A"}
        def rollback_pending(self, cid, *, run_id):
            assert run_id == "owner-A"
            events.append(("rollback", cid, run_id))
            if case == "rollback_exception":
                raise OSError(CAUSE)
            return case != "owner_changed"

    def load_manager():
        if case == "manager_unavailable":
            raise ImportError(CAUSE)
        return LeaseManager

    monkeypatch.setitem(sys.modules, "mode_manager", SimpleNamespace(kill_llama_checked=kill))
    # HEAD's data-root import seam is mocked too, to measure before/after without real teardown.
    monkeypatch.setitem(sys.modules, "lease_manager", SimpleNamespace(LeaseManager=LeaseManager))
    ns.update(_write_qnight_pause=pause, _load_quiescence_gate=load_gate, _load_lease_manager=load_manager)
    return ns, events, ledger


@pytest.mark.parametrize("case,error", [
    ("pause_fail", "QPAUSE_WRITE_FAILED"), ("gate_unavailable", "QUIESCENCE_GATE_UNAVAILABLE"),
    ("manager_unavailable", "LEASE_MANAGER_UNAVAILABLE"), ("kill_refused", "OWNER_UNKNOWN"),
    ("kill_invalid", "LLAMA_STOP_RESULT_INVALID"), ("kill_unconfirmed", "LLAMA_STOP_REFUSED"),
    ("busy", "WRITER_NOT_QUIESCENT"), ("bad_drain_ack", "WRITER_NOT_QUIESCENT"),
    ("unknown_owner", "LEASE_ROLLBACK_FAILED"), ("owner_changed", "LEASE_ROLLBACK_FAILED"),
    ("rollback_exception", "LEASE_ROLLBACK_FAILED"), ("manager_init", "LEASE_MANAGER_UNAVAILABLE"),
])
def test_b22_fail_closed_boundaries(tmp_path, monkeypatch, case, error):
    ns, events, _ = handler(tmp_path, monkeypatch, case=case)
    result = ns["handle_ops_qpause"]({})
    assert result["ok"] is False and result["error_name"] == error
    assert result["rolled_back"] == []
    if case in ("pause_fail", "gate_unavailable", "manager_unavailable"):
        assert events == ["pause"]
    if case in ("kill_refused", "kill_invalid", "kill_unconfirmed"):
        assert events == ["pause", "kill"]
    if case in ("busy", "bad_drain_ack", "unknown_owner", "manager_init"):
        assert events == ["pause", "kill", "drain"]
    if case in ("owner_changed", "rollback_exception"):
        assert result["rollback_failed_count"] == 1


@pytest.mark.parametrize("case", ["ok", "not_running"])
def test_b22_verified_stop_drains_before_rollback(tmp_path, monkeypatch, case):
    ns, events, _ = handler(tmp_path, monkeypatch, case=case)
    result = ns["handle_ops_qpause"]({})
    assert result["ok"] and result["rolled_back"] == ["c1"]
    assert events == ["pause", "kill", "drain", ("rollback", "c1", "owner-A")]
    assert result["model_killed"] is (case == "ok")


@pytest.mark.parametrize("case,budget", [
    ("gate_unavailable", 200), ("manager_unavailable", 200), ("busy", 200),
    ("manager_init", 200), ("rollback_exception", 120), ("kill_raise", 160),
])
def test_b22_failure_tail_survives(tmp_path, monkeypatch, case, budget):
    ns, _, _ = handler(tmp_path, monkeypatch, case=case)
    result = ns["handle_ops_qpause"]({})
    error = result["rollback_failed"][0]["error"] if case == "rollback_exception" else result["error"]
    assert error.endswith("ROOT_CAUSE") and len(error) <= budget
    assert error.startswith(("ImportError: ", "OSError: ", "TimeoutError: "))


def test_b22_scan_failure_preserves_error_tail(tmp_path, monkeypatch):
    ns, _, ledger = handler(tmp_path, monkeypatch)
    real = Path.iterdir
    def fail(path):
        if path == ledger / "cluster_leases":
            raise OSError(CAUSE)
        return real(path)
    monkeypatch.setattr(Path, "iterdir", fail)
    result = ns["handle_ops_qpause"]({})
    assert result["error_name"] == "LEASE_SCAN_FAILED" and not result["ok"]
    assert result["error"].endswith("ROOT_CAUSE") and len(result["error"]) <= 200


def test_b22_real_lease_fence_refuses_successor(tmp_path, monkeypatch):
    ns, events, ledger = handler(tmp_path, monkeypatch)
    module = lease_module()
    manager = module.LeaseManager(str(ledger))
    target = ledger / "cluster_leases/c1.lease"
    target.write_text(json.dumps({"run_id": "owner-A", "leased_at": time.time(), "ttl": 300}))
    real_read = manager._read_lease_unsafe
    reads = 0
    def changed(cid):
        nonlocal reads
        reads += 1
        if reads == 2:
            target.write_text(json.dumps({"run_id": "owner-B", "leased_at": time.time(), "ttl": 300}))
        return real_read(cid)
    monkeypatch.setattr(manager, "_read_lease_unsafe", changed)
    ns["_load_lease_manager"] = lambda: lambda _path: manager
    result = ns["handle_ops_qpause"]({})
    assert not result["ok"] and result["rollback_failed"][0]["error_name"] == "ROLLBACK_REFUSED"
    assert json.loads(target.read_text())["run_id"] == "owner-B"
    assert not (ledger / "clusters_manifest.jsonl").exists()


def test_b22_real_lease_rolls_back_only_exact_owner(tmp_path, monkeypatch):
    ns, _, ledger = handler(tmp_path, monkeypatch)
    module = lease_module()
    target = ledger / "cluster_leases/c1.lease"
    target.write_text(json.dumps({"run_id": "owner-A", "leased_at": time.time(), "ttl": 300}))
    ns["_load_lease_manager"] = lambda: module.LeaseManager
    result = ns["handle_ops_qpause"]({})
    assert result["ok"] and result["rolled_back"] == ["c1"]
    assert not target.exists()
    rows = [json.loads(x) for x in (ledger / "clusters_manifest.jsonl").read_text().splitlines()]
    assert rows[-1]["run_id"] == "owner-A" and rows[-1]["status"] == "pending"


def drain_ns(tmp_path, *, alive=True, born=100.0):
    ns = functions(QW, ["_writer_owner_alive", "_quiescence_blockers", "_wait_for_quiescence"], tmp_path)
    # Execute the production matcher, replacing only its OS birth probe.
    rn = functions("bin/clm_lib/runlock.py", ["_birth_matches"], tmp_path)
    rn["_birth_probe"] = lambda: lambda _pid: born
    ns.update(_OWNER_IDENTITY=SimpleNamespace(_birth_matches=rn["_birth_matches"]),
              _pid_alive=lambda _pid: alive,
              _QNIGHT_RUNNING_FLAGS=("metadata.running", "dedup.running", "rerank.running",
                                     "purge.running", "embed.running", "bm25.running"))
    return ns


@pytest.mark.parametrize("record,alive,born,blocked", [
    ({"pid": 42, "create_time": 100}, True, 100, True),
    ({"pid": 42, "create_time": 100}, True, 101, False),
    ({"pid": 42, "create_time": 100}, True, None, True),
    ({"pid": 42}, False, None, False),
    ({"pid": 42}, True, 200, True),
    ({"pid": 42, "started": 100}, True, 101, False),
    ({"pid": 42, "started_at": 100}, True, 99, True),
    ({"pid": 0}, False, None, True),
    ({"pid": True}, False, None, True),
    ([], True, 100, True),
])
def test_b22_pid_birth_or_unknown_blocks_correctly(tmp_path, record, alive, born, blocked):
    ns = drain_ns(tmp_path, alive=alive, born=born)
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True)
    (ledger / "metadata.running").write_text(json.dumps(record))
    assert ("metadata.running" in ns["_quiescence_blockers"](ledger)) is blocked


@pytest.mark.parametrize("born,blocked", [(100.5, True), (101.5, False), (None, True)])
def test_b22_runlock_integer_epoch_uses_upper_second(tmp_path, born, blocked):
    ns = drain_ns(tmp_path, born=born)
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True)
    locks = tmp_path / "locks"
    locks.mkdir()
    (locks / "q_runlock_qnight.lock").write_text("42|100")
    assert ("qnight_runlock" in ns["_quiescence_blockers"](ledger)) is blocked


@pytest.mark.parametrize("state", [
    {"running": True, "pid": 42, "create_time": 100},
    {"running": True, "current_worker": {"pid": 42, "create_time": 100}},
])
def test_b22_state_reused_pid_is_not_a_writer(tmp_path, state):
    ns = drain_ns(tmp_path, born=200)
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_state.json").write_text(json.dumps(state))
    assert ns["_quiescence_blockers"](ledger) == []


def test_b22_child_pid_never_uses_parent_birth(tmp_path):
    ns = drain_ns(tmp_path, born=200)
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_state.json").write_text(json.dumps(
        {"running": True, "pid": 7, "create_time": 100, "current_worker": {"pid": 42}}))
    assert ns["_quiescence_blockers"](ledger) == ["qnight_state.json"]


@pytest.mark.parametrize("file", ["metadata.running", "qnight_state.json"])
def test_b22_corrupt_bytes_block_drain(tmp_path, file):
    ns = drain_ns(tmp_path)
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True)
    (ledger / file).write_bytes(b"\xff")
    assert file in ns["_quiescence_blockers"](ledger)


def test_b22_wait_is_bounded_and_requires_durable_pause(tmp_path):
    ns = drain_ns(tmp_path)
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True)
    with pytest.raises(RuntimeError, match="pause disappeared"):
        ns["_wait_for_quiescence"](ledger, timeout_seconds=0, poll_seconds=0)
    (ledger / "qnight_pause.json").write_text("{}")
    (ledger / "metadata.running").write_text('{"pid":42}')
    with pytest.raises(TimeoutError, match="metadata.running"):
        ns["_wait_for_quiescence"](ledger, timeout_seconds=0, poll_seconds=0)


def test_b22_real_loaders_use_install_not_hostile_home(tmp_path):
    # Import real route/module loader in an isolated child; no API server or writer execution.
    home = tmp_path / "hostile"
    (home / "qsleep/controller").mkdir(parents=True)
    (home / "qsleep/ledger").mkdir()
    (home / "qsleep/controller/qwake.py").write_text("raise RuntimeError('DATA_CODE_EXECUTED')")
    (home / "qsleep/ledger/lease_manager.py").write_text("raise RuntimeError('DATA_CODE_EXECUTED')")
    (home / "qsleep/ledger/qnight_pause.json").write_text("{}")
    body = f"""
import inspect,json,sys
from pathlib import Path
sys.path.insert(0,{str(ROOT / 'bin')!r})
import clm_lib.routes_write as rw
before=list(sys.path)
gate=rw._load_quiescence_gate(Path({str(home)!r}))
manager=rw._load_lease_manager()
assert sys.path==before
assert gate(Path({str(home / 'qsleep/ledger')!r}),timeout_seconds=0) is None
print(json.dumps({{'gate':inspect.getsourcefile(gate),'manager':inspect.getsourcefile(manager.rollback_pending)}}))
"""
    env = dict(os.environ)
    for k in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
        env.pop(k, None)
    env["CLAUDE_MEM_HOME"] = str(home)
    child = subprocess.run([sys.executable, "-I", "-c", body], cwd=tmp_path, env=env,
                           capture_output=True, text=True, timeout=30)
    assert child.returncode == 0, child.stderr
    out = json.loads(child.stdout.strip().splitlines()[-1])
    assert Path(out["gate"]).resolve() == (ROOT / QW).resolve()
    assert Path(out["manager"]).resolve() == (ROOT / "qsleep/ledger/lease_manager.py").resolve()
