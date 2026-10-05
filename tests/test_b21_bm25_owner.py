"""B21(1): BM25 marker ownership is PID + birth, never PID alone or TTL."""
from __future__ import annotations

import ast
import builtins
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
PID = 424242


def _load(rel, name) -> Any:
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _mode(monkeypatch, tmp_path, state, born):
    mode = _load("bin/mode_manager.py", "b21_mode")
    lock = _load("bin/clm_lib/runlock.py", "b21_runlock")
    monkeypatch.setattr(mode, "LEDGER", tmp_path)
    monkeypatch.setattr(mode, "_RUNLOCK", lock, raising=False)
    monkeypatch.setattr(mode, "_proc_name", lambda pid: "python.exe" if state is True else "")
    monkeypatch.setattr(lock, "pid_state", lambda pid: state)
    monkeypatch.setattr(lock, "_birth_probe", lambda: lambda pid: born)
    return mode


@pytest.mark.parametrize("stamp", ["create_time", "started", "started_at"])
@pytest.mark.parametrize("state,born,busy", [
    (False, None, False), (None, None, True),
    (True, 100.0, True), (True, 200.0, False), (True, None, True),
])
@pytest.mark.parametrize("cleanup", [False, True])
def test_b21_bm25_owner_generation(monkeypatch, tmp_path, stamp, state, born, busy, cleanup):
    mode = _mode(monkeypatch, tmp_path, state, born)
    marker = tmp_path / "bm25.running"
    payload = json.dumps({"pid": PID, stamp: 100.0})
    marker.write_text(payload, encoding="utf-8")
    assert mode._job_running(cleanup_stale=cleanup) is busy
    assert marker.exists() is (busy or not cleanup)
    if marker.exists():
        assert marker.read_text(encoding="utf-8") == payload


@pytest.mark.parametrize("stamp", [None, "bad", -1, float("nan")])
def test_b21_unprovable_birth_keeps_owner(monkeypatch, tmp_path, stamp):
    mode = _mode(monkeypatch, tmp_path, True, 200.0)
    (tmp_path / "bm25.running").write_text(json.dumps({"pid": PID, "started": stamp}))
    assert mode.job_running() is True


@pytest.mark.parametrize("record", [[], None, {"pid": []}])
def test_b21_malformed_record_is_not_an_owner(monkeypatch, tmp_path, record):
    mode = _mode(monkeypatch, tmp_path, False, None)
    marker = tmp_path / "bm25.running"
    marker.write_text(json.dumps(record))
    assert mode.job_running_snapshot() is False
    assert marker.exists()
    assert mode.job_running() is False
    assert not marker.exists()


@pytest.mark.parametrize("fallback", [False, True])
def test_b21_lazy_matcher_loader_uses_install_and_caches(monkeypatch, fallback):
    mode = _load("bin/mode_manager.py", "b21_lazy")
    mode._RUNLOCK = None
    original = builtins.__import__
    def imports(name, *args, **kwargs):
        if fallback and name == "clm_lib":
            raise ImportError("simulate standalone file loader")
        return original(name, *args, **kwargs)
    monkeypatch.setattr(builtins, "__import__", imports)
    # Invalid PID is rejected without querying any process.
    assert mode._owner_alive(0, {}) is False
    loaded = getattr(mode, "_RUNLOCK")
    assert loaded is not None
    assert Path(loaded.__file__).resolve() == ROOT / "bin/clm_lib/runlock.py"
    monkeypatch.setattr(loaded, "owner_state", lambda *a: None)
    assert mode._owner_alive(PID, {"started": 100}) is True
    assert mode._RUNLOCK is loaded


def test_b21_writer_claim_stamp_matches_consumer(monkeypatch, tmp_path):
    """Execute only the writer's payload/claim AST, with fake time and PID."""
    tree = ast.parse((ROOT / "qsleep/bin/clm_assist_rerank.py").read_text(encoding="utf-8"))
    main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    assignments = [n for n in main.body if isinstance(n, ast.Assign)
                   and any(isinstance(t, ast.Name) and t.id in {"_started_at", "_payload"} for t in n.targets)]
    claim = next(n for n in main.body if isinstance(n, ast.FunctionDef) and n.name == "_claim")
    assert len(assignments) == 2
    marker = tmp_path / "bm25.running"
    fake_os = SimpleNamespace(getpid=lambda: PID, open=os.open, fdopen=os.fdopen,
                              O_CREAT=os.O_CREAT, O_EXCL=os.O_EXCL, O_WRONLY=os.O_WRONLY)
    ns = {"os": fake_os, "time": SimpleNamespace(time=lambda: 100.0), "json": json, "FLAG": marker}
    exec(compile(ast.Module(body=[*assignments, claim], type_ignores=[]), "<writer-claim>", "exec"), ns)
    assert ns["_claim"]() is True
    rec = json.loads(marker.read_text())
    assert rec == {"pid": PID, "job": "bm25", "started": 100.0, "started_at": 100.0}
    mode = _mode(monkeypatch, tmp_path, True, 200.0)
    assert mode.job_running_snapshot() is False
    assert marker.exists()
