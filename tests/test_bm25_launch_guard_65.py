"""Point 65: API admission shares the worker predicate before any launch work."""
import ast
import importlib.util
import json
import os
import subprocess
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "bin" / "clm_lib" / "routes_write.py"


def _functions(tmp_path):
    tree = ast.parse(SOURCE.read_text(encoding="utf-8-sig"))
    wanted = {"handle_ops_bm25", "handle_qjobs_run", "_writer_launch_conflict", "_load_qsleep_module"}
    globals_wanted = {"_QSLEEP_MODULES", "_QSLEEP_MODULE_LOCK"}
    nodes = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in wanted:
            nodes.append(node)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and t.id in globals_wanted for t in targets):
                nodes.append(node)
    ns: dict[str, Any] = {
        "__file__": str(SOURCE), "HOME": tmp_path, "Path": Path,
        "Any": Any, "os": os, "sys": sys, "json": json, "threading": threading,
        "DB_PATH": tmp_path / "librarian.db", "_CODE_ROOT": ROOT,
        "_bind_api_globals": lambda: None, "ensure_bin_path": lambda: None,
        "_qnight_spawn_env": lambda: ("local", {}, False),
        "_local_model_required_error": lambda _mm: None,
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), "exec"), ns)
    return ns


def _unit(tmp_path, monkeypatch, *, job=False, running=False, busy=None,
          unreadable=False, broken=None, state=True, job_name="bm25", state_payload=None):
    ns = _functions(tmp_path)
    events = []
    payload = {"current": "metadata"} if state_payload is None else state_payload
    if state:
        path = tmp_path / "qsleep" / "ledger" / "qnight_state.json"
        path.parent.mkdir(parents=True)
        path.write_text("{" if unreadable else "{}", encoding="utf-8")

    def job_running():
        events.append("job")
        return job

    def other_job_running(name, *, ledger, lock_dir):
        events.append("other")
        assert name == job_name
        assert ledger == tmp_path / "qsleep" / "ledger"
        assert lock_dir == tmp_path / "locks"
        return busy

    def load(rel, name):
        events.append(name)
        if name == broken:
            raise ImportError("loader unavailable")
        if name == "_qn_state_io":
            assert rel == "qsleep/state_io.py"
            return SimpleNamespace(
                read_json=lambda path: None if unreadable else payload,
                apply_derived=lambda raw: {"running": running, **raw})
        assert name == "_qn_common_api"
        assert rel == "qsleep/bin/clm_qnight_common.py"
        return SimpleNamespace(other_job_running=other_job_running)

    def spawn_env():
        events.append("env")
        return "local", {}, False

    ns["_load_qsleep_module"] = load
    ns["_qnight_spawn_env"] = spawn_env
    monkeypatch.setitem(sys.modules, "mode_manager", SimpleNamespace(job_running=job_running))

    def forbidden_spawn(*args, **kwargs):
        events.append("spawn")
        raise AssertionError("Popen must not run for refused admission")

    monkeypatch.setattr(subprocess, "Popen", forbidden_spawn)
    return ns, events


def test_job_running_refuses_before_spawn(tmp_path, monkeypatch):
    ns, events = _unit(tmp_path, monkeypatch, job=True)
    out = ns["handle_ops_bm25"]({})
    assert out["error_name"] == "JOB_RUNNING"
    assert out["ok"] is False and out.get("started") is not True
    assert events == ["job"]


def test_qnight_running_refuses_before_spawn(tmp_path, monkeypatch):
    ns, events = _unit(tmp_path, monkeypatch, running=True)
    out = ns["handle_ops_bm25"]({})
    assert out["error_name"] == "QNIGHT_RUNNING"
    assert out["current"] == "metadata"
    assert out["ok"] is False and out.get("started") is not True
    assert events == ["job", "_qn_state_io"]


def test_active_phase_flag_refuses_before_spawn(tmp_path, monkeypatch):
    ns, events = _unit(tmp_path, monkeypatch, busy="metadata")
    out = ns["handle_ops_bm25"]({})
    assert out["error_name"] == "JOB_RUNNING"
    assert out["busy_job"] == "metadata"
    assert out["ok"] is False and out.get("started") is not True
    assert events == ["job", "_qn_state_io", "_qn_common_api", "other"]


@pytest.mark.parametrize("broken,unreadable,error", [
    (None, True, "QNIGHT_STATE_UNAVAILABLE"),
    ("_qn_state_io", False, "QNIGHT_STATE_UNAVAILABLE"),
    ("_qn_common_api", False, "WRITER_STATE_UNAVAILABLE"),
])
def test_corrupt_qnight_state_fails_closed(tmp_path, monkeypatch, broken, unreadable, error):
    ns, events = _unit(tmp_path, monkeypatch, broken=broken, unreadable=unreadable)
    out = ns["handle_ops_bm25"]({})
    assert out["ok"] is False and out["error_name"] == error
    assert "env" not in events and "spawn" not in events


@pytest.mark.parametrize("state", [True, False])
def test_idle_launch_occurs_once(tmp_path, monkeypatch, state):
    ns, events = _unit(tmp_path, monkeypatch, state=state)
    calls = []
    monkeypatch.setattr(subprocess, "Popen",
                        lambda *a, **k: calls.append((a, k)) or object())
    out = ns["handle_ops_bm25"]({"limit": 7})
    assert out["ok"] is True and out["started"] is True and out["limit"] == 7
    expected = ["job"] + (["_qn_state_io"] if state else []) + ["_qn_common_api", "other", "env"]
    assert events == expected
    assert len(calls) == 1


def test_real_loader_child_pid_and_data_home(tmp_path, monkeypatch):
    # Module defaults deliberately point elsewhere; API HOME owns admission data.
    module_home = tmp_path / "module_home"
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(module_home))
    monkeypatch.setattr(sys, "path", list(sys.path))
    ns = _functions(tmp_path)
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    before = list(sys.path)
    exe = Path(sys.executable).with_name("python.exe") if os.name == "nt" else Path(sys.executable)
    # EOF releases the sleeper naturally; no live service or foreign PID is touched.
    child = subprocess.Popen(
        [str(exe), "-c", "import sys,time,threading; stop=threading.Event(); "
         "threading.Thread(target=lambda: (sys.stdin.read(1), stop.set()), daemon=True).start(); "
         "print('ready',flush=True)\nwhile not stop.is_set(): time.sleep(0.01)"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    try:
        assert child.stdout is not None and child.stdout.readline().strip() == "ready"
        (ledger / "metadata.running").write_text(json.dumps({"pid": child.pid}), encoding="utf-8")
        mm = SimpleNamespace(job_running=lambda: False)
        out = ns["_writer_launch_conflict"](mm, "bm25")
        assert out["error_name"] == "JOB_RUNNING" and out["busy_job"] == "metadata"
        assert sys.path == before
        first = ns["_load_qsleep_module"]("qsleep/bin/clm_qnight_common.py", "_qn_common_api")
        assert first is ns["_load_qsleep_module"]("qsleep/bin/clm_qnight_common.py", "_qn_common_api")
        assert Path(first.__file__).resolve() == ROOT / "qsleep" / "bin" / "clm_qnight_common.py"
    finally:
        if child.stdin is not None:
            child.stdin.close()
        child.wait(timeout=10)
        if child.stdout is not None:
            child.stdout.close()
    assert ns["_writer_launch_conflict"](mm, "bm25") is None
    assert sys.path == before


def test_loader_restores_path_after_failure_and_retries(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "path", list(sys.path))
    ns = _functions(tmp_path)
    before = list(sys.path)
    attempts = []

    def execute(module):
        attempts.append(module)
        sys.path.insert(0, "transient-import-path")
        if len(attempts) == 1:
            raise ImportError("first load fails")

    monkeypatch.setattr(importlib.util, "spec_from_file_location",
                        lambda name, path: SimpleNamespace(loader=SimpleNamespace(exec_module=execute)))
    monkeypatch.setattr(importlib.util, "module_from_spec", lambda spec: SimpleNamespace())
    load = ns["_load_qsleep_module"]
    with pytest.raises(ImportError, match="first load fails"):
        load("qsleep/state_io.py", "_qn_state_io")
    assert sys.path == before
    module = load("qsleep/state_io.py", "_qn_state_io")
    assert module is load("qsleep/state_io.py", "_qn_state_io")
    assert len(attempts) == 2 and sys.path == before


@pytest.mark.parametrize("kwargs,error_name", [
    ({"job": True}, "JOB_RUNNING"),
    ({"running": True}, "QNIGHT_RUNNING"),
    ({"busy": "metadata"}, "JOB_RUNNING"),
    ({"unreadable": True}, "QNIGHT_STATE_UNAVAILABLE"),
    ({"broken": "_qn_state_io"}, "QNIGHT_STATE_UNAVAILABLE"),
    ({"broken": "_qn_common_api"}, "WRITER_STATE_UNAVAILABLE"),
])
def test_every_refusal_carries_display_text(tmp_path, monkeypatch, kwargs, error_name):
    # The ops UI renders ``error`` (TQ.api.err); a refusal without it shows "[object Object]".
    ns, _ = _unit(tmp_path, monkeypatch, **kwargs)
    out = ns["handle_ops_bm25"]({})
    assert out["error_name"] == error_name
    assert isinstance(out.get("error"), str) and out["error"].strip()


def test_messageless_exception_still_carries_display_text(tmp_path, monkeypatch):
    # str(ImportError()) == "": the text must not depend on the exception having one.
    ns, _ = _unit(tmp_path, monkeypatch)

    def load(rel, name):
        raise ImportError()

    ns["_load_qsleep_module"] = load
    out = ns["handle_ops_bm25"]({})
    assert out["error_name"] == "QNIGHT_STATE_UNAVAILABLE"
    assert out["error"].strip()


def _qjobs_unit(tmp_path, monkeypatch, *, job_name="metadata", **kwargs):
    ns, events = _unit(tmp_path, monkeypatch, job_name=job_name, **kwargs)

    def spawn_env():
        events.append("env")
        return "local", {}, True

    def model_gate(mm):
        events.append("model")
        return None

    ns["_qnight_spawn_env"] = spawn_env
    ns["_local_model_required_error"] = model_gate
    return ns, events


@pytest.mark.parametrize("job_name", ["metadata", "dedup", "rerank", "purge"])
@pytest.mark.parametrize("conflict", ["job", "qnight", "writer"])
def test_qjobs_admission_refuses_before_env_and_model(tmp_path, monkeypatch, job_name, conflict):
    # Another PID of the same job must remain busy, not be treated as this caller.
    busy = f"{job_name}(pid=42)" if conflict == "writer" else None
    ns, events = _qjobs_unit(tmp_path, monkeypatch, job_name=job_name,
                            job=conflict == "job", running=conflict == "qnight", busy=busy)
    out = ns["handle_qjobs_run"]({"job": job_name})
    assert out["ok"] is False and out.get("started") is not True
    assert out["error_name"] == ("QNIGHT_RUNNING" if conflict == "qnight" else "JOB_RUNNING")
    assert out["error"].strip()
    if busy:
        assert out["busy_job"] == busy
    expected = ["job"]
    if conflict != "job":
        expected.append("_qn_state_io")
    if conflict == "writer":
        expected.extend(["_qn_common_api", "other"])
    assert events == expected
    assert "env" not in events and "model" not in events and "spawn" not in events


@pytest.mark.parametrize("kwargs,error", [
    ({"unreadable": True}, "QNIGHT_STATE_UNAVAILABLE"),
    ({"broken": "_qn_state_io"}, "QNIGHT_STATE_UNAVAILABLE"),
    ({"broken": "_qn_common_api"}, "WRITER_STATE_UNAVAILABLE"),
])
def test_qjobs_unavailable_predicate_fails_closed(tmp_path, monkeypatch, kwargs, error):
    ns, events = _qjobs_unit(tmp_path, monkeypatch, **kwargs)
    out = ns["handle_qjobs_run"]({"job": "metadata"})
    assert out["ok"] is False and out["error_name"] == error
    assert out["error"].strip()
    assert "env" not in events and "model" not in events and "spawn" not in events


@pytest.mark.parametrize("payload,current", [
    ({"phase": "p3"}, "p3"),
    ({"current": "", "phase": "p3"}, "p3"),
    ({"current": "p2", "phase": "p3"}, "p2"),
])
def test_qnight_current_uses_phase_fallback(tmp_path, monkeypatch, payload, current):
    ns, events = _unit(tmp_path, monkeypatch, running=True, state_payload=payload)
    out = ns["handle_ops_bm25"]({})
    assert out["error_name"] == "QNIGHT_RUNNING" and out["current"] == current
    assert events == ["job", "_qn_state_io"]


@pytest.mark.parametrize("body,suffix", [
    ({"job": "purge", "mode": "apply", "release_after": True}, ["--mode", "apply", "--release-after"]),
    ({"job": "dedup", "llm": False, "release_after": True}, ["--no-llm", "--release-after"]),
])
def test_qjobs_idle_preserves_launch_arguments(tmp_path, monkeypatch, body, suffix):
    ns, events = _qjobs_unit(tmp_path, monkeypatch, job_name=body["job"])
    calls = []

    def spawn(*args, **kwargs):
        events.append("spawn")
        calls.append((args, kwargs))

    monkeypatch.setattr(subprocess, "Popen", spawn)
    out = ns["handle_qjobs_run"](body)
    assert out == {"ok": True, "result": "qjobs_run", "job": body["job"], "started": True}
    assert events == ["job", "_qn_state_io", "_qn_common_api", "other", "env", "spawn"]
    assert len(calls) == 1
    args, kwargs = calls[0]
    binp = ROOT / "qsleep" / "bin"
    assert args[0] == [sys.executable, str(binp / f"clm_qtask_{body['job']}.py"), *suffix]
    assert kwargs["cwd"] == str(binp) and kwargs["env"] == {}


@pytest.mark.parametrize("job_name", ["metadata", "rerank"])
def test_qjobs_idle_still_obeys_model_gate(tmp_path, monkeypatch, job_name):
    ns, events = _qjobs_unit(tmp_path, monkeypatch, job_name=job_name)
    gate = {"ok": False, "error_name": "MODEL_DOWN", "error": "model unavailable"}

    def model_gate(mm):
        events.append("model")
        return gate

    ns["_local_model_required_error"] = model_gate
    assert ns["handle_qjobs_run"]({"job": job_name}) is gate
    assert events == ["job", "_qn_state_io", "_qn_common_api", "other", "env", "model"]


@pytest.mark.parametrize("body", [{"job": "unknown"}, {}, None])
def test_qjobs_bad_job_precedes_admission(tmp_path, monkeypatch, body):
    ns, events = _qjobs_unit(tmp_path, monkeypatch)
    out = ns["handle_qjobs_run"](body)
    assert out["ok"] is False and out["error_name"] == "BAD_JOB"
    assert events == []
