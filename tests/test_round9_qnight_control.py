"""WHY: resume is a wake request; admission must not claim a rejected runner started."""
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from clm_lib import qnight_control as control
from clm_lib import routes_write as routes

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def resident(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    spec = importlib.util.spec_from_file_location("round9_resident", ROOT / "qsleep/bin/clm_qnight_resident.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "HOME", tmp_path)
    monkeypatch.setattr(mod, "LED", tmp_path / "qsleep/ledger")
    monkeypatch.setattr(mod, "_log", lambda _: None)
    mod.LED.mkdir(parents=True)
    return mod


def test_resume_bypasses_backoff_once_not_forever(resident, tmp_path, monkeypatch):
    path = resident.LED / "resident_retry.json"
    path.write_text(json.dumps({"failures": 14, "next_retry_at": resident.time.time() + 3600}))
    calls = []
    monkeypatch.setattr(resident, "cycle", lambda: calls.append(1) or "failed")
    control.request_resume(tmp_path)
    assert resident._cycle_with_backoff() == "failed"
    assert len(calls) == 1
    state = json.loads(path.read_text())
    assert state["failures"] == 15, "wake must preserve failures already accumulated"
    assert resident._cycle_with_backoff() == "deferred(backoff)"
    assert len(calls) == 1, "WHY: a wake request is consumed once, not a retry bypass switch"


def test_resume_arriving_during_pass_is_not_lost(resident, tmp_path, monkeypatch):
    first = control.request_resume(tmp_path)
    def cycle():
        control.request_resume(tmp_path)
        return "failed"
    monkeypatch.setattr(resident, "cycle", cycle)
    resident._cycle_with_backoff()
    assert json.loads((resident.LED / "resident_retry.json").read_text())["resume_token"] == first
    calls = []
    monkeypatch.setattr(resident, "cycle", lambda: calls.append(1) or "idle")
    assert resident._cycle_with_backoff() == "idle"
    assert calls == [1]


def test_constant_raw_backlog_cannot_starve_p5_or_distill(resident, monkeypatch):
    import clm_qnight_common as common
    monkeypatch.setattr(common, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "distill_pending", lambda: 42)
    monkeypatch.setattr(resident, "resume_pending", lambda: True)
    monkeypatch.setattr(resident, "has_work", lambda: True)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: True)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: True)
    calls = []
    monkeypatch.setattr(resident, "run_qnight_low", lambda **kw: calls.append(kw) or True)
    assert [resident._cycle_with_backoff() for _ in range(4)] == ["ran", "ran_p5", "ran", "ran_p5"]
    assert [c.get("p5_only", False) for c in calls] == [False, True, False, True]


@pytest.fixture
def handler(monkeypatch, tmp_path):
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(routes, "_CODE_ROOT", ROOT, raising=False)
    monkeypatch.setattr(routes, "ensure_bin_path", lambda: None, raising=False)
    monkeypatch.setattr(routes, "_qnight_spawn_env", lambda: ("local", {}, False))
    return tmp_path


def test_resume_starts_or_wakes_resident(handler, monkeypatch):
    path = handler / "qsleep/ledger/qnight_pause.json"
    path.parent.mkdir(parents=True)
    path.write_text('{"source":"manual"}')
    calls = []
    monkeypatch.setattr(control, "ensure_resident",
                        lambda *a: calls.append(a) or {"ok": True, "resident_running": True})
    result = routes.handle_qjobs_resume({})
    assert result["ok"] and result["resumed"]
    assert calls and control.resume_token(handler)
    assert not path.exists()


def test_resume_source_mismatch_never_wakes_or_clears(handler, monkeypatch):
    path = handler / "qsleep/ledger/qnight_pause.json"
    path.parent.mkdir(parents=True)
    path.write_text('{"source":"manual"}')
    monkeypatch.setattr(control, "ensure_resident", lambda *a: pytest.fail("unapproved wake"))
    assert routes.handle_qjobs_resume({"only_source": "idle"})["resumed"] is False
    assert path.exists() and not control.resume_token(handler)


def test_runner_rc3_is_rejected_not_started(tmp_path, monkeypatch):
    monkeypatch.setattr(control, "_spawn", lambda *a: SimpleNamespace(pid=71, poll=lambda: 3))
    result = control.launch_runner(tmp_path, ROOT, {})
    assert not result["ok"] and not result["started"]
    assert result["error_name"] == "QNIGHT_ALREADY_RUNNING"


def test_live_child_without_ack_is_pending_not_started(tmp_path, monkeypatch):
    monkeypatch.setattr(control, "_spawn", lambda *a: SimpleNamespace(pid=71, poll=lambda: None))
    clock = iter([0.0, 3.0])
    monkeypatch.setattr(control.time, "monotonic", lambda: next(clock))
    result = control.launch_runner(tmp_path, ROOT, {})
    assert result["ok"] and result["launch_pending"] and not result["started"]


def test_ack_is_bound_to_exact_launch_and_child(tmp_path, monkeypatch):
    def spawn(home, root, script, args, env):
        monkeypatch.setenv("CLM_QNIGHT_LAUNCH_TOKEN", env["CLM_QNIGHT_LAUNCH_TOKEN"])
        control.acknowledge_runner(home)
        return SimpleNamespace(pid=os.getpid(), poll=lambda: None)
    monkeypatch.setattr(control, "_spawn", spawn)
    assert control.launch_runner(tmp_path, ROOT, {})["started"]


def test_run_handler_uses_confirmed_launch_result(handler, monkeypatch):
    monkeypatch.setattr(routes, "_clear_qnight_pause", lambda: False)
    calls = []
    monkeypatch.setattr(control, "launch_runner", lambda *a, **k: calls.append(k) or {
        "ok": False, "started": False, "error_name": "QNIGHT_ALREADY_RUNNING"})
    import subprocess
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **k: pytest.fail("unguarded spawn"))
    result = routes.handle_qjobs_run_qnight({"skip_qsleep": True})
    assert calls == [{"skip_qsleep": True}]
    assert not result["ok"] and not result["started"]


def test_manual_start_invokes_existing_resident_launcher():
    bat = (ROOT / "START_ToolQ.bat").read_text(encoding="utf-8-sig")
    assert "QnightResidentRunner.ps1" in bat
    commands = [line for line in bat.splitlines() if "QnightResidentRunner.ps1" in line]
    assert all("powershell" in line.lower() and "echo " not in line.lower() for line in commands)


@pytest.mark.parametrize("busy", [True, False])
def test_runner_ack_only_after_singleton_admission(monkeypatch, tmp_path, busy):
    import ast
    source = ROOT / "qsleep/bin/clm_qnight_runner.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    end = next(i for i, node in enumerate(fn.body)
               if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "ap" for t in node.targets))
    fn.body = fn.body[:end]
    calls = []
    monkeypatch.setattr(control, "acknowledge_runner", lambda home: calls.append(home))
    ns = {"acquire_singleton_lock": lambda *a, **k: None if busy else object(),
          "HOME": tmp_path, "LEDGER": tmp_path, "json": json, "_emit_result": lambda encoded: None,
          "os": SimpleNamespace(environ={}), "time": __import__("time"),
          "new_run_id": lambda _: "test-pass", "_runner_state": lambda: {},
          "_calibrate_pass": lambda: None, "apply_derived": lambda x: x, "_checkpoint_pass": lambda _: None,
          "_pipeline_config_path": lambda _: tmp_path / "config.json", "_json_dict": lambda _: {}}
    exec(compile(ast.fix_missing_locations(ast.Module(body=[fn], type_ignores=[])), str(source), "exec"), ns)
    result = ns["main"]()
    assert result == (3 if busy else None)
    assert calls == ([] if busy else [tmp_path])


def test_dead_singleton_does_not_wait_for_24h_ttl(monkeypatch, tmp_path):
    """DENY #3 premise: a real exited owner is reclaimable immediately."""
    import subprocess
    import sys
    import time
    from clm_lib import runlock
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(0.1)"],
                             creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    lock = tmp_path / "q_runlock_qnight.lock"
    lock.write_text("%d|%d" % (child.pid, int(time.time())), encoding="utf-8")
    child.wait(timeout=10)
    monkeypatch.setattr(runlock, "_LOCK_DIR", tmp_path)
    acquired = runlock.acquire_singleton_lock("qnight", stale_after_s=24 * 60 * 60)
    assert Path(acquired) == lock
    assert lock.read_text().startswith(str(os.getpid()) + "|")


@pytest.mark.parametrize("state", [True, None])
def test_ensure_resident_never_duplicates_live_or_unknown_owner(tmp_path, monkeypatch, state):
    path = tmp_path / "qsleep/ledger/qnight_resident.lock"
    path.parent.mkdir(parents=True)
    path.write_text("123|100")
    monkeypatch.setattr(control, "owner_state", lambda *a, **kw: state)
    monkeypatch.setattr(control, "_spawn", lambda *a: pytest.fail("duplicate launch"))
    if state is None:
        with pytest.raises(RuntimeError, match="OWNER_UNKNOWN"):
            control.ensure_resident(tmp_path, ROOT, {})
    else:
        assert control.ensure_resident(tmp_path, ROOT, {})["resident_running"]


@pytest.mark.parametrize("rc", [0, 3])
def test_real_child_launch_handshake_uses_temp_only(tmp_path, monkeypatch, rc):
    import subprocess
    import sys
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True)
    children = []
    def spawn(home, root, script, args, env):
        child_env = dict(os.environ, **env)
        for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
            child_env.pop(key, None)
        code = ("import json,os,pathlib,sys; "
                + ("pathlib.Path(sys.argv[1]).write_text(json.dumps({'token':os.environ['CLM_QNIGHT_LAUNCH_TOKEN'],'pid':os.getpid()})); " if rc == 0 else "")
                + "sys.exit(%d)" % rc)
        proc = subprocess.Popen([sys.executable, "-c", code, str(ledger / "qnight_launch.json")],
                                env=child_env, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        children.append(proc)
        return proc
    monkeypatch.setattr(control, "_spawn", spawn)
    try:
        result = control.launch_runner(tmp_path, ROOT, {})
        assert result["started"] is (rc == 0)
        assert result["ok"] is (rc == 0)
    finally:
        for child in children:
            child.wait(timeout=10)


@pytest.mark.skipif(os.name != "nt", reason="cmd.exe boot-chain contract")
@pytest.mark.parametrize("ready", [True, False])
def test_start_bat_executes_resident_only_after_ready_in_sandbox(tmp_path, ready):
    """Execute only a TEMP copy; all service launchers are inert stubs."""
    import subprocess
    script = tmp_path / "START_ToolQ.bat"
    script.write_bytes((ROOT / script.name).read_bytes())
    (tmp_path / "Q_S.bat").write_bytes(("@echo off\r\nexit /b %d\r\n" % (0 if ready else 1)).encode())
    stub = tmp_path / "qsleep/bin/QnightResidentRunner.ps1"
    stub.parent.mkdir(parents=True)
    marker = tmp_path / "resident-invoked.txt"
    stub.write_text("[IO.File]::WriteAllText((Join-Path $PSScriptRoot '../../resident-invoked.txt'), 'called')",
                    encoding="utf-8")
    result = subprocess.run(["cmd.exe", "/d", "/c", str(script)], cwd=tmp_path,
                            input="\n", text=True, capture_output=True, timeout=30,
                            creationflags=subprocess.CREATE_NO_WINDOW)
    assert marker.exists() is ready, result.stdout + result.stderr


def test_old_ack_cannot_confirm_new_launch(tmp_path, monkeypatch):
    path = tmp_path / "qsleep/ledger/qnight_launch.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"token": "old", "pid": 71}))
    monkeypatch.setattr(control, "_spawn", lambda *a: SimpleNamespace(pid=71, poll=lambda: None))
    clock = iter([0.0, 3.0])
    monkeypatch.setattr(control.time, "monotonic", lambda: next(clock))
    result = control.launch_runner(tmp_path, ROOT, {})
    assert result["launch_pending"] and not result["started"]


def test_fairness_survives_resident_restart(resident, monkeypatch):
    import clm_qnight_common as common
    monkeypatch.setattr(common, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "distill_pending", lambda: 42)
    monkeypatch.setattr(resident, "resume_pending", lambda: False)
    monkeypatch.setattr(resident, "has_work", lambda: True)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: True)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: True)
    monkeypatch.setattr(resident, "run_qnight_low", lambda **kw: True)
    assert resident._cycle_with_backoff() == "ran"
    resident._PREFER_P5 = False
    assert resident._cycle_with_backoff() == "ran_p5"
