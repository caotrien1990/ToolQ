"""WHY: a QNight pass launched by idle_watcher without a pass token writes no
record, never enters resident accounting, and leaves a park that can never
close (zombie park). _launch_qnight must mint the pass token with the exact
resident formula and pass all four QNIGHT_PASS_* vars to the runner.
"""
import importlib.util
import re
import subprocess
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
PASS_ID_RE = re.compile(r"^\d{8}T\d{6}-[0-9a-f]{8}$")
PASS_VARS = ("QNIGHT_PASS_TOKEN", "QNIGHT_PASS_ID",
             "QNIGHT_PASS_SPAWNED_AT", "QNIGHT_PASS_SPAWNED_MONO")


@pytest.fixture
def watcher(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    spec = importlib.util.spec_from_file_location(
        "idle_watcher_under_test", ROOT / "qsleep/bin/idle_watcher.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "require_local", lambda _name: None)
    for name in PASS_VARS:
        monkeypatch.delenv(name, raising=False)
    calls = []

    class _Popen:
        def __init__(self, args, **kwargs):
            calls.append((args, kwargs))

    monkeypatch.setattr(mod.subprocess, "Popen", _Popen)
    setattr(mod, "_test_popen_calls", calls)
    return mod


def _calls(watcher):
    return getattr(watcher, "_test_popen_calls")


def _launch_env(watcher):
    before = len(_calls(watcher))
    watcher._launch_qnight()
    calls = _calls(watcher)
    assert len(calls) == before + 1
    args, kwargs = calls[-1]
    return args, kwargs["env"]


def test_launch_sets_all_four_pass_vars(watcher):
    args, env = _launch_env(watcher)
    assert Path(args[1]).name == "clm_qnight_runner.py"
    for name in PASS_VARS:
        assert env.get(name), name
    token = env["QNIGHT_PASS_TOKEN"]
    assert TOKEN_RE.match(token)
    assert PASS_ID_RE.match(env["QNIGHT_PASS_ID"])
    assert env["QNIGHT_PASS_ID"].endswith(token[:8])
    assert abs(float(env["QNIGHT_PASS_SPAWNED_AT"]) - time.time()) < 60
    assert float(env["QNIGHT_PASS_SPAWNED_MONO"]) > 0


def test_launch_keeps_backend_env(watcher):
    _args, env = _launch_env(watcher)
    assert env["QSLEEP_MODEL_URL"] == "http://127.0.0.1:8088/v1/chat/completions"
    assert env["QSLEEP_DISTILL_BACKEND"] == "local"


def test_launch_overrides_stale_parent_token(watcher, monkeypatch):
    monkeypatch.setenv("QNIGHT_PASS_TOKEN", "f" * 32)
    _args, env = _launch_env(watcher)
    assert env["QNIGHT_PASS_TOKEN"] != "f" * 32
    assert TOKEN_RE.match(env["QNIGHT_PASS_TOKEN"])


def test_two_launches_mint_distinct_tokens(watcher):
    _a, env1 = _launch_env(watcher)
    _a, env2 = _launch_env(watcher)
    assert env1["QNIGHT_PASS_TOKEN"] != env2["QNIGHT_PASS_TOKEN"]


def test_launch_refused_when_backend_not_local(watcher, monkeypatch):
    def _boom(_name):
        raise RuntimeError("cloud backend")

    monkeypatch.setattr(watcher, "require_local", _boom)
    watcher._launch_qnight()
    assert _calls(watcher) == []


def test_launch_stays_detached(watcher):
    watcher._launch_qnight()
    _args, kwargs = _calls(watcher)[0]
    assert kwargs["stdin"] is subprocess.DEVNULL
    assert kwargs["stdout"] is subprocess.DEVNULL
    assert kwargs["stderr"] is subprocess.DEVNULL
    assert kwargs["creationflags"] == getattr(subprocess, "CREATE_NO_WINDOW", 0)
    assert Path(kwargs["cwd"]).name == "bin"
