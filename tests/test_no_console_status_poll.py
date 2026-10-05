"""Regression: 5-second status polling must never spawn console utilities."""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def load(name, path):
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    spec = importlib.util.spec_from_file_location(name, path)
    # WHY: spec_from_file_location returns None for an unknown extension and
    # loader is Optional; pyright needs the narrowing before module_from_spec.
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_runlock_pid_probe_does_not_spawn_tasklist(monkeypatch):
    runlock = load("no_console_runlock", BIN / "clm_lib/runlock.py")
    monkeypatch.setattr(runlock.os, "name", "nt")
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(AssertionError("console spawn")))
    assert runlock._pid_alive(99999999) is False
    assert runlock._pid_alive(sys.executable and __import__("os").getpid()) is True


def test_state_io_reuses_runlock_without_subprocess_fallback(monkeypatch):
    state = load("no_console_state", ROOT / "qsleep/state_io.py")
    monkeypatch.setattr(state.os, "name", "nt")
    import clm_lib.runlock as runlock
    monkeypatch.setattr(runlock, "_pid_alive", lambda pid: True)
    monkeypatch.setattr(runlock, "_pid_image", lambda pid: "python3.12.exe")
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(AssertionError("console spawn")))
    assert state._default_pid_alive(42) is True
    assert state._default_pid_image(42) == "python3.12.exe"


def test_p5_rss_probe_does_not_spawn_tasklist(monkeypatch):
    routes = load("no_console_routes", BIN / "clm_lib/routes_read.py")
    monkeypatch.setattr(routes.os, "name", "nt")
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(AssertionError("console spawn")))
    value = routes._p5_ws_mb(__import__("os").getpid())
    assert isinstance(value, float) and value > 0


def test_request_path_sources_contain_no_console_subprocess_calls():
    targets = {
        "runlock": BIN / "clm_lib/runlock.py",
        "state_io": ROOT / "qsleep/state_io.py",
        "routes": BIN / "clm_lib/routes_read.py",
    }
    for name, path in targets.items():
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source)
        wanted = (("_pid_alive", "_pid_image", "_win_process_snapshot") if name == "runlock"
                  else ("_default_pid_alive", "_default_pid_image") if name == "state_io"
                  else ("_p5_ws_mb",))
        nodes = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in wanted]
        for node in nodes:
            for call in (n for n in ast.walk(node) if isinstance(n, ast.Call)):
                func = call.func
                assert not (isinstance(func, ast.Attribute) and func.attr in ("run", "Popen")
                            and isinstance(func.value, ast.Name) and func.value.id == "subprocess"), name
