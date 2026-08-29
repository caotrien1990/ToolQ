"""_pid_alive must treat python3.12.exe as live, not only python.exe."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def _load_runlock():
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    path = BIN / "clm_lib" / "runlock.py"
    spec = importlib.util.spec_from_file_location("test_pid_alive_python3_runlock", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _csv(name: str, pid: int) -> str:
    return f'"{name}","{pid}","Console","1","10,000 K"\n'


def test_pid_alive_accepts_python3_12(monkeypatch) -> None:
    rl = _load_runlock()
    monkeypatch.setattr(rl.os, "name", "nt")
    monkeypatch.setattr(
        rl.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(stdout=_csv("python3.12.exe", 43156)),
    )
    assert rl._pid_alive(43156) is True


def test_pid_alive_accepts_python_and_pythonw(monkeypatch) -> None:
    rl = _load_runlock()
    monkeypatch.setattr(rl.os, "name", "nt")
    monkeypatch.setattr(
        rl.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(stdout=_csv("python.exe", 16112)),
    )
    assert rl._pid_alive(16112) is True
    monkeypatch.setattr(
        rl.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(stdout=_csv("pythonw.exe", 45632)),
    )
    assert rl._pid_alive(45632) is True


def test_pid_alive_rejects_non_python(monkeypatch) -> None:
    rl = _load_runlock()
    monkeypatch.setattr(rl.os, "name", "nt")
    monkeypatch.setattr(
        rl.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(stdout=_csv("notepad.exe", 99)),
    )
    assert rl._pid_alive(99) is False
