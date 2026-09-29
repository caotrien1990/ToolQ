"""_pid_alive accepts versioned Python images using the Win32 probe."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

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


def test_pid_alive_accepts_python3_12(monkeypatch) -> None:
    rl = _load_runlock()
    monkeypatch.setattr(rl.os, "name", "nt")
    monkeypatch.setattr(rl, "_win_process_snapshot", lambda pid: (True, "python3.12.exe"))
    assert rl._pid_alive(43156) is True


def test_pid_alive_accepts_python_and_pythonw(monkeypatch) -> None:
    rl = _load_runlock()
    monkeypatch.setattr(rl.os, "name", "nt")
    monkeypatch.setattr(rl, "_win_process_snapshot", lambda pid: (True, "python.exe"))
    assert rl._pid_alive(16112) is True
    monkeypatch.setattr(rl, "_win_process_snapshot", lambda pid: (True, "pythonw.exe"))
    assert rl._pid_alive(45632) is True


def test_pid_alive_rejects_non_python(monkeypatch) -> None:
    rl = _load_runlock()
    monkeypatch.setattr(rl.os, "name", "nt")
    monkeypatch.setattr(rl, "_win_process_snapshot", lambda pid: (True, "notepad.exe"))
    assert rl._pid_alive(99) is False


def test_pid_alive_fails_closed_when_inspection_denied(monkeypatch) -> None:
    rl = _load_runlock()
    monkeypatch.setattr(rl.os, "name", "nt")
    monkeypatch.setattr(rl, "_win_process_snapshot", lambda pid: (None, ""))
    assert rl._pid_alive(99) is True
