from __future__ import annotations

import runpy
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _fake_mode_manager(calls: list[object]) -> types.ModuleType:
    module = types.ModuleType("mode_manager")
    setattr(module, "llama_alive", lambda: calls.append("llama_alive") or True)
    setattr(module, "job_running", lambda: calls.append("job_running") or True)
    setattr(module, "read_mode", lambda: calls.append("read_mode") or {"mode": "full"})
    setattr(module, "kill_llama_checked", lambda: calls.append("kill_checked") or {"ok": True})
    setattr(module, "write_mode", lambda mode, owner: calls.append(("write_mode", mode, owner)))
    setattr(module, "start_llama_mode", lambda mode: calls.append(("start_mode", mode)))
    return module


def _load_watchdog(monkeypatch, relative_path: str, calls: list[object]):
    fake_mode = _fake_mode_manager(calls)
    fake_core = types.ModuleType("qsleep_core")
    setattr(fake_core, "get_idle_seconds", lambda: 0)
    monkeypatch.setitem(sys.modules, "mode_manager", fake_mode)
    monkeypatch.setitem(sys.modules, "qsleep_core", fake_core)
    return runpy.run_path(str(ROOT / relative_path))


def test_idle_watchdog_and_scheduled_runner_default_off(monkeypatch):
    monkeypatch.delenv("QWATCHDOG", raising=False)
    namespace = _load_watchdog(monkeypatch, "qsleep/bin/idle_watcher.py", [])
    runner = (ROOT / "qsleep/bin/IdleWatcherRunner.ps1").read_text(encoding="utf-8")

    assert namespace["WATCHDOG_ENABLE"] is False
    assert 'if (-not $env:QWATCHDOG) { $env:QWATCHDOG = "0" }' in runner


def test_wedge_watchdog_default_path_cannot_probe_or_kill(monkeypatch):
    monkeypatch.delenv("QWEDGE_WATCHDOG", raising=False)
    calls: list[object] = []
    namespace = _load_watchdog(monkeypatch, "qsleep/bin/clm_wedge_watchdog.py", calls)

    assert namespace["cycle"]() == "disabled"
    assert calls == []


def test_wedge_watchdog_opt_in_uses_checked_low_recovery(monkeypatch):
    monkeypatch.setenv("QWEDGE_WATCHDOG", "1")
    calls: list[object] = []
    namespace = _load_watchdog(monkeypatch, "qsleep/bin/clm_wedge_watchdog.py", calls)
    namespace["cycle"].__globals__["ping"] = lambda: False
    # The opt-in path logs through the module-global _log, which appends to
    # HOME/qsleep/ledger/wedge_watchdog.log (the LIVE ledger). Neutralize it so
    # the cycle assertion exercises recovery logic without touching HOME.
    namespace["cycle"].__globals__["_log"] = lambda message: None

    assert namespace["cycle"]() == "recovered"
    assert "kill_checked" in calls
    assert ("write_mode", "low", "wedge_watchdog") in calls
    assert ("start_mode", "low") in calls


def test_process_guard_default_path_cannot_touch_processes_or_files(monkeypatch):
    monkeypatch.delenv("QPROCESS_GUARD", raising=False)
    namespace = runpy.run_path(str(ROOT / "qsleep/bin/process_guard.py"))

    assert namespace["guard"]() == "disabled"
