# pyright: reportArgumentType=false, reportAttributeAccessIssue=false
"""A failed producer must never trigger apply of old or partial dedup candidates."""
import ast
import contextlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import types

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "qsleep/bin/clm_qnight_resident.py"


@pytest.fixture
def resident(monkeypatch, tmp_path):
    tree = ast.parse(SOURCE.read_text(encoding="utf-8-sig"))
    selected = [n for n in tree.body if isinstance(n, ast.FunctionDef)
                and n.name in {"_run_post_dedup", "_recover_passes", "_run_cycle_pass", "cycle"}]
    ns = {"__builtins__": __builtins__, "PY": sys.executable, "HOME": tmp_path,
          "RUNNER": tmp_path / "runner.py", "os": os, "json": json, "time": time}
    calls, logs = [], []
    control = {"rc": 0, "timeout": False, "http_error": False}

    def run(args, **kwargs):
        calls.append("dedup")
        if control["timeout"]:
            raise subprocess.TimeoutExpired(args, 1800)
        if control["rc"] and kwargs.get("check"):
            raise subprocess.CalledProcessError(control["rc"], args)
        return subprocess.CompletedProcess(args, control["rc"])

    @contextlib.contextmanager
    def urlopen(req, deadline):
        calls.append("apply")
        if control["http_error"]:
            raise OSError("transport failed")
        yield object()

    deadline = types.ModuleType("_http_deadline")
    deadline.urlopen_deadline = urlopen
    deadline.read_bounded = lambda *args: b'{"ok":true}'
    monkeypatch.setitem(sys.modules, "_http_deadline", deadline)
    common = types.ModuleType("clm_qnight_common")
    common.interactive_gate_active = lambda: False
    common.wait_interactive_hold = lambda: None
    monkeypatch.setitem(sys.modules, "clm_qnight_common", common)
    ns.update(subprocess=types.SimpleNamespace(
        run=run, DEVNULL=subprocess.DEVNULL,
        CREATE_NO_WINDOW=getattr(subprocess, "CREATE_NO_WINDOW", 0)),
        _log=logs.append, _live_apply_generation=lambda: "fake",
        qsleep_active=lambda: False, mm=None, distill_pending=lambda: 1,
        resume_pending=lambda: False, has_work=lambda: False,
        _recover_gen_circuit=lambda: None, run_qnight_low=lambda **kw: True,
        p5_coverage_pending=lambda: False, embed_slot_busy=lambda: False,
        _PREFER_P5=False, LED=tmp_path / "qsleep/ledger")
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(SOURCE), "exec"), ns)
    return ns, control, calls, logs


@pytest.mark.parametrize("rc", [1, 2, 75, -1])
def test_failed_dedup_never_applies_existing_queue(resident, rc):
    ns, control, calls, logs = resident
    control["rc"] = rc
    assert ns["_run_post_dedup"]() is False
    assert calls == ["dedup"]
    assert logs


def test_timeout_does_not_apply(resident):
    ns, control, calls, _ = resident
    control["timeout"] = True
    assert ns["_run_post_dedup"]() is False
    assert calls == ["dedup"]


def test_success_applies_once(resident):
    ns, _, calls, _ = resident
    assert ns["_run_post_dedup"]() is True
    assert calls == ["dedup", "apply"]


def test_apply_transport_failure_is_not_success(resident):
    ns, control, calls, _ = resident
    control["http_error"] = True
    assert ns["_run_post_dedup"]() is False
    assert calls == ["dedup", "apply"]


@pytest.mark.parametrize("new_raw", [True, False])
@pytest.mark.parametrize("post_ok", [True, False])
def test_cycle_preserves_post_dedup_failure_in_both_work_branches(resident, new_raw, post_ok):
    ns, _, _, _ = resident
    ns["distill_pending"] = lambda: int(new_raw)
    ns["has_work"] = lambda: not new_raw
    ns["_run_post_dedup"] = lambda: post_ok
    assert ns["cycle"]() == ("ran" if post_ok else "failed")
