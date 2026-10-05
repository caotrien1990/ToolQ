"""A normal heartbeat stop must not hide real worker errors in stderr."""
import ast
from pathlib import Path
import sys
import threading
from types import SimpleNamespace


def heartbeat_class():
    source = Path(__file__).resolve().parents[1] / "qsleep/bin/clm_qnight_runner.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    node = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "_RunnerHeartbeat")
    scope = {"threading": threading, "sys": sys, "_heartbeat_once": lambda: True}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), scope)
    return scope["_RunnerHeartbeat"]


def test_clean_stop_has_no_timeout(capsys):
    with heartbeat_class()(interval=60) as heartbeat:
        assert heartbeat.thread.is_alive()
    assert not heartbeat.thread.is_alive()
    assert capsys.readouterr().err == ""


def test_stuck_stop_reports_exactly_once(capsys):
    heartbeat = heartbeat_class()()
    waits = []
    heartbeat.thread = SimpleNamespace(join=lambda timeout: waits.append(timeout), is_alive=lambda: True)
    heartbeat.__exit__(None, None, None)
    assert heartbeat.stop.is_set() and waits == [5]
    assert capsys.readouterr().err == "qnight_heartbeat_stop_timeout\n"


def test_worker_exception_propagates_without_false_timeout(capsys):
    import pytest
    with pytest.raises(RuntimeError, match="worker_failed"):
        with heartbeat_class()(interval=60):
            raise RuntimeError("worker_failed")
    assert capsys.readouterr().err == ""