# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""Process inspection failures must not authorize teardown success or GC."""
import importlib.util
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def wake():
    spec = importlib.util.spec_from_file_location("qwake_unknown_test", ROOT / "qsleep/controller/qwake.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("failure", [OSError("denied"), subprocess.TimeoutExpired("tasklist", 10)])
def test_probe_exception_is_conservatively_alive(wake, monkeypatch, failure):
    def fail(*args, **kwargs):
        raise failure
    monkeypatch.setattr(wake.subprocess, "run", fail)
    assert wake._pid_alive(12345) is True


def test_failed_tasklist_is_not_dead(wake, monkeypatch):
    monkeypatch.setattr(wake.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=1, stdout="", stderr="denied"))
    assert wake._pid_alive(12345) is True


@pytest.mark.parametrize("stdout,expected", [
    ('"python.exe","12345","Console","1","100 K"', True),
    ("INFO: No tasks are running which match the specified criteria.", False),
])
def test_successful_probe_keeps_alive_dead_contract(wake, monkeypatch, stdout, expected):
    monkeypatch.setattr(wake.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=0, stdout=stdout))
    assert wake._pid_alive(12345) is expected


def test_unknown_image_never_authorizes_taskkill(wake, monkeypatch, tmp_path):
    (tmp_path / "llama.pid").write_text("12345")
    monkeypatch.setattr(wake, "_pid_alive", lambda pid: True)
    monkeypatch.setattr(wake, "_image_name", lambda pid: "")
    def forbidden(*a, **k):
        pytest.fail("taskkill without verified image")
    monkeypatch.setattr(wake.subprocess, "run", forbidden)
    assert wake.teardown_model_server(str(tmp_path)) is False
    assert (tmp_path / "llama.pid").exists()


def test_failed_postkill_inspection_keeps_pid_file(wake, monkeypatch, tmp_path):
    pid_file = tmp_path / "llama.pid"
    pid_file.write_text("12345")
    monkeypatch.setattr(wake, "_image_name", lambda pid: "llama-server.exe")
    calls = []
    def run(args, **kwargs):
        calls.append(args[0])
        if args[0] == "taskkill":
            return SimpleNamespace(returncode=0, stdout="")
        if len(calls) == 1:
            return SimpleNamespace(returncode=0, stdout='"llama-server.exe","12345"')
        raise OSError("probe unavailable after termination request")
    ticks = iter([0, 9])
    monkeypatch.setattr(wake.subprocess, "run", run)
    monkeypatch.setattr(wake.time, "time", lambda: next(ticks))
    assert wake.teardown_model_server(str(tmp_path)) is False
    assert pid_file.exists()


def test_probe_failure_cannot_mark_run_dead_for_gc(wake, monkeypatch, tmp_path):
    monkeypatch.setattr(wake, "_read_run_identity", lambda child: {"pid": 12345, "status": "running"})
    monkeypatch.setattr(wake, "_foreign_image", lambda pid: False)
    monkeypatch.setattr(wake.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=1, stdout=""))
    assert wake.run_dir_liveness(tmp_path, now=10) != "dead"


def test_empty_probe_output_is_unknown(wake, monkeypatch):
    monkeypatch.setattr(wake.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=0, stdout=""))
    assert wake._pid_alive(12345) is True


def test_failed_image_probe_ignores_partial_output(wake, monkeypatch):
    monkeypatch.setattr(wake.subprocess, "run", lambda *a, **k: SimpleNamespace(
        returncode=1, stdout='"llama-server.exe","12345"'))
    assert wake._image_name(12345) == ""


@pytest.mark.parametrize("pid", [0, -1])
def test_invalid_pid_does_not_probe(wake, monkeypatch, pid):
    def forbidden(*a, **k):
        pytest.fail("invalid PID must not invoke tasklist")
    monkeypatch.setattr(wake.subprocess, "run", forbidden)
    assert wake._pid_alive(pid) is False
