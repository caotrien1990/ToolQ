"""WHY: a denied handle to an exited Windows PID must not park capture forever."""
import ctypes
import os
from types import SimpleNamespace

import psutil
import pytest

from clm_lib import runlock


@pytest.fixture
def denied_process(monkeypatch):
    class Call:
        def __call__(self, *args):
            return 0

    kernel = SimpleNamespace(OpenProcess=Call(), CloseHandle=Call())
    monkeypatch.setattr(ctypes, "WinDLL", lambda *a, **k: kernel, raising=False)
    monkeypatch.setattr(ctypes, "get_last_error", lambda: 5, raising=False)
    # Keep this test portable without changing the process-wide os.name.
    monkeypatch.setattr(runlock, "os", SimpleNamespace(
        name="nt", path=os.path, getpid=os.getpid, makedirs=os.makedirs,
    ))


def test_denied_dead_pid_does_not_block_foreign_writer(denied_process, monkeypatch, tmp_path):
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path))
    (tmp_path / "q_runlock_folder_watcher.lock").write_text("29876|1792513092")
    monkeypatch.setattr(psutil, "pids", lambda: [os.getpid(), 1234])
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda *a: None)
    assert runlock.foreign_writer_running("capture") is None


def test_denied_existing_pid_remains_unknown(denied_process, monkeypatch):
    monkeypatch.setattr(psutil, "pids", lambda: [29876])
    assert runlock._win_process_snapshot(29876) == (None, "")
    assert runlock._pid_alive(29876) is True


def test_denied_pid_with_failed_enumeration_remains_unknown(denied_process, monkeypatch):
    def fail():
        raise OSError("cannot enumerate")
    monkeypatch.setattr(psutil, "pids", fail)
    assert runlock._win_process_snapshot(29876) == (None, "")
    assert runlock._pid_alive(29876) is True


def test_invalid_pid_does_not_need_enumeration(denied_process, monkeypatch):
    monkeypatch.setattr(ctypes, "get_last_error", lambda: 87)
    def forbidden():
        pytest.fail("invalid PID already proves death; no process sweep needed")
    monkeypatch.setattr(psutil, "pids", forbidden)
    assert runlock._win_process_snapshot(29876) == (False, "")
