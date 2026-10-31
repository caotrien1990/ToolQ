"""WHY: a progress observer must not block atomic heartbeat publication on Windows."""
import importlib.util
import json
import os
from pathlib import Path
import threading

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("state_io_sharing_test", ROOT / "qsleep/state_io.py")
assert spec is not None and spec.loader is not None
state = importlib.util.module_from_spec(spec)
spec.loader.exec_module(state)


def test_concurrent_state_observer_never_sees_transient_missing_state(tmp_path):
    path = tmp_path / "state.json"
    state.atomic_write_json(path, {"sequence": -1, "payload": "old"})
    start = threading.Barrier(2)
    done = threading.Event()
    errors = []
    reads = []

    def publish():
        start.wait()
        try:
            for sequence in range(300):
                state.atomic_write_json(path, {"sequence": sequence, "payload": "new"})
        except BaseException as exc:
            errors.append(repr(exc))
        finally:
            done.set()

    thread = threading.Thread(target=publish)
    thread.start()
    try:
        start.wait()
        while not done.is_set():
            row = state.read_json(path)
            if row is None:
                errors.append("observer lost an atomically published state")
                break
            reads.append(row["sequence"])
    finally:
        thread.join(timeout=10)
    assert not thread.is_alive()
    assert not errors, errors
    assert reads, "the observer must overlap actual publication"
    assert reads == sorted(reads), "old-or-new snapshots may not go backwards"
    assert state.read_json(path) == {"sequence": 299, "payload": "new"}


def test_held_state_reader_retains_old_snapshot_without_blocking_replace(tmp_path):
    path = tmp_path / "state.json"
    state.atomic_write_json(path, {"value": "old"})
    with state._open_json_reader(path) as reader:
        state.atomic_write_json(path, {"value": "new"})
        assert json.loads(reader.read()) == {"value": "old"}
        assert state.read_json(path) == {"value": "new"}
    assert reader.closed


@pytest.mark.parametrize("body", [None, "{", "[]", b"\xff"])
def test_missing_or_invalid_state_still_reports_unknown(tmp_path, body):
    path = tmp_path / "state.json"
    if isinstance(body, bytes):
        path.write_bytes(body)
    elif body is not None:
        path.write_text(body, encoding="utf-8")
    assert state.read_json(path) is None


def test_replace_failure_preserves_previous_state_and_propagates(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    state.atomic_write_json(path, {"value": "old"})
    def fail(*_args):
        raise PermissionError("real ACL denial")
    monkeypatch.setattr(state, "_replace_json", fail)
    with pytest.raises(PermissionError, match="real ACL denial"):
        state.atomic_write_json(path, {"value": "new"})
    assert state.read_json(path) == {"value": "old"}
    assert list(tmp_path.glob(".*.tmp")) == []


@pytest.mark.skipif(os.name != "nt", reason="Windows handle sharing contract")
def test_windows_reader_allows_atomic_publication_while_handle_is_live(tmp_path):
    path = tmp_path / "state.json"
    state.atomic_write_json(path, {"value": 0})
    with state._open_json_reader(path) as reader:
        # Repeat while the ORIGINAL handle is retained. Retrying until it closes
        # would hide the bug and deadlock this test.
        for value in range(1, 5):
            state.atomic_write_json(path, {"value": value})
            assert state.read_json(path) == {"value": value}
        assert json.loads(reader.read()) == {"value": 0}


@pytest.mark.parametrize("filename", ["state.json", "trạng thái.json", "state-🧠.json"])
def test_atomic_rename_preserves_exact_utf16_destination(tmp_path, filename):
    path = tmp_path / filename
    state.atomic_write_json(path, {"value": "first"})
    state.atomic_write_json(path, {"value": "second"})
    assert state.read_json(path) == {"value": "second"}
    assert [p.name for p in tmp_path.iterdir()] == [filename]


@pytest.mark.parametrize("winerror", [2, 32, 33])
def test_missing_or_unreadable_state_remains_unknown_without_retry(tmp_path, monkeypatch, winerror):
    attempts = []
    def open_reader(path):
        attempts.append(path)
        exc = OSError("unavailable")
        exc.winerror = winerror
        raise exc
    monkeypatch.setattr(state, "_open_json_reader", open_reader)
    monkeypatch.setattr(state.time, "sleep", lambda _: pytest.fail("publication must be atomic"))
    assert state.read_json(tmp_path / "state.json") is None
    assert len(attempts) == 1


def test_real_permission_denial_is_not_retried_or_reported_as_state(tmp_path, monkeypatch):
    attempts = []
    def open_reader(path):
        attempts.append(path)
        exc = PermissionError("ACL denied")
        exc.winerror = 5
        raise exc
    monkeypatch.setattr(state, "_open_json_reader", open_reader)
    monkeypatch.setattr(state.time, "sleep", lambda _: pytest.fail("not a publication race"))
    assert state.read_json(tmp_path / "state.json") is None
    assert len(attempts) == 1
