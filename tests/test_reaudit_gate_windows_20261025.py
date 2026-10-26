"""WHY: Windows gate readers must not deny the atomic rename that renews leases."""
import json
import os
import threading

import pytest

from clm_lib import interactive_hold as gate


def _reader(path):
    # Exercise the exact legacy opening behavior until the shared opener exists.
    return getattr(gate, "_open_gate_reader", lambda p: p.open("rb"))(path)


@pytest.mark.skipif(os.name != "nt", reason="Windows delete-sharing contract")
def test_open_gate_reader_does_not_block_atomic_lease_publish(tmp_path):
    path = tmp_path / "gate.json"
    gate._write({"until": 1, "holders": ["old"]}, path)
    with _reader(path) as old:
        gate._write({"until": 2, "holders": ["new"]}, path)
        assert json.load(old) == {"until": 1, "holders": ["old"]}
        assert gate._read(path) == {"until": 2, "holders": ["new"]}


@pytest.mark.skipif(os.name != "nt", reason="Windows delete-sharing contract")
def test_reader_in_other_thread_cannot_make_hold_fail_with_permission_error(tmp_path):
    path = tmp_path / "gate.json"
    gate._write({"until": 0}, path)
    entered, release = threading.Event(), threading.Event()
    errors = []
    def reader():
        try:
            with _reader(path) as old:
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("test reader not released")
                assert json.load(old) == {"until": 0}
        except BaseException as exc:
            errors.append(exc)
    thread = threading.Thread(target=reader)
    thread.start()
    try:
        assert entered.wait(3)
        holder = gate.hold("test", path)
        assert holder in gate._read(path)["holders"]
    finally:
        release.set()
        thread.join(5)
    assert not thread.is_alive()
    assert errors == []


def test_missing_gate_is_empty_but_read_errors_remain_fail_closed(tmp_path, monkeypatch):
    path = tmp_path / "gate.json"
    assert gate._read(path) == {}
    def denied(_):
        raise PermissionError("denied")
    monkeypatch.setattr(gate, "_open_gate_reader", denied, raising=False)
    with pytest.raises(PermissionError, match="denied"):
        gate._read(path)


@pytest.mark.parametrize("payload", [b"[]", b"{", b"x" * 1048577], ids=["array", "invalid", "oversize"])
def test_shared_reader_keeps_json_shape_and_size_validation(tmp_path, payload):
    path = tmp_path / "gate.json"
    path.write_bytes(payload)
    with pytest.raises(ValueError):
        gate._read(path)


@pytest.mark.skipif(os.name != "nt", reason="Windows OS handle accounting")
def test_shared_read_handle_is_closed_on_success_and_missing_file(tmp_path):
    import psutil
    path = tmp_path / "gate.json"
    gate._write({"until": 0}, path)
    process = psutil.Process()
    before = process.num_handles()
    for _ in range(40):
        assert gate._read(path) == {"until": 0}
        assert gate._read(tmp_path / "missing.json") == {}
    assert process.num_handles() <= before + 1


@pytest.mark.skipif(os.name != "nt", reason="Windows cross-process delete-sharing contract")
def test_other_process_reader_allows_atomic_publish(tmp_path):
    import subprocess
    import sys
    path = tmp_path / "gate.json"
    gate._write({"until": 1}, path)
    code = (
        "import json,sys; from pathlib import Path; "
        "sys.path.insert(0,sys.argv[2]); "
        "from clm_lib.interactive_hold import _open_gate_reader; "
        "h=_open_gate_reader(Path(sys.argv[1])); "
        "print('READY',flush=True); sys.stdin.read(1); "
        "assert json.load(h)=={'until':1}; h.close()"
    )
    from pathlib import Path
    with subprocess.Popen(
        [sys.executable, "-c", code, str(path), str(Path(gate.__file__).parents[1])],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as child:
        try:
            assert child.stdout is not None
            assert child.stdout.readline().strip() == "READY"
            gate._write({"until": 2}, path)
            assert gate._read(path) == {"until": 2}
        finally:
            _, err = child.communicate("x", timeout=10)
        assert child.returncode == 0, err


def test_failed_atomic_publication_never_returns_a_fake_lease(tmp_path, monkeypatch):
    path = tmp_path / "gate.json"
    gate._write({"until": 0}, path)
    def denied(_tmp, _path):
        raise PermissionError("publish denied")
    monkeypatch.setattr(gate, "_replace_gate_file", denied)
    with pytest.raises(PermissionError, match="publish denied"):
        gate.hold("test", path)
    assert gate._read(path) == {"until": 0}
