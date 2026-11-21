"""WHY: sharing contention during atomic gate publication is admission work, not lost data."""
import importlib
import time
import pytest

from test_task9_writer_admission import database, module


def sharing_error():
    error = PermissionError("gate publication in progress")
    error.winerror = 32
    return error


@pytest.mark.parametrize("read_number", [1, 2])
@pytest.mark.parametrize("active_after", [False, True])
def test_gate_sharing_race_rereads_before_mutation(tmp_path, monkeypatch, read_number, active_after):
    wa = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    db = database(tmp_path)
    calls = []
    def read(path):
        calls.append(path)
        if len(calls) == read_number:
            raise sharing_error()
        return {"until": time.time() + 60 if active_after and len(calls) > read_number else 0}
    monkeypatch.setattr(gate, "_read", read)
    conn = wa.connect_writer(db, timeout=.1)
    try:
        if active_after:
            with pytest.raises(wa.WriterBusy, match="INTERACTIVE_READER_ACTIVE"):
                conn.execute("UPDATE jobs SET status='applied'")
            assert not conn.admission_owned and not conn.in_transaction
        else:
            conn.execute("UPDATE jobs SET status='applied'")
            conn.commit()
        assert len(calls) >= read_number + 1
        assert conn.execute("SELECT status FROM jobs").fetchone()[0] == ("pending" if active_after else "applied")
    finally:
        conn.close()


def test_permanent_gate_sharing_is_bounded_and_does_not_mutate(tmp_path, monkeypatch):
    wa = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    db = database(tmp_path)
    monkeypatch.setattr(gate, "_read", lambda path: (_ for _ in ()).throw(sharing_error()))
    conn = wa.connect_writer(db, timeout=.02)
    start = time.monotonic()
    try:
        with pytest.raises(wa.WriterBusy, match="INTERACTIVE_GATE_BUSY") as raised:
            conn.execute("UPDATE jobs SET status='applied'")
        assert isinstance(raised.value.__cause__, PermissionError)
        assert time.monotonic() - start < .5
        assert not conn.admission_owned and not conn.in_transaction
        assert conn.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
    finally:
        conn.close()


@pytest.mark.parametrize("fault", [ValueError("invalid gate"), PermissionError("ACL denied")])
def test_nonsharing_gate_errors_stay_loud(tmp_path, monkeypatch, fault):
    wa = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    db = database(tmp_path)
    calls = []
    def read(path):
        calls.append(path)
        raise fault
    monkeypatch.setattr(gate, "_read", read)
    conn = wa.connect_writer(db, timeout=.1)
    try:
        with pytest.raises(type(fault), match=str(fault)):
            conn.execute("UPDATE jobs SET status='applied'")
        assert len(calls) == 1
        assert not conn.admission_owned and not conn.in_transaction
        assert conn.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
    finally:
        conn.close()


def test_windows_real_exclusive_gate_handle_resumes_without_replaying_sql(tmp_path, monkeypatch):
    import os
    import ctypes
    import threading
    from ctypes import wintypes
    from concurrent.futures import ThreadPoolExecutor
    if os.name != "nt":
        pytest.skip("Windows sharing semantics")
    wa = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    db = database(tmp_path)
    path = wa.gate_path(db)
    gate._write({"until": 0}, path)
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    close = kernel.CloseHandle
    close.argtypes, close.restype = [wintypes.HANDLE], wintypes.BOOL
    handle = create(str(path), 0x80000000, 0, None, 3, 0x80, None)
    assert handle != ctypes.c_void_p(-1).value
    waiting = threading.Event()
    real_open = gate._open_gate_reader
    def open_reader(target):
        try:
            return real_open(target)
        except OSError as exc:
            if getattr(exc, "winerror", None) == 32:
                waiting.set()
            raise
    monkeypatch.setattr(gate, "_open_gate_reader", open_reader)

    def worker():
        conn = wa.connect_writer(db, timeout=2)
        try:
            conn.execute("UPDATE jobs SET status='applied'")
            conn.commit()
            return conn.execute("SELECT status FROM jobs").fetchone()[0]
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(worker)
        try:
            assert waiting.wait(1), "the OS sharing error was not exercised"
            assert not future.done()
        finally:
            assert close(handle)
        assert future.result(timeout=3) == "applied"
