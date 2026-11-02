"""SP-3.3-FIX persistent-handle stage records: tests T-1..T-19.

Covers design draft v4.6 section 7 against bin/clm_lib/stage_records.py:
persistent per-path append handle + flush-per-call (D-1/D-2), discard
invalidation via the captured raw stream (D-3, D-alpha), the D-delta
BaseException guard, close_all with the per-key closing barrier and
loop-level completion (D-4, C-5.1), and torn-tail termination at
creation (D-7). Fixture pattern per section 7: per-test tmp ledger dir
via the env-override/import pattern; close_all() in teardown AND
before any module reload.
"""
from __future__ import annotations

import builtins
import gc
import importlib
import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib import retrieval_deadline as wall
from clm_lib import stage_records


# ---------------------------------------------------------------- fixture

@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    """Per-test tmp ledger dir via CLM_SP33_LEDGER_DIR + reload."""
    target = tmp_path / "ledger"
    monkeypatch.setenv("CLM_SP33_LEDGER_DIR", str(target))
    # The sampler kill-switch is read once at retrieval_deadline import
    # from the ambient env; on this machine the live switch
    # (CLM_SP33_QUERY_RECORDS=0, User+Machine) is inherited by the test
    # process and would gate off every sampler test before any
    # stage_records call. Neutralize it in-process for the test only —
    # the stage_records graph switch (T-14) is not touched.
    monkeypatch.delenv("CLM_SP33_QUERY_RECORDS", raising=False)
    monkeypatch.setattr(wall, "_QUERY_RECORDS_OFF", False)
    stage_records.close_all()
    importlib.reload(stage_records)
    yield target
    stage_records.close_all()
    monkeypatch.delenv("CLM_SP33_LEDGER_DIR", raising=False)
    stage_records.close_all()
    importlib.reload(stage_records)


# ---------------------------------------------------------------- helpers

def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _result(**over):
    base = {
        "ok": True,
        "result": "ok",
        "query": "hello",
        "hits": [{"id": 1}],
        "partial": False,
        "retrieval_trace": {
            "stage_ms": {"fts": 1.0},
            "channels": {"fts": 2},
            "deadline_events": [],
            "query_budget_ms": 40000,
        },
    }
    base.update(over)
    return base


def _trace(tally, recorded, **over):
    rec = {"kind": "trace", "date": _today(), "tally": tally, "k": 1,
           "recorded": recorded, "sampler_write_ms": 0.0}
    rec.update(over)
    return rec


def _key(path) -> str:
    return os.path.normcase(os.path.abspath(os.fspath(path)))


def _entry_for(path):
    return stage_records._HANDLES[_key(path)]


def _lines(path: Path):
    return path.read_bytes().splitlines()


def _parsed(path: Path):
    return [json.loads(line) for line in _lines(path) if line.strip()]


def _recover(path: Path):
    sampler = wall._QueryTraceSampler()
    sampler._path = path
    sampler.date = _today()
    sampler._recover(stage_records.CAP_DAILY)
    return sampler


class _Boom(BaseException):
    """BaseException stand-in (KeyboardInterrupt/SystemExit class)."""


class _FakeHandle:
    """Handle-seam fake delegating to a real handle, with hooks.

    write/flush/close hooks receive the real handle (plus the text for
    write) and may gate on events, raise, or return shaped values. The
    fake's writes drain through the real handle's buffer, whose raw
    stream is the registered entry's ``raw`` — the only discard target.
    """

    def __init__(self, real, write_hook=None, flush_hook=None, close_hook=None):
        self.real = real
        self._write_hook = write_hook
        self._flush_hook = flush_hook
        self._close_hook = close_hook

    def write(self, s):
        if self._write_hook is not None:
            return self._write_hook(self.real, s)
        return self.real.write(s)

    def flush(self):
        if self._flush_hook is not None:
            return self._flush_hook(self.real)
        return self.real.flush()

    def close(self):
        if self._close_hook is not None:
            return self._close_hook(self.real)
        return self.real.close()


class _RecordingRaw:
    def __init__(self, real_raw):
        self.real_raw = real_raw
        self.closed = False

    def close(self):
        self.closed = True
        return self.real_raw.close()


class _RaisingRaw:
    def __init__(self, real_raw):
        self.real_raw = real_raw

    def close(self):
        raise RuntimeError("raw close boom")


def _raise(exc):
    def hook(*args):
        raise exc
    return hook


def _run_thread(fn):
    box = {}

    def runner():
        try:
            box["value"] = fn()
        except BaseException as exc:  # noqa: BLE001 - test capture
            box["error"] = exc

    thread = threading.Thread(target=runner)
    thread.start()
    return thread, box


# ---------------------------------------------------------------- T-1

def test_t1_handle_reuse_open_count(tmp_path, monkeypatch):
    path = tmp_path / "ledger" / "stream.jsonl"
    real_open = builtins.open
    append_opens = []

    def counting_open(file, mode="r", *args, **kwargs):
        if "a" in mode and Path(file) == path:
            append_opens.append(mode)
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", counting_open)
    n = 5
    for i in range(n):
        assert stage_records.append_line(path, {"seq": i}) is True
    # append-mode opens only: the D-7 "rb" check opens are excluded.
    assert len(append_opens) == 1
    assert [r["seq"] for r in _parsed(path)] == list(range(n))


# ---------------------------------------------------------------- T-2

def test_t2_flush_visibility(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    for i in range(3):
        assert stage_records.append_line(path, {"seq": i}) is True
    # Independent reader, production shape (open "rb" + parse), while
    # the writer handle is still held open.
    with open(path, "rb") as fh:
        data = fh.read()
    rows = [json.loads(line) for line in data.decode("utf-8").splitlines()]
    assert [r["seq"] for r in rows] == [0, 1, 2]


# ---------------------------------------------------------------- T-3

def test_t3_invalidate_after_delivered_prefix(tmp_path):
    path = tmp_path / "ledger" / "query_trace_records.jsonl"
    assert stage_records.append_line(path, _trace(1, 1)) is True
    entry = _entry_for(path)

    def flush_deliver_then_raise(real):
        real.flush()
        raise RuntimeError("flush boom after delivery")

    entry.handle = _FakeHandle(entry.handle, flush_hook=flush_deliver_then_raise)
    assert stage_records.append_lines(path, [_trace(2, 2)]) is False
    # Successor re-opens; duplicate `recorded` mirrors the at-least-once
    # clause (the sampler believes the failed batch unwritten).
    assert stage_records.append_line(path, _trace(3, 2)) is True
    rows = _parsed(path)
    assert [r["tally"] for r in rows] == [1, 2, 3]
    sampler = _recover(path)
    assert sampler.tally == 3
    assert sampler.recorded == 2  # rebuilt from the LAST valid line


def test_t3_alpha_buffered_bytes_discarded(tmp_path):
    path = tmp_path / "ledger" / "query_trace_records.jsonl"
    assert stage_records.append_line(path, _trace(1, 1)) is True
    entry = _entry_for(path)
    # Bytes are accepted into the buffer; flush raises BEFORE delivery.
    entry.handle = _FakeHandle(
        entry.handle, flush_hook=_raise(RuntimeError("flush boom")))
    marker = "T3ALPHA-MARKER"
    assert stage_records.append_line(
        path, _trace(2, 2, marker=marker)) is False
    assert stage_records.append_line(path, _trace(3, 3)) is True
    assert marker.encode() not in path.read_bytes()
    rows = _parsed(path)  # every stream line parses: no fragment anywhere
    assert [r["tally"] for r in rows] == [1, 3]


# ---------------------------------------------------------------- T-4

def test_t4_raw_close_error_suppressed(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    real_handle = entry.handle
    # Poison the handle so the discard-close runs, and substitute
    # entry.raw — the only discard target — with a raw whose close()
    # raises. The append must still return False, never raise.
    entry.handle = _FakeHandle(
        real_handle, flush_hook=_raise(RuntimeError("flush boom")))
    entry.raw = _RaisingRaw(entry.raw)
    try:
        assert stage_records.append_line(path, {"seq": 1}) is False
    finally:
        try:
            real_handle.close()
        except Exception:
            pass


# ---------------------------------------------------------------- T-5

def test_t5_open_failure_not_registered(tmp_path):
    blocker = tmp_path / "blocker"
    blocker.write_text("not a dir", encoding="utf-8")
    path = blocker / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is False
    assert len(stage_records._HANDLES) == 0
    blocker.unlink()
    blocker.mkdir()
    assert stage_records.append_line(path, {"seq": 0}) is True
    assert [r["seq"] for r in _parsed(path)] == [0]


# ---------------------------------------------------------------- T-6

def test_t6_serialization_failure_keeps_handle(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    size = path.stat().st_size
    assert stage_records.append_line(path, {"bad": object()}) is False
    # Serialize-first: a mid-batch dumps failure persists ZERO bytes.
    assert stage_records.append_lines(
        path, [{"seq": 99}, {"bad": object()}]) is False
    assert path.stat().st_size == size
    assert _entry_for(path) is entry  # same handle, not invalidated
    assert stage_records.append_line(path, {"seq": 1}) is True
    assert [r["seq"] for r in _parsed(path)] == [0, 1]


# ---------------------------------------------------------------- T-7

def test_t7_short_write_loop(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)

    def write_partial(real, s):
        k = (len(s) + 1) // 2
        real.write(s[:k])
        return k

    entry.handle = _FakeHandle(entry.handle, write_hook=write_partial)
    assert stage_records.append_line(path, {"seq": 1, "pad": "x" * 500}) is True
    rows = _parsed(path)
    assert [r["seq"] for r in rows] == [0, 1]
    assert rows[1]["pad"] == "x" * 500


def test_t7_overlong_write_count_is_io_error(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    entry.handle = _FakeHandle(
        entry.handle, write_hook=lambda real, s: len(s) + 1)
    assert stage_records.append_line(path, {"seq": 1}) is False
    assert [r["seq"] for r in _parsed(path)] == [0]


def test_t7_none_write_count_is_io_error(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    recording_raw = _RecordingRaw(entry.raw)
    entry.raw = recording_raw
    entry.handle = _FakeHandle(
        entry.handle, write_hook=lambda real, s: None)
    # write() returning None is an I/O-phase error (section 8): the
    # append returns False, never True, and the entry is invalidated
    # per D-3 (identity deregistration + discard raw-close).
    assert stage_records.append_line(path, {"seq": 1}) is False
    assert recording_raw.closed is True
    assert _key(path) not in stage_records._HANDLES
    # The next append re-opens (a fresh entry) and lands cleanly.
    assert stage_records.append_line(path, {"seq": 2}) is True
    assert _entry_for(path) is not entry
    assert [r["seq"] for r in _parsed(path)] == [0, 2]


def test_t7_zero_write_count_is_io_error(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    recording_raw = _RecordingRaw(entry.raw)
    entry.raw = recording_raw
    entry.handle = _FakeHandle(
        entry.handle, write_hook=lambda real, s: 0)
    # write() returning 0 is an I/O-phase error (section 8): the
    # append returns False, never True, and the entry is invalidated
    # per D-3 (identity deregistration + discard raw-close).
    assert stage_records.append_line(path, {"seq": 1}) is False
    assert recording_raw.closed is True
    assert _key(path) not in stage_records._HANDLES
    # The next append re-opens (a fresh entry) and lands cleanly.
    assert stage_records.append_line(path, {"seq": 2}) is True
    assert _entry_for(path) is not entry
    assert [r["seq"] for r in _parsed(path)] == [0, 2]

# ---------------------------------------------------------------- T-8

def test_t8_empty_batch(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_lines(path, []) is True
    assert not path.exists()
    assert _key(path) not in stage_records._HANDLES


# ---------------------------------------------------------------- T-9

def test_t9_close_all_semantics(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    assert stage_records.append_line(path, {"seq": 1}) is True
    assert stage_records.close_all() is None
    assert stage_records.close_all() is None  # idempotent
    assert stage_records.append_line(path, {"seq": 2}) is True  # re-opens
    assert [r["seq"] for r in _parsed(path)] == [0, 1, 2]
    stage_records.close_all()
    path.unlink()  # deletable after quiesce + close_all
    assert not path.exists()


# ---------------------------------------------------------------- T-10

def test_t10_threaded_appends(tmp_path):
    path_a = tmp_path / "ledger" / "a.jsonl"
    path_b = tmp_path / "ledger" / "b.jsonl"
    results = []

    def worker(path, base, count):
        for i in range(count):
            results.append(stage_records.append_line(path, {"seq": base + i}))

    threads = []
    for t in range(8):
        threads.append(threading.Thread(target=worker, args=(path_a, t * 25, 25)))
    for t in range(4):
        threads.append(threading.Thread(target=worker, args=(path_b, t * 25, 25)))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert all(results) and len(results) == 300
    rows_a = _parsed(path_a)
    rows_b = _parsed(path_b)
    assert len(rows_a) == 200
    assert {r["seq"] for r in rows_a} == set(range(200))
    assert len(rows_b) == 100
    assert {r["seq"] for r in rows_b} == set(range(100))


# ---------------------------------------------------------------- T-11

def test_t11_truncated_fragment_terminated(tmp_path):
    path = tmp_path / "ledger" / "query_trace_records.jsonl"
    fragment = ('{"kind": "trace", "date": "%s", "tally": 9, "record'
                % _today()).encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(fragment)  # partial JSON, no trailing newline
    assert stage_records.append_line(path, _trace(10, 1)) is True
    lines = _lines(path)
    assert len(lines) == 2
    assert lines[0] == fragment
    assert json.loads(lines[1])["tally"] == 10
    sampler = _recover(path)
    assert sampler._mid_corrupt is True  # fragment is the single corrupt line
    assert sampler.tally == 10
    assert sampler.recorded == 1


def test_t11_complete_unterminated_fragment(tmp_path):
    path = tmp_path / "ledger" / "query_trace_records.jsonl"
    frag = _trace(5, 1)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(json.dumps(frag).encode())  # full record, newline torn off
    assert stage_records.append_line(path, _trace(6, 2)) is True
    rows = _parsed(path)
    assert rows == [frag, _trace(6, 2)]
    sampler = _recover(path)
    assert sampler._mid_corrupt is False  # fragment parses as a VALID record
    assert sampler.tally == 6
    assert sampler.recorded == 2


# ---------------------------------------------------------------- T-12

_CHILD_APPEND = (
    "import os, sys\n"
    "sys.path.insert(0, sys.argv[1])\n"
    "from pathlib import Path\n"
    "from clm_lib import stage_records\n"
    "path = Path(sys.argv[2])\n"
    "for i in range(20):\n"
    "    assert stage_records.append_line(path, {'seq': i})\n"
    "os._exit(0)\n"
)

_CHILD_LOOP = (
    "import sys\n"
    "sys.path.insert(0, sys.argv[1])\n"
    "from pathlib import Path\n"
    "from clm_lib import stage_records\n"
    "path = Path(sys.argv[2])\n"
    "for i in range(100000):\n"
    "    stage_records.append_line(path, {'seq': i, 'pad': 'x' * 2000})\n"
)


def test_t12_process_death_durability(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    out = subprocess.run(
        [sys.executable, "-c", _CHILD_APPEND, str(ROOT / "bin"), str(path)],
        capture_output=True, timeout=120)
    assert out.returncode == 0, out.stderr.decode("utf-8", "replace")
    # Child flushed per call and exited via os._exit (no close): all land.
    assert [r["seq"] for r in _parsed(path)] == list(range(20))


def test_t12_killed_mid_append_loop(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        [sys.executable, "-c", _CHILD_LOOP, str(ROOT / "bin"), str(path)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        deadline = time.time() + 30
        while time.time() < deadline:
            if path.exists() and path.stat().st_size > 100_000:
                break
            time.sleep(0.05)
        assert path.exists() and path.stat().st_size > 100_000
    finally:
        proc.kill()
        proc.wait(timeout=30)
    data = path.read_bytes()
    complete = data.split(b"\n")[:-1] if not data.endswith(b"\n") else data.split(b"\n")[:-1]
    for line in complete:  # every complete line parses; loss is tail-only
        json.loads(line)
    # A fresh append terminates any torn tail and lands as its own line.
    assert stage_records.append_line(path, {"seq": "after"}) is True
    lines = _lines(path)
    unparsed = 0
    for line in lines:
        try:
            json.loads(line)
        except Exception:
            unparsed += 1
    assert unparsed <= 1  # at most the one torn in-flight fragment
    assert json.loads(lines[-1]) == {"seq": "after"}


# ---------------------------------------------------------------- T-13

def test_t13_ship_gate_sharing(_isolated, tmp_path):
    sampler = wall._QueryTraceSampler()
    sampler.note_call(_result(), elapsed_ms=5, db_path=str(tmp_path / "x.db"))
    path = _isolated / "query_trace_records.jsonl"
    assert path.exists()
    # (a) Python open(path, "rb") read succeeds while the handle is held.
    with open(path, "rb") as fh:
        data = fh.read()
    rows = [json.loads(line) for line in data.decode("utf-8").splitlines()
            if line.strip()]
    assert [r["kind"] for r in rows] == ["header", "trace"]
    # (b) FileShare ReadWrite|Delete read succeeds.
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.windll.kernel32
    kernel32.CreateFileW.restype = wintypes.HANDLE
    handle = kernel32.CreateFileW(
        str(path), 0x80000000, 0x1 | 0x2 | 0x4, None, 3, 0x80, None)
    assert handle and handle != wintypes.HANDLE(-1).value
    try:
        buf = ctypes.create_string_buffer(4096)
        read = wintypes.DWORD(0)
        ok = kernel32.ReadFile(handle, buf, 4096, ctypes.byref(read), None)
        assert ok and read.value > 0
    finally:
        kernel32.CloseHandle(handle)
    # (c) The sampler's _recover over the live stream succeeds.
    s2 = _recover(path)
    assert s2.tally == 1
    assert s2.recorded == 1


# ---------------------------------------------------------------- T-14

def test_t14_kill_switch_unchanged(_isolated, monkeypatch):
    rec = {"kind": "graph3d_stage", "stage_ms": {"setup": 1.0}, "outcome": "ok"}
    assert stage_records.emit_graph_record("ignored-base", rec) is True
    path = _isolated / "graph_stage_records.jsonl"
    assert _parsed(path) == [rec]
    monkeypatch.setenv("CLM_SP33_GRAPH_RECORDS", "0")
    stage_records.close_all()
    importlib.reload(stage_records)
    try:
        assert stage_records.emit_graph_record("ignored-base", rec) is False
        assert _parsed(path) == [rec]
    finally:
        monkeypatch.delenv("CLM_SP33_GRAPH_RECORDS", raising=False)
        stage_records.close_all()
        importlib.reload(stage_records)


# ---------------------------------------------------------------- T-15

def test_t15_sampler_integration(_isolated, tmp_path, monkeypatch):
    path = _isolated / "query_trace_records.jsonl"
    calls = []
    orig_append_lines = stage_records.append_lines

    def counting_append_lines(p, objs):
        calls.append(list(objs))
        return orig_append_lines(p, objs)

    monkeypatch.setattr(stage_records, "append_lines", counting_append_lines)
    sampler = wall._QueryTraceSampler()
    db = str(tmp_path / "x.db")
    sampler.note_call(_result(), elapsed_ms=3, db_path=db)
    # Header+trace land as two intact lines from ONE append_lines call.
    assert len(calls) == 1 and len(calls[0]) == 2
    rows = _parsed(path)
    assert [r["kind"] for r in rows] == ["header", "trace"]
    # Checkpoint lines land via the same mechanism (append_line).
    sampler.k = 1000
    sampler.tally = 24
    sampler.note_call(_result(), elapsed_ms=3, db_path=db)
    rows = _parsed(path)
    assert rows[-1]["kind"] == "tally"
    # Concurrency: the sampler's own lock serializes its calls; every
    # line lands intact.
    sampler2 = wall._QueryTraceSampler()

    def worker():
        for _ in range(10):
            sampler2.note_call(_result(), elapsed_ms=3, db_path=db)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    rows = _parsed(path)  # raises if any line is interleaved/corrupt
    traces = [r for r in rows if r.get("kind") == "trace"]
    assert len(traces) == 41
    assert {r["recorded"] for r in traces} == set(range(1, 42))


# ---------------------------------------------------------------- T-16

def test_t16_per_path_lock_decoupling(tmp_path):
    path_a = tmp_path / "ledger" / "a.jsonl"
    path_b = tmp_path / "ledger" / "b.jsonl"
    assert stage_records.append_line(path_a, {"seed": "a"}) is True
    assert stage_records.append_line(path_b, {"seed": "b"}) is True
    entry_a = _entry_for(path_a)
    entered = threading.Event()
    release = threading.Event()

    def flush_gate(real):
        entered.set()
        release.wait(15)
        return real.flush()

    entry_a.handle = _FakeHandle(entry_a.handle, flush_hook=flush_gate)
    thread, box = _run_thread(
        lambda: stage_records.append_line(path_a, {"gate": "a"}))
    assert entered.wait(10)
    start = time.perf_counter()
    assert stage_records.append_line(path_b, {"gate": "b"}) is True
    assert time.perf_counter() - start < 5  # B never waits on A's lock/IO
    release.set()
    thread.join(15)
    assert box.get("value") is True
    assert [r.get("gate") for r in _parsed(path_a)] == [None, "a"]
    assert [r.get("gate") for r in _parsed(path_b)] == [None, "b"]


# ---------------------------------------------------------------- T-17

def test_t17_close_all_mid_append_completes_first(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seed": 0}) is True
    entry = _entry_for(path)
    entered = threading.Event()
    release = threading.Event()

    def write_gate(real, s):
        entered.set()
        release.wait(15)
        return real.write(s)

    entry.handle = _FakeHandle(entry.handle, write_hook=write_gate)
    append_thread, append_box = _run_thread(
        lambda: stage_records.append_line(path, {"seq": 1}))
    assert entered.wait(10)  # append holds the entry lock inside write
    close_thread, close_box = _run_thread(stage_records.close_all)
    time.sleep(0.5)
    assert close_thread.is_alive()  # close_all waits for the entry lock
    release.set()
    append_thread.join(15)
    close_thread.join(15)
    assert append_box.get("value") is True
    assert "error" not in close_box
    assert _parsed(path) == [{"seed": 0}, {"seq": 1}]
    assert stage_records.append_line(path, {"seq": 2}) is True  # re-opens
    assert _parsed(path) == [{"seed": 0}, {"seq": 1}, {"seq": 2}]


def test_t17_close_all_mid_append_failure_discards(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seed": 0}) is True
    entry = _entry_for(path)
    entered = threading.Event()
    release = threading.Event()

    def flush_gate_raise(real):
        entered.set()
        release.wait(15)
        raise RuntimeError("flush boom")

    # The fake's buffer drains through the registered entry's raw.
    entry.handle = _FakeHandle(entry.handle, flush_hook=flush_gate_raise)
    marker = "T17V2-MARKER"
    append_thread, append_box = _run_thread(
        lambda: stage_records.append_line(path, {"seq": 1, "marker": marker}))
    assert entered.wait(10)
    close_thread, close_box = _run_thread(stage_records.close_all)
    time.sleep(0.5)
    assert close_thread.is_alive()
    release.set()
    append_thread.join(15)
    close_thread.join(15)
    assert append_box.get("value") is False  # D-3 discard path
    assert "error" not in close_box
    # The failed append's buffered bytes appear NOWHERE in the stream.
    assert marker.encode() not in path.read_bytes()
    assert _parsed(path) == [{"seed": 0}]
    assert stage_records.append_line(path, {"seq": 2}) is True
    assert _parsed(path) == [{"seed": 0}, {"seq": 2}]


# ---------------------------------------------------------------- T-18

def test_t18_discard_semantics_suite_form(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    fake = _FakeHandle(
        entry.handle, flush_hook=_raise(RuntimeError("flush boom")))
    entry.handle = fake
    marker = "T18-MARKER"
    assert stage_records.append_line(
        path, {"seq": 1, "marker": marker}) is False
    # Orphan the wrapper and force GC: the late flush attempt by the
    # orphaned wrapper must not land the buffered bytes (F-11 case B).
    del entry, fake
    gc.collect()
    assert stage_records.append_line(path, {"seq": 2}) is True
    assert marker.encode() not in path.read_bytes()
    assert [r["seq"] for r in _parsed(path)] == [0, 2]


# ---------------------------------------------------------------- T-19

def _gated_close(entered, release, after=None):
    def close_gate(real):
        entered.set()
        release.wait(15)
        if after is not None:
            after()
        return real.close()
    return close_gate


def test_t19_v1_creation_waits_at_barrier(tmp_path):
    path_k = tmp_path / "ledger" / "k.jsonl"
    path_l = tmp_path / "ledger" / "l.jsonl"
    assert stage_records.append_line(path_k, {"seed": "k"}) is True
    entry_k = _entry_for(path_k)
    entered = threading.Event()
    release = threading.Event()
    entry_k.handle = _FakeHandle(
        entry_k.handle, close_hook=_gated_close(entered, release))
    before = path_k.read_bytes()
    close_thread, close_box = _run_thread(stage_records.close_all)
    assert entered.wait(10)  # close_all is inside K's gated close
    append_thread, append_box = _run_thread(
        lambda: stage_records.append_line(path_k, {"seq": "k2"}))
    time.sleep(0.5)
    assert append_thread.is_alive()  # creation waits at the barrier
    assert _key(path_k) not in stage_records._HANDLES  # no entry created
    assert path_k.read_bytes() == before  # file unchanged
    # Per-key scope: a different key's append completes meanwhile.
    assert stage_records.append_line(path_l, {"seq": "l1"}) is True
    release.set()
    close_thread.join(15)
    append_thread.join(15)
    assert "error" not in close_box
    assert append_box.get("value") is True
    assert [r.get("seq") for r in _parsed(path_k)] == [None, "k2"]


def test_t19_v2_recreated_key_interleaving(tmp_path):
    path_k = tmp_path / "ledger" / "k.jsonl"
    assert stage_records.append_line(path_k, {"seed": "k"}) is True
    entry_k = _entry_for(path_k)
    entered = threading.Event()
    release = threading.Event()
    prefix = '{"t19v2": "unterminated-prefix'

    def persist_prefix():
        entry_k.raw.write(prefix.encode("utf-8"))

    entry_k.handle = _FakeHandle(
        entry_k.handle, close_hook=_gated_close(entered, release, persist_prefix))
    close_thread, close_box = _run_thread(stage_records.close_all)
    assert entered.wait(10)
    append_thread, append_box = _run_thread(
        lambda: stage_records.append_line(path_k, {"seq": "k2"}))
    time.sleep(0.5)
    assert append_thread.is_alive()  # waits at the barrier, as variant 1
    release.set()
    close_thread.join(15)
    append_thread.join(15)
    assert "error" not in close_box
    assert append_box.get("value") is True
    lines = _lines(path_k)
    assert len(lines) == 3
    assert json.loads(lines[0]) == {"seed": "k"}
    assert lines[1] == prefix.encode()  # D-7 terminated the prefix
    assert json.loads(lines[2]) == {"seq": "k2"}  # own parseable line after it
    # A further append through the same fresh entry also lands cleanly.
    assert stage_records.append_line(path_k, {"seq": "k3"}) is True
    lines = _lines(path_k)
    assert len(lines) == 4
    assert json.loads(lines[3]) == {"seq": "k3"}


def test_t19_v3_close_error_releases_barrier(tmp_path):
    path_k = tmp_path / "ledger" / "k.jsonl"
    assert stage_records.append_line(path_k, {"seed": "k"}) is True
    entry_k = _entry_for(path_k)
    entered = threading.Event()
    release = threading.Event()

    def close_gate(real):
        entered.set()
        release.wait(15)
        raise RuntimeError("close boom")

    entry_k.handle = _FakeHandle(entry_k.handle, close_hook=close_gate)
    before = path_k.read_bytes()
    close_thread, close_box = _run_thread(stage_records.close_all)
    assert entered.wait(10)  # close_all is inside K's gated erroring close
    assert _key(path_k) in stage_records._CLOSING  # key marked in flight
    # A creation for K started while the erroring close is gated
    # in-flight waits at the closing barrier (mirrors variant 1).
    append_thread, append_box = _run_thread(
        lambda: stage_records.append_line(path_k, {"seq": "k2"}))
    time.sleep(0.5)
    assert append_thread.is_alive()  # has NOT returned while gated
    assert _key(path_k) not in stage_records._HANDLES  # no entry created
    assert path_k.read_bytes() == before  # file unchanged
    release.set()
    close_thread.join(15)
    append_thread.join(15)
    # The close error is suppressed per D-4: close_all returns None.
    assert "error" not in close_box
    assert close_box.get("value") is None
    assert stage_records._CLOSING == set()  # key still unmarked
    # The waiting creation proceeded and landed its record intact.
    assert append_box.get("value") is True
    assert [r.get("seq") for r in _parsed(path_k)] == [None, "k2"]
    assert stage_records.close_all() is None  # idempotent throughout


def test_t19_v4_interrupted_close_unmarks(tmp_path):
    path_k = tmp_path / "ledger" / "k.jsonl"
    assert stage_records.append_line(path_k, {"seed": "k"}) is True
    entry_k = _entry_for(path_k)
    entry_k.handle = _FakeHandle(
        entry_k.handle, close_hook=_raise(_Boom("close interrupted")))
    with pytest.raises(_Boom):
        stage_records.close_all()
    # The unmark ran before the exception propagated: no leaked mark.
    assert stage_records._CLOSING == set()
    thread, box = _run_thread(
        lambda: stage_records.append_line(path_k, {"seq": "k2"}))
    thread.join(10)
    assert not thread.is_alive()  # no hang on a leaked mark
    assert box.get("value") is True
    assert [r.get("seq") for r in _parsed(path_k)] == [None, "k2"]


def test_t19_v5_interrupted_close_two_keys(tmp_path):
    path_k1 = tmp_path / "ledger" / "k1.jsonl"
    path_k2 = tmp_path / "ledger" / "k2.jsonl"
    assert stage_records.append_line(path_k1, {"seed": "k1"}) is True
    assert stage_records.append_line(path_k2, {"seed": "k2"}) is True
    entry_k1 = _entry_for(path_k1)
    entry_k2 = _entry_for(path_k2)
    entry_k1.handle = _FakeHandle(
        entry_k1.handle, close_hook=_raise(_Boom("close interrupted")))
    recording_raw = _RecordingRaw(entry_k2.raw)
    entry_k2.raw = recording_raw
    # K2 holds a buffered unterminated prefix in its wrapper buffer.
    entry_k2.handle.write("T19V5-PREFIX")
    with pytest.raises(_Boom):
        stage_records.close_all()
    # At propagation, BOTH keys are already unmarked.
    assert stage_records._CLOSING == set()
    # K2 was discard-abandoned: raw closed, buffered prefix nowhere.
    assert recording_raw.closed is True
    assert b"T19V5-PREFIX" not in path_k2.read_bytes()
    assert [r.get("seed") for r in _parsed(path_k2)] == ["k2"]
    # Subsequent appends for both keys create fresh entries and land.
    for path, tag in ((path_k1, "k1b"), (path_k2, "k2b")):
        thread, box = _run_thread(
            lambda p=path, t=tag: stage_records.append_line(p, {"seq": t}))
        thread.join(10)
        assert not thread.is_alive()
        assert box.get("value") is True
    assert [r.get("seq") for r in _parsed(path_k1)] == [None, "k1b"]
    assert [r.get("seq") for r in _parsed(path_k2)] == [None, "k2b"]
    gc.collect()


# ---------------------------------------------------------------- D-delta

class _InterruptingRaw:
    """Raw seam fake whose close() records the attempt, then raises."""

    def __init__(self, real_raw, exc):
        self.real_raw = real_raw
        self.exc = exc
        self.attempted = False

    def close(self):
        self.attempted = True
        raise self.exc


def test_ddelta_flush_baseexception_cleanup_and_reraise(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    recording_raw = _RecordingRaw(entry.raw)
    entry.raw = recording_raw
    # Bytes are accepted into the buffer; flush raises a BaseException
    # BEFORE delivering them (the D-delta guard's case, D-2 step (3)).
    entry.handle = _FakeHandle(
        entry.handle, flush_hook=_raise(_Boom("flush boom")))
    marker = "DDELTA-FLUSH-MARKER"
    with pytest.raises(_Boom):
        stage_records.append_lines(path, [{"seq": 1, "marker": marker}])
    # The D-3 cleanup ran before the re-raise: identity deregistration
    # plus the discard raw-close, per the recording fake.
    assert recording_raw.closed is True
    assert _key(path) not in stage_records._HANDLES
    # A subsequent append creates a fresh entry and lands cleanly.
    assert stage_records.append_line(path, {"seq": 2}) is True
    assert _entry_for(path) is not entry
    del entry
    gc.collect()  # the orphaned wrapper's late flush must not land
    # The failed call's buffered bytes appear NOWHERE in the stream.
    assert marker.encode() not in path.read_bytes()
    assert [r["seq"] for r in _parsed(path)] == [0, 2]


def test_ddelta_write_baseexception_cleanup_and_reraise(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    recording_raw = _RecordingRaw(entry.raw)
    entry.raw = recording_raw
    # write() itself raises a BaseException before accepting any byte.
    entry.handle = _FakeHandle(
        entry.handle, write_hook=_raise(_Boom("write boom")))
    marker = "DDELTA-WRITE-MARKER"
    with pytest.raises(_Boom):
        stage_records.append_lines(path, [{"seq": 1, "marker": marker}])
    # The D-3 cleanup ran before the re-raise, as on the flush phase.
    assert recording_raw.closed is True
    assert _key(path) not in stage_records._HANDLES
    # A subsequent append creates a fresh entry and lands cleanly.
    assert stage_records.append_line(path, {"seq": 2}) is True
    assert _entry_for(path) is not entry
    assert marker.encode() not in path.read_bytes()
    assert [r["seq"] for r in _parsed(path)] == [0, 2]


def test_ddelta_nested_baseexception_in_cleanup(tmp_path):
    path = tmp_path / "ledger" / "stream.jsonl"
    assert stage_records.append_line(path, {"seq": 0}) is True
    entry = _entry_for(path)
    real_raw = entry.raw
    original = _Boom("flush boom")
    interrupting = _Boom("cleanup interrupted")
    interrupting_raw = _InterruptingRaw(real_raw, interrupting)
    entry.raw = interrupting_raw
    entry.handle = _FakeHandle(
        entry.handle, flush_hook=_raise(original))
    try:
        with pytest.raises(_Boom) as excinfo:
            stage_records.append_lines(path, [{"seq": 1}])
        # The cleanup itself was interrupted by a SECOND BaseException
        # (the raw close): the interrupting exception propagates
        # instead, and the original rides as its chained context
        # (D-2 step (3), nested case).
        assert excinfo.value is interrupting
        assert excinfo.value.__context__ is original
        assert interrupting_raw.attempted is True
        # D-3 step (a) ran before the interrupted raw-close step: the
        # entry was already deregistered when the cleanup aborted.
        assert _key(path) not in stage_records._HANDLES
        # The module remains usable: a subsequent append creates a
        # fresh entry and lands.
        assert stage_records.append_line(path, {"seq": 2}) is True
        assert _entry_for(path) is not entry
        assert [r["seq"] for r in _parsed(path)] == [0, 2]
    finally:
        try:
            real_raw.close()
        except Exception:
            pass
