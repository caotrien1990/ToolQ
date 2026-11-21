# -*- coding: utf-8 -*-
"""Interactive hold: ask/query/pre_search pause writers, last release resumes."""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
QSLEEP_BIN = ROOT / "qsleep" / "bin"
sys.path.insert(0, str(BIN))
sys.path.insert(0, str(QSLEEP_BIN))

from clm_lib import interactive_hold as _ih  # noqa: E402
from clm_lib.interactive_hold import (  # noqa: E402
    InteractiveHold,
    active,
    hold,
    release,
    wait_clear,
)
from clm_qnight_common import (  # noqa: E402
    interactive_gate_active,
    qpause_requested,
    wait_interactive_hold,
)


@pytest.fixture(autouse=True)
def _hold_env(monkeypatch):
    # monkeypatch owns TTL/poll, so both are restored after every test (a direct
    # os.environ write inside a test is undone too). _gate() used to write
    # os.environ itself: every later test module inherited a 0.2 s poll, 30 s TTL.
    monkeypatch.setenv("CLM_INTERACTIVE_HOLD_TTL_SEC", "30")
    monkeypatch.setenv("CLM_INTERACTIVE_HOLD_POLL_SEC", "0.2")


def _gate(tmp_path: Path) -> Path:
    return tmp_path / "interactive_gate.json"


def test_hold_release_last_holder_clears_until(tmp_path):
    gate = _gate(tmp_path)
    hid = hold("ask", gate)
    assert active(gate)
    data = json.loads(gate.read_text(encoding="utf-8"))
    assert hid in data["holders"]
    assert float(data["until"]) > time.time()
    release(hid, gate)
    data = json.loads(gate.read_text(encoding="utf-8"))
    assert data["holders"] == []
    assert float(data["until"]) == 0
    assert not active(gate)


def test_two_holders_keep_gate_until_last_release(tmp_path):
    gate = _gate(tmp_path)
    a = hold("pre_search", gate)
    b = hold("query", gate)
    assert active(gate)
    release(a, gate)
    assert active(gate)
    data = json.loads(gate.read_text(encoding="utf-8"))
    assert data["holders"] == [b]
    release(b, gate)
    assert not active(gate)


def test_ttl_expiry_without_release(tmp_path):
    gate = _gate(tmp_path)
    os.environ["CLM_INTERACTIVE_HOLD_TTL_SEC"] = "15"
    hold("ask", gate)
    data = json.loads(gate.read_text(encoding="utf-8"))
    data["until"] = time.time() - 1
    gate.write_text(json.dumps(data), encoding="utf-8")
    assert not active(gate)


def test_wait_clear_returns_immediately_when_idle(tmp_path):
    gate = _gate(tmp_path)
    slept = []
    waited = wait_clear(gate, max_wait=2.0, sleep_fn=lambda s: slept.append(s))
    assert waited == 0.0
    assert slept == []


def test_wait_clear_stops_after_release(tmp_path, monkeypatch):
    gate = _gate(tmp_path)
    hid = hold("ask", gate)
    ticks = {"n": 0, "elapsed": 0.0}
    monkeypatch.setattr(time, "monotonic", lambda: ticks["elapsed"])

    def _sleep(_s):
        ticks["elapsed"] += _s
        ticks["n"] += 1
        if ticks["n"] >= 2:
            release(hid, gate)

    waited = wait_clear(gate, max_wait=5.0, sleep_fn=_sleep)
    assert waited > 0
    assert not active(gate)


def test_context_manager_releases_on_exception(tmp_path):
    gate = _gate(tmp_path)
    try:
        with InteractiveHold("ask", path=gate):
            assert active(gate)
            raise RuntimeError("boom")
    except RuntimeError:
        pass
    assert not active(gate)
    data = json.loads(gate.read_text(encoding="utf-8"))
    assert float(data["until"]) == 0


def test_qpause_requested_ignores_interactive_gate(tmp_path):
    gate = _gate(tmp_path)
    hold("ask", gate)
    pause = tmp_path / "qnight_pause.json"
    assert not qpause_requested(pause)
    pause.write_text("{}", encoding="utf-8")
    assert qpause_requested(pause)


def test_wait_interactive_hold_does_not_create_pause_file(tmp_path, monkeypatch):
    gate = _gate(tmp_path)
    pause = tmp_path / "qnight_pause.json"
    hid = hold("query", gate)
    ticks = {"n": 0, "elapsed": 0.0}
    monkeypatch.setattr(time, "monotonic", lambda: ticks["elapsed"])

    def _sleep(_s):
        ticks["elapsed"] += _s
        ticks["n"] += 1
        if ticks["n"] >= 1:
            release(hid, gate)

    waited = wait_clear(gate, max_wait=3.0, sleep_fn=_sleep)
    leftover = wait_interactive_hold(max_wait=0.2, gate_path=gate)
    assert waited > 0
    assert leftover == 0.0
    assert not pause.exists()
    assert not interactive_gate_active(gate)


def test_wait_clear_unbounded_until_release(tmp_path, monkeypatch):
    gate = _gate(tmp_path)
    hid = hold("ask", gate)
    ticks = {"n": 0, "elapsed": 0.0}
    monkeypatch.setattr(time, "monotonic", lambda: ticks["elapsed"])

    def _sleep(_s):
        ticks["elapsed"] += _s
        ticks["n"] += 1
        if ticks["n"] >= 3:
            release(hid, gate)

    waited = wait_clear(gate, max_wait=0.0, sleep_fn=_sleep)
    assert waited > 0
    assert ticks["n"] >= 3
    assert not active(gate)


def test_fresh_cycle_publishes_lease_without_writer_telemetry(tmp_path):
    gate = _gate(tmp_path)
    hid = hold("ask", gate)
    data = json.loads(gate.read_text(encoding="utf-8"))
    assert data["holders"] == [hid] and data["until"] > time.time()
    assert not ({"writers", "writing", "yielded_at"} & data.keys())


def test_lease_blocks_new_writer_without_any_registry(tmp_path):
    from clm_lib.writer_admission import WriterBusy, connect_writer, gate_path
    db = tmp_path / "lease.db"
    sqlite3.connect(db).close()
    gate = gate_path(db)
    hid = hold("ask", gate)
    conn = connect_writer(db, timeout=0)
    try:
        with pytest.raises(WriterBusy, match="INTERACTIVE_READER_ACTIVE"):
            conn.execute("CREATE TABLE forbidden (id INTEGER)")
        assert not conn.admission_owned
    finally:
        conn.close()
        release(hid, gate)


def test_reader_waits_for_real_slot_release(tmp_path):
    from clm_lib.writer_admission import _Slot, gate_path
    db = tmp_path / "slot.db"
    sqlite3.connect(db).close()
    slot = _Slot(db)
    slot.acquire(time.monotonic() + 1)
    timer = threading.Timer(.05, slot.release)
    try:
        with InteractiveHold("ask", path=gate_path(db), db_path=db) as reader:
            timer.start()
            result = reader.wait_for_writer_yield(max_wait=1)
            assert result["safe"] and result["reservation_wait_seconds"] > 0
    finally:
        if timer.ident is not None:
            timer.join(2)
        if slot.fd is not None:
            slot.release()

def test_retrieve_busy_timeout_ms_clamps():
    from clm_lib.store import _retrieve_busy_timeout_ms

    prev = os.environ.pop("CLM_RETRIEVE_BUSY_MS", None)
    try:
        assert _retrieve_busy_timeout_ms() == 1500
        os.environ["CLM_RETRIEVE_BUSY_MS"] = "50"
        assert _retrieve_busy_timeout_ms() == 200
        os.environ["CLM_RETRIEVE_BUSY_MS"] = "99999"
        assert _retrieve_busy_timeout_ms() == 8000
        os.environ["CLM_RETRIEVE_BUSY_MS"] = "not-a-number"
        assert _retrieve_busy_timeout_ms() == 1500
    finally:
        if prev is None:
            os.environ.pop("CLM_RETRIEVE_BUSY_MS", None)
        else:
            os.environ["CLM_RETRIEVE_BUSY_MS"] = prev


def test_retrieve_lock_fail_open_busy_vs_other():
    import sqlite3
    from clm_lib.routes_read import _retrieve_lock_fail_open

    start = time.perf_counter()
    locked = _retrieve_lock_fail_open(sqlite3.OperationalError("database is locked"), start=start, extra={"query": "q"})
    assert locked is not None
    assert locked["ok"] is True
    assert locked["result"] == "degraded"
    assert locked["reason"] == "database_locked"
    assert locked["error_name"] == "DATABASE_LOCKED"
    assert locked["hits"] == []
    assert locked["query"] == "q"
    assert _retrieve_lock_fail_open(ValueError("boom"), start=start) is None
    assert _retrieve_lock_fail_open(ValueError("database is locked"), start=start) is None


class _DummyConn:
    def interrupt(self):
        self.interrupted = True

    def execute(self, *a, **k):
        raise AssertionError("hybrid budget test must not touch live SQL")


def test_hybrid_channel_budget_skips_after_deadline():
    from clm_lib.routes_read import run_channel_bounded

    events: list = []
    called = {"n": 0}

    def _fn(*a):
        called["n"] += 1
        return [{"id": 1}]

    hits, reason = run_channel_bounded(
        _DummyConn(), 0.05, "raw.fts", _fn, events=events,
    )
    assert hits == []
    assert reason == "deadline_skipped"
    assert called["n"] == 0
    assert events and events[0]["action"] == "skipped"

    events2: list = []
    conn = _DummyConn()
    natural_s = 20.0

    def _slow(*a):
        # 20 s unless interrupted, so a fast return can ONLY be the watchdog's
        # interrupt. The old 0.45 s body under `elapsed < 0.4` (0.2 s deadline)
        # left a few scheduler ticks of slack and read red under suite load.
        t0 = time.perf_counter()
        while time.perf_counter() - t0 < natural_s:
            if getattr(conn, "interrupted", False):
                raise RuntimeError("interrupted")
            time.sleep(0.02)
        return [{"id": 1}]

    t0 = time.perf_counter()
    hits2, reason2 = run_channel_bounded(
        conn, 0.2, "raw.fts", _slow, events=events2,
    )
    elapsed = time.perf_counter() - t0
    assert elapsed < natural_s / 4
    assert hits2 == []
    assert reason2 == "deadline_interrupted"
    assert events2 and events2[0]["action"] == "interrupted"
    assert getattr(conn, "interrupted", False) is True


def test_release_stamps_released_at_and_hold_drops_legacy_ts(tmp_path):
    # P5's post-hold grace needs WHEN the last holder left. It used to parse
    # `ts`, a key no writer produces: the live gate carried a 10-day-old `ts`,
    # so the grace never fired and P5 reported a false wal_idle stall.
    gate = _gate(tmp_path)
    gate.write_text(json.dumps({"until": 0.0, "ts": "2026-09-14T20:39:14+00:00"}), encoding="utf-8")
    a = hold("ask", gate)
    b = hold("query", gate)
    assert "ts" not in json.loads(gate.read_text(encoding="utf-8"))
    release(a, gate)
    assert "released_at" not in json.loads(gate.read_text(encoding="utf-8"))
    t0 = time.time()
    release(b, gate)
    stamped = float(json.loads(gate.read_text(encoding="utf-8"))["released_at"])
    assert t0 <= stamped <= time.time()


def test_recently_released_window(tmp_path):
    gate = _gate(tmp_path)
    assert _ih.recently_released(gate) is False
    hid = hold("ask", gate)
    assert _ih.recently_released(gate) is False
    release(hid, gate)
    now = time.time()
    assert _ih.recently_released(gate, now=now) is True
    assert _ih.recently_released(gate, grace_s=180.0, now=now + 170.0) is True
    assert _ih.recently_released(gate, grace_s=180.0, now=now + 181.0) is False


def test_late_release_after_a_lapse_keeps_the_lapse_moment(tmp_path):
    # The lease lapsed first, so the gate cleared at `until`, not at the late
    # release(); stamping "now" would stretch P5's grace past the real clear.
    gate = _gate(tmp_path)
    hid = hold("ask", gate)
    data = json.loads(gate.read_text(encoding="utf-8"))
    lapsed = time.time() - 100.0
    data.update(until=lapsed, holder_expires={hid: lapsed})
    gate.write_text(json.dumps(data), encoding="utf-8")
    release(hid, gate)
    assert float(json.loads(gate.read_text(encoding="utf-8"))["released_at"]) == lapsed
    assert _ih.recently_released(gate, now=lapsed + 181.0) is False


def test_recently_released_counts_a_ttl_lapse(tmp_path):
    # A holder that dies never calls release(); the gate clears when `until` passes.
    gate = _gate(tmp_path)
    hold("ask", gate)
    until = float(json.loads(gate.read_text(encoding="utf-8"))["until"])
    assert _ih.recently_released(gate, now=until - 1.0) is False
    assert _ih.recently_released(gate, now=until + 10.0) is True
    assert _ih.recently_released(gate, now=until + 181.0) is False


def test_recently_released_ignores_legacy_ts_and_garbage(tmp_path):
    gate = _gate(tmp_path)
    fresh_ts = datetime.now(timezone.utc).isoformat()
    for text in (json.dumps({"until": 0.0, "ts": fresh_ts}), "not json", "[]",
                 json.dumps({"until": 0.0, "released_at": True}),
                 '{"until": 0.0, "released_at": NaN}'):
        gate.write_text(text, encoding="utf-8")
        assert _ih.recently_released(gate) is False, text


def test_writer_lease_exclusion_does_not_need_psutil(tmp_path, monkeypatch):
    from clm_lib.writer_admission import WriterBusy, connect_writer, gate_path
    monkeypatch.setitem(sys.modules, "psutil", None)
    db = tmp_path / "no-psutil.db"
    sqlite3.connect(db).close()
    gate = gate_path(db)
    hid = hold("ask", gate)
    conn = connect_writer(db, timeout=0)
    try:
        with pytest.raises(WriterBusy, match="INTERACTIVE_READER_ACTIVE"):
            conn.execute("CREATE TABLE forbidden (id INTEGER)")
    finally:
        conn.close()
        release(hid, gate)


# Every writer process must reach the gate through interactive_hold alone. The
# child gets ONLY its production sys.path (kick_qsleep's three dirs, or
# qsleep/bin), a tmp CLAUDE_MEM_HOME, and a gate the canonical reader rejects
# (`until` Infinity). Before the fix neither loop_orchestrator nor
# clm_qnight_common could import clm_lib on that path, so each fell back to its
# own raw parser, which took Infinity as a live hold: distill parked forever.
# The same raw parsers bypassed conftest's gate remap and read the LIVE gate.
# Root of that fallback: interactive_hold imported psutil at the top for its
# writer half only, and PATH python (QSleep.bat, QnightResidentRunner's
# fallback) has none. dep="nopsutil" makes psutil unimportable in the child.
_GATE_CHILD = r"""
import json, sys, time
from pathlib import Path
home, mode, entry, qs, dep = Path(sys.argv[1]), sys.argv[2], sys.argv[3], Path(sys.argv[4]), sys.argv[5]
if dep == "nopsutil":
    sys.modules["psutil"] = None  # `import psutil` -> ImportError, as on PATH python
run_dir = home / "qsleep" / "runs" / "r1"
if entry == "kick":
    for d in (qs / "controller", qs / "ledger", qs / "schema"):
        sys.path.insert(0, str(d))
    import loop_orchestrator as mod
    probe = lambda: {"waited": mod._yield_to_interactive(run_dir, "qremer")}
else:
    sys.path.insert(0, str(qs / "bin"))
    import clm_qnight_common as mod
    probe = lambda: {"active": mod.interactive_gate_active(),
                     "waited": mod.wait_interactive_hold(max_wait=1.0)}
probe()  # warm every lazy import BEFORE the hold clock starts
gate = home / "qsleep" / "ledger" / "interactive_gate.json"
until = "Infinity" if mode == "inf" else repr(time.time() + 1.0)
gate.write_text('{"until": %s, "holders": []}' % until, encoding="utf-8")
print(json.dumps(probe()))
"""


def _gate_child(tmp_path, entry, mode, dep):
    home = tmp_path / "home"
    (home / "qsleep" / "ledger").mkdir(parents=True)
    (home / "qsleep" / "runs" / "r1").mkdir(parents=True)
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    # This probe isolates live-lease routing; grace has its own clocked tests.
    env.update(CLAUDE_MEM_HOME=str(home), CLM_INTERACTIVE_HOLD_POLL_SEC="0.05",
               CLM_QNIGHT_INTERACTIVE_GRACE_S="0")
    try:
        proc = subprocess.run(
            [sys.executable, "-c", _GATE_CHILD, str(home), mode, entry, str(ROOT / "qsleep"), dep],
            cwd=str(tmp_path), env=env, capture_output=True, text=True, timeout=30,
        )
    except subprocess.TimeoutExpired as exc:
        # raise, not pytest.fail: pyright does not read pytest.fail as NoReturn, so
        # proc below would type as possibly unbound and the commit hook refuses it.
        raise AssertionError(f"{entry}/{dep}: gate reader never returned on until={mode}") from exc
    assert proc.returncode == 0, proc.stderr[-2000:]
    log = home / "qsleep" / "ledger" / "qsleep.log"
    yielded = log.exists() and "event=interactive_yield" in log.read_text(encoding="utf-8")
    return json.loads(proc.stdout.strip().splitlines()[-1]), yielded


_ENTRIES = pytest.mark.parametrize("entry", ["kick", "common"])
_DEPS = pytest.mark.parametrize("dep", ["psutil", "nopsutil"])


@_DEPS
@_ENTRIES
def test_writer_gate_readers_reject_a_non_finite_until(tmp_path, entry, dep):
    got, yielded = _gate_child(tmp_path, entry, "inf", dep)
    assert got["waited"] == 0.0
    assert got.get("active", False) is False
    assert yielded is False


@_DEPS
@_ENTRIES
def test_writer_gate_readers_wait_out_a_live_hold(tmp_path, entry, dep):
    # Positive control: the same child, the same path, a real hold -> it waits.
    got, yielded = _gate_child(tmp_path, entry, "live", dep)
    assert got["waited"] > 0
    assert yielded is (entry == "kick")
    assert got.get("active", True) is True
