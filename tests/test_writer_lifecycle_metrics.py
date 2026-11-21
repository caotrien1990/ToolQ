"""WHY: completed transactions alone cannot establish contention or fairness."""
import importlib
import json
import os
import sqlite3
import threading
import time

import pytest

from clm_lib import writer_admission as wa


def database(tmp_path):
    path = tmp_path / "fixture.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE item(value TEXT)")
    return path


def events(path):
    log = path.parent / "logs" / "writer_transactions" / f"{os.getpid()}.jsonl"
    return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]


def test_release_event_follows_physical_unlock_and_charges_unlock_time(tmp_path, monkeypatch):
    path = database(tmp_path)
    conn = wa.connect_writer(path, writer="capture")
    conn.execute("INSERT INTO item VALUES('private payload')")
    seen = []
    release = wa._Slot.release
    metric = conn._metric
    def slow_release(slot):
        before = time.monotonic()
        time.sleep(.02)
        release(slot)
        seen.append(("unlocked", before, time.monotonic()))
    def record(event, **values):
        if event == "released":
            assert seen and seen[-1][0] == "unlocked", "Do not claim release while the slot is held."
        metric(event, **values)
    monkeypatch.setattr(wa._Slot, "release", slow_release)
    monkeypatch.setattr(conn, "_metric", record)
    try:
        conn.commit()
        rows = events(path)
        admitted = next(r for r in rows if r["event"] == "admitted")
        done = next(r for r in rows if r["event"] == "released")
        measured_unlock_ms = (seen[0][2] - seen[0][1]) * 1000
        assert measured_unlock_ms > 0
        assert done["hold_ms"] + .001 >= measured_unlock_ms
        assert done["mono_s"] >= seen[0][2]
        assert admitted["claim"] == done["claim"]
    finally:
        conn.close()


def test_request_identity_demand_and_terminal_fields_are_complete(tmp_path):
    path = database(tmp_path)
    conn = wa.connect_writer(path, writer="capture", timeout=2)
    try:
        conn.execute("INSERT INTO item VALUES('NEVER_LOG_SQL')")
        conn.commit()
        rows = events(path)
        assert [r["event"] for r in rows] == ["queued", "admitted", "released"]
        assert len({r["claim"] for r in rows}) == 1
        assert [r["event_sequence"] for r in rows] == [1, 2, 3]
        for r in rows:
            assert r["process_birth"] > 0
            assert r["process_nonce"]
            assert r["db_path"] == os.path.normcase(str(path.resolve()))
            assert r["db_key"] and r["db_file_identity"]
            assert r["family"] == "ingest" and r["phase"] == "capture"
            assert r["utc"] and r["deadline_mono_s"] > 0
            assert 0 < r["requested_budget_s"] <= 2
        assert "NEVER_LOG_SQL" not in json.dumps(rows)
    finally:
        conn.close()


def test_gate_refusal_records_ungranted_demand_and_reason(tmp_path, monkeypatch):
    path = database(tmp_path)
    conn = wa.connect_writer(path, writer="qnight.dedup")
    monkeypatch.setattr(wa, "_check_interactive_gate",
                        lambda *a: (_ for _ in ()).throw(wa.WriterBusy("INTERACTIVE_READER_ACTIVE")))
    try:
        with pytest.raises(wa.WriterBusy):
            conn.execute("INSERT INTO item VALUES('x')")
        rows = events(path)
        assert [r["event"] for r in rows] == ["queued", "deferred"]
        assert rows[-1]["reason"] == "INTERACTIVE_READER_ACTIVE"
        assert rows[-1]["family"] == "qnight.dedup"
        assert not conn.admission_owned and not conn.in_transaction
    finally:
        conn.close()


def test_cancelled_wait_never_becomes_a_fake_grant(tmp_path, monkeypatch):
    path = database(tmp_path)
    conn = wa.connect_writer(path)
    monkeypatch.setattr(wa._Slot, "acquire", lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))
    try:
        with pytest.raises(KeyboardInterrupt):
            conn.execute("INSERT INTO item VALUES('x')")
        rows = events(path)
        assert [r["event"] for r in rows] == ["queued", "cancelled"]
        assert rows[-1]["reason"] == "KeyboardInterrupt"
        assert not conn.admission_owned
    finally:
        conn.close()


def test_factory_precheck_refusal_is_visible_demand(tmp_path, monkeypatch):
    path = database(tmp_path)
    monkeypatch.setattr(wa, "_check_distill_apply_pause",
                        lambda *a: (_ for _ in ()).throw(wa.QNightApplyActive("QNIGHT_APPLY_ACTIVE")))
    with pytest.raises(wa.QNightApplyActive):
        wa.connect_writer(path, writer="distill")
    rows = events(path)
    assert [r["event"] for r in rows] == ["queued", "deferred"]
    assert rows[-1]["attempt_stage"] == "connection_precheck"
    assert rows[-1]["reason"] == "QNIGHT_APPLY_ACTIVE"


def test_reentrant_transaction_logs_one_demand_and_one_release(tmp_path):
    path = database(tmp_path)
    conn = wa.connect_writer(path)
    try:
        conn.execute("BEGIN")
        conn.execute("INSERT INTO item VALUES('x')")
        conn.execute("SAVEPOINT nested")
        conn.execute("INSERT INTO item VALUES('y')")
        conn.execute("RELEASE nested")
        conn.commit()
        assert [r["event"] for r in events(path)] == ["queued", "admitted", "released"]
    finally:
        conn.close()


def test_metric_io_failure_cannot_prevent_commit_or_physical_unlock(tmp_path, monkeypatch):
    metrics = importlib.import_module("clm_lib.writer_telemetry")
    path = database(tmp_path)
    monkeypatch.setattr(metrics, "_append", lambda *a: (_ for _ in ()).throw(OSError("disk unavailable")))
    conn = wa.connect_writer(path, timeout=.1)
    conn.execute("INSERT INTO item VALUES('x')")
    conn.commit()
    assert not conn.admission_owned
    conn.close()
    with sqlite3.connect(path, timeout=.1) as raw:
        assert raw.execute("SELECT value FROM item").fetchone() == ("x",)
    slot = wa._Slot(path)
    slot.acquire(time.monotonic() + .1)
    slot.release()


def test_heartbeat_is_bounded_observation_not_synthetic_progress(tmp_path, monkeypatch):
    metrics = importlib.import_module("clm_lib.writer_telemetry")
    path = database(tmp_path)
    trace = metrics.TransactionTrace(path, "api", "claim", 10., 12., 2.)
    trace.record("queued", now=10.)
    monkeypatch.setattr(metrics.time, "monotonic", lambda: 16.)
    trace.heartbeat()
    trace.heartbeat()
    trace.record("cancelled", now=17., reason="test")
    trace.heartbeat()
    rows = events(path)
    assert [r["event"] for r in rows] == ["queued", "in_flight", "cancelled"]
    assert rows[1]["last_progress_age_ms"] == 6000
    assert rows[1]["family_mapping"] == "unmapped", "api alone is not proven interactive."
    assert rows[1]["state"] == "queued"


def test_observer_does_not_touch_sqlite_from_another_thread(tmp_path):
    path = database(tmp_path)
    conn = wa.connect_writer(path)
    conn.execute("INSERT INTO item VALUES('x')")
    trace = conn._trace
    assert trace is not None
    trace.last_emitted = time.monotonic() - 10
    failures = []
    def observe():
        try:
            trace.heartbeat()
        except BaseException as exc:
            failures.append(exc)
    t = threading.Thread(target=observe)
    t.start()
    t.join(2)
    try:
        assert not t.is_alive() and not failures
        assert any(r["event"] == "in_flight" for r in events(path))
        assert conn.in_transaction and conn.admission_owned
    finally:
        conn.close()


def test_restart_nonce_and_db_keys_prevent_false_joins(tmp_path, monkeypatch):
    metrics = importlib.import_module("clm_lib.writer_telemetry")
    path = database(tmp_path)
    one = metrics.TransactionTrace(path, "api", "same", 1, 2, 1)
    monkeypatch.setattr(metrics, "_IDENTITY", {})
    two = metrics.TransactionTrace(path.with_name("sidecar.db"), "api", "same", 1, 2, 1)
    assert one.identity["process_nonce"] != two.identity["process_nonce"]
    assert one.db_identity["db_key"] != two.db_identity["db_key"]


def test_journal_io_never_holds_trace_mutex(tmp_path, monkeypatch):
    metrics = importlib.import_module("clm_lib.writer_telemetry")
    trace = metrics.TransactionTrace(database(tmp_path), "capture", "claim", 1, 2, 1)
    observed = []
    workers = []
    def append(*_args):
        acquired = threading.Event()
        def progress():
            with trace.lock:
                acquired.set()
        worker = threading.Thread(target=progress)
        workers.append(worker)
        worker.start()
        observed.append(acquired.wait(.5))
    monkeypatch.setattr(metrics, "_append", append)
    trace.record("queued")
    for worker in workers:
        worker.join(2)
    assert observed == [True], "GC/heartbeat cannot wait on a trace lock held across journal I/O."


def test_release_metric_io_cannot_keep_writer_slot_locked(tmp_path, monkeypatch):
    metrics = importlib.import_module("clm_lib.writer_telemetry")
    path = database(tmp_path)
    conn = wa.connect_writer(path)
    conn.execute("INSERT INTO item VALUES('x')")
    original = metrics._append
    acquired = []
    def append(db, payload):
        if payload["event"] == "released":
            slot = wa._Slot(db)
            slot.acquire(time.monotonic() + .1)
            slot.release()
            acquired.append(True)
        original(db, payload)
    monkeypatch.setattr(metrics, "_append", append)
    try:
        conn.commit()
        assert acquired == [True]
    finally:
        conn.close()


def test_corrupt_journal_is_never_read_as_admission_state(tmp_path, monkeypatch):
    metrics = importlib.import_module("clm_lib.writer_telemetry")
    path = database(tmp_path)
    monkeypatch.setattr(metrics, "_append", lambda *a: None)
    monkeypatch.setattr(metrics.Path, "read_text",
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError("telemetry must be write-only")))
    # Only test telemetry directly: the gate's separate authoritative JSON is not mocked.
    trace = metrics.begin(path, "capture", "claim", time.monotonic(), time.monotonic() + 1, 1)
    assert trace is not None
    trace.record("cancelled", reason="fixture")
    assert trace.closed


def test_dead_waiter_leaves_unknown_evidence_but_never_blocks_next_writer(tmp_path):
    import subprocess
    import sys
    path = database(tmp_path)
    holder = wa.connect_writer(path)
    holder.execute("INSERT INTO item VALUES('parent')")
    code = """import os,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from clm_lib import writer_admission as wa
c=wa.connect_writer(Path(sys.argv[2]),writer="capture")
wa._Slot.acquire=lambda *a: os._exit(0)
c.execute("INSERT INTO item VALUES('never written')")
"""
    env = {k: v for k, v in os.environ.items() if k not in
           {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"}}
    try:
        child = subprocess.run([sys.executable, "-c", code,
                                str(__import__("pathlib").Path(wa.__file__).resolve().parents[1]), str(path)],
                               env=env, capture_output=True, text=True, timeout=10,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        assert child.returncode == 0, child.stderr
        logs = list((path.parent / "logs" / "writer_transactions").glob("*.jsonl"))
        rows = [json.loads(line) for log in logs for line in log.read_text(encoding="utf-8").splitlines()]
        child_rows = [r for r in rows if r["pid"] != os.getpid()]
        assert [r["event"] for r in child_rows] == ["queued"], "A crash is not a synthetic cancellation/grant."
        holder.commit()
        probe = wa.connect_writer(path, timeout=.2)
        try:
            probe.execute("INSERT INTO item VALUES('next')")
            probe.commit()
        finally:
            probe.close()
        assert holder.execute("SELECT count(*) FROM item").fetchone()[0] == 2
    finally:
        holder.close()
