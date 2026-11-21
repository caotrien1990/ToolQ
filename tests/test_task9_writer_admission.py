"""Task9: admission must cover SQLite transactions, not only runner names."""
from __future__ import annotations

import importlib
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def module():
    return importlib.import_module("clm_lib.writer_admission")


def database(tmp_path):
    path = tmp_path / "librarian.db"
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, status TEXT)")
        conn.execute("INSERT INTO jobs VALUES(1, 'pending')")
    return path


def test_readonly_statement_does_not_claim_writer(tmp_path):
    mod = module()
    path = database(tmp_path)
    with mod.connect_writer(path, writer="test") as conn:
        assert conn.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
        assert not conn.admission_owned
        assert not mod.lock_path(path).exists()


@pytest.mark.parametrize("via", ["connection", "cursor", "many", "cte", "savepoint"])
def test_all_statement_surfaces_hold_until_transaction_end(tmp_path, via):
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path, timeout=.1, writer="first")
    other = mod.connect_writer(path, timeout=.02, writer="second")
    try:
        if via == "connection":
            conn.execute("UPDATE jobs SET status='applying'")
        elif via == "cursor":
            conn.cursor().execute("UPDATE jobs SET status='applying'")
        elif via == "many":
            conn.executemany("UPDATE jobs SET status=? WHERE id=?", [("applying", 1)])
        elif via == "cte":
            conn.execute("BEGIN")
            conn.execute("WITH ids AS (SELECT id FROM jobs) UPDATE jobs SET status='applying' WHERE id IN ids")
        else:
            conn.execute("SAVEPOINT unit")
            conn.execute("UPDATE jobs SET status='applying'")
        assert conn.admission_owned
        with pytest.raises(mod.WriterBusy):
            other.execute("BEGIN IMMEDIATE")
        conn.rollback()
        assert not conn.admission_owned
        other.execute("BEGIN IMMEDIATE")
        assert other.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
    finally:
        conn.close()
        other.close()


def test_cached_dml_reacquires_after_commit_and_rollback(tmp_path):
    mod = module()
    path = database(tmp_path)
    a = mod.connect_writer(path, timeout=.02)
    b = mod.connect_writer(path, timeout=.02)
    try:
        sql = "UPDATE jobs SET status=? WHERE id=1"
        a.execute(sql, ("one",))
        a.commit()
        b.execute("BEGIN IMMEDIATE")
        with pytest.raises(mod.WriterBusy):
            a.execute(sql, ("two",))
        b.rollback()
        a.execute(sql, ("three",))
        a.rollback()
        assert not a.admission_owned
        a.execute(sql, ("four",))
        assert a.admission_owned
        a.commit()
    finally:
        a.close()
        b.close()


def test_exception_rolls_back_atomic_claim_and_can_retry(tmp_path):
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path)
    try:
        with pytest.raises(RuntimeError):
            with conn:
                conn.execute("UPDATE jobs SET status='applying' WHERE status='pending'")
                raise RuntimeError("downstream write failed")
        assert not conn.admission_owned
        assert conn.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
        with conn:
            assert conn.execute("UPDATE jobs SET status='applied' WHERE status='pending'").rowcount == 1
        with conn:
            assert conn.execute("UPDATE jobs SET status='applied' WHERE status='pending'").rowcount == 0
    finally:
        conn.close()


def test_close_rolls_back_and_releases(tmp_path):
    mod = module()
    path = database(tmp_path)
    a = mod.connect_writer(path)
    a.execute("UPDATE jobs SET status='applying'")
    a.close()
    b = mod.connect_writer(path, timeout=.05)
    try:
        b.execute("BEGIN IMMEDIATE")
        assert b.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
    finally:
        b.close()


def test_unregistered_sqlite_holder_is_bounded_once(tmp_path):
    mod = module()
    path = database(tmp_path)
    raw = sqlite3.connect(path)
    raw.execute("BEGIN IMMEDIATE")
    conn = mod.connect_writer(path, timeout=.04)
    start = time.monotonic()
    try:
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("UPDATE jobs SET status='applying'")
        assert time.monotonic() - start < .4
        assert not conn.admission_owned
    finally:
        raw.rollback()
        raw.close()
        conn.close()


def test_reader_hold_defers_before_sqlite_without_busy_claim(tmp_path):
    mod = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    path = database(tmp_path)
    gpath = mod.gate_path(path)
    holder = gate.hold("test reader", gpath)
    conn = mod.connect_writer(path, timeout=.03)
    try:
        with pytest.raises(mod.WriterBusy):
            conn.execute("BEGIN IMMEDIATE")
        assert not conn.admission_owned
        assert not ({"writers", "writing"} & gate._read(gpath).keys())
    finally:
        gate.release(holder, gpath)
    try:
        conn.execute("BEGIN IMMEDIATE")
        assert conn.admission_owned
    finally:
        conn.close()


def test_two_threads_never_overlap_write_transactions(tmp_path):
    mod = module()
    path = database(tmp_path)
    barrier = threading.Barrier(2)
    active = []
    errors = []
    seen = set()
    guard = threading.Lock()

    def run(label):
        conn = mod.connect_writer(path, timeout=2, writer=label)
        try:
            barrier.wait(timeout=3)
            for _ in range(4):
                with conn:
                    conn.execute("BEGIN IMMEDIATE")
                    with guard:
                        active.append(label)
                        assert len(active) == 1
                    conn.execute("UPDATE jobs SET status=?", (label,))
                    time.sleep(.01)
                    with guard:
                        active.remove(label)
                        seen.add(label)
        except BaseException as exc:
            errors.append(exc)
        finally:
            conn.close()

    workers = [threading.Thread(target=run, args=(label,)) for label in ("api", "capture")]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(8)
    assert not any(worker.is_alive() for worker in workers)
    assert not errors
    assert seen == {"api", "capture"}


def test_process_exit_releases_os_lock_without_pid_reaping(tmp_path):
    mod = module()
    path = database(tmp_path)
    env = {k: v for k, v in os.environ.items() if k not in
           {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"}}
    code = (
        "import os,sys; sys.path.insert(0,sys.argv[1]);"
        "from clm_lib.writer_admission import connect_writer;"
        "c=connect_writer(sys.argv[2],timeout=1,writer='child');"
        "c.execute('BEGIN IMMEDIATE');print('held',flush=True);"
        "sys.stdin.readline();os._exit(0)"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", code, str(ROOT / "bin"), str(path)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, env=env, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    conn = mod.connect_writer(path, timeout=.03)
    try:
        assert child.stdout is not None and child.stdout.readline().strip() == "held"
        with pytest.raises(mod.WriterBusy):
            conn.execute("BEGIN IMMEDIATE")
    finally:
        child.communicate("\n", timeout=5)
    try:
        assert child.returncode == 0
        conn.execute("BEGIN IMMEDIATE")
        assert conn.admission_owned
    finally:
        conn.close()


def test_executescript_and_sql_commit_release_admission(tmp_path):
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path)
    try:
        conn.executescript("BEGIN; UPDATE jobs SET status='one'; COMMIT;")
        assert not conn.admission_owned
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE jobs SET status='two'")
        conn.execute("COMMIT")
        assert not conn.admission_owned
    finally:
        conn.close()


def test_metric_has_wait_hold_owner_without_sql_payload(tmp_path):
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path, writer="api.review_apply")
    try:
        with conn:
            conn.execute("UPDATE jobs SET status=?", ("DO_NOT_LOG_PAYLOAD",))
    finally:
        conn.close()
    files = list((tmp_path / "logs" / "writer_transactions").glob("*.jsonl"))
    assert files
    text = "".join(p.read_text(encoding="utf-8") for p in files)
    events = [json.loads(line) for line in text.splitlines()]
    assert any(e["writer"] == "api.review_apply" and e["event"] == "released" for e in events)
    assert all("admission_wait_ms" in e for e in events)
    assert any(e.get("hold_ms", 0) >= 0 for e in events)
    assert "DO_NOT_LOG_PAYLOAD" not in text


def test_attached_database_cannot_bypass_per_database_admission(tmp_path):
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path)
    try:
        with pytest.raises(sqlite3.DatabaseError):
            conn.execute("ATTACH DATABASE ? AS extra", (str(tmp_path / "other.db"),))
        assert not conn.admission_owned
    finally:
        conn.close()


def test_autocommit_returning_holds_until_statement_is_finalized(tmp_path):
    mod = module()
    path = database(tmp_path)
    a = mod.connect_writer(path, isolation_level=None, timeout=.03)
    b = mod.connect_writer(path, timeout=.03)
    try:
        cursor = a.execute("UPDATE jobs SET status='done' RETURNING id")
        assert a.admission_owned
        with pytest.raises(mod.WriterBusy):
            b.execute("BEGIN IMMEDIATE")
        assert cursor.fetchall() == [(1,)]
        assert not a.admission_owned
        b.execute("BEGIN IMMEDIATE")
    finally:
        a.close()
        b.close()


def test_fts_trigger_and_script_error_never_partially_replay(tmp_path):
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path)
    try:
        conn.executescript(
            "CREATE VIRTUAL TABLE search USING fts5(text);"
            "CREATE TRIGGER audit AFTER UPDATE ON jobs BEGIN "
            "INSERT INTO search(text) VALUES(new.status); END;"
        )
        with pytest.raises(sqlite3.OperationalError):
            conn.executescript(
                "BEGIN; UPDATE jobs SET status='rolled_back';"
                "INSERT INTO missing VALUES(1); COMMIT;"
            )
        assert not conn.in_transaction
        assert not conn.admission_owned
        assert conn.execute("SELECT count(*) FROM search").fetchone()[0] == 0
        with conn:
            conn.execute("UPDATE jobs SET status='kept'")
        assert conn.execute("SELECT text FROM search").fetchall() == [("kept",)]
    finally:
        conn.close()


def test_reader_fence_and_writer_admission_do_not_deadlock(tmp_path):
    mod = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    path = database(tmp_path)
    conn = mod.connect_writer(path, timeout=.03)
    try:
        with gate.InteractiveHold("ask", path=mod.gate_path(path), db_path=path) as hold:
            assert hold.wait_for_writer_yield(.1)["safe"]
            with pytest.raises(mod.WriterBusy):
                conn.execute("BEGIN IMMEDIATE")
            assert not conn.in_transaction
        conn.execute("BEGIN IMMEDIATE")
        assert conn.admission_owned
    finally:
        conn.close()


def test_gate_failure_never_enters_sqlite_or_leaks_slot(tmp_path, monkeypatch):
    mod = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    path = database(tmp_path)
    conn = mod.connect_writer(path, timeout=.1)
    with monkeypatch.context() as patch:
        patch.setattr(gate, "_read", lambda *_: (_ for _ in ()).throw(OSError("gate unavailable")))
        with pytest.raises(OSError, match="gate unavailable"):
            conn.execute("UPDATE jobs SET status='bad'")
        assert not conn.admission_owned
        assert not conn.in_transaction
    try:
        conn.execute("BEGIN IMMEDIATE")
        assert conn.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
    finally:
        conn.close()


def test_api_begin_does_not_multiply_native_busy_budget(tmp_path):
    import ast
    path = database(tmp_path)
    source = ROOT / "bin" / "clm_lib" / "routes_write.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef)
                and n.name == "_begin_immediate_with_retry")
    ns = {"Any": object, "sqlite3": sqlite3, "time": time}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), ns)
    holder = sqlite3.connect(path)
    holder.execute("BEGIN IMMEDIATE")
    waiter = sqlite3.connect(path, timeout=.04)
    tick = time.monotonic()
    try:
        with pytest.raises(sqlite3.OperationalError):
            ns["_begin_immediate_with_retry"](waiter)
        assert time.monotonic() - tick < .16  # legacy three waits + sleeps exceeds .27s
        assert not waiter.in_transaction
    finally:
        holder.close()
        waiter.close()


def test_admission_never_rewrites_reader_lease(tmp_path, monkeypatch):
    mod = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    path = database(tmp_path)
    monkeypatch.setattr(gate, "_write", lambda *a, **k: pytest.fail("transaction must not fsync gate JSON"))
    conn = mod.connect_writer(path)
    try:
        with conn:
            conn.execute("UPDATE jobs SET status='done'")
    finally:
        conn.close()


def test_reader_waits_for_managed_writer_then_retains_both_fences(tmp_path):
    mod = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    path = database(tmp_path)
    ready = threading.Event()
    errors = []

    def writer():
        conn = mod.connect_writer(path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            ready.set()
            time.sleep(.08)
            conn.commit()
        except BaseException as exc:
            errors.append(exc)
        finally:
            conn.close()

    thread = threading.Thread(target=writer)
    thread.start()
    assert ready.wait(2)
    try:
        with gate.InteractiveHold("ask", path=mod.gate_path(path), db_path=path) as hold:
            assert hold.wait_for_writer_yield(.5)["safe"]
            slot = mod._Slot(path)
            with pytest.raises(mod.WriterBusy):
                slot.acquire(time.monotonic() + .01)
            with gate.InteractiveHold("nested", path=mod.gate_path(path), db_path=path) as nested:
                assert nested.wait_for_writer_yield(.1)["safe"]
            with pytest.raises(mod.WriterBusy):
                slot.acquire(time.monotonic() + .01)
        slot.acquire(time.monotonic() + .05)
        slot.release()
    finally:
        thread.join(2)
    assert not errors


def test_abandoned_connection_gc_releases_slot_and_rolls_back(tmp_path):
    import gc
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path)
    conn.execute("UPDATE jobs SET status='abandoned'")
    del conn
    gc.collect()
    other = mod.connect_writer(path, timeout=.03)
    try:
        other.execute("BEGIN IMMEDIATE")
        assert other.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
    finally:
        other.close()


def test_rollback_cannot_release_autocommit_returning_cursor(tmp_path):
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path, isolation_level=None)
    other = mod.connect_writer(path, timeout=.02)
    try:
        cursor = conn.execute("UPDATE jobs SET status='done' RETURNING id")
        conn.rollback()
        assert conn.admission_owned
        with pytest.raises(mod.WriterBusy):
            other.execute("BEGIN IMMEDIATE")
        cursor.close()
        other.execute("BEGIN IMMEDIATE")
    finally:
        conn.close()
        other.close()


def test_failed_cross_thread_close_cannot_release_owner(tmp_path):
    mod = module()
    path = database(tmp_path)
    owner = mod.connect_writer(path)
    contender = mod.connect_writer(path, timeout=.02)
    errors = []
    owner.execute("BEGIN IMMEDIATE")
    def close_elsewhere():
        try:
            owner.close()
        except sqlite3.ProgrammingError as exc:
            errors.append(exc)
    thread = threading.Thread(target=close_elsewhere)
    thread.start()
    thread.join(2)
    try:
        assert errors
        assert owner.admission_owned
        with pytest.raises(mod.WriterBusy):
            contender.execute("BEGIN IMMEDIATE")
        owner.rollback()
        contender.execute("BEGIN IMMEDIATE")
    finally:
        owner.close()
        contender.close()


def test_hold_published_during_slot_acquire_is_rechecked(tmp_path, monkeypatch):
    mod = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    path = database(tmp_path)
    acquire = mod._Slot.acquire
    holders = []
    def racing_acquire(slot, deadline):
        acquire(slot, deadline)
        holders.append(gate.hold("arrived during acquire", mod.gate_path(path)))
    conn = mod.connect_writer(path, timeout=.1)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(mod._Slot, "acquire", racing_acquire)
            with pytest.raises(mod.WriterBusy, match="INTERACTIVE_READER_ACTIVE"):
                conn.execute("UPDATE jobs SET status='forbidden'")
        assert not conn.admission_owned and not conn.in_transaction
        for holder in holders:
            gate.release(holder, mod.gate_path(path))
        conn.execute("BEGIN IMMEDIATE")
        assert conn.execute("SELECT status FROM jobs").fetchone()[0] == "pending"
    finally:
        conn.close()


def test_metric_gc_finalizer_is_reentrant_without_writer_deadlock(tmp_path):
    # A child bounds regressions: a non-reentrant metrics mutex used to hang
    # when JSON allocation collected an abandoned, admitted connection.
    code = """import sys,gc
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from clm_lib import writer_admission as mod, writer_telemetry as telemetry
base=Path(sys.argv[2])
gc.disable()
a=mod.connect_writer(base/"a.db")
a.execute("CREATE TABLE x(a)")
a.execute("BEGIN IMMEDIATE")
del a
b=mod.connect_writer(base/"b.db")
b.execute("CREATE TABLE x(a)")
b.execute("BEGIN IMMEDIATE")
original=telemetry.json.dumps
def collecting(*args,**kwargs):
    gc.collect()
    return original(*args,**kwargs)
telemetry.json.dumps=collecting
b.commit()
b.close()
print("released",flush=True)
"""
    env = {k: v for k, v in os.environ.items() if k not in
           {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"}}
    result = subprocess.run(
        [sys.executable, "-c", code, str(ROOT / "bin"), str(tmp_path)],
        capture_output=True, text=True, env=env, timeout=8,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "released"


def test_cross_thread_gc_closes_native_handle_before_releasing_admission(tmp_path):
    code = """import sys,gc,threading
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from clm_lib import writer_admission as mod
gc.disable()
path=Path(sys.argv[2])/"gc.db"
a=mod.connect_writer(path)
a.execute("CREATE TABLE jobs(status)")
a.execute("INSERT INTO jobs VALUES('pending')")
del a
thread=threading.Thread(target=gc.collect)
thread.start()
thread.join(2)
assert not thread.is_alive()
b=mod.connect_writer(path,timeout=.05)
b.execute("BEGIN IMMEDIATE")
assert b.execute("SELECT count(*) FROM jobs").fetchone()[0]==0
b.close()
print("released")
"""
    env = {k: v for k, v in os.environ.items() if k not in
           {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"}}
    result = subprocess.run(
        [sys.executable, "-c", code, str(ROOT / "bin"), str(tmp_path)],
        capture_output=True, text=True, env=env, timeout=8,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "released"


def test_cross_thread_cursor_use_cannot_release_returning_statement(tmp_path):
    mod = module()
    path = database(tmp_path)
    conn = mod.connect_writer(path, isolation_level=None)
    cursor = conn.execute("UPDATE jobs SET status='done' RETURNING id")
    errors = []
    def misuse():
        for operation in (cursor.close, cursor.fetchone, cursor.fetchall,
                          lambda: conn.execute("COMMIT"), conn.commit, conn.rollback):
            try:
                operation()
            except sqlite3.ProgrammingError:
                errors.append(True)
    thread = threading.Thread(target=misuse)
    thread.start()
    thread.join(2)
    try:
        assert len(errors) == 6
        assert conn.admission_owned
        assert cursor.fetchall() == [(1,)]
        assert not conn.admission_owned
    finally:
        conn.close()


def test_fts_read_does_not_compete_with_interactive_reader(tmp_path):
    mod = module()
    gate = importlib.import_module("clm_lib.interactive_hold")
    path = database(tmp_path)
    with sqlite3.connect(path) as raw:
        raw.execute("CREATE VIRTUAL TABLE search USING fts5(text)")
        raw.execute("INSERT INTO search VALUES('atomic search')")
    conn = mod.connect_writer(path, timeout=.03)
    try:
        with gate.InteractiveHold("ask", path=mod.gate_path(path), db_path=path) as hold:
            assert hold.wait_for_writer_yield(.1)["safe"]
            # FTS internally reads PRAGMA data_version. It never requests
            # writer admission or fails because this reader owns the fence.
            assert conn.execute("SELECT text FROM search WHERE search MATCH 'atomic'").fetchall() == [("atomic search",)]
            assert not conn.admission_owned
    finally:
        conn.close()


def test_close_finalizes_returning_before_admitting_next_writer(tmp_path):
    mod = module()
    path = database(tmp_path)
    owner = mod.connect_writer(path, isolation_level=None)
    cursor = owner.execute("UPDATE jobs SET status='done' RETURNING id")
    owner.close()
    contender = mod.connect_writer(path, timeout=.03)
    try:
        # sqlite3.close_v2 alone leaves a live cursor holding the native lock.
        # Managed close must finalize it before announcing slot availability.
        contender.execute("BEGIN IMMEDIATE")
        assert contender.admission_owned
        with pytest.raises(sqlite3.ProgrammingError):
            cursor.fetchall()
    finally:
        contender.close()
