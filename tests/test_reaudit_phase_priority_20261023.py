"""WHY: QNight announces priority before waiting, and background jobs yield only between commits."""
import json
import sqlite3
import pytest
from clm_lib import writer_admission as admission
from clm_lib import qnight_apply_pause as pause
from test_qnight_runner_p5_regressions import runner, _prepare_runner_main
from test_backend_data_regressions import load_module


@pytest.mark.parametrize("writer", ["distill", "vector"])
def test_existing_writer_finishes_atomic_unit_then_yields(writer, tmp_path):
    db = tmp_path / "librarian.db"
    ledger = tmp_path / "qsleep" / "ledger"
    conn = admission.connect_writer(db, writer=writer, timeout=.1)
    try:
        conn.execute("CREATE TABLE t(x)")
        conn.execute("INSERT INTO t VALUES(1)")
        with pause.pause_distill(ledger):
            conn.execute("INSERT INTO t VALUES(2)")
            conn.commit()
            with pytest.raises(admission.QNightApplyActive):
                conn.execute("INSERT INTO t VALUES(3)")
            assert not conn.in_transaction and not conn.admission_owned
            with admission.connect_writer(db, writer="api.apply", timeout=.1) as phase:
                phase.execute("INSERT INTO t VALUES(4)")
        with conn:
            conn.execute("INSERT INTO t VALUES(5)")
        assert conn.execute("SELECT x FROM t ORDER BY x").fetchall() == [(1,), (2,), (4,), (5,)]
    finally:
        conn.close()


@pytest.mark.parametrize("fault", [False, True])
def test_main_publishes_priority_before_phase_wait_and_releases(monkeypatch, tmp_path, fault):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "isolated")
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    seen = []
    def phase(*args, **kwargs):
        seen.append(args[2])
        assert pause.apply_active(runner.LEDGER), "priority must predate JOB_RUNNING polling"
        if fault:
            raise RuntimeError("phase broke")
        return {"ok": True}, 0, []
    monkeypatch.setattr(runner, "_run_phase_with_retry", phase)
    if fault:
        with pytest.raises(RuntimeError, match="phase broke"):
            runner.main()
    else:
        runner.main()
        assert "p1_metadata" in seen and "p3_rerank" in seen
    assert seen and not pause.apply_active(runner.LEDGER)
    assert not (runner.LEDGER / pause.FLAG_NAME).exists()


def test_vector_cli_releases_connection_and_reports_priority_defer(tmp_path, monkeypatch, capsys):
    vector = load_module("reaudit_vector_priority", "clm_librarian_vector.py")
    db = tmp_path / "librarian.db"
    ledger = tmp_path / "qsleep" / "ledger"
    import clm_lib.runlock as runlock
    import clm_lib.disk_pressure as disk
    monkeypatch.setattr(runlock, "acquire_singleton_lock", lambda *a: object())
    monkeypatch.setattr(runlock, "foreign_writer_running", lambda *a: None)
    monkeypatch.setattr(disk, "writer_admission_decision", lambda *a: {})
    with pause.pause_distill(ledger):
        assert vector.main(["--db", str(db), "--index"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["deferred"] and result["incomplete"] and result["error_name"] == "WRITER_BUSY"
    assert result["reason"] == "QNIGHT_APPLY_ACTIVE"
    assert not db.exists(), "refuse before opening a database during priority handoff"

@pytest.mark.parametrize("fault", [False, True])
def test_nested_apply_keeps_phase_priority_until_outer_exit(tmp_path, fault):
    """WHY: an apply scope must not remove the enclosing QNight phase's signal."""
    with pause.pause_distill(tmp_path):
        outer = json.loads((tmp_path / pause.FLAG_NAME).read_text())
        try:
            with pause.pause_distill(tmp_path):
                assert pause.apply_active(tmp_path)
                if fault:
                    raise RuntimeError("apply failed")
        except RuntimeError:
            assert fault
        assert pause.apply_active(tmp_path), "phase remains active after inner apply exits"
        assert json.loads((tmp_path / pause.FLAG_NAME).read_text())["token"] == outer["token"]
    assert not (tmp_path / pause.FLAG_NAME).exists()


def test_overlapping_scopes_release_only_last_reference(tmp_path):
    """WHY: overlapping callers need refcount ownership, not a restore-previous stack."""
    import threading
    entered, leave = threading.Event(), threading.Event()
    errors = []
    def overlapping():
        try:
            with pause.pause_distill(tmp_path):
                entered.set()
                assert leave.wait(3)
        except BaseException as exc:
            errors.append(exc)
    worker = threading.Thread(target=overlapping)
    try:
        with pause.pause_distill(tmp_path):
            worker.start()
            assert entered.wait(3)
        assert pause.apply_active(tmp_path), "second scope still owns priority"
    finally:
        leave.set()
        worker.join(3)
    assert not worker.is_alive() and not errors
    assert not (tmp_path / pause.FLAG_NAME).exists()


def test_priority_temp_collision_never_deletes_foreign_file(tmp_path, monkeypatch):
    """WHY: exclusive create failure gives no ownership of the colliding temp."""
    from types import SimpleNamespace
    monkeypatch.setattr(pause.uuid, "uuid4", lambda: SimpleNamespace(hex="collision"))
    foreign = tmp_path / (pause.FLAG_NAME + ".collision.tmp")
    foreign.write_bytes(b"foreign-publisher")
    with pytest.raises(FileExistsError):
        with pause.pause_distill(tmp_path):
            pytest.fail("entered without ownership")
    assert foreign.read_bytes() == b"foreign-publisher"
    assert not (tmp_path / pause.FLAG_NAME).exists()

def test_nested_apply_renews_expired_phase_signal_without_losing_owner(tmp_path, monkeypatch):
    """WHY: a long phase must not lend an already-expired hint to its inner apply."""
    clock = [pause.time.time()]
    monkeypatch.setattr(pause.time, "time", lambda: clock[0])
    with pause.pause_distill(tmp_path):
        first = json.loads((tmp_path / pause.FLAG_NAME).read_text())
        clock[0] += pause.TTL_SEC + 1
        assert not pause.apply_active(tmp_path), "TTL remains bounded without renewal"
        with pause.pause_distill(tmp_path):
            assert pause.apply_active(tmp_path), "an explicit new apply renews its own budget"
            fresh = json.loads((tmp_path / pause.FLAG_NAME).read_text())
            assert fresh["token"] == first["token"]
            assert fresh["started_at"] == clock[0]
        assert pause.apply_active(tmp_path), "outer reference still owns the renewed signal"
    assert not (tmp_path / pause.FLAG_NAME).exists()
