"""WHY: periodic distill must yield apply admission without interrupting atomic turns."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import time

import pytest

import clm_librarian_distill as distill
from clm_lib import writer_admission as admission
from test_qnight_runner_p5_regressions import runner, _prepare_runner_main


def ledger_for(db):
    return db.parent / "qsleep" / "ledger"


def put_flag(ledger, **changes):
    ledger.mkdir(parents=True, exist_ok=True)
    data = dict(pid=os.getpid(), started_at=time.time(), ttl_sec=1800, token="fixture")
    data.update(changes)
    (ledger / "qnight_apply_active").write_text(json.dumps(data), encoding="utf-8")
    return data


def cli_args(db, **changes):
    values = dict(db=db, limit=2, max_points_per_turn=3, include_distilled=False,
                  search="", search_limit=5, dry_run=False)
    values.update(changes)
    return argparse.Namespace(**values)


@pytest.mark.parametrize("fault", ["none", "http", "decode"])
def test_drain_flag_covers_apply_only_and_finally_cleans(tmp_path, monkeypatch, fault):
    ledger = ledger_for(tmp_path / "librarian.db")
    monkeypatch.setattr(runner, "LEDGER", ledger)
    monkeypatch.setattr(runner, "qpause_requested", lambda: False)
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "test")
    path = ledger / "qnight_apply_active"
    seen = []
    def post(url, body, timeout):
        if url.endswith("/review_ingest"):
            assert not path.exists()
            return b'{"ok":true}'
        payload = json.loads(path.read_text(encoding="utf-8"))
        assert payload["pid"] == os.getpid() and payload["ttl_sec"] == 1800
        assert 0 <= time.time() - payload["started_at"] < 5
        seen.append(json.loads(body))
        if fault == "http":
            raise TimeoutError("HTTP_REQUEST_DEADLINE")
        return b"{" if fault == "decode" else b'{"ok":true}'
    monkeypatch.setattr(runner, "_ka_post", post)
    _, result, _, error = runner._drain_published_queues(tmp_path / "qsleep")
    assert len(seen) == 1, "WHY: do not replay a possibly applied mutating POST"
    assert not path.exists()
    assert (error is None) == (fault == "none")
    assert result["ok"] == (fault == "none")


def test_main_signals_every_auto_apply_type(tmp_path, monkeypatch):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "test")
    monkeypatch.setattr(runner, "wait_interactive_hold", lambda *a, **k: 0)
    import clm_lib.qnight_control as control
    monkeypatch.setattr(control, "acknowledge_runner", lambda *a: None)
    original = runner._ka_post
    observed = []
    def post(url, body, timeout):
        if url.endswith("/qjobs/apply_all"):
            assert (runner.LEDGER / "qnight_apply_active").exists()
            observed.append(json.loads(body)["candidate_type"])
        return original(url, body, timeout)
    monkeypatch.setattr(runner, "_ka_post", post)
    runner.main()
    assert set(observed) == {"metadata_enrich", "dedup_merge", "purge_candidate", "redistill_candidate"}
    assert not (runner.LEDGER / "qnight_apply_active").exists()


def test_cli_defers_before_opening_writer(tmp_path, monkeypatch, capsys):
    db = tmp_path / "librarian.db"
    put_flag(ledger_for(db))
    monkeypatch.setattr(distill, "parse_args", lambda: cli_args(db))
    import clm_lib.disk_pressure as pressure
    import clm_lib.runlock as runlock
    monkeypatch.setattr(pressure, "writer_admission_decision", lambda *a: {})
    monkeypatch.setattr(runlock, "acquire_singleton_lock", lambda *a: object())
    monkeypatch.setattr(runlock, "foreign_writer_running", lambda *a: None)
    monkeypatch.setattr(admission, "connect_writer",
                        lambda *a, **k: pytest.fail("paused distill opened a writer"))
    assert distill.main() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["deferred"] and result["incomplete"] and result["reason"] == "QNIGHT_APPLY_ACTIVE"
    assert not db.exists()


def test_open_distill_finishes_owned_turn_then_yields_next_admission(tmp_path):
    db = tmp_path / "db.sqlite"
    with sqlite3.connect(db) as seed:
        seed.execute("CREATE TABLE t(value INTEGER)")
    conn = admission.connect_writer(db, writer="distill", timeout=.1)
    try:
        conn.execute("INSERT INTO t VALUES(1)")
        put_flag(ledger_for(db))
        conn.execute("INSERT INTO t VALUES(2)")
        conn.commit()
        with pytest.raises(admission.WriterBusy, match="QNIGHT_APPLY_ACTIVE"):
            conn.execute("INSERT INTO t VALUES(3)")
        assert not conn.in_transaction and not conn.admission_owned
        other = admission.connect_writer(db, writer="api.apply", timeout=.1)
        try:
            other.execute("INSERT INTO t VALUES(9)")
            other.commit()
        finally:
            other.close()
        assert conn.execute("SELECT value FROM t ORDER BY value").fetchall() == [(1,), (2,), (9,)]
    finally:
        conn.close()


def test_flag_published_while_waiting_slot_is_rechecked_and_slot_released(tmp_path, monkeypatch):
    db = tmp_path / "db.sqlite"
    with sqlite3.connect(db) as seed:
        seed.execute("CREATE TABLE t(value INTEGER)")
    acquire = admission._Slot.acquire
    def with_race(slot, deadline):
        acquire(slot, deadline)
        put_flag(ledger_for(db))
    monkeypatch.setattr(admission._Slot, "acquire", with_race)
    conn = admission.connect_writer(db, writer="distill", timeout=.1)
    try:
        with pytest.raises(admission.WriterBusy, match="QNIGHT_APPLY_ACTIVE"):
            conn.execute("INSERT INTO t VALUES(1)")
        assert not conn.admission_owned and not conn.in_transaction
        other = admission.connect_writer(db, writer="api.apply", timeout=.1)
        try:
            other.execute("INSERT INTO t VALUES(9)")
            other.commit()
        finally:
            other.close()
    finally:
        conn.close()


@pytest.mark.parametrize("during", ["init", "work"])
def test_cli_mid_run_pause_is_clean_defer_and_closes(tmp_path, monkeypatch, capsys, during):
    db = tmp_path / "db.sqlite"
    with sqlite3.connect(db) as seed:
        seed.execute("CREATE TABLE t(value INTEGER)")
    monkeypatch.setattr(distill, "parse_args", lambda: cli_args(db))
    import clm_lib.disk_pressure as pressure
    import clm_lib.runlock as runlock
    monkeypatch.setattr(pressure, "writer_admission_decision", lambda *a: {})
    monkeypatch.setattr(runlock, "acquire_singleton_lock", lambda *a: object())
    monkeypatch.setattr(runlock, "foreign_writer_running", lambda *a: None)
    monkeypatch.setattr(distill, "close_orphan_runs", lambda conn: 0)
    def paused_write(conn, *a):
        put_flag(ledger_for(db))
        conn.execute("INSERT INTO t VALUES(1)")
    monkeypatch.setattr(distill, "init_db", paused_write if during == "init" else lambda conn: None)
    monkeypatch.setattr(distill, "distill", paused_write)
    assert distill.main() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["reason"] == "QNIGHT_APPLY_ACTIVE" and result["incomplete"]
    with sqlite3.connect(db, timeout=.1) as probe:
        assert probe.execute("SELECT count(*) FROM t").fetchone()[0] == 0


@pytest.mark.parametrize("readonly", ["search", "dry_run"])
def test_pause_does_not_block_readonly_cli(tmp_path, monkeypatch, capsys, readonly):
    db = tmp_path / "db.sqlite"
    sqlite3.connect(db).close()
    put_flag(ledger_for(db))
    monkeypatch.setattr(distill, "parse_args", lambda: cli_args(
        db, search="q" if readonly == "search" else "", dry_run=readonly == "dry_run"))
    monkeypatch.setattr(distill, "search", lambda *a: [])
    monkeypatch.setattr(distill, "distill", lambda *a: {"raw_seen": 0})
    monkeypatch.setattr(admission, "connect_writer", lambda *a, **k: pytest.fail("readonly writer"))
    assert distill.main() == 0
    assert "deferred" not in json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("update,active", [
    ({}, True), ({"started_at": 100}, False), ({"started_at": 4000}, False),
    ({"ttl_sec": 0}, False), ({"ttl_sec": -1}, False), ({"ttl_sec": True}, False),
    ({"ttl_sec": float("inf")}, False), ({"started_at": float("nan")}, False),
    ({"started_at": "1000"}, False), ({"pid": True}, False), ({"pid": 0}, False),
    ({"ttl_sec": 100000, "started_at": 199}, False),
])
def test_pause_ttl_validation_is_bounded_fail_open(tmp_path, monkeypatch, update, active):
    from clm_lib import qnight_apply_pause as pause, runlock
    # TTL validation is independent of whether fixture PID 123 exists on this host.
    monkeypatch.setattr(runlock, "owner_state", lambda *a, **kw: True)
    ledger = tmp_path / "ledger"
    put_flag(ledger, started_at=1000)
    data = dict(pid=123, started_at=1000, ttl_sec=1800)
    data.update(update)
    (ledger / "qnight_apply_active").write_text(json.dumps(data), encoding="utf-8")
    assert pause.apply_active(ledger, now=2000) is active


@pytest.mark.parametrize("data", ["{", "[]", "null", "{}", "x" * 5000],
                         ids=["truncated", "array", "null", "empty", "oversized"])
def test_corrupt_or_oversized_signal_fails_open_without_rewriting(tmp_path, data):
    from clm_lib import qnight_apply_pause as pause
    path = tmp_path / "qnight_apply_active"
    path.write_text(data, encoding="utf-8")
    assert not pause.apply_active(tmp_path)
    assert path.read_text(encoding="utf-8") == data


def test_context_atomically_publishes_and_preserves_another_owner(tmp_path, monkeypatch):
    from clm_lib import qnight_apply_pause as pause
    real = pause.os.replace
    seen = []
    def replace(src, dst):
        data = json.loads(Path(src).read_text(encoding="utf-8"))
        assert data["ttl_sec"] == 1800 and data["token"]
        seen.append(data)
        real(src, dst)
    monkeypatch.setattr(pause.os, "replace", replace)
    with pause.pause_distill(tmp_path):
        assert pause.apply_active(tmp_path)
        put_flag(tmp_path, token="new-owner")
    assert len(seen) == 1
    assert json.loads((tmp_path / "qnight_apply_active").read_text())["token"] == "new-owner"


def test_publication_failure_never_runs_uncoordinated_apply(tmp_path, monkeypatch):
    from clm_lib import qnight_apply_pause as pause
    monkeypatch.setattr(pause.os, "replace", lambda *a: (_ for _ in ()).throw(OSError("disk")))
    with pytest.raises(OSError, match="disk"):
        with pause.pause_distill(tmp_path):
            pytest.fail("apply ran without publishing its pause")
    assert not list(tmp_path.iterdir()), "WHY: failed publication must clean its unique temp file"


def test_ttl_releases_distill_after_abandoned_flag(tmp_path):
    db = tmp_path / "db.sqlite"
    put_flag(ledger_for(db), started_at=time.time() - 1801)
    conn = admission.connect_writer(db, writer="distill", timeout=.1)
    try:
        conn.execute("CREATE TABLE t(value INTEGER)")
        conn.commit()
    finally:
        conn.close()


def test_factory_checks_flag_before_sqlite_open(tmp_path):
    db = tmp_path / "librarian.db"
    put_flag(ledger_for(db))
    with pytest.raises(admission.WriterBusy, match="QNIGHT_APPLY_ACTIVE"):
        admission.connect_writer(db, writer="distill")
    assert not db.exists()


@pytest.mark.parametrize("field", ["started_at", "ttl_sec"])
def test_oversized_numeric_signal_is_corrupt_not_a_distill_crash(tmp_path, field):
    from clm_lib import qnight_apply_pause as pause
    put_flag(tmp_path, **{field: 10 ** 1000})
    assert not pause.apply_active(tmp_path)


def test_real_distill_commits_first_turn_and_leaves_next_captured(tmp_path, monkeypatch, capsys):
    from test_p7_distill_run_close import seed
    db = tmp_path / "librarian.db"
    with sqlite3.connect(db) as setup:
        seed(setup)
        setup.execute(
            "INSERT INTO raw_turns(id,writer,session_id,source_path,user_prompt,"
            "assistant_response,status,content_hash,created_at) "
            "VALUES(2,'claude','s','notes.md','question','Keep the audit trail honest.',"
            "'captured','second','now')")
        setup.commit()
    import clm_lib.disk_pressure as pressure
    import clm_lib.runlock as runlock
    monkeypatch.setattr(pressure, "writer_admission_decision", lambda *a: {})
    monkeypatch.setattr(runlock, "acquire_singleton_lock", lambda *a: object())
    monkeypatch.setattr(runlock, "foreign_writer_running", lambda *a: None)
    monkeypatch.setattr(distill, "parse_args", lambda: cli_args(db))
    original = distill.distill_turn
    observed = []
    def signal_before_second(turn, limit):
        observed.append(turn.id)
        if turn.id == 2:
            put_flag(ledger_for(db))
        return original(turn, limit)
    monkeypatch.setattr(distill, "distill_turn", signal_before_second)
    assert distill.main() == 0
    assert observed == [1, 2]
    assert json.loads(capsys.readouterr().out)["reason"] == "QNIGHT_APPLY_ACTIVE"
    with sqlite3.connect(db) as probe:
        assert probe.execute("SELECT id,status FROM raw_turns ORDER BY id").fetchall() == [
            (1, "distilled"), (2, "captured")]
        assert probe.execute("SELECT DISTINCT raw_turn_id FROM distilled_points").fetchall() == [(1,)]


def test_reader_priority_still_wins_during_qnight_apply(tmp_path):
    db = tmp_path / "db.sqlite"
    sqlite3.connect(db).close()
    ledger = ledger_for(db)
    put_flag(ledger)
    (ledger / "interactive_gate.json").write_text(
        json.dumps({"until": time.time() + 30}), encoding="utf-8")
    conn = admission.connect_writer(db, writer="api.apply", timeout=.1)
    try:
        with pytest.raises(admission.WriterBusy, match="INTERACTIVE_READER_ACTIVE"):
            conn.execute("CREATE TABLE t(value INTEGER)")
        assert not conn.admission_owned
    finally:
        conn.close()
