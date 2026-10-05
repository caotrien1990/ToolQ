"""P5 ops_progress view: embed.running + live PID, never qnight_state.json."""
from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def _load_routes():
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    path = BIN / "clm_lib" / "routes_read.py"
    spec = importlib.util.spec_from_file_location("test_ops_progress_p5_routes", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_p5_absent_flag_is_idle(tmp_path) -> None:
    rr = _load_routes()
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is False
    assert got["job"] == "embed"
    assert "pid" not in got


def test_p5_empty_flag_fail_closed_live(tmp_path) -> None:
    rr = _load_routes()
    (tmp_path / "embed.running").write_bytes(b"")
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "flag_present_no_pid"


def test_p5_dead_pid_is_not_running(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    import clm_lib.runlock as _rl
    monkeypatch.setattr(_rl, "_pid_alive", lambda pid: False)
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": 1, "job": "embed", "started": 1.0}), encoding="utf-8"
    )
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is False
    assert got["reason"] == "dead_pid"
    assert got["pid"] == 1


def _mock_embed_identity(monkeypatch, rr, pid, create_time=1_700_000_000.0):
    """Current PID looks like an embed writer so _p5_pid_bind_ok returns True."""
    monkeypatch.setattr(
        rr, "_p5_pid_identity",
        lambda p: {"pid": p, "cmdline": r"D:\ToolQ\bin\clm_semantic_embed.exe",
                  "image": r"D:\ToolQ\bin\clm_semantic_embed.exe",
                  "create_time": create_time},
    )


def test_p5_live_pid_is_running(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    started = 1_700_000_000.0
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": started}), encoding="utf-8"
    )
    _mock_embed_identity(monkeypatch, rr, me, create_time=started)
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 1600.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": True, "wal_size": 4000000, "wal_mtime_age": 1.3})
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "live_pid"
    assert got["pid"] == me
    assert isinstance(got.get("elapsed_s"), int)
    assert got["elapsed_s"] >= 0

def test_qnight_active_prefers_p1_then_p5() -> None:
    rr = _load_routes()
    assert rr._select_qnight_active({"metadata": {"running": True}, "p5": {"running": True}}) == "metadata"
    assert rr._select_qnight_active({"metadata": {"running": False}, "p5": {"running": True}}) == "p5_embed"
    assert rr._select_qnight_active({"p5": {"running": False}}) is None


def test_p5_select_stall_low_rss_and_wal_idle(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": 1_700_000_000.0}), encoding="utf-8"
    )
    _mock_embed_identity(monkeypatch, rr, me)
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 12.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": True, "wal_size": 100, "wal_mtime_age": 400.0})
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "select_stall"
    assert got["stall"] is True
    assert got["ws_mb"] == 12.0
    assert got["wal_mtime_age"] == 400.0


def test_p5_wal_idle_with_healthy_rss(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": 1_700_000_000.0}), encoding="utf-8"
    )
    _mock_embed_identity(monkeypatch, rr, me)
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 1600.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": True, "wal_size": 1, "wal_mtime_age": 400.0})
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "wal_idle"
    assert got["stall"] is True
    assert got["ws_mb"] == 1600.0


def test_p5_live_pid_healthy_when_wal_fresh(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": 1_700_000_000.0}), encoding="utf-8"
    )
    _mock_embed_identity(monkeypatch, rr, me)
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 1600.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": True, "wal_size": 4000000, "wal_mtime_age": 1.3})
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "live_pid"
    assert got.get("stall") is not True
    assert got["ws_mb"] == 1600.0


def test_p5_rss_flat_no_wal_after_grace(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": 1_700_000_000.0}), encoding="utf-8"
    )
    _mock_embed_identity(monkeypatch, rr, me)
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 8.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda : {"wal_present": False})
    monkeypatch.setattr(rr.time, "sleep", lambda sec: None)
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "rss_flat"
    assert got["stall"] is True
    assert got["ws_mb_2"] == 8.0


def test_p5_rss_flat_second_sample_fails_unknown(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": 1_700_000_000.0}), encoding="utf-8"
    )
    _mock_embed_identity(monkeypatch, rr, me)
    calls = {"n": 0}


    def _ws(pid):
        calls["n"] += 1
        if calls["n"] == 1:
            return 8.0
        return None

    monkeypatch.setattr(rr, "_p5_ws_mb", _ws)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": False})
    monkeypatch.setattr(rr.time, "sleep", lambda sec: None)
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "probe_unknown"
    assert got.get("stall") is not True
    assert got.get("probe_ok") is False


def test_p5_probe_fail_not_healthy(tmp_path, monkeypatch) -> None:
    rr = _load_routes()
    me = os.getpid()
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": 1_700_000_000.0}), encoding="utf-8"
    )
    _mock_embed_identity(monkeypatch, rr, me)
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: None)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {})
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["running"] is True
    assert got["reason"] == "probe_unknown"
    assert got.get("stall") is not True
    assert got.get("probe_ok") is False


def test_maintenance_empty_db_is_not_healthy(tmp_path) -> None:
    import sqlite3

    rr = _load_routes()
    db = tmp_path / "empty.db"
    conn = sqlite3.connect(db)
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT, zone TEXT, deleted_at TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, vector_eligible INTEGER, deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, deleted_at TEXT);
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, chunk_id INTEGER);
        """
    )
    conn.commit()
    conn.close()  # type: ignore[reportAttributeAccessIssue]
    rr._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    rr.connect_readonly = lambda: sqlite3.connect("file:%s?mode=ro" % db.as_posix(), uri=True)  # type: ignore[reportAttributeAccessIssue]
    got = rr.handle_maintenance_diagnostics({"scan": True})
    assert got["status"] == "empty"
    assert got["integrity_check"] == ["skipped"]


def test_maintenance_integrity_opt_in(tmp_path) -> None:
    import sqlite3

    rr = _load_routes()
    db = tmp_path / "integ.db"
    conn = sqlite3.connect(db)
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT, zone TEXT, deleted_at TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, vector_eligible INTEGER, deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, deleted_at TEXT);
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, chunk_id INTEGER);
        INSERT INTO raw_turns VALUES(1,'g','z1',NULL);
        INSERT INTO distilled_points VALUES(1,1,1,NULL);
        INSERT INTO rag_chunks VALUES(1,1,NULL);
        INSERT INTO vector_chunks VALUES(1,1);
        """
    )
    conn.commit()
    conn.close()  # type: ignore[reportAttributeAccessIssue]
    rr._bind_api_globals = lambda: None  # type: ignore[attr-defined, assignment]
    rr.connect_readonly = lambda: sqlite3.connect("file:%s?mode=ro" % db.as_posix(), uri=True)  # type: ignore[reportAttributeAccessIssue]
    skipped = rr.handle_maintenance_diagnostics({"scan": True})
    assert skipped["integrity_check"] == ["skipped"]
    ran = rr.handle_maintenance_diagnostics({"scan": True, "integrity_check": True})
    assert ran["integrity_check"] == ["ok"]
    assert ran["status"] == "healthy"


def _maintenance_db(tmp_path, raw_rows=1):
    import sqlite3

    db = tmp_path / "maint.db"
    conn = sqlite3.connect(db)
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT, zone TEXT, deleted_at TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, vector_eligible INTEGER, deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, deleted_at TEXT);
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, chunk_id INTEGER);
        """
    )
    conn.executemany("INSERT INTO raw_turns VALUES(?,'g','z1',NULL)", [(i,) for i in range(1, raw_rows + 1)])
    conn.commit()
    conn.close()  # type: ignore[reportAttributeAccessIssue]
    return lambda: sqlite3.connect("file:%s?mode=ro" % db.as_posix(), uri=True)


def test_maintenance_default_serves_the_snapshot_never_the_db(monkeypatch) -> None:
    # Dashboard polls read the publisher snapshot: a request-time scan of the HDD DB
    # held the request past 110 s under nightly I/O (STAB-275b). Only JSON true scans.
    rr = _load_routes()
    import clm_lib.dashboard_publisher as pub

    reads = []

    class _Snapshot:
        def read(self, kind, body):
            reads.append(kind)
            return {"status": "snapshot"}

    def _no_db():
        raise AssertionError("maintenance read opened the DB")

    monkeypatch.setattr(pub, "get_publisher", lambda home, database: _Snapshot())
    rr._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    rr.HOME, rr.DB_PATH = Path("home"), Path("db")  # type: ignore[reportAttributeAccessIssue]
    rr.connect_readonly = _no_db  # type: ignore[reportAttributeAccessIssue]
    for body in ({}, None, {"scan": "true"}, {"scan": 1}, {"integrity_check": True}):
        assert rr.handle_maintenance_diagnostics(body) == {"status": "snapshot"}, body
    assert reads == ["maintenance_diagnostics"] * 5
    # Positive control: the same stubs DO catch a scan, and the failed probe frees the slot.
    try:
        rr.handle_maintenance_diagnostics({"scan": True})
    except AssertionError as exc:
        assert "opened the DB" in str(exc)
    else:
        raise AssertionError("scan:true never reached the DB")
    assert rr._REQUEST_SCAN.acquire(blocking=False)
    rr._REQUEST_SCAN.release()


def test_maintenance_scan_budget_exhausted_is_degraded_not_failed(tmp_path) -> None:
    # An interrupted probe proves neither health nor a data fault.
    rr = _load_routes()
    rr._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    rr.connect_readonly = _maintenance_db(tmp_path, raw_rows=5000)  # type: ignore[reportAttributeAccessIssue]
    budget = rr._scan_budget
    assert [budget(b) for b in ({}, {"budget_s": 0}, {"budget_s": 999}, {"budget_s": "nan"},
                                {"budget_s": "inf"}, {"budget_s": None}, {"budget_s": "x"})] == [
        30.0, 1.0, 120.0, 30.0, 30.0, 30.0, 30.0]
    full = rr.handle_maintenance_diagnostics({"scan": True})
    assert "reason" not in full
    assert full["ok"] is True and full["counts"]["raw_turns"] == 5000
    rr._scan_budget = lambda body: 0.0  # type: ignore[reportAttributeAccessIssue]
    got = rr.handle_maintenance_diagnostics({"scan": True})
    assert got == {"ok": False, "result": "maintenance_diagnostics", "status": "degraded",
                   "read_only": True, "reason": "request_scan_budget_exhausted", "budget_s": 0.0}


def test_maintenance_scan_is_single_flight(tmp_path) -> None:
    rr = _load_routes()
    rr._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    connect = _maintenance_db(tmp_path)
    opened = []

    def _open():
        opened.append(1)
        return connect()

    rr.connect_readonly = _open  # type: ignore[reportAttributeAccessIssue]
    assert rr._REQUEST_SCAN.acquire(blocking=False)
    try:
        busy = rr.handle_maintenance_diagnostics({"scan": True})
    finally:
        rr._REQUEST_SCAN.release()
    assert busy["status"] == "degraded"
    assert busy["reason"] == "request_scan_in_progress"
    assert opened == []
    done = rr.handle_maintenance_diagnostics({"scan": True})
    assert done["counts"]["raw_turns"] == 1 and opened == [1]
    assert rr._REQUEST_SCAN.acquire(blocking=False)
    rr._REQUEST_SCAN.release()


def test_p5_wal_idle_after_a_released_hold_is_grace_not_stall(tmp_path, monkeypatch) -> None:
    # WAL goes idle while the embed yields to a reader. Within 180 s of the last
    # release that is the hold, not a stall. The reader used to parse a `ts` key
    # that no gate writer produces, so this branch was dead code.
    rr = _load_routes()
    from clm_lib.interactive_hold import hold, release
    me = os.getpid()
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": 1_700_000_000.0}), encoding="utf-8"
    )
    _mock_embed_identity(monkeypatch, rr, me)
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 1600.0)
    monkeypatch.setattr(rr, "_p5_wal_probe", lambda: {"wal_present": True, "wal_size": 1, "wal_mtime_age": 400.0})
    gate = tmp_path / "interactive_gate.json"
    release(hold("ask", gate), gate)
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["reason"] == "live_pid"
    assert got["stall"] is False
    assert got["hold_grace"] is True
    data = json.loads(gate.read_text(encoding="utf-8"))
    data["released_at"] = float(data["released_at"]) - 181.0
    gate.write_text(json.dumps(data), encoding="utf-8")
    got = rr._p5_from_embed_flag(tmp_path)
    assert got["reason"] == "wal_idle"
    assert got["stall"] is True
