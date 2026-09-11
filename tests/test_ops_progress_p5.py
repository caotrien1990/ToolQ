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
    got = rr.handle_maintenance_diagnostics({})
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
    skipped = rr.handle_maintenance_diagnostics({})
    assert skipped["integrity_check"] == ["skipped"]
    ran = rr.handle_maintenance_diagnostics({"integrity_check": True})
    assert ran["integrity_check"] == ["ok"]
    assert ran["status"] == "healthy"
