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


def test_p5_live_pid_is_running(tmp_path) -> None:
    rr = _load_routes()
    me = os.getpid()
    started = 1_700_000_000.0
    (tmp_path / "embed.running").write_text(
        json.dumps({"pid": me, "job": "embed", "started": started}), encoding="utf-8"
    )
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
