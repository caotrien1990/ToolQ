# pyright: reportArgumentType=false
"""Point 63: QWake must establish its pause latch before detached teardown."""
import ast
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "bin" / "clm_lib" / "routes_write.py"


def functions(tmp_path):
    tree = ast.parse(SOURCE.read_text(encoding="utf-8-sig"))
    wanted = {"_write_qnight_pause", "handle_ops_qwake"}
    nodes = [node for node in tree.body
             if isinstance(node, ast.FunctionDef) and node.name in wanted]
    ns = {"HOME": tmp_path, "Path": Path, "json": json, "os": os,
          "tempfile": tempfile, "datetime": datetime, "timezone": timezone,
          "Any": Any, "_bind_api_globals": lambda: None}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), "exec"), ns)
    return ns


def test_pause_is_durable_before_qwake_launch(tmp_path):
    ns = functions(tmp_path)
    pause = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
    def launch(name):
        assert name == "QWake.bat"
        assert json.loads(pause.read_text(encoding="utf-8"))["source"] == "ops_qwake"
        return {"ok": True, "result": "ops", "launched": name}
    ns["_run_ops_bat"] = launch
    out = ns["handle_ops_qwake"]({})
    assert out["ok"] and out["qnight_pause_requested"]
    assert out["resident_stopped"] is None
    assert out["teardown_complete"] is False


def test_pause_write_failure_prevents_launch(tmp_path):
    ns = functions(tmp_path)
    ns["_write_qnight_pause"] = lambda *args, **kwargs: False
    def forbidden(_):
        raise AssertionError("detached teardown launched without a pause")
    ns["_run_ops_bat"] = forbidden
    out = ns["handle_ops_qwake"]({})
    assert out["ok"] is False
    assert out["error_name"] == "QPAUSE_WRITE_FAILED"


def test_existing_user_pause_is_kept(tmp_path):
    ns = functions(tmp_path)
    pause = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
    pause.parent.mkdir(parents=True)
    original = '{"source":"ui_pause","paused_at":"owner"}'
    pause.write_text(original, encoding="utf-8")
    ns["_run_ops_bat"] = lambda name: {"ok": True, "result": "ops", "launched": name}
    out = ns["handle_ops_qwake"]({})
    assert out["ok"] and out["qnight_pause_requested"]
    assert pause.read_text(encoding="utf-8") == original


def test_launch_failure_retains_protective_pause(tmp_path):
    ns = functions(tmp_path)
    pause = tmp_path / "qsleep" / "ledger" / "qnight_pause.json"
    ns["_run_ops_bat"] = lambda name: {"ok": False, "error_name": "LAUNCH_FAILED"}
    out = ns["handle_ops_qwake"]({})
    assert out["ok"] is False
    assert out["qnight_pause_requested"]
    assert out["resident_stopped"] is None
    assert pause.exists()
