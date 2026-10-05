# -*- coding: utf-8 -*-
"""Isolated: /qjobs/pause requires allowlisted source; never default-latch."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def load_module(name: str, relative: str):
    spec = importlib.util.spec_from_file_location(name, BIN / relative)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _wire(mod, home: Path):
    import datetime as _dt
    import json as _json
    mod.HOME = home
    mod.json = _json
    mod.datetime = _dt.datetime
    mod.timezone = _dt.timezone
    mod._bind_api_globals = lambda: None
    return home / "qsleep" / "ledger" / "qnight_pause.json"


def test_missing_source_does_not_write(tmp_path):
    mod = load_module("qpause_src_missing", "clm_lib/routes_write.py")
    pause = _wire(mod, tmp_path)
    out = mod.handle_qjobs_pause({})
    assert out["ok"] is False
    assert out.get("error_name") == "SOURCE_REQUIRED"
    assert not pause.exists()


def test_empty_source_does_not_write(tmp_path):
    mod = load_module("qpause_src_empty", "clm_lib/routes_write.py")
    pause = _wire(mod, tmp_path)
    out = mod.handle_qjobs_pause({"source": ""})
    assert out["ok"] is False
    assert out.get("error_name") == "SOURCE_REQUIRED"
    assert not pause.exists()


def test_default_alias_qjobs_pause_refused(tmp_path):
    mod = load_module("qpause_src_default", "clm_lib/routes_write.py")
    pause = _wire(mod, tmp_path)
    out = mod.handle_qjobs_pause({"source": "qjobs_pause"})
    assert out["ok"] is False
    assert out.get("error_name") == "SOURCE_NOT_ALLOWED"
    assert not pause.exists()


def test_ask_query_pre_search_cannot_latch(tmp_path):
    for src in ("ask", "query", "pre_search"):
        mod = load_module(f"qpause_src_{src}", "clm_lib/routes_write.py")
        pause = _wire(mod, tmp_path)
        out = mod.handle_qjobs_pause({"source": src})
        assert out["ok"] is False, src
        assert out.get("error_name") == "SOURCE_NOT_ALLOWED", src
        assert not pause.exists(), src


def test_unknown_source_does_not_write(tmp_path):
    mod = load_module("qpause_src_unknown", "clm_lib/routes_write.py")
    pause = _wire(mod, tmp_path)
    out = mod.handle_qjobs_pause({"source": "http_check"})
    assert out["ok"] is False
    assert out.get("error_name") == "SOURCE_NOT_ALLOWED"
    assert not pause.exists()


def test_ui_pause_writes_allowlisted_source(tmp_path):
    mod = load_module("qpause_src_ui", "clm_lib/routes_write.py")
    pause = _wire(mod, tmp_path)
    out = mod.handle_qjobs_pause({"source": "ui_pause"})
    assert out["ok"] is True
    assert out.get("source") == "ui_pause"
    data = json.loads(pause.read_text(encoding="utf-8"))
    assert data["source"] == "ui_pause"
    assert data.get("paused_at")


def test_a_council_auto_writes_when_absent(tmp_path):
    mod = load_module("qpause_src_auto", "clm_lib/routes_write.py")
    pause = _wire(mod, tmp_path)
    out = mod.handle_qjobs_pause({"source": "a_council_auto"})
    assert out["ok"] is True
    assert out.get("source") == "a_council_auto"
    data = json.loads(pause.read_text(encoding="utf-8"))
    assert data["source"] == "a_council_auto"


def test_a_council_auto_does_not_overwrite_manual(tmp_path):
    mod = load_module("qpause_src_keep", "clm_lib/routes_write.py")
    pause = _wire(mod, tmp_path)
    pause.parent.mkdir(parents=True, exist_ok=True)
    pause.write_text(json.dumps({"source": "ui_pause", "paused_at": "keep"}), encoding="utf-8")
    out = mod.handle_qjobs_pause({"source": "a_council_auto"})
    assert out["ok"] is True
    assert out.get("kept_source") == "ui_pause"
    data = json.loads(pause.read_text(encoding="utf-8"))
    assert data["source"] == "ui_pause"
    assert data["paused_at"] == "keep"


def test_none_body_does_not_write(tmp_path):
    mod = load_module("qpause_src_none", "clm_lib/routes_write.py")
    pause = _wire(mod, tmp_path)
    out = mod.handle_qjobs_pause(None)
    assert out["ok"] is False
    assert out.get("error_name") == "SOURCE_REQUIRED"
    assert not pause.exists()


def test_live_ui_posts_ui_pause_source():
    ui = (ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html").read_text(encoding="utf-8")
    clone = (ROOT / "tests" / "fixtures" / "toolq_council_clone.html").read_text(encoding="utf-8")
    assert "TQ.api.post('/qjobs/pause',{source:'ui_pause'}" in ui
    assert "TQ.api.post('/qjobs/pause',{source:'ui_pause'}" in clone
    assert "TQ.api.post('/qjobs/pause',{}" not in ui
    assert "TQ.api.post('/qjobs/pause',{}" not in clone


def test_access_log_records_ua_and_content_length():
    src = (BIN / "clm_librarian_api.py").read_text(encoding="utf-8")
    assert '"user_agent": ua' in src
    assert '"content_length": cl' in src
    assert 'SOURCE_REQUIRED' in src
    assert 'SOURCE_NOT_ALLOWED' in src
