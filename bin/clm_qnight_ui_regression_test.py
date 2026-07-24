# -*- coding: utf-8 -*-
"""Static regression checks for ToolQ QNight UI handlers and health proxy."""
from pathlib import Path

SOURCE = Path(__file__).with_name("clm_librarian_api.py").read_text(encoding="utf-8")


def test_qnight_handlers_are_defined():
    for name in ("qrunNight", "qpause2", "qresume2"):
        assert f"async function {name}(" in SOURCE, name


def test_qnight_handlers_use_matching_routes():
    assert "qnightAction('/qjobs/run_qnight'" in SOURCE
    assert "qnightAction('/qjobs/pause'" in SOURCE
    assert "qnightAction('/qjobs/resume'" in SOURCE


def test_health_probe_is_same_origin():
    assert "fetch('/service_health'" in SOURCE
    ui_probe = SOURCE[SOURCE.index(";async function checkServers()") : SOURCE.index("async function loadZones()")]
    assert "http://127.0.0.1:8088/v1/models" not in ui_probe
    assert "http://127.0.0.1:8089/v1/models" not in ui_probe


if __name__ == "__main__":
    test_qnight_handlers_are_defined()
    test_qnight_handlers_use_matching_routes()
    test_health_probe_is_same_origin()
    print("OK QNight UI handlers and same-origin health probe")
