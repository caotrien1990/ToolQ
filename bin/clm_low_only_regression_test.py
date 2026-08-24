# -*- coding: utf-8 -*-
"""Regression checks for ToolQ low-only GPU policy and LTNAI UI wiring."""
import importlib.util
import sys
from pathlib import Path

BIN = Path(__file__).resolve().parent
ROOT = BIN.parent
sys.path.insert(0, str(BIN))


def load_mode_manager():
    spec = importlib.util.spec_from_file_location("mode_manager_low_only", BIN / "mode_manager.py")
    if spec is None or spec.loader is None:
        raise ImportError("cannot load mode_manager")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_only_low_mode_is_registered():
    module = load_mode_manager()
    assert tuple(module.MODES) == ("low",)
    result = module.set_mode("mid", wait_health=0)
    assert result["error_name"] == "MODE_LOCKED_LOW_ONLY"


def test_ui_has_no_mid_or_full_controls():
    ui_root = ROOT / "toolQ_UI"
    files = sorted(
        ui_root.glob("Qwen_html_*.html"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    assert files, "live UI asset missing"
    source = files[0].read_text(encoding="utf-8")
    assert "setMode('mid')" not in source
    assert "setMode('full')" not in source
    assert 'data-mode="mid"' not in source
    assert 'data-mode="full"' not in source


def test_qagent_launcher_uses_known_pythonw():
    launcher = (ROOT / "qsleep" / "bin" / "start_qagent.bat").read_text(encoding="utf-8")
    assert "cpython-3.11-windows-x86_64-none\\pythonw.exe" in launcher
    assert 'start "q-agent" /b' in launcher


if __name__ == "__main__":
    test_only_low_mode_is_registered()
    test_ui_has_no_mid_or_full_controls()
    test_qagent_launcher_uses_known_pythonw()
    print("OK low-only mode and Q Agent launcher")
