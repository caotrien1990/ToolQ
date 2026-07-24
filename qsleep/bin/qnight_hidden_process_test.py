# -*- coding: utf-8 -*-
"""Regression checks for hidden QNight/QSleep child process launches."""
import importlib.util
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "qsleep" / "controller"))
sys.path.insert(0, str(ROOT / "qsleep" / "bin"))
sys.path.insert(0, str(ROOT / "qsleep" / "schema"))


def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def expected_flags() -> int:
    return (getattr(subprocess, "CREATE_NO_WINDOW", 0) |
            getattr(subprocess, "DETACHED_PROCESS", 0)) if os.name == "nt" else 0


def test_qnight_runner_hidden_flags():
    module = load_module("qnight_runner_hidden", ROOT / "qsleep" / "bin" / "clm_qnight_runner.py")
    assert module._hidden_process_flags() == expected_flags()


def test_loop_orchestrator_hidden_flags():
    module = load_module("loop_orchestrator_hidden", ROOT / "qsleep" / "controller" / "loop_orchestrator.py")
    assert module._hidden_process_flags() == expected_flags()


if __name__ == "__main__":
    test_qnight_runner_hidden_flags()
    test_loop_orchestrator_hidden_flags()
    print("OK QNight hidden child-process flags")
