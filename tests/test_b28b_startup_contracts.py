"""B28b L1: the startup chain's exit code must mean what the chain says.

Why these tests exist:
  * CLM_SPARSE defaults to ON in bin/clm_lib/routes_read.py, so retrieval runs
    the sparse channel by default. Q_S.bat left the sparse encoder OUT of its
    composite exit code, so a dead :8094 reported a healthy startup and the
    degradation was invisible. The reranker stays SOFT on purpose.
  * QWake.bat ended in a bare ``endlocal``, which discards the exit code of
    controller/qwake.py. A refused teardown reported success to its caller.
  * start_bge_m3_sparse.bat printed a timeout in seconds taken from a literal
    that no longer matched the retry count, so the log lied about the budget.
  * start_qagent.bat treated a LISTENING socket on :8092 as healthy. A wedged
    q-agent listens and answers nothing, so liveness must be the :8090 health
    probe, with recovery handed to QAgentRecovery.ps1.
  * Every one of these files is LF in git. A CRLF rewrite makes the whole file
    one diff hunk and hides the real change.
"""
from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

LF_ONLY = [
    "Q_S.bat",
    "toolq_startup.bat",
    "qsleep/QWake.bat",
    "qsleep/bin/start_bge_m3_sparse.bat",
    "qsleep/bin/start_qagent.bat",
    "qsleep/bin/idle_watcher.py",
    "pyproject.toml",
]


@pytest.mark.parametrize("rel", LF_ONLY)
def test_tracked_startup_files_stay_lf(rel):
    raw = (ROOT / rel).read_bytes()
    assert b"\r\n" not in raw, rel
    assert b"\r" not in raw, rel


def _text(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


def test_q_s_composite_counts_sparse_and_still_spares_the_reranker():
    src = _text("Q_S.bat")
    rc_lines = [ln.strip() for ln in src.splitlines()
                if ln.strip().startswith("if not ") and 'set "RC=1"' in ln]
    charged = {ln.split("%")[1] for ln in rc_lines}
    assert "SPARSE_RC" in charged, rc_lines
    assert {"API_RC", "QWEN_RC", "BGE_RC"} <= charged, rc_lines
    # A dead reranker must NOT fail Q: it is fail-isolated by design.
    assert "RERANK_RC" not in charged, rc_lines
    assert "sparse=%SPARSE_RC%" in src, "the composite log must report sparse"


def test_qwake_bat_propagates_the_python_exit_code():
    src = _text("qsleep/QWake.bat")
    assert "qwake.py" in src
    assert 'set "RC=%errorlevel%"' in src, "the exit code must be captured"
    assert "exit /b %RC%" in src, "a blocked teardown must not report success"
    assert src.rstrip().endswith("endlocal & exit /b 0"), src.rstrip()[-40:]


def test_sparse_probe_budget_matches_its_own_error_message():
    src = _text("qsleep/bin/start_bge_m3_sparse.bat")
    loops = [ln for ln in src.splitlines() if "for /L %%I in (1,1," in ln]
    assert len(loops) == 1, loops
    bound = loops[0].split("(1,1,")[1].split(")")[0]
    timeouts = [ln for ln in src.splitlines() if "did not bind :%PORT% within" in ln]
    assert len(timeouts) == 1, timeouts
    stated = timeouts[0].split("within")[1].strip().rstrip('"').rstrip("s")
    assert bound == stated, (bound, stated)
    assert int(bound) >= 60, "a cold bge-m3 encoder needs more than 15s to bind"


def test_qagent_liveness_is_health_not_a_listening_socket():
    src = _text("qsleep/bin/start_qagent.bat")
    assert "127.0.0.1:8090/health" in src, "liveness must probe :8090/health"
    skip = [ln for ln in src.splitlines() if "- skip" in ln]
    assert len(skip) == 1, skip
    assert "healthy :8090" in skip[0], skip[0]
    assert "Already running on :8092 - skip" not in src
    assert "QAgentRecovery.ps1" in src, "a wedge must go to the recovery helper"
    helper = ROOT / "qsleep" / "bin" / "QAgentRecovery.ps1"
    assert helper.is_file(), helper
    assert "param([switch]$Recover)" in helper.read_text(encoding="utf-8")


def test_startup_comments_name_the_sparse_port():
    # The owner comment is the only place a reader learns what the composite RC
    # covers; a stale comment is how sparse stayed invisible.
    assert ":8094" in _text("toolq_startup.bat")
    assert "sparse" in _text("toolq_startup.bat").lower()


def test_pytest_config_has_one_home_and_bin_on_the_path():
    import tomllib
    cfg = tomllib.loads(_text("pyproject.toml"))["tool"]["pytest"]["ini_options"]
    assert "bin" in cfg["pythonpath"], cfg
    assert "." in cfg["pythonpath"], cfg
    assert "tests" in cfg["testpaths"] and "q_agent/tests" in cfg["testpaths"], cfg
    assert (ROOT / "q_agent" / "tests").is_dir()
    # pytest.ini silently WINS over pyproject.toml. If one ever reappears this
    # whole table goes back to being dead configuration.
    for shadow in ("pytest.ini", "tox.ini", "setup.cfg"):
        assert not (ROOT / shadow).exists(), shadow
