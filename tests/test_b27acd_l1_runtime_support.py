"""B27a runtime-support adoption contracts.

WHY: a fresh git clone of master must be runnable. These six files were
untracked yet referenced by launchers, supervisors, scripts and test helpers.
Each test pins the SAFETY contract that makes the file safe from any install
root -- the property that matters if the file is later edited.
"""
from __future__ import annotations

import importlib.util
import sqlite3
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BS = chr(92)


def _ps_parse_errors(path: Path) -> int:
    ps = (
        "$e=$null;$t=$null;"
        "[void][System.Management.Automation.Language.Parser]::ParseFile("
        "'" + str(path) + "',[ref]$t,[ref]$e);"
        "Write-Output $e.Count"
    )
    out = subprocess.run(
        ["powershell.exe", "-NoProfile", "-Command", ps],
        capture_output=True, text=True, timeout=60,
    )
    return int(out.stdout.strip().splitlines()[-1])


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_clm_python_is_loadable_and_never_falls_back_to_path():
    src = (ROOT / "bin" / "clm_python.ps1").read_text(encoding="utf-8")
    assert "function Resolve-ClmPython" in src
    assert "CLM_PYTHON_UNRESOLVED" in src
    # No live PATH fallback in code: the only (Get-Command python occurrence
    # is the comment documenting the drift this file closes. Assert every such
    # line is a comment, i.e. the fallback is never executed.
    offenders = [
        ln for ln in src.splitlines()
        if "(Get-Command python" in ln and not ln.lstrip().startswith("#")
    ]
    assert offenders == [], offenders


def test_clm_python_parses_clean_under_ps51():
    assert _ps_parse_errors(ROOT / "bin" / "clm_python.ps1") == 0


def test_check_llama_capped_derives_ledger_from_script_root_not_machine_path():
    src = (ROOT / "qsleep" / "bin" / "check_llama_capped.ps1").read_text(encoding="utf-8")
    assert "$PSScriptRoot" in src
    assert ("D:" + BS) not in src and ("C:" + BS) not in src
    assert "exit 4" in src and "exit 3" in src


def test_check_llama_capped_parses_clean_under_ps51():
    assert _ps_parse_errors(ROOT / "qsleep" / "bin" / "check_llama_capped.ps1") == 0


def test_qagent_recovery_derives_home_from_script_root():
    src = (ROOT / "qsleep" / "bin" / "QAgentRecovery.ps1").read_text(encoding="utf-8")
    assert "$PSScriptRoot" in src
    assert ("D:" + BS) not in src and ("C:" + BS) not in src


def test_qagent_recovery_parses_clean_under_ps51():
    assert _ps_parse_errors(ROOT / "qsleep" / "bin" / "QAgentRecovery.ps1") == 0


def test_verify_backfill_opens_readonly_and_requires_db(tmp_path):
    mod = _load("b27a_verify_backfill", ROOT / "scripts" / "verify_backfill.py")
    db = tmp_path / "v.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, vector_eligible INTEGER, deleted_at TEXT)")
    conn.execute("CREATE TABLE vector_chunks_semantic(id INTEGER PRIMARY KEY, deleted_at TEXT)")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, deleted_at TEXT)")
    conn.commit()
    conn.close()
    assert mod._readonly_uri(db).endswith("?mode=ro")
    assert mod.main(["--db", str(db)]) == 0
    with pytest.raises(SystemExit) as exc:
        mod.main([])
    assert exc.value.code == 2


def test_write_evidence_manifest_derives_root_from_file_not_machine_path():
    mod = _load("b27a_evidence_manifest", ROOT / "scripts" / "write_evidence_manifest.py")
    assert mod.TOOLQ_ROOT == ROOT.resolve()
    src = (ROOT / "scripts" / "write_evidence_manifest.py").read_text(encoding="utf-8")
    assert ("D:" + BS) not in src and ("C:" + BS + "Users") not in src
    assert "qnight_state.json" in src


def test_matrix_snapshot_derives_root_and_exposes_fixtures():
    mod = _load("b27a_matrix_snapshot", ROOT / "tests" / "helpers" / "matrix_snapshot.py")
    assert mod.ROOT == (ROOT / "tests" / "helpers").resolve().parents[1]
    for name in ("mod", "db", "connect", "seed", "ids"):
        assert hasattr(mod, name), name
