from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRODUCTION_FILES = (
    "bin/clm_gemma_audit.py",
    "bin/clm_lib/routes_write.py",
    "bin/mode_manager.py",
    "qsleep/bin/clm_qnight_resident.py",
    "qsleep/bin/idle_watcher.py",
    "qsleep/bin/measure_vram.py",
    "qsleep/controller/loop_orchestrator.py",
    "qsleep/bin/clm_assist_rerank.py",
)


def _tree(relative_path: str) -> ast.AST:
    path = ROOT / relative_path
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def _detached_process_references(relative_path: str) -> list[int]:
    offenders: list[int] = []
    for node in ast.walk(_tree(relative_path)):
        if isinstance(node, ast.Attribute) and node.attr == "DETACHED_PROCESS":
            offenders.append(node.lineno)
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value == "DETACHED_PROCESS"
        ):
            offenders.append(node.lineno)
    return sorted(set(offenders))


def _creationflags_expressions(relative_path: str) -> list[str]:
    expressions: list[str] = []
    for node in ast.walk(_tree(relative_path)):
        if not isinstance(node, ast.Call):
            continue
        for keyword in node.keywords:
            if keyword.arg == "creationflags":
                expressions.append(ast.unparse(keyword.value))
    return expressions


def test_production_launchers_never_detach_children():
    # DETACHED_PROCESS changes process-group and standard-handle semantics. These
    # launchers either capture PIPE output or deliberately retain/control children.
    offenders = {
        path: lines
        for path in PRODUCTION_FILES
        if (lines := _detached_process_references(path))
    }
    assert offenders == {}


def test_pipe_launchers_hide_windows_without_detaching():
    gemma_flags = _creationflags_expressions("bin/clm_gemma_audit.py")
    loop_flags = _creationflags_expressions("qsleep/controller/loop_orchestrator.py")

    assert any("CREATE_NO_WINDOW" in expression for expression in gemma_flags)
    assert loop_flags and all("_hidden_process_flags()" == expression for expression in loop_flags)
