"""Room 1809: a tracked module must never import a git-ignored source file.

.gitignore's blanket qsleep/ledger/* hid process_identity.py and session_pause.py
while 4 tracked files imported them: git status showed nothing to commit, and a
clean checkout would raise ModuleNotFoundError in QNight/QSleep. The question is
asked of the import graph, not of a list of names, so the next module that lands
under an ignore rule fails here instead of on a fresh checkout.
"""
from __future__ import annotations

import ast
import subprocess
import warnings
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
GLOBS = ("bin/*.py", "qsleep/*.py")  # git pathspec '*' also crosses '/'


def _git(*args: str) -> list[str]:
    if not (ROOT / ".git").exists():
        pytest.skip("needs a git checkout of ToolQ")
    out = subprocess.run(["git", *args], cwd=ROOT, capture_output=True,
                         text=True, encoding="utf-8")
    if out.returncode != 0:
        pytest.fail(f"git {' '.join(args)} rc={out.returncode}: {out.stderr[:200]}")
    return [line for line in out.stdout.splitlines() if line and "__pycache__" not in line]


def _imports(tree: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            names.add(node.module)
            names.update(f"{node.module}.{alias.name}" for alias in node.names)
        elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
              and node.func.attr == "import_module" and node.args
              and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str)):
            names.add(node.args[0].value)
    return names


def _offenders(ignored: list[str]) -> dict[str, list[str]]:
    tracked = _git("ls-files", "--", *GLOBS)
    tracked_stems = {Path(rel).stem for rel in tracked}
    imported: dict[str, list[str]] = {}
    for rel in tracked:
        try:
            with warnings.catch_warnings():  # other files' escape-sequence warnings
                warnings.simplefilter("ignore")
                tree = ast.parse((ROOT / rel).read_text(encoding="utf-8"))
        except (OSError, SyntaxError, UnicodeDecodeError, ValueError):
            continue
        for name in _imports(tree):
            imported.setdefault(name, []).append(rel)
    found: dict[str, list[str]] = {}
    for rel in ignored:
        parts = rel[:-3].split("/")
        # Every dotted suffix is a spelling some sys.path layout resolves; a bare
        # stem that a tracked file also owns is ambiguous, so it is not counted.
        spellings = {".".join(parts[i:]) for i in range(len(parts) - 1)}
        if parts[-1] not in tracked_stems:
            spellings.add(parts[-1])
        users = sorted({user for s in spellings for user in imported.get(s, [])})
        if users:
            found[rel] = users
    return found


def test_scanner_sees_the_imports_that_head_gitignore_hid():
    """Positive control: these two paths are exactly what HEAD's .gitignore hid."""
    found = _offenders(["qsleep/ledger/process_identity.py", "qsleep/ledger/session_pause.py"])
    assert set(found) == {"qsleep/ledger/process_identity.py", "qsleep/ledger/session_pause.py"}
    assert "qsleep/bin/clm_qsleep_session.py" in found["qsleep/ledger/session_pause.py"]


def test_no_tracked_module_imports_an_ignored_source():
    ignored = _git("ls-files", "-o", "-i", "--exclude-standard", "--", *GLOBS)
    assert _offenders(ignored) == {}
