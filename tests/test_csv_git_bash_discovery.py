"""Git Bash must be found even when WSL's bash precedes it on Windows PATH."""
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import test_githooks_fresh_clone as hooks

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows Git Bash selection")


def _installed_git_bash():
    git = shutil.which("git")
    if not git:
        raise pytest.skip.Exception("Git not installed")
    parent = Path(git).parent
    for path in (parent.parent / "bin" / "bash.exe", parent / "bash.exe",
                 parent.parent.parent / "bin" / "bash.exe"):
        if path.is_file():
            return path
    raise pytest.skip.Exception("Git for Windows bash not installed")


def test_git_bash_resolver_ignores_wsl_first_on_path(monkeypatch, tmp_path):
    expected = _installed_git_bash()
    original = shutil.which
    wsl = tmp_path / "bash.exe"
    wsl.touch()
    monkeypatch.setattr(hooks.shutil, "which",
                        lambda command: str(wsl) if command == "bash" else original(command))
    real_run = subprocess.run
    def probe(args, **kwargs):
        if str(args[0]) == str(wsl):
            return subprocess.CompletedProcess(args, 0, stdout="Linux", stderr="")
        return real_run(args, **kwargs)
    monkeypatch.setattr(hooks.subprocess, "run", probe)
    try:
        selected = hooks._bash_path()
    except pytest.skip.Exception as exc:
        raise AssertionError("available Git Bash must not be skipped: " + str(exc)) from exc
    assert Path(selected).resolve() == expected.resolve()


def test_cmd_setup_ignores_unrelated_path_bash(tmp_path):
    _installed_git_bash()
    repo = tmp_path / "repo with spaces"
    repo.mkdir()
    subprocess.run(["git", "init", str(repo)], check=True, capture_output=True)
    hookdir = repo / ".githooks"
    hookdir.mkdir()
    for name in ("setup", "setup.cmd", "pre-commit"):
        shutil.copy2(hooks.REPO_ROOT / ".githooks" / name, hookdir / name)
    fake = tmp_path / "wrong bash"
    fake.mkdir()
    (fake / "bash.cmd").write_bytes(b"@echo off\r\necho WRONG_BASH\r\nexit /b 55\r\n")
    env = os.environ.copy()
    env["PATH"] = str(fake) + os.pathsep + env["PATH"]
    result = subprocess.run(["cmd.exe", "/d", "/c", str(hookdir / "setup.cmd")],
                            cwd=repo, env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "WRONG_BASH" not in result.stdout
    configured = subprocess.run(["git", "config", "--local", "--get", "core.hooksPath"],
                                cwd=repo, capture_output=True, text=True, check=True)
    assert configured.stdout.strip() == ".githooks"
