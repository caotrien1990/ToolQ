"""Fresh-clone verifier for the durable shazam pre-commit hook.

Why this exists: the hook (.githooks/pre-commit) is repo-tracked, but
core.hooksPath lives in local .git/config and is NOT tracked, so a fresh clone
runs no hook until `.githooks/setup` is executed once. This test clones the
repo into a temp dir with hooks disabled, asserts the hook is inert before
setup, runs setup, and asserts the hook resolves and setup is idempotent.

Failure here means the bootstrap contract broke (setup script, hook marker, or
hooksPath wiring) and fresh clones would silently lose pre-commit checks.
"""
from __future__ import annotations

import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SETUP = REPO_ROOT / ".githooks" / "setup"
PRE_COMMIT = REPO_ROOT / ".githooks" / "pre-commit"


def _git(args: list[str], cwd: Path, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=check,
    )


def _bash_path() -> str:
    bash: str | None = shutil.which("bash")
    if bash is None:
        pytest.skip("bash not on PATH (Git for Windows required)")
    assert bash is not None  # pytest.skip raises, so this is unreachable
    # Skip WSL ssh.exe-style bash: it cannot see the D: drive paths used here.
    probe = subprocess.run(
        [bash, "-c", "cd / && test -d /proc || true; uname -s"],
        capture_output=True,
        text=True,
    )
    if "MINGW" not in probe.stdout and "MSYS" not in probe.stdout:
        pytest.skip("bash is not Git Bash / MSYS (WSL cannot see repo drive)")
    return bash


def _stage_setup_into(clone_dir: Path) -> None:
    """Transport the (possibly uncommitted) setup scripts into a temp clone.

    A real fresh clone after this change lands will receive .githooks/setup via
    git. While the change is still staged locally, the clone built from HEAD
    does not have it yet, so copy it in to exercise the same code path.
    """
    dst_hooks = clone_dir / ".githooks"
    for name in ("setup", "setup.cmd"):
        src = REPO_ROOT / ".githooks" / name
        if src.exists():
            shutil.copy2(src, dst_hooks / name)


def _run_setup(bash: str, clone_dir: Path) -> subprocess.CompletedProcess:
    _stage_setup_into(clone_dir)
    return subprocess.run(
        [bash, ".githooks/setup"],
        cwd=str(clone_dir),
        capture_output=True,
        text=True,
    )


@pytest.mark.skipif(sys.platform != "win32" and not shutil.which("bash"), reason="bash required")
def test_fresh_clone_gains_hook_via_setup(tmp_path: Path) -> None:
    bash = _bash_path()

    # Clone with hooks provided by the sample dir disabled at the git level:
    # a local clone copies .git/config, but core.hooksPath is intentionally
    # unset via -c so the clone mimics a pristine fresh clone.
    clone_dir = tmp_path / "toolq_clone"
    _git(
        [
            "-c",
            "core.hooksPath=/dev/null-definitely-not-real",
            "clone",
            "--no-hardlinks",
            str(REPO_ROOT),
            str(clone_dir),
        ],
        cwd=tmp_path,
    )

    # Sanity: a fresh clone must not already point at .githooks.
    hooks_path = _git(
        ["config", "--local", "--get", "core.hooksPath"], cwd=clone_dir, check=False
    )
    assert hooks_path.returncode != 0 or hooks_path.stdout.strip() != ".githooks", (
        "fresh clone unexpectedly already has core.hooksPath=.githooks; "
        "bootstrap precondition is not being tested"
    )

    # The tracked hook file must be present and inert without hooksPath wiring.
    cloned_hook = clone_dir / ".githooks" / "pre-commit"
    assert cloned_hook.is_file(), "tracked .githooks/pre-commit missing from clone"
    assert "shazam" in cloned_hook.read_text(encoding="utf-8"), (
        "fresh clone hook lost the 'shazam' marker (durability contract broken)"
    )

    # First run: configures core.hooksPath and validates the hook.
    first = _run_setup(bash, clone_dir)
    assert first.returncode == 0, f"setup failed on fresh clone:\n{first.stdout}\n{first.stderr}"

    configured = _git(["config", "--local", "core.hooksPath"], cwd=clone_dir)
    assert configured.stdout.strip() == ".githooks"

    # Executable bit must survive the clone for the shebang to work on POSIX;
    # on Windows git preserves it via the index (core.fileMode handling).
    mode = cloned_hook.stat().st_mode
    assert mode & stat.S_IXUSR or sys.platform == "win32", (
        "pre-commit not executable after setup on POSIX"
    )

    # Idempotency: second run must succeed and leave config unchanged.
    second = _run_setup(bash, clone_dir)
    assert second.returncode == 0, (
        f"setup not idempotent (second run failed):\n{second.stdout}\n{second.stderr}"
    )
    configured_again = _git(["config", "--local", "core.hooksPath"], cwd=clone_dir)
    assert configured_again.stdout.strip() == ".githooks"

    # End-to-end: git must resolve the hook path from the clone's config.
    resolved = _git(
        ["rev-parse", "--git-path", "hooks/pre-commit"], cwd=clone_dir
    ).stdout.strip()
    resolved_path = (clone_dir / resolved).resolve() if not os.path.isabs(resolved) else Path(resolved)
    assert resolved_path.name == "pre-commit"
    assert resolved_path.is_file(), f"git resolved hook path missing: {resolved_path}"
    assert "shazam" in resolved_path.read_text(encoding="utf-8")


@pytest.mark.skipif(sys.platform != "win32", reason="cmd shim is Windows-only")
def test_setup_cmd_shim_matches_bash(tmp_path: Path) -> None:
    bash = _bash_path()
    clone_dir = tmp_path / "toolq_clone_cmd"
    _git(["clone", "--no-hardlinks", str(REPO_ROOT), str(clone_dir)], cwd=tmp_path)

    _stage_setup_into(clone_dir)
    result = subprocess.run(
        ["cmd.exe", "/d", "/c", str(clone_dir / ".githooks" / "setup.cmd")],
        cwd=str(clone_dir),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, (
        f"setup.cmd failed:\n{result.stdout}\n{result.stderr}"
    )
    configured = _git(["config", "--local", "core.hooksPath"], cwd=clone_dir)
    assert configured.stdout.strip() == ".githooks"
    assert "OK" in result.stdout
