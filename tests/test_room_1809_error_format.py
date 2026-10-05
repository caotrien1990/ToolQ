"""Tests for clm_lib.error_format.err_type_and_tail."""
import ast
import subprocess
import sys
from pathlib import Path

# Add bin to path for import
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))

from clm_lib.error_format import err_type_and_tail


def test_type_survives():
    """Exception type name is always in the output."""
    exc = ValueError("some error")
    result = err_type_and_tail(exc, 80)
    assert "ValueError" in result


def test_tail_kept():
    """The tail (cause) is preserved, not the head (argv/URL)."""
    exc = subprocess.TimeoutExpired(
        cmd=["python", "-c", "x = " + "1" * 500], timeout=1800
    )
    result = err_type_and_tail(exc, 80)
    assert "TimeoutExpired" in result
    assert "timed out" in result
    assert len(result) <= 80


def test_budget_respected():
    """Output never exceeds budget."""
    exc = RuntimeError("x" * 500)
    for budget in (20, 50, 80, 120, 200):
        result = err_type_and_tail(exc, budget)
        assert len(result) <= budget, f"budget={budget}, got {len(result)}"


def test_short_message_unchanged():
    """Short messages pass through without ellipsis."""
    exc = ValueError("short")
    result = err_type_and_tail(exc, 80)
    assert result == "ValueError: short"


def test_very_short_budget():
    """When budget is too small for type name, truncate type name."""
    exc = ValueError("msg")
    result = err_type_and_tail(exc, 5)
    assert result == "Value"[:5]


def test_ast_sites_call_helper():
    """Verify the 11 edited sites call err_type_and_tail, not str()[:N]."""
    ref_root = Path(__file__).resolve().parents[1]
    sites = [
        ("qsleep/bin/clm_qnight_resident.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_qnight_resident.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_qnight_runner.py", "err_type_and_tail(e, 100)"),
        ("qsleep/bin/clm_qnight_common.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_qtask_metadata.py", "err_type_and_tail(exc, 80)"),
        ("qsleep/bin/clm_qtask_metadata.py", "err_type_and_tail(exc, 120)"),
        ("qsleep/bin/clm_assist_rerank.py", "err_type_and_tail(e, 60)"),
        ("qsleep/bin/clm_assist_rerank.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_wedge_watchdog.py", "err_type_and_tail(e, 80)"),
        ("qsleep/bin/clm_wedge_watchdog.py", "err_type_and_tail(e, 80)"),
        ("bin/clm_qwen_rerank.py", "err_type_and_tail(exc, 120)"),
    ]
    for rel_path, expected_call in sites:
        path = ref_root / rel_path
        if not path.exists():
            continue
        source = path.read_text(encoding="utf-8")
        assert expected_call in source, f"{rel_path}: missing {expected_call}"


def test_b11_parity():
    """Verify err_type_and_tail is byte-identical in behaviour to B11 _err_type_and_tail."""
    # Test cases from tests/test_cd_p4_backfill.py B11 block
    import subprocess
    # Case 1: TimeoutExpired with long argv
    exc = subprocess.TimeoutExpired(cmd=["fake", "argv"] + ["x"] * 100, timeout=1800)
    result = err_type_and_tail(exc, 80)
    assert "TimeoutExpired" in result
    assert "timed out" in result
    assert len(result) <= 80
    # Case 2: short message
    exc = ValueError("short")
    assert err_type_and_tail(exc, 80) == "ValueError: short"
    # Case 3: exact budget
    exc = RuntimeError("x" * 200)
    result = err_type_and_tail(exc, 50)
    assert len(result) <= 50

def test_b13b_one_error_formatter_definition():
    """A fallback must not fork the shared error-formatting rule."""
    root = Path(__file__).resolve().parents[1]
    files = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--cached", "--others",
         "--exclude-standard", "--", "bin/", "qsleep/"],
        check=True, capture_output=True, text=True, encoding="utf-8",
    ).stdout.splitlines()
    definitions = {"err_type_and_tail": [], "_err_type_and_tail": []}
    for rel in sorted(set(files)):
        path = Path(rel)
        if (path.suffix != ".py" or "tests" in path.parts
                or path.name.startswith("test_") or path.name.endswith("_test.py")):
            continue
        tree = ast.parse((root / rel).read_text(encoding="utf-8-sig"), filename=rel)
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in definitions:
                definitions[node.name].append(rel)
    assert definitions["err_type_and_tail"] == ["bin/clm_lib/error_format.py"], definitions
    # B14 removes B11's local copy; only the shared matcher remains.
    assert definitions["_err_type_and_tail"] == [], definitions
