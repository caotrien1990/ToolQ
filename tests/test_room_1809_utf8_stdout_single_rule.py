"""Room 1809 follow-up: ONE rule makes stdout UTF-8, and it stays one.

`sys.stdout = io.TextIOWrapper(sys.stdout.buffer, ...)` builds a SECOND text
wrapper over the buffer pytest's capture owns. When pytest puts its own stream
back, the second wrapper loses its last reference and its finalizer closes the
SHARED buffer: "I/O operation on closed file", and a bin/*_test.py collected
alone ends "no tests ran". Room 0309 fixed clm_librarian_distill's own copy,
but fifteen more survived in other bin scripts, twelve of them at import time.
They all call clm_lib.utf8_stdout.force_utf8_stdout now, which reconfigures in
place, so no second wrapper exists to be finalized.

This gate scans for the SHAPE (sys.stdout/sys.stderr rebound to a new
TextIOWrapper), so the next copy fails here however it is guarded or spelled.
"""
import ast
import io
import os
import subprocess
import sys
from pathlib import Path

import pytest

from clm_lib.utf8_stdout import force_utf8_stdout

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
SCAN_TOPS = ("bin", "qsleep", "q_agent")
SKIP_PARTS = ("_iso_campaign", "backup", "__pycache__")

# The shapes the fix replaced (module-level, guarded, function-scoped), plus
# the setattr spelling, as the positive control.
_OLD_SHAPES = '''
import io, sys
from io import TextIOWrapper

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

if hasattr(sys.stdout, "buffer"):
    sys.stdout = TextIOWrapper(sys.stdout.buffer, encoding="utf-8")

def _force_utf8_stdout():
    out = sys.stdout
    try:
        sys.stdout = io.TextIOWrapper(out.buffer, encoding="utf-8", errors="replace")
    except Exception:
        pass

setattr(sys, "stderr", io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8"))
'''


def _builds_text_wrapper(node):
    return any(isinstance(n, ast.Call) and (
        (isinstance(n.func, ast.Name) and n.func.id == "TextIOWrapper")
        or (isinstance(n.func, ast.Attribute) and n.func.attr == "TextIOWrapper"))
        for n in ast.walk(node))


def _is_std_stream(node):
    return (isinstance(node, ast.Attribute) and node.attr in ("stdout", "stderr")
            and isinstance(node.value, ast.Name) and node.value.id == "sys")


def swap_sites(source):
    """Line numbers where source rebinds sys.stdout/sys.stderr to a new TextIOWrapper."""
    lines = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Assign):
            targets = [t for target in node.targets for t in ast.walk(target)]
            if any(_is_std_stream(t) for t in targets) and _builds_text_wrapper(node.value):
                lines.append(node.lineno)
        elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
              and node.func.id == "setattr" and len(node.args) == 3
              and isinstance(node.args[0], ast.Name) and node.args[0].id == "sys"
              and isinstance(node.args[1], ast.Constant) and node.args[1].value in ("stdout", "stderr")
              and _builds_text_wrapper(node.args[2])):
            lines.append(node.lineno)
    return sorted(lines)


def _production_files():
    for top in SCAN_TOPS:
        for path in sorted((ROOT / top).rglob("*.py")):
            rel = path.relative_to(ROOT).as_posix()
            if any(part in rel for part in SKIP_PARTS) or rel.endswith("_test.py") or "/tests/" in rel:
                continue
            yield path, rel


def test_scanner_sees_every_shape_the_fix_replaced():
    assert len(swap_sites(_OLD_SHAPES)) == 4


def test_production_never_rebinds_a_std_stream_to_a_new_wrapper():
    scanned, stray = 0, []
    for path, rel in _production_files():
        # utf-8-sig: a BOM must not turn a file into a silent parse skip.
        stray += [f"{rel}:{line}" for line in swap_sites(path.read_text(encoding="utf-8-sig"))]
        scanned += 1
    assert scanned > 100, scanned  # an empty walk must not read as clean
    assert stray == [], "call clm_lib.utf8_stdout.force_utf8_stdout instead:\n" + "\n".join(stray)


def test_helper_reconfigures_the_stream_in_place(monkeypatch):
    raw = io.BytesIO()
    stream = io.TextIOWrapper(raw, encoding="cp1252")
    monkeypatch.setattr(sys, "stdout", stream)
    force_utf8_stdout()
    assert sys.stdout is stream  # no second wrapper exists to be finalized
    sys.stdout.write("Tiếng Việt")
    stream.flush()
    assert raw.getvalue().decode("utf-8") == "Tiếng Việt"


@pytest.mark.parametrize("stream", [None, io.StringIO()], ids=["pythonw-none", "no-reconfigure"])
def test_helper_is_a_noop_without_a_reconfigurable_stream(monkeypatch, stream):
    monkeypatch.setattr(sys, "stdout", stream)
    force_utf8_stdout()
    assert sys.stdout is stream


_PROBE_HELPER = ("import sys\nsys.path.insert(0, %r)\n"
                 "from clm_lib.utf8_stdout import force_utf8_stdout\nforce_utf8_stdout()\n" % str(BIN))
_PROBE_OLD_SWAP = ("import io, sys\n"
                   "sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')\n")


@pytest.mark.parametrize("module_source, passes", [(_PROBE_HELPER, True), (_PROBE_OLD_SWAP, False)],
                         ids=["helper", "old-swap"])
def test_fixing_stdout_at_import_leaves_pytest_capture_alive(tmp_path, module_source, passes):
    """The old swap is the positive control: it must still break a child
    pytest, or this probe could not see the defect it guards against."""
    (tmp_path / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    (tmp_path / "probe_stdout_mod.py").write_text(module_source, encoding="utf-8")
    (tmp_path / "test_probe_stdout.py").write_text(
        "import probe_stdout_mod\n\n\ndef test_probe():\n    print('probe')\n", encoding="utf-8")
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "test_probe_stdout.py"],
        cwd=str(tmp_path), env=env, capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=180)
    alive = result.returncode == 0 and "1 passed" in result.stdout
    assert alive is passes, result.stdout[-2000:] + result.stderr[-2000:]
