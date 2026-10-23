"""Room 1809 / #209 follow-up: ONE rule quotes a SQL identifier, and it stays one.

#209 moved the local quote_ident copies into clm_lib.sql_identifiers, but the
survey was keyed on the NAME `quote_ident`, so nine more copies spelled some
other way survived in seven files -- `_quote_identifier`, an inline
`'"' + x.replace('"', '""') + '"'`, and f'PRAGMA table_info("{table}")' shapes,
six of which never doubled an embedded `"`. This gate scans for the SHAPE, not
the name, so the next copy fails here however it is spelled.

The same campaign found seven test files that errored when collected alone:
they import clm_lib and relied on an EARLIER file having put bin/ on sys.path.
The root fix is pyproject `pythonpath = [".", "bin"]` (bin is the production
import root); the last test pins it with a child pytest that has no other way
to reach bin/.
"""
import ast
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HELPER = "bin/clm_lib/sql_identifiers.py"
SCAN_TOPS = ("bin", "qsleep", "q_agent")
SKIP_PARTS = ("_iso_campaign", "backup", "__pycache__")

# FTS5 MATCH phrases double `"` too, but they quote a search PHRASE, not an
# identifier: a different question, so they keep their own spelling.
FTS_PHRASE_ALLOWED = {
    ("bin/clm_librarian_api.py", "_fts_match_phrases"),
    ("bin/clm_lib/routes_read.py", "handle_graph3d"),
}

SQL_WORD = re.compile(r"\b(PRAGMA|TABLE|SELECT|INSERT|UPDATE|DELETE|FROM|INTO|INDEX|COLUMN)\b")

# The shapes the fix replaced, verbatim, as the positive control.
_OLD_SHAPES = '''
def _quote_identifier(name):
    return '"' + name.replace('"', '""') + '"'

def table_columns(conn, table):
    return {r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')}

def apply_columns(conn, column, definition):
    conn.execute(f'ALTER TABLE "rag_chunks" ADD COLUMN "{column}" {definition}')
'''


def _is_const(node, value):
    return isinstance(node, ast.Constant) and node.value == value


def _owner(node, parents):
    while node in parents:
        node = parents[node]
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return node.name
    return "<module>"


def quoting_sites(source, rel):
    """(kind, rel, line, owner) for every hand-rolled identifier quote in source."""
    tree = ast.parse(source)
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    sites = []
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "replace" and len(node.args) == 2
                and _is_const(node.args[0], '"') and _is_const(node.args[1], '""')):
            sites.append(("replace", rel, node.lineno, _owner(node, parents)))
        if isinstance(node, ast.JoinedStr):
            parts = node.values
            text = "".join(str(p.value) if isinstance(p, ast.Constant) else "{}" for p in parts)
            if not SQL_WORD.search(text):
                continue
            for i in range(1, len(parts) - 1):
                before, value, after = parts[i - 1], parts[i], parts[i + 1]
                if (isinstance(value, ast.FormattedValue)
                        and isinstance(before, ast.Constant) and str(before.value).endswith('"')
                        and isinstance(after, ast.Constant) and str(after.value).startswith('"')):
                    sites.append(("fstring", rel, node.lineno, _owner(node, parents)))
    return sites


def _production_files():
    for top in SCAN_TOPS:
        for path in sorted((ROOT / top).rglob("*.py")):
            rel = path.relative_to(ROOT).as_posix()
            if any(part in rel for part in SKIP_PARTS) or rel.endswith("_test.py") or "/tests/" in rel:
                continue
            yield path, rel


def test_scanner_sees_every_shape_the_fix_replaced():
    kinds = sorted((kind, owner) for kind, _rel, _line, owner in quoting_sites(_OLD_SHAPES, "old.py"))
    assert kinds == [("fstring", "apply_columns"), ("fstring", "table_columns"),
                     ("replace", "_quote_identifier")]


def test_production_quotes_identifiers_only_through_sql_identifiers():
    scanned, stray = 0, []
    for path, rel in _production_files():
        # utf-8-sig: a BOM must not turn a file into a silent parse skip.
        sites = quoting_sites(path.read_text(encoding="utf-8-sig"), rel)
        scanned += 1
        for kind, site_rel, line, owner in sites:
            if site_rel == HELPER or (kind == "replace" and (site_rel, owner) in FTS_PHRASE_ALLOWED):
                continue
            stray.append(f"{site_rel}:{line} {owner} ({kind})")
    assert scanned > 100, scanned  # an empty walk must not read as clean
    assert stray == [], "quote identifiers with clm_lib.sql_identifiers.quote_ident:\n" + "\n".join(stray)


def test_fts_allowlist_names_live_sites():
    """A stale allowlist entry would silently excuse the next copy at that name."""
    live = set()
    for rel, _owner_name in FTS_PHRASE_ALLOWED:
        source = (ROOT / rel).read_text(encoding="utf-8-sig")
        live |= {(r, o) for kind, r, _line, o in quoting_sites(source, rel) if kind == "replace"}
    assert FTS_PHRASE_ALLOWED <= live


def _collect_probe(tmp_path, *override):
    probe = tmp_path / "test_probe_clm_lib_import.py"
    probe.write_text("import clm_lib.sql_identifiers\n\n\ndef test_probe():\n    pass\n", encoding="utf-8")
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    argv = [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider",
            "-c", str(ROOT / "pyproject.toml"), "--rootdir", str(ROOT),
            "--confcutdir", str(tmp_path), *override, str(probe)]
    return subprocess.run(argv, cwd=str(tmp_path), env=env, capture_output=True, text=True, timeout=180)


@pytest.mark.parametrize("override, collects", [((), True), (("-o", "pythonpath=."), False)])
def test_a_file_importing_clm_lib_collects_alone(tmp_path, override, collects):
    """The config alone must put bin/ on sys.path; `pythonpath=.` is the old
    config, kept as the positive control that the probe has no other route."""
    result = _collect_probe(tmp_path, *override)
    assert (result.returncode == 0) is collects, result.stdout[-2000:] + result.stderr[-2000:]
