# pyright: reportArgumentType=false
"""Shared quoting preserves introspection names and strict API admission."""
import ast
import subprocess
import sys
import sqlite3
from pathlib import Path

import pytest

from clm_lib.sql_identifiers import quote_ident, quote_ident_strict

MODULES = ["clm_devine_rollback_harness","clm_distill_rag_coverage","clm_qwen_harness_foundation","clm_qwen_phase0_backup","clm_qwen_schema_migration","clm_qwen_verify_gate","clm_qwen_verify_runner","clm_toolq_schema_inventory"]
ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("name", ["raw_turns", "_index2", "select", "has space", 'a"b',
                                   "tiếng Việt", "x; DROP TABLE sentinel;--", ""])
def test_introspected_identifier_is_one_sqlite_name(name):
    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE sentinel(id INTEGER)")
        conn.execute(f"CREATE TABLE {quote_ident(name)}(value TEXT)")
        conn.execute(f"INSERT INTO {quote_ident(name)} VALUES(?)", ("bound-value",))
        assert conn.execute(f"SELECT value FROM {quote_ident(name)}").fetchone() == ("bound-value",)
        assert conn.execute("SELECT count(*) FROM sentinel").fetchone() == (0,)


@pytest.mark.parametrize("name", ["", "x\n", "a b", 'a"b', "a.b", "x;DROP TABLE t", "tiếng", None, "x\x00y"])
def test_strict_rejects_non_ascii_identifier_contract(name):
    with pytest.raises(ValueError):
        quote_ident_strict(name)


@pytest.mark.parametrize("name", ["raw_turns", "_index2", "A0", "select"])
def test_strict_names_share_quoting(name):
    assert quote_ident_strict(name) == quote_ident(name)


def test_nul_cannot_reach_sqlite():
    with pytest.raises(ValueError):
        quote_ident("x\x00y")


@pytest.mark.parametrize("module", MODULES)
def test_tooling_uses_shared_helper(module):
    # Some legacy scripts wrap stdout during import; isolate that CLI side effect.
    result = subprocess.run(
        [sys.executable, "-c",
         "import importlib; from clm_lib.sql_identifiers import quote_ident; "
         "assert importlib.import_module(" + repr(module) + ").quote_ident is quote_ident"],
        cwd=ROOT / "bin", capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_api_alias_remains_strict_without_importing_live_runtime():
    source = ROOT / "bin/clm_librarian_api.py"
    tree = ast.parse(source.read_text(encoding="utf-8-sig"))
    imports = [node for node in tree.body if isinstance(node, ast.ImportFrom)
               and node.module == "clm_lib.sql_identifiers"]
    ns = {}
    exec(compile(ast.Module(body=imports, type_ignores=[]), str(source), "exec"), ns)
    assert ns["quote_ident"] is quote_ident_strict
