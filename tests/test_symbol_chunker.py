"""Isolated tests for 2.11 symbol-aware chunking."""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib import symbol_chunker as sc  # noqa: E402

SRC = '''
def alpha():
    return 1

class Widget:
    def render(self):
        return alpha()
'''


def test_flag_default_off(monkeypatch):
    monkeypatch.delenv("CLM_SYMBOL_CHUNK", raising=False)
    assert sc.symbol_chunk_enabled() is False


def test_python_ast_symbols_not_split():
    chunks = sc.chunk_python(SRC, module="mod")
    names = {c.symbol_qualname: c for c in chunks}
    assert "mod.alpha" in names
    assert "mod.Widget" in names
    assert "mod.Widget.render" in names
    assert all(c.chunk_strategy == sc.CHUNK_STRATEGY_AST for c in chunks)
    assert sc.spans_cut_symbol(chunks) is False
    assert "def alpha" in names["mod.alpha"].text


def test_syntax_error_is_text_fallback():
    chunks = sc.chunk_python("def broken(", module="mod")
    assert len(chunks) == 1
    assert chunks[0].chunk_strategy == sc.CHUNK_STRATEGY_FALLBACK


def test_js_without_tree_sitter_is_flagged_fallback():
    chunks = sc.chunk_source("function foo(){ return 1 }", path="a.js")
    assert chunks[0].chunk_strategy in (sc.CHUNK_STRATEGY_TREE_SITTER, sc.CHUNK_STRATEGY_FALLBACK)
    if chunks[0].chunk_strategy == sc.CHUNK_STRATEGY_FALLBACK:
        assert chunks[0].symbol_name is None


def test_apply_columns_isolated_only():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, chunk_text TEXT)")
    sc.apply_columns(conn)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(rag_chunks)")}
    assert {"symbol_name", "symbol_kind", "symbol_qualname", "chunk_strategy"} <= cols
    conn.close()
