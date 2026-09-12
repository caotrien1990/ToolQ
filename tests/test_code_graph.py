"""Isolated tests for 2.12 static code graph (no LLM, no live DB)."""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib import code_graph as cg  # noqa: E402

SRC = '''
import os
from pathlib import Path

def alpha():
    return beta()

def beta():
    return 1
'''


def test_flag_default_off(monkeypatch):
    monkeypatch.delenv("CLM_CODE_GRAPH", raising=False)
    assert cg.code_graph_enabled() is False


def test_extract_and_retrieve_context():
    symbols, edges = cg.extract_python(SRC, file_path="mod.py", module="mod")
    kinds = {e.kind for e in edges}
    assert {"imports", "calls", "defines"} <= kinds
    assert any(e.kind == "references" and e.target_qualname == "mod.beta" for e in edges)
    conn = sqlite3.connect(":memory:")
    cg.apply_schema(conn)
    cg.persist(conn, symbols, edges)
    ctx = cg.retrieve_symbol_context(conn, "mod.alpha")
    assert ctx["ok"] is True
    assert ctx["definition"]["location"].startswith("mod.py:")
    assert "mod.beta" in ctx["callees"]
    assert "mod.alpha" in cg.retrieve_symbol_context(conn, "mod.beta")["callers"]
    conn.close()


def test_syntax_error_empty():
    symbols, edges = cg.extract_python("def (", file_path="x.py")
    assert symbols == []
    assert edges == []


CLASS_SRC = '''
def alpha():
    return 1

class Widget:
    def render(self):
        return alpha()
'''


def test_class_method_calls_use_qualified_caller():
    symbols, edges = cg.extract_python(CLASS_SRC, file_path="mod.py", module="mod")
    kinds = {s.kind for s in symbols}
    assert "class" in kinds and "method" in kinds
    calls = [e for e in edges if e.kind == "calls"]
    assert any(
        e.source_qualname == "mod.Widget.render" and e.target_qualname == "mod.alpha"
        for e in calls
    )
    conn = sqlite3.connect(":memory:")
    cg.apply_schema(conn)
    cg.persist(conn, symbols, edges)
    ctx = cg.retrieve_symbol_context(conn, "mod.Widget.render")
    assert ctx["ok"] is True
    assert "mod.alpha" in ctx["callees"]
    conn.close()
