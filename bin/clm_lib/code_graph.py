"""2.12 Code relation graph — static AST, no LLM (PLAN V17).

Tables code_symbol / code_edge are declared here. apply_schema(conn) is
isolated-only — never run against live librarian.db while P5 writes.
Flag CLM_CODE_GRAPH=0 default.
"""
from __future__ import annotations

import ast
import os
import sqlite3
from dataclasses import asdict, dataclass
from typing import Any, Iterable

EDGE_KINDS = ("imports", "calls", "defines", "references")

CODE_GRAPH_SQL = """
CREATE TABLE IF NOT EXISTS code_symbol(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    qualname TEXT NOT NULL,
    file_path TEXT NOT NULL,
    line_start INTEGER NOT NULL,
    line_end INTEGER NOT NULL,
    UNIQUE(qualname, file_path)
);
CREATE TABLE IF NOT EXISTS code_edge(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_qualname TEXT NOT NULL,
    target_qualname TEXT NOT NULL,
    kind TEXT NOT NULL,
    file_path TEXT NOT NULL,
    line_start INTEGER NOT NULL DEFAULT 0,
    UNIQUE(source_qualname, target_qualname, kind, file_path)
);
CREATE INDEX IF NOT EXISTS idx_code_symbol_name ON code_symbol(name);
CREATE INDEX IF NOT EXISTS idx_code_edge_src ON code_edge(source_qualname, kind);
CREATE INDEX IF NOT EXISTS idx_code_edge_tgt ON code_edge(target_qualname, kind);
"""


@dataclass(frozen=True)
class CodeSymbol:
    name: str
    kind: str
    qualname: str
    file_path: str
    line_start: int
    line_end: int

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class CodeEdge:
    source_qualname: str
    target_qualname: str
    kind: str
    file_path: str
    line_start: int = 0

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def code_graph_enabled() -> bool:
    return os.environ.get("CLM_CODE_GRAPH", "0").strip() == "1"


def apply_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(CODE_GRAPH_SQL)


def extract_python(src: str, *, file_path: str, module: str | None = None) -> tuple[list[CodeSymbol], list[CodeEdge]]:
    mod = module or os.path.splitext(os.path.basename(file_path or "mod.py"))[0] or "mod"
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return [], []
    symbols: list[CodeSymbol] = []
    edges: list[CodeEdge] = []
    defined: dict[str, str] = {}

    def add_sym(name: str, kind: str, node: ast.AST, qual: str) -> None:
        start = int(getattr(node, "lineno", 1) or 1)
        end = int(getattr(node, "end_lineno", start) or start)
        symbols.append(CodeSymbol(name, kind, qual, file_path, start, end))
        defined[name] = qual
        defined[qual] = qual
        edges.append(CodeEdge(mod, qual, "defines", file_path, start))

    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                tgt = alias.name.split(".", 1)[0]
                edges.append(CodeEdge(mod, tgt, "imports", file_path, int(node.lineno or 1)))
        elif isinstance(node, ast.ImportFrom):
            tgt = (node.module or ".").split(".", 1)[0]
            edges.append(CodeEdge(mod, tgt, "imports", file_path, int(node.lineno or 1)))
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            add_sym(node.name, "function", node, f"{mod}.{node.name}")
        elif isinstance(node, ast.ClassDef):
            add_sym(node.name, "class", node, f"{mod}.{node.name}")
            for child in node.body:
                if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    add_sym(child.name, "method", child, f"{mod}.{node.name}.{child.name}")

    class _Walk(ast.NodeVisitor):
        def __init__(self) -> None:
            self.current = mod
            self.cls = ""

        def _enter_fn(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            prev = self.current
            if self.cls:
                qual = f"{self.cls}.{node.name}"
                self.current = defined.get(qual, qual)
            else:
                self.current = defined.get(node.name, f"{mod}.{node.name}")
            self.generic_visit(node)
            self.current = prev

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            prev = self.current
            prev_cls = self.cls
            self.cls = defined.get(node.name, f"{mod}.{node.name}")
            self.current = self.cls
            self.generic_visit(node)
            self.current = prev
            self.cls = prev_cls

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self._enter_fn(node)

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self._enter_fn(node)

        def visit_Call(self, node: ast.Call) -> None:
            name = _call_name(node.func)
            if name:
                tgt = defined.get(name, name)
                edges.append(CodeEdge(
                    self.current, tgt, "calls", file_path, int(getattr(node, "lineno", 0) or 0),
                ))
            self.generic_visit(node)

        def visit_Name(self, node: ast.Name) -> None:
            if isinstance(node.ctx, ast.Load) and node.id in defined:
                edges.append(CodeEdge(
                    self.current, defined[node.id], "references", file_path,
                    int(getattr(node, "lineno", 0) or 0),
                ))
            self.generic_visit(node)

    _Walk().visit(tree)
    return symbols, edges


def _call_name(func: ast.AST) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def persist(conn: sqlite3.Connection, symbols: Iterable[CodeSymbol], edges: Iterable[CodeEdge]) -> dict[str, int]:
    n_sym = n_edge = 0
    for sym in symbols:
        conn.execute(
            "INSERT OR IGNORE INTO code_symbol(name,kind,qualname,file_path,line_start,line_end) "
            "VALUES(?,?,?,?,?,?)",
            (sym.name, sym.kind, sym.qualname, sym.file_path, sym.line_start, sym.line_end),
        )
        n_sym += 1
    for edge in edges:
        if edge.kind not in EDGE_KINDS:
            continue
        conn.execute(
            "INSERT OR IGNORE INTO code_edge(source_qualname,target_qualname,kind,file_path,line_start) "
            "VALUES(?,?,?,?,?)",
            (edge.source_qualname, edge.target_qualname, edge.kind, edge.file_path, edge.line_start),
        )
        n_edge += 1
    return {"symbols": n_sym, "edges": n_edge}


def retrieve_symbol_context(conn: sqlite3.Connection, qualname: str) -> dict[str, Any]:
    """def-chunk + callers + callees + import path + file:line_start-line_end."""
    row = conn.execute(
        "SELECT name,kind,qualname,file_path,line_start,line_end "
        "FROM code_symbol WHERE qualname=? OR name=? ORDER BY id LIMIT 1",
        (qualname, qualname),
    ).fetchone()
    if row is None:
        return {"ok": False, "reason": "symbol_not_found", "qualname": qualname}
    qn = str(row[2])
    callers = [
        str(r[0]) for r in conn.execute(
            "SELECT DISTINCT source_qualname FROM code_edge WHERE target_qualname=? AND kind='calls'",
            (qn,),
        )
    ]
    callees = [
        str(r[0]) for r in conn.execute(
            "SELECT DISTINCT target_qualname FROM code_edge WHERE source_qualname=? AND kind='calls'",
            (qn,),
        )
    ]
    imports = [
        str(r[0]) for r in conn.execute(
            "SELECT DISTINCT target_qualname FROM code_edge WHERE source_qualname=? AND kind='imports'",
            (str(row[3]).rsplit(".", 1)[0] if False else os.path.splitext(os.path.basename(str(row[3])))[0],),
        )
    ]
    loc = f"{row[3]}:{row[4]}-{row[5]}"
    return {
        "ok": True,
        "symbol": {
            "name": row[0], "kind": row[1], "qualname": qn,
            "file_path": row[3], "line_start": row[4], "line_end": row[5],
            "location": loc,
        },
        "definition": {"qualname": qn, "location": loc},
        "callers": callers,
        "callees": callees,
        "imports": imports,
    }
