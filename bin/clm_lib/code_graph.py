"""2.12 Code relation graph — static AST, no LLM (PLAN V17).

Tables code_symbol / code_edge are declared here. apply_schema(conn) is
isolated-only — never run against live librarian.db while P5 writes.
Flag CLM_CODE_GRAPH=0 default.
"""
from __future__ import annotations

import ast
import hashlib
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
    source_sha256 TEXT NOT NULL DEFAULT '',
    UNIQUE(qualname, file_path)
);
CREATE TABLE IF NOT EXISTS code_edge(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_qualname TEXT NOT NULL,
    target_qualname TEXT NOT NULL,
    kind TEXT NOT NULL,
    file_path TEXT NOT NULL,
    line_start INTEGER NOT NULL DEFAULT 0,
    resolution TEXT NOT NULL DEFAULT 'static',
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
    source_sha256: str = ""

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class CodeEdge:
    source_qualname: str
    target_qualname: str
    kind: str
    file_path: str
    line_start: int = 0
    resolution: str = "static"

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def code_graph_enabled() -> bool:
    return os.environ.get("CLM_CODE_GRAPH", "0").strip() == "1"


def apply_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(CODE_GRAPH_SQL)


def extract_python(src: str, *, file_path: str, module: str | None = None) -> tuple[list[CodeSymbol], list[CodeEdge]]:
    """Conservative lexical graph: unresolved/dynamic dispatch is explicitly unknown."""
    mod = module or os.path.splitext(os.path.basename(file_path or "mod.py"))[0] or "mod"
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return [], []
    digest = hashlib.sha256(src.encode("utf-8")).hexdigest()
    symbols: list[CodeSymbol] = []
    edges: list[CodeEdge] = []
    bindings: dict[str, dict[str, str | None]] = {}
    parents: dict[str, str | None] = {mod: None}
    node_scopes: dict[int, str] = {}
    scope_kinds: dict[str, str] = {mod: "module"}

    def scan(body, scope: str) -> None:
        names = bindings.setdefault(scope, {})
        for node in body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                qual = f"{scope}.{node.name}"
                # Multiple definitions of a name cannot be resolved statically.
                names[node.name] = qual if node.name not in names else None
                node_scopes[id(node)] = qual
                kind = "class" if isinstance(node, ast.ClassDef) else ("method" if scope_kinds[scope] == "class" else "function")
                scope_kinds[qual] = kind
                parents[qual] = scope
                start = min([int(node.lineno)] + [int(d.lineno) for d in node.decorator_list])
                symbols.append(CodeSymbol(node.name, kind, qual, file_path, start, int(node.end_lineno or node.lineno), digest))
                edges.append(CodeEdge(scope, qual, "defines", file_path, start))
                scan(node.body, qual)
                if not isinstance(node, ast.ClassDef):
                    args = node.args
                    for arg in [*args.posonlyargs, *args.args, *args.kwonlyargs,
                                *([args.vararg] if args.vararg else []), *([args.kwarg] if args.kwarg else [])]:
                        bindings[qual][arg.arg] = None
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                for alias in node.names:
                    target = alias.name if isinstance(node, ast.Import) else "." * node.level + (node.module or "") + "." + alias.name
                    local = alias.asname or (alias.name.split(".")[0] if isinstance(node, ast.Import) else alias.name)
                    resolved = target if alias.asname or isinstance(node, ast.ImportFrom) else alias.name.split(".")[0]
                    names[local] = resolved if local not in names and local != "*" else None
                    edges.append(CodeEdge(scope, target, "imports", file_path, node.lineno))
            else:
                # Bindings inside control flow may never execute; do not invent certainty.
                for child in ast.walk(node):
                    if isinstance(child, ast.Name) and isinstance(child.ctx, (ast.Store, ast.Del)):
                        names[child.id] = None
                    elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                        names[child.name] = None
                    elif isinstance(child, (ast.Global, ast.Nonlocal)):
                        for name in child.names:
                            names[name] = None
    scan(tree.body, mod)

    def resolve(scope: str, name: str) -> str | None:
        current: str | None = scope
        while current is not None:
            if name in bindings.get(current, {}):
                return bindings[current][name]
            parent = parents.get(current)
            # Function lookup does not resolve bare names through a class namespace.
            if parent is not None and scope_kinds.get(parent) == "class":
                parent = parents.get(parent)
            current = parent
        return None

    class Walk(ast.NodeVisitor):
        def __init__(self):
            self.current = mod
        def enter(self, node):
            previous = self.current
            self.current = node_scopes.get(id(node), previous)
            for child in node.body:
                self.visit(child)
            self.current = previous
        def visit_FunctionDef(self, node):
            self.enter(node)
        def visit_AsyncFunctionDef(self, node):
            self.enter(node)
        def visit_ClassDef(self, node):
            self.enter(node)
        def visit_Call(self, node):
            name = node.func.id if isinstance(node.func, ast.Name) else None
            target = resolve(self.current, name) if name else None
            expression = ast.unparse(node.func)
            edges.append(CodeEdge(self.current, target or f"unknown:{expression}", "calls",
                                  file_path, int(node.lineno), "static" if target else "unknown"))
            self.generic_visit(node)
        def visit_Name(self, node):
            if isinstance(node.ctx, ast.Load):
                target = resolve(self.current, node.id)
                if target:
                    edges.append(CodeEdge(self.current, target, "references", file_path, node.lineno))
    Walk().visit(tree)
    return symbols, edges

def _call_name(func: ast.AST) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return None  # Object dispatch cannot be resolved by attribute name alone.
    return None


def persist(conn: sqlite3.Connection, symbols: Iterable[CodeSymbol], edges: Iterable[CodeEdge]) -> dict[str, int]:
    if "source_sha256" not in {r[1] for r in conn.execute("PRAGMA table_info(code_symbol)")} or "resolution" not in {r[1] for r in conn.execute("PRAGMA table_info(code_edge)")}:
        raise RuntimeError("CODE_GRAPH_SCHEMA_REQUIRED: prepare upgraded schema on clone before enabling")
    n_sym = n_edge = 0
    for sym in symbols:
        cursor = conn.execute(
            "INSERT OR IGNORE INTO code_symbol(name,kind,qualname,file_path,line_start,line_end,source_sha256) "
            "VALUES(?,?,?,?,?,?,?)",
            (sym.name, sym.kind, sym.qualname, sym.file_path, sym.line_start, sym.line_end, sym.source_sha256),
        )
        n_sym += cursor.rowcount
    for edge in edges:
        if edge.kind not in EDGE_KINDS:
            continue
        cursor = conn.execute(
            "INSERT OR IGNORE INTO code_edge(source_qualname,target_qualname,kind,file_path,line_start,resolution) "
            "VALUES(?,?,?,?,?,?)",
            (edge.source_qualname, edge.target_qualname, edge.kind, edge.file_path, edge.line_start, edge.resolution),
        )
        n_edge += cursor.rowcount
    return {"symbols": n_sym, "edges": n_edge}


def retrieve_symbol_context(conn: sqlite3.Connection, qualname: str) -> dict[str, Any]:
    """def-chunk + callers + callees + import path + file:line_start-line_end."""
    row = conn.execute(
        "SELECT name,kind,qualname,file_path,line_start,line_end,source_sha256 "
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
            "location": loc, "source_sha256": row[6],
        },
        "definition": {"qualname": qn, "location": loc, "source_sha256": row[6]},
        "callers": callers,
        "callees": callees,
        "imports": imports,
    }
