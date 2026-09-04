"""2.11 Symbol-aware chunking (PLAN V17).

Python via stdlib ast. js/ts via tree_sitter when installed, else
chunk_strategy='text_fallback' (never silent). Feature-flagged:
CLM_SYMBOL_CHUNK=0 default — does not replace the live text chunker.
Additive rag_chunks columns are declared here; apply_columns() is isolated-only.
"""
from __future__ import annotations

import ast
import os
import sqlite3
from dataclasses import asdict, dataclass
from typing import Iterable

CHUNK_STRATEGY_AST = "ast"
CHUNK_STRATEGY_TREE_SITTER = "tree_sitter"
CHUNK_STRATEGY_FALLBACK = "text_fallback"

RAG_CHUNK_SYMBOL_COLUMNS = {
    "symbol_name": "TEXT",
    "symbol_kind": "TEXT",
    "symbol_qualname": "TEXT",
    "chunk_strategy": "TEXT",
}


@dataclass(frozen=True)
class SymbolChunk:
    text: str
    symbol_name: str | None
    symbol_kind: str | None
    symbol_qualname: str | None
    chunk_strategy: str
    line_start: int
    line_end: int

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def symbol_chunk_enabled() -> bool:
    return os.environ.get("CLM_SYMBOL_CHUNK", "0").strip() == "1"


def apply_columns(conn: sqlite3.Connection) -> None:
    existing = {str(row[1]) for row in conn.execute('PRAGMA table_info("rag_chunks")')}
    for column, definition in RAG_CHUNK_SYMBOL_COLUMNS.items():
        if column not in existing:
            conn.execute(f'ALTER TABLE "rag_chunks" ADD COLUMN "{column}" {definition}')


def _lines_of(src: str, start: int, end: int) -> str:
    lines = src.splitlines()
    return "\n".join(lines[max(0, start - 1):max(start, end)])


def chunk_python(src: str, *, module: str = "mod") -> list[SymbolChunk]:
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return [_fallback_chunk(src)]
    out: list[SymbolChunk] = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            kind = "class" if isinstance(node, ast.ClassDef) else "function"
            start = int(getattr(node, "lineno", 1) or 1)
            end = int(getattr(node, "end_lineno", start) or start)
            out.append(SymbolChunk(
                text=_lines_of(src, start, end),
                symbol_name=node.name,
                symbol_kind=kind,
                symbol_qualname=f"{module}.{node.name}",
                chunk_strategy=CHUNK_STRATEGY_AST,
                line_start=start,
                line_end=end,
            ))
            if isinstance(node, ast.ClassDef):
                for child in node.body:
                    if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        cstart = int(getattr(child, "lineno", start) or start)
                        cend = int(getattr(child, "end_lineno", cstart) or cstart)
                        out.append(SymbolChunk(
                            text=_lines_of(src, cstart, cend),
                            symbol_name=child.name,
                            symbol_kind="method",
                            symbol_qualname=f"{module}.{node.name}.{child.name}",
                            chunk_strategy=CHUNK_STRATEGY_AST,
                            line_start=cstart,
                            line_end=cend,
                        ))
    if not out:
        return [_module_chunk(src, module)]
    return out


def _module_chunk(src: str, module: str) -> SymbolChunk:
    n = max(1, src.count("\n") + (0 if src.endswith("\n") else 1))
    return SymbolChunk(
        text=src,
        symbol_name=module,
        symbol_kind="module",
        symbol_qualname=module,
        chunk_strategy=CHUNK_STRATEGY_AST,
        line_start=1,
        line_end=n,
    )


def _fallback_chunk(src: str) -> SymbolChunk:
    n = max(1, src.count("\n") + (0 if src.endswith("\n") else 1))
    return SymbolChunk(
        text=src,
        symbol_name=None,
        symbol_kind=None,
        symbol_qualname=None,
        chunk_strategy=CHUNK_STRATEGY_FALLBACK,
        line_start=1,
        line_end=n,
    )


def _chunk_tree_sitter(src: str, lang: str) -> list[SymbolChunk] | None:
    try:
        import tree_sitter  # type: ignore
    except Exception:
        return None
    try:
        language = None
        if lang in ("javascript", "js"):
            try:
                from tree_sitter_javascript import language as js_lang  # type: ignore
                language = tree_sitter.Language(js_lang())
            except Exception:
                return None
        elif lang in ("typescript", "ts", "tsx"):
            try:
                from tree_sitter_typescript import (
                    language_typescript as ts_lang,  # type: ignore
                )
                language = tree_sitter.Language(ts_lang())
            except Exception:
                return None
        else:
            return None
        parser = tree_sitter.Parser(language)
        tree = parser.parse(src.encode("utf-8"))
        if tree is None or tree.root_node is None:
            return None
        out: list[SymbolChunk] = []
        stack = [tree.root_node]
        while stack:
            node = stack.pop()
            kind = getattr(node, "type", "")
            if kind in ("function_declaration", "method_definition", "class_declaration"):
                name = None
                for child in getattr(node, "children", []) or []:
                    if getattr(child, "type", "") in ("identifier", "property_identifier", "type_identifier"):
                        name = src[child.start_byte:child.end_byte]
                        break
                start = int(node.start_point[0]) + 1
                end = int(node.end_point[0]) + 1
                skind = "class" if "class" in kind else "function"
                out.append(SymbolChunk(
                    text=_lines_of(src, start, end),
                    symbol_name=name,
                    symbol_kind=skind,
                    symbol_qualname=name,
                    chunk_strategy=CHUNK_STRATEGY_TREE_SITTER,
                    line_start=start,
                    line_end=end,
                ))
            stack.extend(list(getattr(node, "children", []) or []))
        return out or None
    except Exception:
        return None


def chunk_source(src: str, *, path: str = "", language: str | None = None) -> list[SymbolChunk]:
    ext = os.path.splitext(path)[1].lower()
    lang = (language or "").lower()
    module = os.path.splitext(os.path.basename(path or "mod.py"))[0] or "mod"
    if ext == ".py" or lang == "python":
        return chunk_python(src, module=module)
    if ext in (".js", ".jsx") or lang in ("javascript", "js"):
        return _chunk_tree_sitter(src, "javascript") or [_fallback_chunk(src)]
    if ext in (".ts", ".tsx") or lang in ("typescript", "ts", "tsx"):
        return _chunk_tree_sitter(src, "typescript") or [_fallback_chunk(src)]
    return [_fallback_chunk(src)]


def spans_cut_symbol(chunks: Iterable[SymbolChunk]) -> bool:
    """True when a function/class body is split across two chunks (acceptance)."""
    seen: dict[str, int] = {}
    for chunk in chunks:
        if not chunk.symbol_qualname or chunk.chunk_strategy == CHUNK_STRATEGY_FALLBACK:
            continue
        if chunk.symbol_kind in ("function", "class", "method"):
            seen[chunk.symbol_qualname] = seen.get(chunk.symbol_qualname, 0) + 1
    return any(count > 1 for count in seen.values())
