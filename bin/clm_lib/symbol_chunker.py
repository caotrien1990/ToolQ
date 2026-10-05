"""2.11 Symbol-aware chunking (PLAN V17).

Python via stdlib ast. js/ts via tree_sitter when installed, else
chunk_strategy='text_fallback' (never silent). Feature-flagged:
CLM_SYMBOL_CHUNK=0 default — does not replace the live text chunker.
Additive rag_chunks columns are declared here; apply_columns() is isolated-only.
"""
from __future__ import annotations

import ast
import hashlib
import os
import sqlite3
from dataclasses import asdict, dataclass, replace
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
    source_path: str = ""
    source_sha256: str = ""
    fallback_reason: str | None = None

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def symbol_chunk_enabled() -> bool:
    return os.environ.get("CLM_SYMBOL_CHUNK", "0").strip() == "1"


def apply_columns(conn: sqlite3.Connection) -> None:
    from clm_lib.sql_identifiers import quote_ident
    existing = {str(row[1]) for row in conn.execute('PRAGMA table_info("rag_chunks")')}
    for column, definition in RAG_CHUNK_SYMBOL_COLUMNS.items():
        if column not in existing:
            conn.execute(f'ALTER TABLE "rag_chunks" ADD COLUMN {quote_ident(column)} {definition}')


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
            start = min([int(node.lineno)] + [int(d.lineno) for d in node.decorator_list])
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
                        cstart = min([int(child.lineno)] + [int(d.lineno) for d in child.decorator_list])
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
    # Retain imports, constants and module statements outside top-level symbols.
    covered = set()
    for chunk in out:
        covered.update(range(chunk.line_start, chunk.line_end + 1))
    lines = src.splitlines()
    start = None
    for number in range(1, len(lines) + 2):
        if number <= len(lines) and number not in covered:
            if start is None:
                start = number
        elif start is not None:
            text = _lines_of(src, start, number - 1)
            if text.strip():
                out.append(SymbolChunk(text, module, "module", f"{module}:lines:{start}",
                                       CHUNK_STRATEGY_AST, start, number - 1))
            start = None
    return sorted(out, key=lambda chunk: (chunk.line_start, -chunk.line_end))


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
                if lang == "tsx":
                    from tree_sitter_typescript import language_tsx  # type: ignore
                    language = tree_sitter.Language(language_tsx())
                else:
                    language = tree_sitter.Language(ts_lang())
            except Exception:
                return None
        else:
            return None
        parser = tree_sitter.Parser(language)
        encoded = src.encode("utf-8")
        tree = parser.parse(encoded)
        if tree is None or tree.root_node is None or tree.root_node.has_error:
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
                        name = encoded[child.start_byte:child.end_byte].decode("utf-8")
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
        return sorted(out, key=lambda chunk: (chunk.line_start, -chunk.line_end)) or None
    except Exception:
        return None


def _chunk_source(src: str, *, path: str = "", language: str | None = None) -> list[SymbolChunk]:
    ext = os.path.splitext(path)[1].lower()
    lang = (language or "").lower()
    module = os.path.splitext(os.path.basename(path or "mod.py"))[0] or "mod"
    if ext == ".py" or lang == "python":
        return chunk_python(src, module=module)
    if ext in (".js", ".jsx") or lang in ("javascript", "js"):
        return _chunk_tree_sitter(src, "javascript") or [_fallback_chunk(src)]
    if ext in (".ts", ".tsx") or lang in ("typescript", "ts", "tsx"):
        return _chunk_tree_sitter(src, "tsx" if ext == ".tsx" or lang == "tsx" else "typescript") or [_fallback_chunk(src)]
    return [_fallback_chunk(src)]


def chunk_source(src: str, *, path: str = "", language: str | None = None,
                 allow_fallback: bool = True) -> list[SymbolChunk]:
    """Attach exact source provenance; callers may reject unsupported/fallback parsers."""
    chunks = _chunk_source(src, path=path, language=language)
    digest = hashlib.sha256(src.encode("utf-8")).hexdigest()
    result = []
    for chunk in chunks:
        fallback = chunk.chunk_strategy == CHUNK_STRATEGY_FALLBACK
        reason = "unsupported_or_invalid_source_or_parser_unavailable" if fallback else None
        if fallback and not allow_fallback:
            raise ValueError(f"SYMBOL_PARSER_UNAVAILABLE:{path}:{reason}")
        result.append(replace(chunk, source_path=path, source_sha256=digest, fallback_reason=reason))
    return result


def spans_cut_symbol(chunks: Iterable[SymbolChunk]) -> bool:
    """True when a function/class body is split across two chunks (acceptance)."""
    seen: dict[str, int] = {}
    for chunk in chunks:
        if not chunk.symbol_qualname or chunk.chunk_strategy == CHUNK_STRATEGY_FALLBACK:
            continue
        if chunk.symbol_kind in ("function", "class", "method"):
            identity = f"{chunk.symbol_qualname}:{chunk.line_start}:{chunk.line_end}"
            seen[identity] = seen.get(identity, 0) + 1
    return any(count > 1 for count in seen.values())
