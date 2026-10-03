"""clm_lib.anchor — JIT symbol anchoring for code-bearing distilled points (CD-P2).

Purpose
-------
ToolA owns the structural code graph (``cbm.graph/v1`` DTO). ToolQ owns semantic
memory. This module is the PURE-projection bridge that lets a distilled point
carry a *symbol anchor* (``qualified_name``) + *provenance* identifying WHICH
graph symbol the point's source line range falls inside. No AST is rebuilt here;
the only input is the already-frozen DTO symbol list consumed via
``clm_lib.graph_adapter``.

Design contract
---------------
Feature-gated OFF by default behind ``CODE_MEMORY_GRAPH_ANCHOR`` (default 0).
When OFF:

  * ``anchor_enabled()`` returns False.
  * ``resolve_anchor_for_point`` is a strict no-op returning ``(None, "flag_off")``.
  * No DB writes, no DTO loads, no imports of graph_adapter. The distill
    INSERT path stays byte-identical to P1a.

When ON (and ``CODE_MEMORY_GRAPH_ENABLED=1`` so the graph_adapter is allowed to
consume a DTO), the caller may pass an already-loaded DTO (or its projected
symbol list) and ``anchor_point_to_symbol`` will resolve the smallest enclosing
symbol whose ``file`` matches the point's ``source_path`` and whose
``[line_start, line_end]`` range CONTAINS the point's line.

Anchor resolution algorithm
---------------------------
1. Normalise the point's ``source_path`` (strip, lower, collapse separators) and
   each symbol's ``file``. Match on exact path OR trailing-segment equality
   (``mod/a.py`` matches ``src/mod/a.py`` but not ``mod/a_test.py``).
2. Consider only symbols whose ``line_start <= line <= line_end``. Tolerate
   off-by-one at the boundary: a symbol whose ``line_start`` equals the line is
   a hit; a symbol whose ``line_end`` equals the line is also a hit (inclusive
   both ends).
3. Among hits, pick the SMALLEST enclosing symbol — measured by
   ``(line_end - line_start)``. Ties broken by kind specificity:
   ``method > function > class > module > other``. Ties beyond that are broken
   by lexicographic ``qualified_name`` for determinism.
4. Return ``(qualified_name, "ok")`` on hit, else ``(None, reason)`` where
   reason is one of the stable strings documented below. NEVER raises.

Indexed batch form
------------------
``anchor_point_to_symbol`` re-scans + re-normalises every symbol for each
call (O(symbols) per point). For a batch of points against ONE frozen DTO
the matching rule is applied ONCE structurally: ``build_symbol_index``
groups the symbols by normalised file (dict normalised_path -> [symbols],
input order preserved) and ``anchor_resolver(dto_symbols)`` returns a
callable ``(point_source_path, point_line) -> (qualified_name|None, reason)``
that reuses that index. Both route through the SINGLE matcher
``_resolve_in_index`` so the batch path and the per-call path can never
drift apart.

Stable reason strings (contract — callers may pattern-match):
  ``"ok"``                     — anchor resolved
  ``"flag_off"``               — CODE_MEMORY_GRAPH_ANCHOR=0
  ``"no_input"``               — missing/empty source_path or non-positive line
  ``"no_symbols"``             — dto_symbols empty / None
  ``"no_matching_file"``       — no symbol file matches source_path
  ``"no_symbol_contains_line"``— file matched but no symbol's range contains line

Provenance
----------
``build_provenance(dto)`` produces a compact string of the form
``"<dto_version>|<index_tool>|<commit_or_mtime>"`` (e.g.
``"cbm.graph/v1|cbm_index|1723315200000"``). It is purely descriptive — the
structured fields stay in the DTO itself. Empty/missing pieces degrade to empty
segments so the format stays parseable.
"""
from __future__ import annotations

import os
from typing import Any, Callable, Iterable

DTO_VERSION = "cbm.graph/v1"

# Kind specificity: higher = more specific. Used as a tiebreaker when two
# symbols cover the SAME line range — prefer the most specific kind.
_KIND_SPECIFICITY = {
    "method": 5,
    "function": 4,
    "class": 3,
    "module": 2,
    "file": 2,
}


def anchor_enabled() -> bool:
    """CODE_MEMORY_GRAPH_ANCHOR=0 (default OFF). Lazy-read so tests can toggle."""
    return os.environ.get("CODE_MEMORY_GRAPH_ANCHOR", "0").strip().lower() in (
        "1", "true", "on", "yes",
    )


def _normalise_path(p: str) -> str:
    """Lexical-only path normalisation for file matching. Collapses separators,
    strips leading ``./``, lowercases. No filesystem resolution (no symlinks)."""
    if not p:
        return ""
    s = str(p).replace("\\", "/").strip().lower()
    while "//" in s:
        s = s.replace("//", "/")
    while s.startswith("./"):
        s = s[2:]
    return s.rstrip("/")


def _path_matches(symbol_file: str, point_path: str) -> bool:
    """True when the symbol's ``file`` and the point's ``source_path`` refer to
    the same file. Exact normalised equality wins; otherwise trailing-segment
    equality is accepted (``src/mod/a.py`` == ``mod/a.py``)."""
    sf = _normalise_path(symbol_file)
    pp = _normalise_path(point_path)
    if not sf or not pp:
        return False
    if sf == pp:
        return True
    # Trailing-segment equality: point path may be a short repo-relative form
    # while the symbol carries a longer absolute/normalised form, or vice versa.
    if sf.endswith("/" + pp):
        return True
    if pp.endswith("/" + sf):
        return True
    return False


def _symbol_sort_key(sym: dict) -> tuple:
    """Sort key for choosing among candidate symbols. Lower tuple wins:
    smallest line-span first, then most-specific kind, then qualified_name."""
    try:
        ls = int(sym.get("line_start", 0) or 0)
    except (TypeError, ValueError, OverflowError):
        ls = 0
    try:
        le = int(sym.get("line_end", 0) or 0)
    except (TypeError, ValueError, OverflowError):
        le = 0
    span = max(0, le - ls)
    kind = str(sym.get("kind", "") or "").lower()
    specificity = -_KIND_SPECIFICITY.get(kind, 0)
    qname = str(sym.get("qualified_name") or sym.get("anchor") or "").strip()
    return (span, specificity, qname)


def build_symbol_index(dto_symbols: Iterable[dict] | None) -> dict[str, list[dict]]:
    """Group DTO symbols by normalised ``file`` for O(1)-per-point batch lookup.

    Parameters:
        dto_symbols: an iterable of symbol dicts (the raw DTO ``symbols`` list
            or the graph_adapter's projected form). Consumed ONCE.

    Returns:
        ``{normalised_file: [symbol, ...]}`` with each bucket preserving the
        input order. Only ``dict`` entries are indexed; a missing/empty/invalid
        container yields ``{}``. Never raises.
    """
    by_file: dict[str, list[dict]] = {}
    if dto_symbols is None or isinstance(dto_symbols, (str, bytes, dict)):
        return by_file
    try:
        symbols = list(dto_symbols)
    except Exception:
        return by_file
    for sym in symbols:
        if not isinstance(sym, dict):
            continue
        nf = _normalise_path(sym.get("file") or "")
        by_file.setdefault(nf, []).append(sym)
    return by_file


def _resolve_in_index(
    path: str,
    line: int,
    by_file: dict[str, list[dict]],
    has_symbols: bool,
) -> tuple[str | None, str]:
    """The SINGLE anchor-matching rule, shared by the per-call and batch paths.

    ``path``/``line`` are assumed already coerced by the caller (non-empty
    normalised path, positive int line). ``by_file`` is a
    ``build_symbol_index`` result; ``has_symbols`` records whether the source
    DTO had ANY symbols (so an all-non-dict DTO reports ``no_matching_file``
    rather than ``no_symbols``). Never raises.
    """
    if not has_symbols:
        return None, "no_symbols"
    # File filter — exact normalised-path bucket wins outright; otherwise a
    # trailing-segment match, which must resolve to ONE distinct file.
    exact = by_file.get(path)
    if exact:
        file_matched = exact
    else:
        matched_keys = [
            k for k in by_file
            if k and (k.endswith("/" + path) or path.endswith("/" + k))
        ]
        # A basename shared by multiple DTO files is not a unique source.
        if len(matched_keys) > 1:
            return None, "no_matching_file"
        if not matched_keys:
            return None, "no_matching_file"
        file_matched = by_file[matched_keys[0]]
    if not file_matched:
        return None, "no_matching_file"

    # Line containment — inclusive both ends (off-by-one tolerant).
    containing: list[dict] = []
    for sym in file_matched:
        # Coerce line bounds; a symbol whose bounds cannot be coerced to a
        # finite int (bad type, non-numeric, inf/nan -> OverflowError) is
        # degenerate and can never contain a line — skip it entirely.
        try:
            ls = int(sym.get("line_start", 0) or 0)
        except (TypeError, ValueError, OverflowError):
            continue
        try:
            le = int(sym.get("line_end", 0) or 0)
        except (TypeError, ValueError, OverflowError):
            continue
        # A degenerate symbol (line_end < line_start) cannot contain anything.
        qname = sym.get("qualified_name") or sym.get("anchor")
        if ls <= 0 or le < ls or not isinstance(qname, str) or not qname.strip():
            continue
        if ls <= line <= le:
            containing.append(sym)
    if not containing:
        return None, "no_symbol_contains_line"

    # Smallest enclosing symbol wins; ties broken by kind specificity then name.
    containing.sort(key=_symbol_sort_key)
    best = containing[0]
    qname = str(best.get("qualified_name") or best.get("anchor") or "").strip()
    if not qname:
        # Defensive: a "symbol" with no qualified_name is not anchorable.
        return None, "no_symbol_contains_line"
    return qname, "ok"


def anchor_point_to_symbol(
    point_source_path: str | None,
    point_line: int | None,
    dto_symbols: Iterable[dict] | None,
) -> tuple[str | None, str]:
    """Resolve the symbol that owns a point's source line.

    Parameters:
        point_source_path: the distilled point's ``source_path`` (may be None).
        point_line: the line number within that file (1-based; ``<=0`` treated
            as missing).
        dto_symbols: an iterable of symbol dicts in the DTO shape
            (``name/kind/file/line_start/line_end/qualified_name``). Both the
            raw DTO ``symbols`` list and the graph_adapter's projected
            ``symbols`` list (which renames ``qualified_name`` -> ``anchor``)
            are accepted; this function reads ``qualified_name`` first and
            falls back to ``anchor`` for the projected form.

    Returns:
        ``(qualified_name_or_None, reason)``. NEVER raises.
    """
    try:
        path = _normalise_path(point_source_path or "")
        line = int(point_line) if point_line is not None else 0
    except (TypeError, ValueError, OverflowError):
        return None, "no_input"
    if not path or line <= 0:
        return None, "no_input"
    if dto_symbols is None or isinstance(dto_symbols, (str, bytes, dict)):
        return None, "no_symbols"
    # Consume an iterator once; an incomplete snapshot must never stamp an anchor.
    try:
        symbols = list(dto_symbols)
    except Exception:
        return None, "no_symbols"
    by_file = build_symbol_index(symbols)
    return _resolve_in_index(path, line, by_file, bool(symbols))


def anchor_resolver(
    dto_symbols: Iterable[dict] | None,
) -> Callable[[str | None, int | None], tuple[str | None, str]]:
    """Build a reusable ``(point_source_path, point_line) -> (qname|None, reason)``
    resolver over ONE frozen DTO, indexing the symbols a single time.

    Use this for a batch of points against the same DTO (e.g. the backfill):
    the O(symbols) index build happens once here, and each call is a dict
    lookup plus a scan of only the matching file's symbols. The returned
    callable applies the SAME rule as ``anchor_point_to_symbol`` (both route
    through ``_resolve_in_index``) and never raises.
    """
    # Consume the container ONCE so an iterator snapshot is honoured identically
    # to anchor_point_to_symbol (which also consumes once).
    if dto_symbols is None or isinstance(dto_symbols, (str, bytes, dict)):
        symbols: list = []
    else:
        try:
            symbols = list(dto_symbols)
        except Exception:
            symbols = []
    by_file = build_symbol_index(symbols)
    has_symbols = bool(symbols)

    def resolve(point_source_path, point_line):
        try:
            path = _normalise_path(point_source_path or "")
            line = int(point_line) if point_line is not None else 0
        except (TypeError, ValueError, OverflowError):
            return None, "no_input"
        if not path or line <= 0:
            return None, "no_input"
        return _resolve_in_index(path, line, by_file, has_symbols)

    return resolve


def build_provenance(dto: dict | None) -> str:
    """Build the compact ``anchor_provenance`` string from a cbm.graph/v1 DTO.

    Format: ``"<dto_version>|<index_tool>|<commit_or_mtime>"``. Missing fields
    become empty segments so the pipe-delimited shape is preserved. Never raises.
    """
    if not isinstance(dto, dict):
        return f"{DTO_VERSION}||"
    dto_version = str(dto.get("dto", DTO_VERSION) or DTO_VERSION)
    prov = dto.get("provenance") or {}
    if not isinstance(prov, dict):
        prov = {}
    index_tool = str(prov.get("index_tool", "") or "")
    commit = str(prov.get("commit_or_mtime", "") or "")
    return f"{dto_version}|{index_tool}|{commit}"


def resolve_anchor_for_point(
    point_source_path: str | None,
    point_line: int | None,
    dto: dict | None,
) -> tuple[str | None, str, str]:
    """Convenience wrapper combining anchor + provenance in one call.

    When the flag is OFF, returns ``(None, "flag_off", "")`` — a strict no-op.
    When the DTO is missing/not online, returns a no-anchor reason derived from
    the DTO state; the function NEVER raises.

    Returns:
        ``(anchor_qualified_name_or_None, reason, provenance_string)``.
    """
    if not anchor_enabled():
        return None, "flag_off", ""
    if not isinstance(dto, dict):
        return None, "no_symbols", ""
    # Accept either a raw DTO (has "symbols") or a projected payload (has
    # "symbols" under graph_state=online) or a degraded/null/offline envelope.
    graph_state = dto.get("graph_state")
    if graph_state in ("null", "offline"):
        return None, "no_symbols", ""
    symbols = dto.get("symbols") or []
    if not symbols:
        return None, "no_symbols", build_provenance(dto)
    anchor, reason = anchor_point_to_symbol(point_source_path, point_line, symbols)
    if anchor is None:
        return None, reason, build_provenance(dto)
    return anchor, reason, build_provenance(dto)


__all__ = [
    "DTO_VERSION",
    "anchor_enabled",
    "anchor_point_to_symbol",
    "anchor_resolver",
    "build_provenance",
    "build_symbol_index",
    "resolve_anchor_for_point",
]
