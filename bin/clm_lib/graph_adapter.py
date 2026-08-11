"""clm_lib.graph_adapter — cbm.graph/v1 DTO consumer for ToolQ (CD-P1 bridge).

Purpose
-------
ToolA owns the structural code graph. This module is the THIN bridge that lets
ToolQ consume ToolA's frozen ``cbm.graph/v1`` envelope without ever rebuilding
AST or duplicating the graph. P2/P3 will use this for graph-anchored candidate
supply; P1 freezes the contract and proves the gate.

Design contract
---------------
Three modes behind ``CODE_MEMORY_GRAPH_ENABLED`` (default 0):

- **null** (flag=0, default): strict no-op. Importing this module has NO side
  effects — no table creation, no writes, no raises. Every public function
  returns immediately with an empty/degraded result.

- **online** (flag=1, payload available): parse a ``cbm.graph/v1`` JSON (from
  a file path or dict argument), extract symbols/edges, and project them into
  an in-memory form. The DTO contract is validated; malformed payloads degrade
  gracefully.

- **offline** (flag=1, no payload available): degrade gracefully — return an
  empty result with a ``graph_state: "offline"`` marker. Never raises.

Storage: P1 uses in-memory projection only (no new tables). The DTO contract
is the deliverable; persistent storage is deferred to P2 when the consumer
shape is known. This keeps the footprint minimal and avoids any migration
risk to the frozen P1a baseline.
"""
from __future__ import annotations

import json
import os
import stat
from typing import Any

# ---------------------------------------------------------------------------
# Feature flag (lazy-read so tests can toggle per-call)
# ---------------------------------------------------------------------------

def graph_enabled() -> bool:
    """CODE_MEMORY_GRAPH_ENABLED=0 (default OFF). When ON, the adapter can
    consume cbm.graph/v1 payloads. When OFF, every function is a no-op."""
    return os.environ.get("CODE_MEMORY_GRAPH_ENABLED", "0").strip().lower() in (
        "1", "true", "on", "yes",
    )


# ---------------------------------------------------------------------------
# DTO validation
# ---------------------------------------------------------------------------

DTO_VERSION = "cbm.graph/v1"

# Maximum byte size for a DTO JSON file loaded from disk.  Configurable via
# CODE_MEMORY_GRAPH_MAX_BYTES; default 64 MiB (67108864).
_DEFAULT_MAX_BYTES = 67108864


def _parse_max_bytes() -> tuple[int, str | None]:
    """Parse CODE_MEMORY_GRAPH_MAX_BYTES defensively.

    CDP1-R01: a malformed value (e.g. ``not_an_integer``) or a non-positive
    value MUST NOT raise — the load path's contract is "never raise, degrade
    to offline".  Choice: fall back to the 64 MiB default AND surface a
    warning string so the caller can include it in the offline envelope when
    the load ultimately fails for another reason; the load itself still
    proceeds against the safe default (fail-safe, not fail-closed) so a
    typo in an operator env var cannot silently disable the graph bridge.

    Returns:
        (max_bytes, warning).  ``warning`` is None when the env var is
        absent or valid; otherwise it describes the rejected value.
    """
    raw = os.environ.get("CODE_MEMORY_GRAPH_MAX_BYTES")
    if raw is None:
        return _DEFAULT_MAX_BYTES, None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return _DEFAULT_MAX_BYTES, (
            f"invalid CODE_MEMORY_GRAPH_MAX_BYTES: {raw!r} "
            f"(using default {_DEFAULT_MAX_BYTES})")
    if value <= 0:
        return _DEFAULT_MAX_BYTES, (
            f"non-positive CODE_MEMORY_GRAPH_MAX_BYTES: {raw!r} "
            f"(using default {_DEFAULT_MAX_BYTES})")
    return value, None

_REQUIRED_SYMBOL_FIELDS = ("name", "kind", "file", "line_start", "line_end",
                           "qualified_name")
_REQUIRED_EDGE_FIELDS = ("source_symbol", "target_symbol", "kind", "file")
_REQUIRED_PROVENANCE_FIELDS = ("index_tool", "commit_or_mtime", "counts")


def validate_dto(payload: dict) -> list[str]:
    """Validate a cbm.graph/v1 payload. Returns a list of violations (empty = valid).

    This is a structural check only — it does not verify content correctness.
    """
    errors: list[str] = []
    if not isinstance(payload, dict):
        return ["payload is not a dict"]
    if payload.get("dto") != DTO_VERSION:
        errors.append(f"dto field must be {DTO_VERSION!r}, got {payload.get('dto')!r}")
    if "symbols" not in payload:
        errors.append("missing 'symbols' key")
    elif not isinstance(payload["symbols"], list):
        errors.append("'symbols' must be a list")
    else:
        for i, sym in enumerate(payload["symbols"]):
            if not isinstance(sym, dict):
                errors.append(f"symbols[{i}] is not a dict")
                continue
            for f in _REQUIRED_SYMBOL_FIELDS:
                if f not in sym:
                    errors.append(f"symbols[{i}] missing field {f!r}")
    if "edges" not in payload:
        errors.append("missing 'edges' key")
    elif not isinstance(payload["edges"], list):
        errors.append("'edges' must be a list")
    else:
        for i, edge in enumerate(payload["edges"]):
            if not isinstance(edge, dict):
                errors.append(f"edges[{i}] is not a dict")
                continue
            for f in _REQUIRED_EDGE_FIELDS:
                if f not in edge:
                    errors.append(f"edges[{i}] missing field {f!r}")
    if "provenance" not in payload:
        errors.append("missing 'provenance' key")
    elif not isinstance(payload["provenance"], dict):
        errors.append("'provenance' must be a dict")
    else:
        for f in _REQUIRED_PROVENANCE_FIELDS:
            if f not in payload["provenance"]:
                errors.append(f"provenance missing field {f!r}")
    return errors


# ---------------------------------------------------------------------------
# In-memory projection
# ---------------------------------------------------------------------------

def _project_symbols(symbols: list[dict]) -> list[dict]:
    """Project DTO symbols into ToolQ's minimal in-memory form.

    Each projected symbol carries the anchor fields needed for P2/P3
    graph-anchored candidate supply: qualified_name, file, line range.
    """
    return [
        {
            "anchor": sym.get("qualified_name", ""),
            "name": sym.get("name", ""),
            "kind": sym.get("kind", ""),
            "file": sym.get("file", ""),
            "line_start": sym.get("line_start", 0),
            "line_end": sym.get("line_end", 0),
        }
        for sym in symbols
    ]


def _project_edges(edges: list[dict]) -> list[dict]:
    """Project DTO edges into ToolQ's minimal in-memory form."""
    return [
        {
            "source": edge.get("source_symbol", ""),
            "target": edge.get("target_symbol", ""),
            "kind": edge.get("kind", ""),
            "file": edge.get("file", ""),
        }
        for edge in edges
    ]


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def load_dto(source: str | dict | None = None) -> dict:
    """Load and validate a cbm.graph/v1 payload.

    Parameters:
        source: a file path (str) to a JSON file, a dict already parsed,
                or None (returns offline marker).

    Returns:
        On success: the validated DTO dict.
        On failure: a degraded dict with graph_state="offline" and error.
        When flag=0: a null marker with graph_state="null".
    """
    if not graph_enabled():
        return {"graph_state": "null", "symbols": [], "edges": [],
                "provenance": {}, "error": None}

    if source is None:
        return {"graph_state": "offline", "symbols": [], "edges": [],
                "provenance": {}, "error": "no payload source provided"}

    payload: dict | None = None
    if isinstance(source, dict):
        payload = source
    elif isinstance(source, str):
        try:
            st = os.stat(source)
        except Exception as exc:
            return {"graph_state": "offline", "symbols": [], "edges": [],
                    "provenance": {},
                    "error": f"{type(exc).__name__}: {exc}"}
        if not stat.S_ISREG(st.st_mode):
            return {"graph_state": "offline", "symbols": [], "edges": [],
                    "provenance": {},
                    "error": f"not a regular file: {source}"}
        max_bytes, max_bytes_warning = _parse_max_bytes()
        if st.st_size > max_bytes:
            err = f"file too large: {st.st_size} > {max_bytes}"
            if max_bytes_warning:
                err = f"{err} ({max_bytes_warning})"
            return {"graph_state": "offline", "symbols": [], "edges": [],
                    "provenance": {},
                    "error": err}
        try:
            with open(source, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            if max_bytes_warning:
                err = f"{err} ({max_bytes_warning})"
            return {"graph_state": "offline", "symbols": [], "edges": [],
                    "provenance": {},
                    "error": err}
    else:
        return {"graph_state": "offline", "symbols": [], "edges": [],
                "provenance": {},
                "error": f"unsupported source type: {type(source).__name__}"}

    if payload is None:
        return {"graph_state": "offline", "symbols": [], "edges": [],
                "provenance": {}, "error": "payload is None"}

    violations = validate_dto(payload)
    if violations:
        return {"graph_state": "offline", "symbols": [], "edges": [],
                "provenance": payload.get("provenance", {}),
                "error": f"DTO validation failed: {'; '.join(violations)}"}

    return payload


def project_graph(payload: dict) -> dict:
    """Project a validated cbm.graph/v1 payload into ToolQ's in-memory form.

    Returns:
        {
            "graph_state": "online" | "offline" | "null",
            "symbols": [ {anchor, name, kind, file, line_start, line_end} ],
            "edges":   [ {source, target, kind, file} ],
            "provenance": {index_tool, commit_or_mtime, counts},
            "error": None | str,
        }
    """
    if not graph_enabled():
        return {"graph_state": "null", "symbols": [], "edges": [],
                "provenance": {}, "error": None}

    if not isinstance(payload, dict) or payload.get("graph_state") == "offline":
        return {"graph_state": "offline", "symbols": [], "edges": [],
                "provenance": payload.get("provenance", {}) if isinstance(payload, dict) else {},
                "error": payload.get("error") if isinstance(payload, dict) else "invalid payload"}

    dto = load_dto(payload)
    if dto.get("graph_state") in ("null", "offline"):
        return dto

    return {
        "graph_state": "online",
        "symbols": _project_symbols(dto.get("symbols", [])),
        "edges": _project_edges(dto.get("edges", [])),
        "provenance": dto.get("provenance", {}),
        "error": None,
    }


def query_symbols(projected: dict, *, name: str = "", kind: str = "",
                  file_contains: str = "") -> list[dict]:
    """Query projected symbols by name/kind/file filter.

    Fail-open: returns [] when the projection is not online or flag=0.
    """
    if not graph_enabled():
        return []
    if projected.get("graph_state") != "online":
        return []
    symbols = projected.get("symbols", [])
    if name:
        symbols = [s for s in symbols if s.get("name") == name]
    if kind:
        symbols = [s for s in symbols if s.get("kind") == kind]
    if file_contains:
        symbols = [s for s in symbols
                   if file_contains in s.get("file", "")]
    return symbols


def query_edges(projected: dict, *, kind: str = "",
                source_contains: str = "", target_contains: str = "") -> list[dict]:
    """Query projected edges by kind/source/target filter.

    Fail-open: returns [] when the projection is not online or flag=0.
    """
    if not graph_enabled():
        return []
    if projected.get("graph_state") != "online":
        return []
    edges = projected.get("edges", [])
    if kind:
        edges = [e for e in edges if e.get("kind") == kind]
    if source_contains:
        edges = [e for e in edges
                 if source_contains in e.get("source", "")]
    if target_contains:
        edges = [e for e in edges
                 if target_contains in e.get("target", "")]
    return edges


__all__ = [
    "DTO_VERSION", "graph_enabled", "validate_dto", "load_dto",
    "project_graph", "query_symbols", "query_edges",
]
