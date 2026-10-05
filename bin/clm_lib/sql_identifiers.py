"""Shared SQLite identifier quoting; values must still use bound parameters."""
from __future__ import annotations

import re

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def quote_ident(name: str) -> str:
    """Quote an introspected SQLite name, including spaces and embedded quotes."""
    if "\x00" in name:
        raise ValueError("SQL identifier contains NUL")
    return '"' + name.replace('"', '""') + '"'


def quote_ident_strict(name: str) -> str:
    """Validate an API-controlled ASCII name before quoting it."""
    value = str(name or "")
    if _IDENTIFIER.fullmatch(value) is None:
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return quote_ident(value)
