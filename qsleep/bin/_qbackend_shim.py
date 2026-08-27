# -*- coding: utf-8 -*-
"""Thin path-shim: insert ToolQ/bin onto sys.path and re-export backend_guard.

PLAN V17 conflict gate: the helper lives in ONE place
(``bin/clm_lib/backend_guard.py``). ``qsleep/bin/`` cannot import ``clm_lib``
directly (it only inserts its own directory / ``qsleep/ledger``). This file
only does the sys.path insert and re-export. Duplicating the policy here is
forbidden -- two copies mean two policies.

The TYPE_CHECKING branch exists so pyright (shazam hook) can see the re-exported
names. Runtime still goes through the path insert; the checker cannot follow it.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable, FrozenSet

if TYPE_CHECKING:
    CLOUD_ALLOWED_CONTEXTS: FrozenSet[str]
    ERROR_NAME: str
    GEN_GATEWAY_URL: str
    LOCAL_QWEN_URL: str
    CloudNotAllowedForPipeline: type[Exception]
    cloud_flag_raised: Callable[..., bool]
    require_local: Callable[..., dict[str, Any]]
    resolve_backend: Callable[..., dict[str, Any]]
else:
    import sys
    from pathlib import Path

    _BIN = Path(__file__).resolve().parents[2] / "bin"
    _bin_s = str(_BIN)
    if _bin_s not in sys.path:
        sys.path.insert(0, _bin_s)

    from clm_lib.backend_guard import (  # noqa: E402
        CLOUD_ALLOWED_CONTEXTS,
        ERROR_NAME,
        GEN_GATEWAY_URL,
        LOCAL_QWEN_URL,
        CloudNotAllowedForPipeline,
        cloud_flag_raised,
        require_local,
        resolve_backend,
    )

__all__ = (
    "CLOUD_ALLOWED_CONTEXTS",
    "ERROR_NAME",
    "GEN_GATEWAY_URL",
    "LOCAL_QWEN_URL",
    "CloudNotAllowedForPipeline",
    "cloud_flag_raised",
    "require_local",
    "resolve_backend",
)
