"""Lazy embedding accessors for clm_librarian_api.

This module keeps the API route layer independent from the concrete BGE-M3
implementation while preserving clm_semantic_embed's existing behavior.
"""

from __future__ import annotations

import threading
from types import ModuleType
from typing import Any

_EMBED_LOCK = threading.Lock()
_EMBED_MODULE: ModuleType | None = None


def get_embedding_module() -> ModuleType:
    """Return the lazily imported semantic embedding module."""
    global _EMBED_MODULE
    if _EMBED_MODULE is None:
        with _EMBED_LOCK:
            if _EMBED_MODULE is None:
                import clm_semantic_embed as module

                _EMBED_MODULE = module
    return _EMBED_MODULE


def semantic_search(*args: Any, **kwargs: Any) -> list[dict[str, object]]:
    return get_embedding_module().semantic_search(*args, **kwargs)


def rrf_fuse(*args: Any, **kwargs: Any) -> list[dict[str, object]]:
    return get_embedding_module().rrf_fuse(*args, **kwargs)


def embed_text(*args: Any, **kwargs: Any) -> Any:
    return get_embedding_module().embed_text(*args, **kwargs)


def get_default_model_url() -> str:
    return str(getattr(get_embedding_module(), "DEFAULT_MODEL_URL"))


def get_model_version() -> str:
    return str(getattr(get_embedding_module(), "MODEL_VERSION"))


# Backward-compatible module-level shims for callers that want constants without
# importing clm_semantic_embed directly. They resolve lazily via __getattr__.
def __getattr__(name: str) -> Any:
    if name in {"DEFAULT_MODEL_URL", "MODEL_VERSION", "DIM"}:
        return getattr(get_embedding_module(), name)
    raise AttributeError(name)