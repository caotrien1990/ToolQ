from __future__ import annotations

import builtins
import importlib.util
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]


def test_rrf_import_and_execution_do_not_require_numpy(monkeypatch):
    original_import = builtins.__import__

    def without_numpy(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "numpy" or name.startswith("numpy."):
            raise ModuleNotFoundError("numpy intentionally unavailable")
        return original_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", without_numpy)
    path = ROOT / "bin" / "clm_semantic_embed.py"
    spec = importlib.util.spec_from_file_location(
        "clm_semantic_embed_without_numpy", path
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.np is None
    fused = module.rrf_fuse(
        [{"id": 1, "score": 0.8}],
        [{"id": 1, "score": 0.7}, {"id": 2, "score": 0.6}],
        top_k=2,
    )
    assert [hit["id"] for hit in fused] == [1, 2]
    assert fused[0]["rrf_score"] > fused[1]["rrf_score"]

    with pytest.raises(RuntimeError, match="numpy is required for semantic vector operations"):
        module._require_numpy()
