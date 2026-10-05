"""Shared module loader for ingest/replacement regression tests.

Single source: tests/test_p2in02_file_replacement.py (untracked repro) and
tests/test_room_0309_input_pipeline.py (tracked contract) both need to load
bin/clm_librarian_api.py / bin/clm_lib/routes_write.py / bin/clm_folder_watcher.py
as named module objects so a single suite keeps one DB in tmp_path while the
production default DB path stays untouched. Keep the two callers identical by
importing from here.
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / "bin" / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod
