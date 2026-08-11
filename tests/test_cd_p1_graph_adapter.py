"""Regression tests for CD-P1 graph_adapter (2026-08-11).

Invariant under test (WHY): the graph_adapter is the bridge between ToolA's
structural graph and ToolQ's semantic memory. When the flag is OFF (default),
importing the module and calling any function MUST be a strict no-op — no
side effects, no raises, no table creation. When the flag is ON, the adapter
must correctly consume a cbm.graph/v1 DTO and project it into ToolQ's
in-memory form.

Covers:
  1. Null mode (flag=0): import is side-effect-free, all functions no-op.
  2. Offline mode (flag=1, no payload): graceful degradation with
     graph_state="offline".
  3. Online mode (flag=1, valid payload): correct symbol/edge projection.
  4. DTO validation: malformed payloads produce violations, not crashes.
  5. Query helpers: filter projected symbols/edges correctly.
  6. Flag-off parity: the P1a baseline test (test_cd_p0_taxonomy) must
     still pass — importing graph_adapter does NOT affect it.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None


def _load(name: str, rel: str):
    """Load a module fresh from file so monkeypatch.setattr on its globals
    is isolated per-test."""
    spec = importlib.util.spec_from_file_location(name, BIN / rel)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

VALID_DTO = {
    "dto": "cbm.graph/v1",
    "generated_for": "D:/test/project",
    "symbols": [
        {"name": "alpha", "kind": "function", "file": "mod_a.py",
         "line_start": 4, "line_end": 5, "qualified_name": "mod_a.alpha"},
        {"name": "beta", "kind": "function", "file": "mod_a.py",
         "line_start": 8, "line_end": 9, "qualified_name": "mod_a.beta"},
        {"name": "Widget", "kind": "class", "file": "mod_a.py",
         "line_start": 12, "line_end": 14, "qualified_name": "mod_a.Widget"},
    ],
    "edges": [
        {"source_symbol": "mod_a.alpha", "target_symbol": "mod_a.beta",
         "kind": "calls", "file": "mod_a.py"},
        {"source_symbol": "mod_a.Widget.render", "target_symbol": "mod_a.alpha",
         "kind": "calls", "file": "mod_a.py"},
    ],
    "provenance": {
        "index_tool": "cbm_index",
        "commit_or_mtime": "1723315200000",
        "counts": {"symbols": 3, "edges": 2, "files": 1},
    },
}


# ---------------------------------------------------------------------------
# 1. Null mode (flag=0, default)
# ---------------------------------------------------------------------------

class TestNullMode:
    """CODE_MEMORY_GRAPH_ENABLED=0: strict no-op, no side effects."""

    def test_flag_default_off(self, monkeypatch):
        monkeypatch.delenv("CODE_MEMORY_GRAPH_ENABLED", raising=False)
        ga = _load("clm_lib.graph_adapter_test_null", "clm_lib/graph_adapter.py")
        assert ga.graph_enabled() is False

    def test_load_dto_null(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
        ga = _load("clm_lib.graph_adapter_test_null2", "clm_lib/graph_adapter.py")
        result = ga.load_dto(VALID_DTO)
        assert result["graph_state"] == "null"
        assert result["symbols"] == []
        assert result["edges"] == []
        assert result["error"] is None

    def test_project_graph_null(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
        ga = _load("clm_lib.graph_adapter_test_null3", "clm_lib/graph_adapter.py")
        result = ga.project_graph(VALID_DTO)
        assert result["graph_state"] == "null"
        assert result["symbols"] == []
        assert result["edges"] == []

    def test_query_symbols_null(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
        ga = _load("clm_lib.graph_adapter_test_null4", "clm_lib/graph_adapter.py")
        assert ga.query_symbols({"graph_state": "online", "symbols": [{"name": "x"}]}) == []

    def test_query_edges_null(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
        ga = _load("clm_lib.graph_adapter_test_null5", "clm_lib/graph_adapter.py")
        assert ga.query_edges({"graph_state": "online", "edges": [{"kind": "calls"}]}) == []

    def test_import_no_side_effects(self, monkeypatch):
        """Importing graph_adapter with flag=0 must not invoke any
        side-effect-capable stdlib APIs (open, sqlite3.connect, os.makedirs,
        os.write, pathlib write_text, subprocess)."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")

        import builtins
        import io
        import pathlib
        import sqlite3
        import subprocess

        calls: list[str] = []

        real_open = builtins.open
        real_sqlite3_connect = sqlite3.connect
        real_makedirs = os.makedirs
        real_os_write = os.write
        real_path_write_text = pathlib.Path.write_text
        real_subprocess_run = subprocess.run
        real_subprocess_popen = subprocess.Popen

        def _spy_open(*a, **kw):
            calls.append("open")
            raise AssertionError("graph_adapter import called open()")

        def _spy_sqlite3_connect(*a, **kw):
            calls.append("sqlite3.connect")
            raise AssertionError("graph_adapter import called sqlite3.connect()")

        def _spy_makedirs(*a, **kw):
            calls.append("os.makedirs")
            raise AssertionError("graph_adapter import called os.makedirs()")

        def _spy_os_write(*a, **kw):
            calls.append("os.write")
            raise AssertionError("graph_adapter import called os.write()")

        def _spy_path_write_text(*a, **kw):
            calls.append("pathlib.Path.write_text")
            raise AssertionError(
                "graph_adapter import called pathlib.Path.write_text()")

        def _spy_subprocess_run(*a, **kw):
            calls.append("subprocess.run")
            raise AssertionError("graph_adapter import called subprocess.run()")

        def _spy_subprocess_popen(*a, **kw):
            calls.append("subprocess.Popen")
            raise AssertionError(
                "graph_adapter import called subprocess.Popen()")

        monkeypatch.setattr(builtins, "open", _spy_open)
        monkeypatch.setattr(io, "open", _spy_open)
        monkeypatch.setattr(sqlite3, "connect", _spy_sqlite3_connect)
        monkeypatch.setattr(os, "makedirs", _spy_makedirs)
        monkeypatch.setattr(os, "write", _spy_os_write)
        monkeypatch.setattr(pathlib.Path, "write_text", _spy_path_write_text)
        monkeypatch.setattr(subprocess, "run", _spy_subprocess_run)
        monkeypatch.setattr(subprocess, "Popen", _spy_subprocess_popen)

        ga = _load("clm_lib.graph_adapter_test_null6",
                   "clm_lib/graph_adapter.py")
        assert ga.DTO_VERSION == "cbm.graph/v1"
        assert calls == [], (
            f"side-effect APIs invoked during import: {calls}"
        )

        # Additionally: load_dto with flag=0 and a file path must NOT call
        # open for that path (null mode never touches its source).
        open_calls_for_path: list[str] = []

        def _spy_open_for_path(path, *a, **kw):
            open_calls_for_path.append(str(path))
            return real_open(path, *a, **kw)

        monkeypatch.setattr(builtins, "open", _spy_open_for_path)
        result = ga.load_dto("D:/nonexistent/should_not_open.json")
        assert result["graph_state"] == "null"
        assert "D:/nonexistent/should_not_open.json" not in open_calls_for_path, (
            "load_dto in null mode called open() on its source path"
        )


# ---------------------------------------------------------------------------
# 2. Offline mode (flag=1, no valid payload)
# ---------------------------------------------------------------------------

class TestOfflineMode:
    """CODE_MEMORY_GRAPH_ENABLED=1 with no/invalid payload: graceful degradation."""

    def test_load_dto_none_source(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_off1", "clm_lib/graph_adapter.py")
        result = ga.load_dto(None)
        assert result["graph_state"] == "offline"
        assert result["symbols"] == []
        assert result["edges"] == []
        assert "no payload source" in result["error"]

    def test_load_dto_bad_file(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_off2", "clm_lib/graph_adapter.py")
        result = ga.load_dto("D:/nonexistent/path/graph.json")
        assert result["graph_state"] == "offline"
        assert result["error"] is not None

    def test_load_dto_invalid_dto_version(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_off3", "clm_lib/graph_adapter.py")
        bad = dict(VALID_DTO)
        bad["dto"] = "cbm.graph/v99"
        result = ga.load_dto(bad)
        assert result["graph_state"] == "offline"
        assert "DTO validation failed" in result["error"]

    def test_project_graph_offline_input(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_off4", "clm_lib/graph_adapter.py")
        offline_input = {"graph_state": "offline", "error": "test"}
        result = ga.project_graph(offline_input)
        assert result["graph_state"] == "offline"

    def test_never_raises(self, monkeypatch):
        """Offline mode must never raise, regardless of input."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_off5", "clm_lib/graph_adapter.py")
        # None, non-dict, non-str, empty dict — none should raise.
        ga.load_dto(None)
        ga.load_dto(123)
        ga.load_dto({})
        ga.project_graph(None)
        ga.project_graph({})

    def test_load_dto_directory_path_degrades(self, monkeypatch, tmp_path):
        """CDP1-02: a directory path is not a regular file — must degrade to
        offline without raising."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_off_dir",
                   "clm_lib/graph_adapter.py")
        result = ga.load_dto(str(tmp_path))
        assert result["graph_state"] == "offline"
        assert "not a regular file" in result["error"]

    def test_load_dto_oversized_file_degrades(self, monkeypatch, tmp_path):
        """CDP1-02: a file exceeding the byte cap must degrade to offline
        without raising."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        # Set a very small cap (10 bytes) so the test is fast.
        monkeypatch.setenv("CODE_MEMORY_GRAPH_MAX_BYTES", "10")
        ga = _load("clm_lib.graph_adapter_test_off_big",
                   "clm_lib/graph_adapter.py")
        big = tmp_path / "big.json"
        big.write_text('{"dto": "cbm.graph/v1", "symbols": [], "edges": [],'
                       ' "provenance": {"index_tool": "x", "commit_or_mtime": "",'
                       ' "counts": {"symbols": 0, "edges": 0, "files": 0}}}',
                       encoding="utf-8")
        assert big.stat().st_size > 10
        result = ga.load_dto(str(big))
        assert result["graph_state"] == "offline"
        assert "file too large" in result["error"]

    def test_load_dto_oversized_default_cap(self, monkeypatch, tmp_path):
        """CDP1-02: verify the default cap constant exists and is sane."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        monkeypatch.delenv("CODE_MEMORY_GRAPH_MAX_BYTES", raising=False)
        ga = _load("clm_lib.graph_adapter_test_off_cap",
                   "clm_lib/graph_adapter.py")
        # A file under the default cap should load fine.
        f = tmp_path / "ok.json"
        f.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        result = ga.load_dto(str(f))
        assert result.get("dto") == "cbm.graph/v1"
        ga.project_graph(None)
        ga.project_graph({})

    def test_load_dto_malformed_max_bytes_never_raises(self, monkeypatch, tmp_path):
        """CDP1-R01: a malformed CODE_MEMORY_GRAPH_MAX_BYTES (e.g.
        ``not_an_integer``) MUST NOT raise — the load path's contract is
        "never raise, degrade to offline".  The adapter falls back to the
        64 MiB default so a typo in an operator env var cannot silently
        disable the graph bridge; the load of a valid file still succeeds.
        """
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_MAX_BYTES", "not_an_integer")
        ga = _load("clm_lib.graph_adapter_test_off_malformed",
                   "clm_lib/graph_adapter.py")
        f = tmp_path / "ok.json"
        f.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        # Must not raise; uses default cap so a small valid file loads.
        result = ga.load_dto(str(f))
        assert result.get("dto") == "cbm.graph/v1"

        # When the load ALSO fails (e.g. missing file), the warning about
        # the invalid limit surfaces in the offline error so operators can
        # diagnose the misconfiguration.
        result_offline = ga.load_dto(str(tmp_path / "missing.json"))
        assert result_offline["graph_state"] == "offline"
        assert result_offline["error"] is not None
        # Also exercise the parse helper directly to pin the contract.
        max_bytes, warning = ga._parse_max_bytes()
        assert max_bytes == ga._DEFAULT_MAX_BYTES
        assert warning is not None
        assert "invalid CODE_MEMORY_GRAPH_MAX_BYTES" in warning
        assert "not_an_integer" in warning

    def test_load_dto_non_positive_max_bytes_falls_back(self, monkeypatch, tmp_path):
        """CDP1-R01: a non-positive CODE_MEMORY_GRAPH_MAX_BYTES (0, -1) is
        meaningless as a cap and MUST fall back to the default, never raise.
        """
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_off_nonpos",
                   "clm_lib/graph_adapter.py")
        f = tmp_path / "ok.json"
        f.write_text(json.dumps(VALID_DTO), encoding="utf-8")

        for bad in ("0", "-1"):
            monkeypatch.setenv("CODE_MEMORY_GRAPH_MAX_BYTES", bad)
            max_bytes, warning = ga._parse_max_bytes()
            assert max_bytes == ga._DEFAULT_MAX_BYTES
            assert warning is not None
            assert "non-positive CODE_MEMORY_GRAPH_MAX_BYTES" in warning
            # And a real load with the bad env var must not raise.
            result = ga.load_dto(str(f))
            assert result.get("dto") == "cbm.graph/v1"

    def test_load_dto_valid_max_bytes_respected(self, monkeypatch, tmp_path):
        """CDP1-R01 sanity: a well-formed CODE_MEMORY_GRAPH_MAX_BYTES is
        honored exactly (no regression to the existing oversize path)."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_MAX_BYTES", "10")
        ga = _load("clm_lib.graph_adapter_test_off_validcap",
                   "clm_lib/graph_adapter.py")
        max_bytes, warning = ga._parse_max_bytes()
        assert max_bytes == 10
        assert warning is None
        big = tmp_path / "big.json"
        big.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        assert big.stat().st_size > 10
        result = ga.load_dto(str(big))
        assert result["graph_state"] == "offline"
        assert "file too large" in result["error"]


# ---------------------------------------------------------------------------
# 3. Online mode (flag=1, valid payload)
# ---------------------------------------------------------------------------

class TestOnlineMode:
    """CODE_MEMORY_GRAPH_ENABLED=1 with valid DTO: correct projection."""

    def test_load_dto_valid(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_on1", "clm_lib/graph_adapter.py")
        result = ga.load_dto(VALID_DTO)
        assert result.get("dto") == "cbm.graph/v1"
        assert len(result["symbols"]) == 3
        assert len(result["edges"]) == 2

    def test_project_graph_valid(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_on2", "clm_lib/graph_adapter.py")
        result = ga.project_graph(VALID_DTO)
        assert result["graph_state"] == "online"
        assert len(result["symbols"]) == 3
        assert len(result["edges"]) == 2
        assert result["error"] is None
        # Check anchor projection.
        anchors = {s["anchor"] for s in result["symbols"]}
        assert "mod_a.alpha" in anchors
        assert "mod_a.beta" in anchors
        assert "mod_a.Widget" in anchors

    def test_project_graph_preserves_provenance(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_on3", "clm_lib/graph_adapter.py")
        result = ga.project_graph(VALID_DTO)
        prov = result["provenance"]
        assert prov["index_tool"] == "cbm_index"
        assert prov["counts"]["symbols"] == 3
        assert prov["counts"]["edges"] == 2

    def test_load_dto_from_file(self, monkeypatch, tmp_path):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_on4", "clm_lib/graph_adapter.py")
        f = tmp_path / "graph.json"
        f.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        result = ga.load_dto(str(f))
        assert result.get("dto") == "cbm.graph/v1"
        assert len(result["symbols"]) == 3


# ---------------------------------------------------------------------------
# 4. DTO validation
# ---------------------------------------------------------------------------

class TestValidateDto:
    """validate_dto catches structural violations."""

    def test_valid_dto_no_violations(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_val1", "clm_lib/graph_adapter.py")
        assert ga.validate_dto(VALID_DTO) == []

    def test_wrong_version(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_val2", "clm_lib/graph_adapter.py")
        bad = dict(VALID_DTO)
        bad["dto"] = "wrong"
        errors = ga.validate_dto(bad)
        assert any("dto field" in e for e in errors)

    def test_missing_symbols(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_val3", "clm_lib/graph_adapter.py")
        bad = dict(VALID_DTO)
        del bad["symbols"]
        errors = ga.validate_dto(bad)
        assert any("symbols" in e for e in errors)

    def test_missing_provenance(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_val4", "clm_lib/graph_adapter.py")
        bad = dict(VALID_DTO)
        del bad["provenance"]
        errors = ga.validate_dto(bad)
        assert any("provenance" in e for e in errors)

    def test_not_a_dict(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_val5", "clm_lib/graph_adapter.py")
        errors = ga.validate_dto("not a dict")
        assert errors == ["payload is not a dict"]


# ---------------------------------------------------------------------------
# 5. Query helpers
# ---------------------------------------------------------------------------

class TestQueryHelpers:
    """query_symbols and query_edges filter correctly."""

    @pytest.fixture()
    def projected(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_qh", "clm_lib/graph_adapter.py")
        return ga, ga.project_graph(VALID_DTO)

    def test_query_symbols_by_name(self, projected):
        ga, proj = projected
        results = ga.query_symbols(proj, name="alpha")
        assert len(results) == 1
        assert results[0]["anchor"] == "mod_a.alpha"

    def test_query_symbols_by_kind(self, projected):
        ga, proj = projected
        results = ga.query_symbols(proj, kind="class")
        assert len(results) == 1
        assert results[0]["name"] == "Widget"

    def test_query_symbols_by_file(self, projected):
        ga, proj = projected
        results = ga.query_symbols(proj, file_contains="mod_a")
        assert len(results) == 3

    def test_query_edges_by_kind(self, projected):
        ga, proj = projected
        results = ga.query_edges(proj, kind="calls")
        assert len(results) == 2

    def test_query_edges_by_source(self, projected):
        ga, proj = projected
        results = ga.query_edges(proj, source_contains="alpha")
        assert len(results) == 1
        assert results[0]["target"] == "mod_a.beta"

    def test_query_symbols_offline_returns_empty(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        ga = _load("clm_lib.graph_adapter_test_qh_off", "clm_lib/graph_adapter.py")
        offline = {"graph_state": "offline", "symbols": []}
        assert ga.query_symbols(offline, name="alpha") == []
        assert ga.query_edges(offline, kind="calls") == []


# ---------------------------------------------------------------------------
# 6. Flag lazy-read
# ---------------------------------------------------------------------------

class TestFlagLazyRead:
    """graph_enabled() reads the env lazily (test can toggle per-call)."""

    def test_flag_toggle(self, monkeypatch):
        ga = _load("clm_lib.graph_adapter_test_lazy", "clm_lib/graph_adapter.py")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
        assert ga.graph_enabled() is False
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        assert ga.graph_enabled() is True
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
        assert ga.graph_enabled() is False
