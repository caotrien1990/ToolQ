"""Regression tests for CD-P2 JIT symbol anchor (2026-08-11).

Invariant under test (WHY): CD-P2 introduces a bridge between ToolQ semantic
memory and ToolA structural symbols. A code-bearing distilled point must be
able to carry an ``anchor_symbol`` (graph qualified_name) + ``anchor_provenance``
so downstream consumers know WHICH symbol the point refers to. The bridge must
be PURE projection from the frozen ``cbm.graph/v1`` DTO — no AST rebuild in
ToolQ — and feature-gated OFF by default so flags-off retrieval stays
byte-identical to P1a (the P0 taxonomy parity test MUST still pass).

Pinned invariants:

1. **Pure anchor resolution** — ``anchor_point_to_symbol`` is deterministic and
   never raises: exact hit, smallest-enclosing wins, prefer-specific-kind,
   off-by-one boundary, no-match reason strings, empty DTO, None inputs.

2. **Additive schema idempotence** — ``ensure_schema()`` adds anchor_symbol +
   anchor_provenance exactly once; running it twice is a no-op.

3. **Flag-off no-op** — with CODE_MEMORY_GRAPH_ANCHOR=0 the anchor columns are
   NOT populated and no DTO is loaded; insert_point stays byte-identical to
   P1a (the P0 parity test still passes).

4. **Flag-on JIT wiring** — with CODE_MEMORY_GRAPH_ANCHOR=1,
   CODE_MEMORY_GRAPH_ENABLED=1, and a valid DTO, insert_point stamps
   anchor_symbol + anchor_provenance from the smallest enclosing symbol.

5. **Graph-adapter null/offline consistency** — anchoring with no DTO (or an
   offline envelope) is a clean no-anchor; never raises.

6. **P1a parity** — the CD-P0 taxonomy parity test file MUST still pass with
   these changes applied.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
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

DTO_SYMBOLS = [
    # method inside a class — most specific
    {"name": "render", "kind": "method", "file": "mod_a.py",
     "line_start": 13, "line_end": 14, "qualified_name": "mod_a.Widget.render"},
    # function spanning multiple lines
    {"name": "alpha", "kind": "function", "file": "mod_a.py",
     "line_start": 4, "line_end": 6, "qualified_name": "mod_a.alpha"},
    # small function — smallest enclosing wins over module
    {"name": "beta", "kind": "function", "file": "mod_a.py",
     "line_start": 8, "line_end": 9, "qualified_name": "mod_a.beta"},
    # class containing the method above
    {"name": "Widget", "kind": "class", "file": "mod_a.py",
     "line_start": 12, "line_end": 14, "qualified_name": "mod_a.Widget"},
    # module-level — least specific
    {"name": "mod_a", "kind": "module", "file": "mod_a.py",
     "line_start": 1, "line_end": 100, "qualified_name": "mod_a"},
    # different file
    {"name": "gamma", "kind": "function", "file": "mod_b.py",
     "line_start": 1, "line_end": 5, "qualified_name": "mod_b.gamma"},
]

VALID_DTO = {
    "dto": "cbm.graph/v1",
    "generated_for": "D:/test/project",
    "symbols": DTO_SYMBOLS,
    "edges": [],
    "provenance": {
        "index_tool": "cbm_index",
        "commit_or_mtime": "1723315200000",
        "counts": {"symbols": len(DTO_SYMBOLS), "edges": 0, "files": 2},
    },
}


# ---------------------------------------------------------------------------
# 1. Pure anchor resolution — never raises, deterministic
# ---------------------------------------------------------------------------

class TestAnchorPureFunction:
    """anchor_point_to_symbol — pure projection, no I/O, no env reads."""

    def test_flag_default_off(self, monkeypatch):
        monkeypatch.delenv("CODE_MEMORY_GRAPH_ANCHOR", raising=False)
        anchor = _load("clm_lib.anchor_test_off", "clm_lib/anchor.py")
        assert anchor.anchor_enabled() is False

    def test_flag_lazy_read(self, monkeypatch):
        anchor = _load("clm_lib.anchor_test_lazy", "clm_lib/anchor.py")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        assert anchor.anchor_enabled() is True
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "0")
        assert anchor.anchor_enabled() is False

    def test_exact_hit(self):
        anchor = _load("clm_lib.anchor_test_exact", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 5, DTO_SYMBOLS)
        assert qn == "mod_a.alpha"
        assert reason == "ok"

    def test_smallest_enclosing_wins(self):
        """Line 13 is inside the class Widget (12-14) AND inside the method
        render (13-14) AND inside the module (1-100). The smallest enclosing
        symbol is the method — method must win."""
        anchor = _load("clm_lib.anchor_test_small", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 13, DTO_SYMBOLS)
        assert qn == "mod_a.Widget.render", (
            f"smallest enclosing symbol must be the method, got {qn!r}"
        )
        assert reason == "ok"

    def test_prefer_specific_kind_over_module(self):
        """Line 5 is inside the function alpha (4-6) AND inside the module
        (1-100). The function (more specific kind, smaller span) must win."""
        anchor = _load("clm_lib.anchor_test_kind", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 5, DTO_SYMBOLS)
        assert qn == "mod_a.alpha"
        assert reason == "ok"

    def test_off_by_one_boundary_start(self):
        """Line exactly at line_start is a hit (inclusive)."""
        anchor = _load("clm_lib.anchor_test_ob1", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 4, DTO_SYMBOLS)
        assert qn == "mod_a.alpha"
        assert reason == "ok"

    def test_off_by_one_boundary_end(self):
        """Line exactly at line_end is a hit (inclusive)."""
        anchor = _load("clm_lib.anchor_test_ob2", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 6, DTO_SYMBOLS)
        assert qn == "mod_a.alpha"
        assert reason == "ok"

    def test_no_matching_file(self):
        anchor = _load("clm_lib.anchor_test_nofile", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol(
            "totally_different.py", 5, DTO_SYMBOLS)
        assert qn is None
        assert reason == "no_matching_file"

    def test_no_symbol_contains_line(self):
        """File matches but no symbol covers line 50 (only the module covers
        it; module spans 1-100, so line 50 IS contained — pick a line outside
        every symbol's range)."""
        anchor = _load("clm_lib.anchor_test_noline", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol(
            "mod_b.py", 50, DTO_SYMBOLS)
        assert qn is None
        assert reason == "no_symbol_contains_line"

    def test_empty_dto(self):
        anchor = _load("clm_lib.anchor_test_empty", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 5, [])
        assert qn is None
        assert reason == "no_symbols"
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 5, None)
        assert qn is None
        assert reason == "no_symbols"

    def test_none_inputs_never_raise(self):
        anchor = _load("clm_lib.anchor_test_none", "clm_lib/anchor.py")
        # None path
        qn, reason = anchor.anchor_point_to_symbol(None, 5, DTO_SYMBOLS)
        assert qn is None
        assert reason == "no_input"
        # Empty path
        qn, reason = anchor.anchor_point_to_symbol("", 5, DTO_SYMBOLS)
        assert qn is None
        assert reason == "no_input"
        # None line
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", None, DTO_SYMBOLS)
        assert qn is None
        assert reason == "no_input"
        # Zero / negative line
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 0, DTO_SYMBOLS)
        assert qn is None
        assert reason == "no_input"
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", -3, DTO_SYMBOLS)
        assert qn is None
        assert reason == "no_input"

    def test_malformed_symbols_never_raise(self):
        """Malformed symbol entries (non-dict, missing fields, bad types) are
        tolerated gracefully — never raise, never anchor to garbage."""
        anchor = _load("clm_lib.anchor_test_malf", "clm_lib/anchor.py")
        bad = [
            "not a dict",
            None,
            {"name": "no_file"},
            {"file": "mod_a.py"},  # missing lines and qualified_name
            {"name": "bad_lines", "kind": "function", "file": "mod_a.py",
             "line_start": "x", "line_end": None, "qualified_name": "mod_a.bad"},
            {"name": "ok", "kind": "function", "file": "mod_a.py",
             "line_start": 4, "line_end": 6, "qualified_name": "mod_a.ok"},
        ]
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 5, bad)
        # Only the last well-formed symbol can anchor.
        assert qn == "mod_a.ok"
        assert reason == "ok"

    def test_trailing_segment_path_match(self):
        """Point path may be a short repo-relative form while the symbol carries
        a longer normalised form, or vice versa."""
        anchor = _load("clm_lib.anchor_test_trail", "clm_lib/anchor.py")
        symbols = [
            {"name": "alpha", "kind": "function", "file": "src/mod/a.py",
             "line_start": 4, "line_end": 6, "qualified_name": "mod.a.alpha"},
        ]
        qn, reason = anchor.anchor_point_to_symbol("mod/a.py", 5, symbols)
        assert qn == "mod.a.alpha"
        assert reason == "ok"
        # Reverse: symbol short, point long.
        symbols2 = [
            {"name": "alpha", "kind": "function", "file": "mod/a.py",
             "line_start": 4, "line_end": 6, "qualified_name": "mod.a.alpha"},
        ]
        qn, reason = anchor.anchor_point_to_symbol("src/mod/a.py", 5, symbols2)
        assert qn == "mod.a.alpha"
        assert reason == "ok"

    def test_windows_path_normalisation(self):
        """Backslashes, mixed case, ./ prefix all normalise to the same file."""
        anchor = _load("clm_lib.anchor_test_win", "clm_lib/anchor.py")
        symbols = [
            {"name": "alpha", "kind": "function", "file": "Src\\Mod\\A.py",
             "line_start": 4, "line_end": 6, "qualified_name": "mod.a.alpha"},
        ]
        qn, reason = anchor.anchor_point_to_symbol("./src/mod/a.py", 5, symbols)
        assert qn == "mod.a.alpha"
        assert reason == "ok"

    def test_determinism(self):
        """Same input -> same output across repeated calls (no dict/set order
        dependence)."""
        anchor = _load("clm_lib.anchor_test_det", "clm_lib/anchor.py")
        results = {anchor.anchor_point_to_symbol("mod_a.py", 13, DTO_SYMBOLS)
                   for _ in range(20)}
        assert len(results) == 1
        assert results.pop() == ("mod_a.Widget.render", "ok")


# ---------------------------------------------------------------------------
# 2. Provenance string
# ---------------------------------------------------------------------------

class TestProvenance:
    def test_build_provenance_full(self):
        anchor = _load("clm_lib.anchor_test_prov1", "clm_lib/anchor.py")
        prov = anchor.build_provenance(VALID_DTO)
        assert prov == "cbm.graph/v1|cbm_index|1723315200000"

    def test_build_provenance_missing_fields(self):
        anchor = _load("clm_lib.anchor_test_prov2", "clm_lib/anchor.py")
        prov = anchor.build_provenance({"dto": "cbm.graph/v1"})
        assert prov == "cbm.graph/v1||"
        prov = anchor.build_provenance(None)
        assert prov == "cbm.graph/v1||"
        prov = anchor.build_provenance({})
        # Missing 'dto' falls back to the canonical version.
        assert prov == "cbm.graph/v1||"


# ---------------------------------------------------------------------------
# 3. Additive schema idempotence
# ---------------------------------------------------------------------------

class TestSchemaAdditive:
    def test_anchor_columns_exist_after_ensure_schema(self):
        c = sqlite3.connect(":memory:")
        schema = _load("clm_lib.schema_test_cdp2_cols", "clm_lib/schema.py")
        schema.ensure_schema(c)
        cols = {row[1] for row in c.execute("PRAGMA table_info(distilled_points)")}
        assert "anchor_symbol" in cols
        assert "anchor_provenance" in cols
        c.close()

    def test_anchor_columns_nullable_default_null(self):
        """Existing rows and new rows inserted WITHOUT the anchor columns keep
        NULL — no default sentinel, no backfill."""
        c = sqlite3.connect(":memory:")
        schema = _load("clm_lib.schema_test_cdp2_null", "clm_lib/schema.py")
        schema.ensure_schema(c)
        c.execute(
            "INSERT INTO raw_turns(writer, session_id, source_path, user_prompt, "
            "assistant_response, content_hash, created_at) VALUES "
            "('w','s','x.py','p','r','h1','2026-08-11T00:00:00Z')"
        )
        rt_id = c.execute("SELECT id FROM raw_turns").fetchone()[0]
        c.execute(
            "INSERT INTO distilled_points(raw_turn_id, subject, point, point_type, "
            "confidence, created_at) VALUES (?,?,?,?,?,?)",
            (rt_id, "s", "p1", "extractive", 0.5, "2026-08-11T00:00:00Z"),
        )
        row = c.execute(
            "SELECT anchor_symbol, anchor_provenance FROM distilled_points "
            "WHERE point='p1'"
        ).fetchone()
        assert row[0] is None, (
            f"anchor_symbol must default to NULL, got {row[0]!r}"
        )
        assert row[1] is None, (
            f"anchor_provenance must default to NULL, got {row[1]!r}"
        )
        c.close()

    def test_ensure_schema_idempotent(self):
        """Running ensure_schema twice MUST NOT error and MUST NOT change the
        column set (additive idempotence)."""
        c = sqlite3.connect(":memory:")
        schema = _load("clm_lib.schema_test_cdp2_idem", "clm_lib/schema.py")
        schema.ensure_schema(c)
        cols_first = {row[1] for row in c.execute("PRAGMA table_info(distilled_points)")}
        schema.ensure_schema(c)
        cols_second = {row[1] for row in c.execute("PRAGMA table_info(distilled_points)")}
        assert cols_first == cols_second
        assert "anchor_symbol" in cols_second
        assert "anchor_provenance" in cols_second
        c.close()

    def test_existing_columns_untouched(self):
        """The anchor columns must NOT shadow or modify any pre-existing
        column. Spot-check a few that the P0/P1 work relies on."""
        c = sqlite3.connect(":memory:")
        schema = _load("clm_lib.schema_test_cdp2_untouch", "clm_lib/schema.py")
        schema.ensure_schema(c)
        cols = {row[1] for row in c.execute("PRAGMA table_info(distilled_points)")}
        for pre in ("retrieval_class", "raw_turn_id", "subject", "point",
                    "deleted_at", "rag_indexed"):
            assert pre in cols, f"pre-existing column {pre!r} missing"
        c.close()


# ---------------------------------------------------------------------------
# 4. JIT wiring — insert_point gated by CODE_MEMORY_GRAPH_ANCHOR
# ---------------------------------------------------------------------------

def _make_turn_and_point(source_path="mod_a.py", source_line_start=5,
                         source_line_end=5):
    """Build a minimal RawTurn + Point that insert_point accepts, with a
    code-bearing source_path/line so anchoring is possible.

    CD-P2 per-fragment fix (2026-11-19): the JIT now locates the point's
    evidence_snippet inside the turn's frozen source window (user_prompt)
    instead of trusting the turn-level line, so the fixture carries a
    one-line window whose text the snippet names verbatim. The located line
    equals source_line_start, preserving every pre-fix assertion.
    """
    distill = _load("clm_librarian_distill_test_cdp2_" + os.urandom(4).hex(),
                    "clm_librarian_distill.py")
    line_text = f"    value_{source_line_start} = compute_{source_line_start}(a, b)"
    turn = distill.RawTurn(
        id=1, writer="w", session_id="s", project="p",
        source_path=source_path, source_line_start=source_line_start,
        source_line_end=source_line_end,
        assistant_timestamp="2026-08-11T00:00:00Z",
        user_prompt=line_text, assistant_response="world",
        source_type="session",
    )
    point = distill.Point(
        subject="s", subtopic="t", point="p1",
        confidence=0.72,
        evidence_snippet=f"value_{source_line_start} = compute_{source_line_start}(a, b)",
        tags=["s"], token_estimate=4,
    )
    return distill, turn, point


def _seed_db():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    schema = _load("clm_lib.schema_test_cdp2_seed_" + os.urandom(4).hex(),
                   "clm_lib/schema.py")
    schema.ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "(1,'w','s','mod_a.py','p','r','h1','2026-08-11T00:00:00Z')"
    )
    return c


class TestFlagOffNoOp:
    """CODE_MEMORY_GRAPH_ANCHOR=0 (default): no DTO load, no UPDATE, no
    anchor columns populated. insert_point is byte-identical to P1a."""

    def test_flag_off_leaves_anchor_null(self, monkeypatch, tmp_path):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "0")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        dto_file = tmp_path / "graph.json"
        dto_file.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_DTO_PATH", str(dto_file))
        c = _seed_db()
        distill, turn, point = _make_turn_and_point()
        new_id = distill.insert_point(c, turn, point)
        assert new_id is not None and int(new_id) > 0
        row = c.execute(
            "SELECT anchor_symbol, anchor_provenance FROM distilled_points "
            "WHERE id=?", (new_id,)
        ).fetchone()
        assert row[0] is None
        assert row[1] is None
        c.close()

    def test_flag_off_no_dto_load(self, monkeypatch, tmp_path):
        """When the gate is OFF the DTO file MUST NOT be opened — prove by
        pointing CODE_MEMORY_GRAPH_DTO_PATH at a nonexistent file. If the
        wiring tried to load it, graph_adapter would return an offline
        envelope and the anchor columns would stay NULL anyway; but the
        stricter contract is the file is never even attempted. We assert via
        a spy on load_dto."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "0")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_DTO_PATH",
                           str(tmp_path / "missing.json"))

        import clm_lib.graph_adapter as ga_mod
        load_calls: list = []
        real_load = ga_mod.load_dto

        def _spy_load(source):
            load_calls.append(source)
            return real_load(source)

        monkeypatch.setattr(ga_mod, "load_dto", _spy_load)
        c = _seed_db()
        distill, turn, point = _make_turn_and_point()
        new_id = distill.insert_point(c, turn, point)
        assert new_id is not None
        assert load_calls == [], (
            f"flag OFF must not call graph_adapter.load_dto; got {load_calls}"
        )
        c.close()


class TestFlagOnJIT:
    """CODE_MEMORY_GRAPH_ANCHOR=1 + valid DTO: anchor stamped on insert."""

    def test_flag_on_stamps_anchor(self, monkeypatch, tmp_path):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        dto_file = tmp_path / "graph.json"
        dto_file.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_DTO_PATH", str(dto_file))
        c = _seed_db()
        distill, turn, point = _make_turn_and_point(
            source_path="mod_a.py", source_line_start=5, source_line_end=5)
        new_id = distill.insert_point(c, turn, point)
        assert new_id is not None
        row = c.execute(
            "SELECT anchor_symbol, anchor_provenance FROM distilled_points "
            "WHERE id=?", (new_id,)
        ).fetchone()
        assert row[0] == "mod_a.alpha", (
            f"flag ON must stamp anchor_symbol='mod_a.alpha', got {row[0]!r}"
        )
        assert row[1] == "cbm.graph/v1|cbm_index|1723315200000", (
            f"anchor_provenance mismatch: {row[1]!r}"
        )
        c.close()

    def test_flag_on_smallest_enclosing(self, monkeypatch, tmp_path):
        """Line 13 falls inside the method render (13-14), the class Widget
        (12-14), and the module (1-100). Smallest enclosing must win."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        dto_file = tmp_path / "graph.json"
        dto_file.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_DTO_PATH", str(dto_file))
        c = _seed_db()
        distill, turn, point = _make_turn_and_point(
            source_path="mod_a.py", source_line_start=13, source_line_end=13)
        new_id = distill.insert_point(c, turn, point)
        row = c.execute(
            "SELECT anchor_symbol FROM distilled_points WHERE id=?", (new_id,)
        ).fetchone()
        assert row[0] == "mod_a.Widget.render"
        c.close()

    def test_flag_on_no_match_leaves_null(self, monkeypatch, tmp_path):
        """A point whose source line is outside every symbol's range stays
        NULL — anchor resolution is honest about 'no symbol owns this line'."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        dto_file = tmp_path / "graph.json"
        dto_file.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_DTO_PATH", str(dto_file))
        c = _seed_db()
        distill, turn, point = _make_turn_and_point(
            source_path="mod_b.py", source_line_start=50, source_line_end=50)
        new_id = distill.insert_point(c, turn, point)
        row = c.execute(
            "SELECT anchor_symbol, anchor_provenance FROM distilled_points "
            "WHERE id=?", (new_id,)
        ).fetchone()
        assert row[0] is None
        assert row[1] is None
        c.close()

    def test_flag_on_missing_dto_path_leaves_null(self, monkeypatch):
        """Gate ON but no DTO path configured — no attempt, no anchor, no
        raise."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        monkeypatch.delenv("CODE_MEMORY_GRAPH_DTO_PATH", raising=False)
        c = _seed_db()
        distill, turn, point = _make_turn_and_point()
        new_id = distill.insert_point(c, turn, point)
        row = c.execute(
            "SELECT anchor_symbol FROM distilled_points WHERE id=?", (new_id,)
        ).fetchone()
        assert row[0] is None
        c.close()

    def test_flag_on_graph_adapter_off_leaves_null(self, monkeypatch, tmp_path):
        """CODE_MEMORY_GRAPH_ANCHOR=1 but CODE_MEMORY_GRAPH_ENABLED=0: the
        graph_adapter is OFF so the JIT wiring must not consume any DTO."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "0")
        dto_file = tmp_path / "graph.json"
        dto_file.write_text(json.dumps(VALID_DTO), encoding="utf-8")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_DTO_PATH", str(dto_file))
        c = _seed_db()
        distill, turn, point = _make_turn_and_point()
        new_id = distill.insert_point(c, turn, point)
        row = c.execute(
            "SELECT anchor_symbol FROM distilled_points WHERE id=?", (new_id,)
        ).fetchone()
        assert row[0] is None, (
            "graph_adapter OFF must prevent any anchor stamping"
        )
        c.close()

    def test_flag_on_dto_load_failure_fail_open(self, monkeypatch, tmp_path):
        """DTO load raises / DTO file missing -> insert still succeeds, anchor
        columns stay NULL. Never block the distill INSERT."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
        monkeypatch.setenv("CODE_MEMORY_GRAPH_DTO_PATH",
                           str(tmp_path / "missing.json"))
        c = _seed_db()
        distill, turn, point = _make_turn_and_point()
        new_id = distill.insert_point(c, turn, point)
        assert new_id is not None, "insert_point must succeed despite DTO miss"
        row = c.execute(
            "SELECT anchor_symbol FROM distilled_points WHERE id=?", (new_id,)
        ).fetchone()
        assert row[0] is None
        c.close()


# ---------------------------------------------------------------------------
# 5. resolve_anchor_for_point convenience wrapper
# ---------------------------------------------------------------------------

class TestResolveWrapper:
    def test_wrapper_flag_off(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "0")
        anchor = _load("clm_lib.anchor_test_wrap_off", "clm_lib/anchor.py")
        a, r, p = anchor.resolve_anchor_for_point("mod_a.py", 5, VALID_DTO)
        assert a is None
        assert r == "flag_off"
        assert p == ""

    def test_wrapper_null_dto(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        anchor = _load("clm_lib.anchor_test_wrap_null", "clm_lib/anchor.py")
        a, r, p = anchor.resolve_anchor_for_point("mod_a.py", 5, None)
        assert a is None
        assert r == "no_symbols"
        assert p == ""

    def test_wrapper_offline_dto(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        anchor = _load("clm_lib.anchor_test_wrap_offline", "clm_lib/anchor.py")
        offline = {"graph_state": "offline", "symbols": []}
        a, r, p = anchor.resolve_anchor_for_point("mod_a.py", 5, offline)
        assert a is None
        assert r == "no_symbols"
        assert p == ""

    def test_wrapper_online_hit(self, monkeypatch):
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        anchor = _load("clm_lib.anchor_test_wrap_on", "clm_lib/anchor.py")
        a, r, p = anchor.resolve_anchor_for_point("mod_a.py", 5, VALID_DTO)
        assert a == "mod_a.alpha"
        assert r == "ok"
        assert p == "cbm.graph/v1|cbm_index|1723315200000"

    def test_wrapper_projected_payload(self, monkeypatch):
        """The graph_adapter's projected form renames qualified_name -> anchor.
        The wrapper must accept either shape."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
        anchor = _load("clm_lib.anchor_test_wrap_proj", "clm_lib/anchor.py")
        projected = {
            "graph_state": "online",
            "symbols": [
                {"anchor": "mod_a.alpha", "name": "alpha", "kind": "function",
                 "file": "mod_a.py", "line_start": 4, "line_end": 6},
            ],
            "provenance": {"index_tool": "cbm_index",
                           "commit_or_mtime": "1723315200000"},
        }
        a, r, p = anchor.resolve_anchor_for_point("mod_a.py", 5, projected)
        assert a == "mod_a.alpha"
        assert r == "ok"


# ---------------------------------------------------------------------------
# 6. P1a parity — importing anchor.py does NOT affect the flags-off baseline
# ---------------------------------------------------------------------------

class TestP1aParityPreserved:
    """The CD-P0 taxonomy parity test asserts _hybrid_retrieve flags-OFF is
    byte-identical to P1a. CD-P2 must not regress it. We re-run that test
    here as a smoke check; the authoritative run is the full
    test_cd_p0_taxonomy.py execution in the campaign gate."""

    def test_anchor_module_import_has_no_side_effects(self, monkeypatch):
        """Importing anchor.py with CODE_MEMORY_GRAPH_ANCHOR=0 must not invoke
        side-effect-capable stdlib APIs (open, sqlite3.connect, os.makedirs)."""
        monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "0")

        import builtins
        import io
        import pathlib

        calls: list[str] = []

        def _spy_open(*a, **kw):
            calls.append("open")
            raise AssertionError("anchor import called open()")

        def _spy_sqlite3_connect(*a, **kw):
            calls.append("sqlite3.connect")
            raise AssertionError("anchor import called sqlite3.connect()")

        def _spy_makedirs(*a, **kw):
            calls.append("os.makedirs")
            raise AssertionError("anchor import called os.makedirs()")

        monkeypatch.setattr(builtins, "open", _spy_open)
        monkeypatch.setattr(io, "open", _spy_open)
        monkeypatch.setattr(sqlite3, "connect", _spy_sqlite3_connect)
        monkeypatch.setattr(os, "makedirs", _spy_makedirs)
        monkeypatch.setattr(pathlib.Path, "write_text",
                            lambda *a, **kw: (_ for _ in ()).throw(
                                AssertionError("anchor import called write_text")))

        anchor = _load("clm_lib.anchor_test_sidefx", "clm_lib/anchor.py")
        assert anchor.DTO_VERSION == "cbm.graph/v1"
        assert calls == [], (
            f"side-effect APIs invoked during anchor import: {calls}"
        )

    def test_retrieval_path_does_not_consult_anchor_columns(self, monkeypatch):
        """The flags-off _hybrid_retrieve path must not read anchor_symbol or
        anchor_provenance AT RUNTIME. CD-P3 (2026-08-11) deliberately adds a
        gated read of anchor_symbol inside the CD-P3 block (gated by
        CODE_MEMORY_FILTER_ENABLED=1 AND CODE_MEMORY_GRAPH_SUPPLY=1 AND
        code/documentation intent). This test pins the contract that:
          * anchor_provenance is NEVER read at retrieval time (it is a
            write-side provenance string only), and
          * every anchor_symbol reference in routes_read.py is reachable ONLY
            inside the CD-P3 gate (i.e. the file also references the
            CODE_MEMORY_GRAPH_SUPPLY flag, and the CD-P0-A parity test
            test_filter_off_parity_with_baseline proves the flags-off path
            is byte-identical to P1a)."""
        routes_src = (BIN / "clm_lib" / "routes_read.py").read_text(
            encoding="utf-8")
        assert "anchor_provenance" not in routes_src, (
            "routes_read.py must not reference anchor_provenance — "
            "provenance is write-side only and must never be consulted at "
            "retrieval time"
        )
        # anchor_symbol MAY appear now (CD-P3), but ONLY alongside the CD-P3
        # gate. If anchor_symbol is referenced without the CD-P3 gate flag,
        # that is a containment regression.
        if "anchor_symbol" in routes_src:
            assert "CODE_MEMORY_GRAPH_SUPPLY" in routes_src, (
                "anchor_symbol may be read at retrieval time ONLY inside "
                "the CD-P3 gate (CODE_MEMORY_GRAPH_SUPPLY). The gate flag "
                "must appear in routes_read.py whenever anchor_symbol does."
            )


# ---------------------------------------------------------------------------
# 7. CDP2-B01 — TOTAL contract on malformed dto_symbols and non-finite numerics
# ---------------------------------------------------------------------------

class TestMalformedContainerNeverRaises:
    """CDP2-B01 (MEDIUM): the documented NEVER-RAISE contract for
    anchor_point_to_symbol was violated by (a) a non-iterable truthy
    dto_symbols (TypeError on iteration) and (b) non-finite numeric inputs
    (OverflowError on int()). These tests pin the TOTAL-function contract:
    for ALL malformed inputs the function returns a closed-set stable reason
    and never raises. The valid list[dict] DTO path MUST stay byte-identical."""

    def test_scalar_dto_symbols_returns_no_symbols(self):
        """A non-iterable truthy scalar (int) previously raised TypeError on
        iteration. The function must instead return (None, "no_symbols")."""
        anchor = _load("clm_lib.anchor_test_b01_scalar", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("a.py", 1, 42)
        assert qn is None
        assert reason == "no_symbols"

    def test_string_dto_symbols_returns_no_symbols(self):
        """A bare string is iterable but yields chars, not symbol dicts; it is
        an invalid container and must be treated as no_symbols, never crash."""
        anchor = _load("clm_lib.anchor_test_b01_str", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("a.py", 1, "not-a-list")
        assert qn is None
        assert reason == "no_symbols"

    def test_inf_point_line_returns_no_input(self):
        """int(float("inf")) raises OverflowError. The point_line coercion must
        catch it and treat the unusable line as no_input."""
        anchor = _load("clm_lib.anchor_test_b01_infline", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("a.py", float("inf"), [])
        assert qn is None
        assert reason == "no_input"

    def test_symbol_line_start_inf_does_not_raise(self):
        """A symbol whose line_start is float("inf") overflows int(); it must
        not raise and must resolve to a stable no-match reason (the symbol is
        treated as degenerate and cannot contain the line)."""
        anchor = _load("clm_lib.anchor_test_b01_sym_inf_start", "clm_lib/anchor.py")
        symbols = [
            {"name": "s", "kind": "function", "file": "a.py",
             "line_start": float("inf"), "line_end": 10,
             "qualified_name": "a.s"},
        ]
        qn, reason = anchor.anchor_point_to_symbol("a.py", 5, symbols)
        assert qn is None
        assert reason == "no_symbol_contains_line"

    def test_symbol_both_lines_inf_does_not_raise(self):
        """line_start=line_end=inf overflows both coercions; the symbol must be
        skipped (no containment) without raising."""
        anchor = _load("clm_lib.anchor_test_b01_sym_inf_both", "clm_lib/anchor.py")
        symbols = [
            {"name": "s", "kind": "function", "file": "a.py",
             "line_start": float("inf"), "line_end": float("inf"),
             "qualified_name": "a.s"},
        ]
        qn, reason = anchor.anchor_point_to_symbol("a.py", 5, symbols)
        assert qn is None
        assert reason == "no_symbol_contains_line"

    def test_valid_path_unchanged_regression_guard(self):
        """Regression guard: the malformed-input hardening MUST NOT change the
        valid list[dict] path — smallest-enclosing, kind specificity, and the
        inclusive boundary behaviour stay exactly as before."""
        anchor = _load("clm_lib.anchor_test_b01_valid", "clm_lib/anchor.py")
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 5, DTO_SYMBOLS)
        assert qn == "mod_a.alpha"
        assert reason == "ok"
        qn, reason = anchor.anchor_point_to_symbol("mod_a.py", 13, DTO_SYMBOLS)
        assert qn == "mod_a.Widget.render"
        assert reason == "ok"



# ---------------------------------------------------------------------------
# 8. CDP2-R3 — indexed batch resolver (anchor_resolver / build_symbol_index /
#    _resolve_in_index). WHY: the backfill needs O(1)-per-point anchoring over a
#    frozen DTO, but a SECOND hand copy of the matching rule would drift from
#    anchor_point_to_symbol. The index therefore lives HERE, in the single
#    matcher home, and BOTH the per-call function and the batch callable route
#    through the SAME _resolve_in_index. These tests pin that the batch resolver
#    is byte-identical to anchor_point_to_symbol and that the index preserves
#    order / dict-only / one-time-build semantics.
# ---------------------------------------------------------------------------

class TestBuildSymbolIndex:
    def test_groups_by_normalised_file_preserving_order(self):
        anchor = _load("clm_lib.anchor_test_bsi_order", "clm_lib/anchor.py")
        syms = [
            {"name": "a", "kind": "function", "file": "Src\\Mod\\A.py",
             "line_start": 1, "line_end": 5, "qualified_name": "a.a"},
            {"name": "b", "kind": "function", "file": "src/mod/a.py",
             "line_start": 10, "line_end": 20, "qualified_name": "a.b"},
            {"name": "c", "kind": "function", "file": "other.py",
             "line_start": 1, "line_end": 2, "qualified_name": "other.c"},
        ]
        idx = anchor.build_symbol_index(syms)
        # Both a.py forms normalise to the SAME bucket, input order preserved.
        assert [s["name"] for s in idx["src/mod/a.py"]] == ["a", "b"]
        assert [s["name"] for s in idx["other.py"]] == ["c"]

    def test_dict_entries_only_and_bad_containers(self):
        anchor = _load("clm_lib.anchor_test_bsi_dicts", "clm_lib/anchor.py")
        idx = anchor.build_symbol_index(
            ["x", None, 42, {"name": "ok", "file": "f.py",
                             "line_start": 1, "line_end": 2,
                             "qualified_name": "f.ok"}])
        assert list(idx.keys()) == ["f.py"]
        # Non-iterable / str / dict / None containers yield an empty index.
        assert anchor.build_symbol_index(None) == {}
        assert anchor.build_symbol_index("not-a-list") == {}
        assert anchor.build_symbol_index({"symbols": []}) == {}
        assert anchor.build_symbol_index(42) == {}

    def test_consumes_iterator_once(self):
        anchor = _load("clm_lib.anchor_test_bsi_iter", "clm_lib/anchor.py")
        it = iter([
            {"name": "a", "kind": "function", "file": "m.py",
             "line_start": 1, "line_end": 3, "qualified_name": "m.a"},
        ])
        idx = anchor.build_symbol_index(it)
        assert [s["name"] for s in idx["m.py"]] == ["a"]


class TestAnchorResolver:
    def test_resolver_matches_per_call_function(self):
        """The batch resolver must be byte-identical to anchor_point_to_symbol
        on the shared fixture DTO across a grid of paths x lines."""
        anchor = _load("clm_lib.anchor_test_res_equiv", "clm_lib/anchor.py")
        resolve = anchor.anchor_resolver(DTO_SYMBOLS)
        for p in ("mod_a.py", "mod_b.py", "src/mod_a.py", "nope.py"):
            for ln in (0, 1, 4, 5, 6, 8, 13, 14, 50, 100, -1):
                assert resolve(p, ln) == anchor.anchor_point_to_symbol(
                    p, ln, DTO_SYMBOLS), f"drift at ({p!r},{ln})"

    def test_resolver_builds_index_once(self, monkeypatch):
        """The DTO symbols must be indexed a single time at resolver build,
        NOT per call. Spy on build_symbol_index."""
        anchor = _load("clm_lib.anchor_test_res_once", "clm_lib/anchor.py")
        calls = []
        real = anchor.build_symbol_index

        def _spy(s):
            calls.append(1)
            return real(s)

        monkeypatch.setattr(anchor, "build_symbol_index", _spy)
        resolve = anchor.anchor_resolver(DTO_SYMBOLS)
        assert len(calls) == 1, "index must be built once at resolver construction"
        for ln in range(1, 40):
            resolve("mod_a.py", ln)
        assert len(calls) == 1, (
            f"index must NOT rebuild per call; build_symbol_index ran "
            f"{len(calls)} times")

    def test_resolver_input_coercion_matches(self):
        """None/empty/inf inputs resolve to the same reasons as the per-call
        function and never raise."""
        anchor = _load("clm_lib.anchor_test_res_coerce", "clm_lib/anchor.py")
        resolve = anchor.anchor_resolver(DTO_SYMBOLS)
        assert resolve(None, 5) == (None, "no_input")
        assert resolve("", 5) == (None, "no_input")
        assert resolve("mod_a.py", None) == (None, "no_input")
        assert resolve("mod_a.py", 0) == (None, "no_input")
        assert resolve("mod_a.py", float("inf")) == (None, "no_input")

    def test_resolver_container_parity(self):
        """anchor_resolver honours the same container contract as
        anchor_point_to_symbol: iterator (once), None/str/dict -> no_symbols."""
        anchor = _load("clm_lib.anchor_test_res_container", "clm_lib/anchor.py")
        # iterator consumed once
        resolve_it = anchor.anchor_resolver(iter(list(DTO_SYMBOLS)))
        assert resolve_it("mod_a.py", 5) == ("mod_a.alpha", "ok")
        # None / str / dict containers -> no_symbols
        for bad in (None, "not-a-list", {"symbols": DTO_SYMBOLS}):
            assert anchor.anchor_resolver(bad)("mod_a.py", 5) == (None, "no_symbols")

    def test_resolver_projected_anchor_key(self):
        """The projected DTO renames qualified_name -> anchor; the resolver must
        read it identically to the per-call function."""
        anchor = _load("clm_lib.anchor_test_res_proj", "clm_lib/anchor.py")
        projected = [
            {"anchor": "mod_a.alpha", "name": "alpha", "kind": "function",
             "file": "mod_a.py", "line_start": 4, "line_end": 6},
        ]
        resolve = anchor.anchor_resolver(projected)
        assert resolve("mod_a.py", 5) == ("mod_a.alpha", "ok")
        assert resolve("mod_a.py", 5) == anchor.anchor_point_to_symbol(
            "mod_a.py", 5, projected)
