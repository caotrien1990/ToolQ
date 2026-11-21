"""Per-fragment anchor selection tests (CD-P2 fix, ANCHOR_CLAIM_OPE_20261119).

WHY: D1 — the old JIT/backfill resolved ONE turn-level representative line
for every point of a turn, so fragments from different functions inherited
the first line's symbol (52 consecutive fails, one anchor, 3 ranges). These
tests pin: (1) each point resolves from its OWN evidence_snippet line;
(2) ambiguous/unlocatable fragments are left NULL, never guessed;
(3) D2 — a DTO postdating the turn must pass the live-file cross-check.
The matcher (clm_lib.anchor) is untouched and not re-tested here.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
SCRIPT = BIN / "clm_p4_anchor_backfill.py"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None
PY = sys.executable or "python"


def _load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, BIN / rel)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _frag():
    return _load("clm_lib.anchor_fragment_test_" + os.urandom(4).hex(),
                 "clm_lib/anchor_fragment.py")


# Window frozen at lines 4..10; alpha owns 4-6, beta owns 8-9.
WINDOW_LINES = [
    "def alpha():",
    "    value_a = compute_alpha(x)",
    "    return value_a + offset_adjust",
    "",
    "def beta():",
    "    value_b = compute_beta(y)",
    "    return value_b + offset_adjust",
]
WINDOW = "\n".join(WINDOW_LINES)
SNIP_A = "value_a = compute_alpha(x)"
SNIP_B = "value_b = compute_beta(y)"
SNIP_MULTI = SNIP_A + chr(10) + "return value_a + offset_adjust"
SNIP_ELL = "1. " + SNIP_A + " ... return value_a + offset_adjust"
DUP_LINES = [
    "    dup_marker = same_text(q)",
    "    other_line = zzz()",
    "    dup_marker = same_text(q)",
]
DUP_WINDOW = "\n".join(DUP_LINES)
SNIP_DUP = "dup_marker = same_text(q)"

OLD_MTIME = "1723315200000"   # 2024-08-10, predates every 2026 turn
NEW_MTIME = "1795037410788"   # 2026-11-18, postdates the 2026-08-11 turns
TURN_TIME = "2026-08-11T00:00:00Z"


def _symbols(file="mod_a.py"):
    return [
        {"name": "alpha", "kind": "function", "file": file,
         "line_start": 4, "line_end": 6, "qualified_name": "mod_a.alpha"},
        {"name": "beta", "kind": "function", "file": file,
         "line_start": 8, "line_end": 9, "qualified_name": "mod_a.beta"},
    ]


def _dto_payload(file="mod_a.py", mtime=OLD_MTIME):
    syms = _symbols(file)
    return {
        "dto": "cbm.graph/v1",
        "generated_for": "D:/test/project",
        "symbols": syms,
        "edges": [],
        "provenance": {
            "index_tool": "cbm_index",
            "commit_or_mtime": mtime,
            "counts": {"symbols": len(syms), "edges": 0, "files": 1},
        },
    }


def _write_dto(tmp_path, payload):
    p = tmp_path / "dto.json"
    p.write_text(json.dumps(payload), encoding="utf-8")
    return p


def _seed_rows(conn, window, start, end, snippets, source_path="mod_a.py"):
    conn.execute(
        "INSERT INTO raw_turns(writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at, source_line_start, "
        "source_line_end) VALUES ('w','s',?, ?,'r','h1',?,?,?)",
        (source_path, window, TURN_TIME, start, end))
    rt_id = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    for i, snip in enumerate(snippets):
        conn.execute(
            "INSERT INTO distilled_points(raw_turn_id, subject, point, "
            "point_type, confidence, created_at, evidence_snippet) "
            "VALUES (?,?,?,?,?,?,?)",
            (rt_id, f"s{i}", f"pt-{i}", "extractive", 0.5, TURN_TIME, snip))
    conn.commit()
    return rt_id


def _build_db(db_path, window, start, end, snippets, source_path="mod_a.py"):
    schema = _load("clm_lib.schema_frag_" + os.urandom(4).hex(),
                   "clm_lib/schema.py")
    conn = sqlite3.connect(str(db_path))
    schema.ensure_schema(conn)
    _seed_rows(conn, window, start, end, snippets, source_path)
    conn.close()
    return db_path


def _run_cli(args, env=None):
    full_env = dict(os.environ)
    for k in ("CODE_MEMORY_GRAPH_MAX_BYTES", "CODE_MEMORY_GRAPH_ENABLED",
              "CODE_MEMORY_GRAPH_ANCHOR", "CODE_MEMORY_GRAPH_DTO_PATH"):
        full_env.pop(k, None)
    if env:
        full_env.update(env)
    return subprocess.run([PY, str(SCRIPT), *args], capture_output=True,
                          text=True, env=full_env, timeout=120)


# ---------------------------------------------------------------------------
# 1. locate_fragment_line — the per-fragment rule
# ---------------------------------------------------------------------------

class TestLocateFragment:
    def test_unique_fragment_returns_absolute_line(self):
        f = _frag()
        assert f.locate_fragment_line(WINDOW, 4, SNIP_A) == (5, "ok")
        assert f.locate_fragment_line(WINDOW, 4, SNIP_B) == (9, "ok")

    def test_multiline_contiguous_excerpt_returns_first_line(self):
        f = _frag()
        assert f.locate_fragment_line(WINDOW, 4, SNIP_MULTI) == (5, "ok")

    def test_ellipsis_and_numbering_segments(self):
        f = _frag()
        assert f.locate_fragment_line(WINDOW, 4, SNIP_ELL) == (5, "ok")

    def test_ambiguous_fragment_left_alone(self):
        """WHY (claim §4 step 2): text occurring twice in the window must
        NOT be guessed — leave alone + log."""
        f = _frag()
        line, reason = f.locate_fragment_line(DUP_WINDOW, 4, SNIP_DUP)
        assert line is None
        assert reason == "fragment_ambiguous"

    def test_not_found(self):
        f = _frag()
        assert f.locate_fragment_line(WINDOW, 4, "no_such_text_anywhere(x)") == (
            None, "fragment_not_found")

    def test_no_window(self):
        f = _frag()
        assert f.locate_fragment_line("", 4, SNIP_A) == (None, "no_window")
        assert f.locate_fragment_line(WINDOW, 0, SNIP_A) == (None, "no_window")
        assert f.locate_fragment_line(WINDOW, None, SNIP_A) == (None, "no_window")

    def test_no_snippet(self):
        f = _frag()
        assert f.locate_fragment_line(WINDOW, 4, "") == (None, "no_snippet")
        assert f.locate_fragment_line(WINDOW, 4, "e") == (None, "no_snippet")

    def test_whitespace_normalisation(self):
        f = _frag()
        snip = "value_a  =   compute_alpha(x)"
        assert f.locate_fragment_line(WINDOW, 4, snip) == (5, "ok")


# ---------------------------------------------------------------------------
# 2. D2 — DTO revision binding + live cross-check
# ---------------------------------------------------------------------------

class TestDtoBinding:
    def test_older_dto_does_not_postdate(self):
        f = _frag()
        assert f.dto_postdates_turn(_dto_payload(), TURN_TIME) is False

    def test_newer_dto_postdates(self):
        f = _frag()
        assert f.dto_postdates_turn(_dto_payload(mtime=NEW_MTIME), TURN_TIME) is True

    def test_unknown_revision_requires_check(self):
        f = _frag()
        assert f.dto_postdates_turn(_dto_payload(mtime="abc123def"), TURN_TIME) is True
        assert f.dto_postdates_turn(_dto_payload(), None) is True
        assert f.dto_postdates_turn(None, TURN_TIME) is True

    def test_naive_timestamp_is_utc(self):
        f = _frag()
        assert f.dto_postdates_turn(_dto_payload(), "2026-08-11T00:00:00") is False

    def test_crosscheck_agree(self, tmp_path):
        f = _frag()
        live = tmp_path / "mod_a.py"
        live.write_text(WINDOW, encoding="utf-8")
        ok, reason = f.live_source_crosscheck(
            str(live), SNIP_A, lambda p, l: ("mod_a.alpha", "ok"), "mod_a.alpha")
        assert ok is True and reason == "ok"

    def test_crosscheck_mismatch(self, tmp_path):
        f = _frag()
        live = tmp_path / "mod_a.py"
        live.write_text(WINDOW, encoding="utf-8")
        ok, reason = f.live_source_crosscheck(
            str(live), SNIP_A, lambda p, l: ("mod_a.beta", "ok"), "mod_a.alpha")
        assert ok is False and reason == "drift_anchor_mismatch"

    def test_crosscheck_unreadable_and_absent(self, tmp_path):
        f = _frag()
        ok, reason = f.live_source_crosscheck(
            str(tmp_path / "missing.py"), SNIP_A,
            lambda p, l: ("mod_a.alpha", "ok"), "mod_a.alpha")
        assert ok is False and reason == "drift_live_unreadable"
        live = tmp_path / "other.py"
        live.write_text("nothing relevant here\n", encoding="utf-8")
        ok, reason = f.live_source_crosscheck(
            str(live), SNIP_A, lambda p, l: ("mod_a.alpha", "ok"), "mod_a.alpha")
        assert ok is False and reason == "drift_fragment_not_found"

    def test_crosscheck_file_cache(self, tmp_path):
        f = _frag()
        live = tmp_path / "mod_a.py"
        live.write_text(WINDOW, encoding="utf-8")
        cache = {}
        ok1, _ = f.live_source_crosscheck(
            str(live), SNIP_A, lambda p, l: ("mod_a.alpha", "ok"),
            "mod_a.alpha", file_cache=cache)
        live.unlink()
        ok2, _ = f.live_source_crosscheck(
            str(live), SNIP_A, lambda p, l: ("mod_a.alpha", "ok"),
            "mod_a.alpha", file_cache=cache)
        assert ok1 is True and ok2 is True, "cache must amortise the read"


# ---------------------------------------------------------------------------
# 3. JIT integration — D1 regression: one turn, two fragments, two anchors
# ---------------------------------------------------------------------------

def _jit_env(monkeypatch, dto_file):
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ANCHOR", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_ENABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_GRAPH_DTO_PATH", str(dto_file))


def _jit_turn_and_points(distill, source_path="mod_a.py", window=WINDOW,
                         start=4, end=10):
    turn = distill.RawTurn(
        id=1, writer="w", session_id="s", project="p",
        source_path=source_path, source_line_start=start, source_line_end=end,
        assistant_timestamp=TURN_TIME, user_prompt=window,
        assistant_response="", source_type="file")
    pa = distill.Point(subject="s", subtopic="t", point="pA", confidence=0.8,
                       evidence_snippet=SNIP_A, tags=["s"], token_estimate=4)
    pb = distill.Point(subject="s", subtopic="t", point="pB", confidence=0.8,
                       evidence_snippet=SNIP_B, tags=["s"], token_estimate=4)
    return turn, pa, pb


def _seed_mem(source_path="mod_a.py", window=WINDOW, start=4, end=10):
    schema = _load("clm_lib.schema_fragmem_" + os.urandom(4).hex(),
                   "clm_lib/schema.py")
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    schema.ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "(1,'w','s',?, ?,'r','h1',?)", (source_path, window, TURN_TIME))
    return c


class TestJITPerFragment:
    def test_one_turn_two_fragments_two_anchors(self, monkeypatch, tmp_path):
        """THE D1 regression: pre-fix, both points inherited the line-4
        anchor (mod_a.alpha). Post-fix each point resolves its own line."""
        dto_file = _write_dto(tmp_path, _dto_payload())
        _jit_env(monkeypatch, dto_file)
        distill = _load("clm_librarian_distill_frag_" + os.urandom(4).hex(),
                        "clm_librarian_distill.py")
        c = _seed_mem()
        turn, pa, pb = _jit_turn_and_points(distill)
        ida = distill.insert_point(c, turn, pa)
        idb = distill.insert_point(c, turn, pb)
        rows = dict(c.execute(
            "SELECT id, anchor_symbol FROM distilled_points").fetchall())
        assert rows[ida] == "mod_a.alpha"
        assert rows[idb] == "mod_a.beta"
        c.close()

    def test_ambiguous_fragment_left_null(self, monkeypatch, tmp_path):
        dto_file = _write_dto(tmp_path, _dto_payload())
        _jit_env(monkeypatch, dto_file)
        distill = _load("clm_librarian_distill_fragamb_" + os.urandom(4).hex(),
                        "clm_librarian_distill.py")
        c = _seed_mem(window=DUP_WINDOW, start=4, end=6)
        turn, pa, _ = _jit_turn_and_points(distill, window=DUP_WINDOW, start=4, end=6)
        pa.evidence_snippet = SNIP_DUP
        ida = distill.insert_point(c, turn, pa)
        row = c.execute("SELECT anchor_symbol FROM distilled_points WHERE id=?",
                        (ida,)).fetchone()
        assert row[0] is None, "ambiguous fragment must stay NULL"
        c.close()

    def test_d2_newer_dto_live_agrees_stamps(self, monkeypatch, tmp_path):
        live = tmp_path / "live_mod.py"
        live.write_text(chr(10) * 3 + WINDOW, encoding="utf-8")
        dto_file = _write_dto(tmp_path, _dto_payload(file=str(live), mtime=NEW_MTIME))
        _jit_env(monkeypatch, dto_file)
        distill = _load("clm_librarian_distill_fragd2ok_" + os.urandom(4).hex(),
                        "clm_librarian_distill.py")
        c = _seed_mem(source_path=str(live))
        turn, pa, _ = _jit_turn_and_points(distill, source_path=str(live))
        ida = distill.insert_point(c, turn, pa)
        row = c.execute("SELECT anchor_symbol FROM distilled_points WHERE id=?",
                        (ida,)).fetchone()
        assert row[0] == "mod_a.alpha"
        c.close()

    def test_d2_newer_dto_live_drift_left_null(self, monkeypatch, tmp_path):
        """Live file shifted +6 lines: the fragment now sits in beta (8-9),
        disagreeing with the window resolution (alpha) -> must NOT stamp."""
        live = tmp_path / "live_mod.py"
        live.write_text(chr(10) * 6 + WINDOW, encoding="utf-8")
        dto_file = _write_dto(tmp_path, _dto_payload(file=str(live), mtime=NEW_MTIME))
        _jit_env(monkeypatch, dto_file)
        distill = _load("clm_librarian_distill_fragd2bad_" + os.urandom(4).hex(),
                        "clm_librarian_distill.py")
        c = _seed_mem(source_path=str(live))
        turn, pa, _ = _jit_turn_and_points(distill, source_path=str(live))
        ida = distill.insert_point(c, turn, pa)
        row = c.execute("SELECT anchor_symbol FROM distilled_points WHERE id=?",
                        (ida,)).fetchone()
        assert row[0] is None, "D2 drift must leave the anchor NULL"
        c.close()


# ---------------------------------------------------------------------------
# 4. Backfill mirror — same rule through the operator CLI
# ---------------------------------------------------------------------------

class TestBackfillPerFragment:
    def test_two_fragments_two_anchors(self, tmp_path):
        dto = _write_dto(tmp_path, _dto_payload())
        db = _build_db(tmp_path / "lib.db", WINDOW, 4, 10, [SNIP_A, SNIP_B])
        cp = _run_cli(["--db", str(db), "--dto", str(dto), "--apply"])
        rep = json.loads(cp.stdout)
        assert cp.returncode == 0, cp.stderr
        assert rep["applied"] == 2
        conn = sqlite3.connect(str(db))
        rows = conn.execute(
            "SELECT point, anchor_symbol FROM distilled_points ORDER BY id").fetchall()
        conn.close()
        assert rows[0] == ("pt-0", "mod_a.alpha")
        assert rows[1] == ("pt-1", "mod_a.beta")

    def test_ambiguous_fragment_skipped(self, tmp_path):
        dto = _write_dto(tmp_path, _dto_payload())
        db = _build_db(tmp_path / "lib.db", DUP_WINDOW, 4, 6, [SNIP_DUP])
        cp = _run_cli(["--db", str(db), "--dto", str(dto), "--apply"])
        rep = json.loads(cp.stdout)
        assert cp.returncode == 0, cp.stderr
        assert rep["applied"] == 0
        assert rep["skipped_no_input"] == 1
        assert rep["reason_histogram"].get("fragment_ambiguous") == 1
        conn = sqlite3.connect(str(db))
        n = conn.execute("SELECT COUNT(*) FROM distilled_points "
                         "WHERE anchor_symbol IS NOT NULL").fetchone()[0]
        conn.close()
        assert n == 0

    def test_d2_drift_skipped_with_reason(self, tmp_path):
        live = tmp_path / "live_mod.py"
        live.write_text(chr(10) * 6 + WINDOW, encoding="utf-8")
        dto = _write_dto(tmp_path, _dto_payload(file=str(live), mtime=NEW_MTIME))
        db = _build_db(tmp_path / "lib.db", WINDOW, 4, 10, [SNIP_A],
                       source_path=str(live))
        cp = _run_cli(["--db", str(db), "--dto", str(dto), "--apply"])
        rep = json.loads(cp.stdout)
        assert cp.returncode == 0, cp.stderr
        assert rep["applied"] == 0
        assert rep["reason_histogram"].get("drift_anchor_mismatch") == 1
        conn = sqlite3.connect(str(db))
        n = conn.execute("SELECT COUNT(*) FROM distilled_points "
                         "WHERE anchor_symbol IS NOT NULL").fetchone()[0]
        conn.close()
        assert n == 0
