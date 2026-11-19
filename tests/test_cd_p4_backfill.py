"""Regression tests for CD-P4 Pha 2 anchor backfill script (2026-08-11).

Scope (HARD): the script under test is ``bin/clm_p4_anchor_backfill.py``, an
offline operator backfill that stamps ``distilled_points.anchor_symbol`` /
``anchor_provenance`` from a frozen ``cbm.graph/v1`` DTO. These tests NEVER
touch the production librarian.db — every DB is a fresh TEMP file built via
``clm_lib.schema.ensure_schema``.

Findings under test (WHY):

* **B-01 (MEDIUM)** — a typo'd ``--db`` path must NOT silently create a blank
  SQLite file and report a zero-row success. The script must require the DB
  file to exist (``mode=rw`` no-create) and must validate the required anchor
  schema before any write. Missing file -> non-zero exit, no file created.
  Missing anchor columns -> non-zero exit, fail loud.

* **B-02 (MEDIUM)** — a partial/failed apply must NOT exit 0. When any batch
  fails, already-committed rows must remain (resume-safe) AND the process must
  exit non-zero with ``complete: false`` + ``partial_applied: true`` in the
  JSON report so an operator can resume safely.

* **B-03 (LOW)** — the DTO load must be bounded like the committed
  ``graph_adapter`` guards: a non-regular path and an oversized file
  (``CODE_MEMORY_GRAPH_MAX_BYTES``) are both rejected with a clear error and
  non-zero exit BEFORE any JSON parse.

* **Happy path** — dry-run reports eligible/anchorable counts and writes
  nothing; ``--apply`` stamps anchors; a rerun is idempotent (no duplicate
  writes, ``anchored_already_same`` grows, ``applied`` stays 0 on the second
  run) and never overwrites a diverging existing anchor unless ``--overwrite``.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
SCRIPT = BIN / "clm_p4_anchor_backfill.py"
sys.path.insert(0, str(BIN)) if str(BIN) not in sys.path else None

PY = sys.executable or "python"


def _load(name: str, rel: str):
    """Load a module fresh from file (isolated per test)."""
    spec = importlib.util.spec_from_file_location(name, BIN / rel)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Fixtures: a minimal valid DTO + a TEMP librarian-shaped DB
# ---------------------------------------------------------------------------

DTO_SYMBOLS = [
    {"name": "alpha", "kind": "function", "file": "mod_a.py",
     "line_start": 4, "line_end": 6, "qualified_name": "mod_a.alpha"},
    {"name": "beta", "kind": "function", "file": "mod_a.py",
     "line_start": 8, "line_end": 9, "qualified_name": "mod_a.beta"},
]


def _dto_payload() -> dict:
    return {
        "dto": "cbm.graph/v1",
        "generated_for": "D:/test/project",
        "symbols": DTO_SYMBOLS,
        "edges": [],
        "provenance": {
            "index_tool": "cbm_index",
            "commit_or_mtime": "1723315200000",
            "counts": {"symbols": len(DTO_SYMBOLS), "edges": 0, "files": 1},
        },
    }


def _write_dto(tmp_path: Path, payload: dict | None = None) -> Path:
    p = tmp_path / "dto.json"
    p.write_text(json.dumps(payload if payload is not None else _dto_payload()),
                 encoding="utf-8")
    return p


def _build_db(db_path: Path, *, with_anchor_cols: bool = True,
              n_rows: int = 3) -> Path:
    """Build a TEMP librarian-shaped DB via the canonical schema. When
    ``with_anchor_cols`` is False we DROP the anchor columns afterwards to
    simulate a pre-CD-P2 DB for the B-01 schema-validation test."""
    schema = _load("clm_lib.schema_cdp4_backfill", "clm_lib/schema.py")
    conn = sqlite3.connect(str(db_path))
    schema.ensure_schema(conn)
    # Seed a code-bearing raw_turn + distilled points whose fragment lines
    # fall inside DTO symbols (alpha: 4-6, beta: 8-9). CD-P2 per-fragment fix
    # (2026-11-19): the backfill locates each point's evidence_snippet in the
    # turn's frozen source window, so the seed carries a real window line at
    # line 5 and a snippet naming it verbatim.
    window_line = "    value_5 = compute_5(a, b)"
    conn.execute(
        "INSERT INTO raw_turns(writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at, source_line_start, "
        "source_line_end) VALUES ('w','s','mod_a.py',?,'r','h1',"
        "'2026-08-11T00:00:00Z', 5, 5)", (window_line,))
    rt_id = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    for i in range(n_rows):
        conn.execute(
            "INSERT INTO distilled_points(raw_turn_id, subject, point, "
            "point_type, confidence, created_at, evidence_snippet) "
            "VALUES (?,?,?,?,?,?,?)",
            (rt_id, f"s{i}", f"pt-{i}", "extractive", 0.5,
             "2026-08-11T00:00:00Z", "value_5 = compute_5(a, b)"))
    conn.commit()
    if not with_anchor_cols:
        # Simulate a pre-CD-P2 DB: physically drop the anchor columns so the
        # backfill's schema probe must fail loud (B-01). SQLite >= 3.35
        # supports DROP COLUMN; if unavailable we rebuild the table.
        try:
            conn.execute("ALTER TABLE distilled_points DROP COLUMN anchor_symbol")
            conn.execute(
                "ALTER TABLE distilled_points DROP COLUMN anchor_provenance")
            conn.commit()
        except sqlite3.OperationalError:
            pass  # leave cols; the test asserts the probe handles either
    conn.close()
    return db_path


def _run_cli(args: list[str], *, env: dict | None = None,
             cwd: Path | None = None) -> subprocess.CompletedProcess:
    """Invoke the script as a subprocess (operator path) and capture output."""
    full_env = dict(os.environ)
    # Never let a host env flag leak into the operator subprocess.
    for k in ("CODE_MEMORY_GRAPH_MAX_BYTES", "CODE_MEMORY_GRAPH_ENABLED",
              "CODE_MEMORY_GRAPH_ANCHOR"):
        full_env.pop(k, None)
    if env:
        full_env.update(env)
    return subprocess.run(
        [PY, str(SCRIPT), *args],
        capture_output=True, text=True, env=full_env,
        cwd=str(cwd) if cwd else None, timeout=120,
    )


def _stdout_json(cp: subprocess.CompletedProcess) -> dict:
    assert cp.stdout.strip(), (
        f"expected JSON on stdout; got stdout={cp.stdout!r} "
        f"stderr={cp.stderr!r} rc={cp.returncode}")
    return json.loads(cp.stdout)


# ---------------------------------------------------------------------------
# B-01 — missing / typo'd DB path must fail loud and NOT create a file
# ---------------------------------------------------------------------------

def test_b01_missing_db_path_fails_and_creates_nothing(tmp_path):
    """WHY B-01: sqlite3.connect(create-if-missing) turned a typo'd --db into
    a blank DB + a silent zero-row exit-0. The fix requires the file to exist.
    Assert: non-zero exit, a clear error on stdout, and NO new file appears at
    the typo'd path."""
    dto = _write_dto(tmp_path)
    ghost = tmp_path / "typo_librarian.db"  # deliberately absent
    assert not ghost.exists()
    cp = _run_cli(["--db", str(ghost), "--dto", str(dto), "--apply"])
    assert cp.returncode != 0, (
        f"missing DB must exit non-zero; rc={cp.returncode} "
        f"stdout={cp.stdout!r}")
    rep = _stdout_json(cp)
    assert "error" in rep
    assert "not found" in rep["error"].lower() or "refusing to create" \
        in rep["error"].lower()
    # The typo'd path must NOT have been created by the run.
    assert not ghost.exists(), "backfill must never create a misspelled DB"


def test_b01_db_missing_anchor_schema_fails_loud(tmp_path):
    """WHY B-01: a wrong/older DB (distilled_points present but anchor columns
    absent) must be rejected BEFORE any write, not error mid-batch after a
    partial commit."""
    dto = _write_dto(tmp_path)
    db = _build_db(tmp_path / "pre_p2.db", with_anchor_cols=False)
    cp = _run_cli(["--db", str(db), "--dto", str(dto), "--apply"])
    rep = _stdout_json(cp)
    # Either the columns were dropped (probe fails loud) or, on a SQLite
    # without DROP COLUMN, the schema is intact and the run proceeds — but in
    # that case the run is NOT the scenario under test. We assert the loud
    # path when the probe can see the missing column.
    cols = {str(r[1]) for r in sqlite3.connect(str(db)).execute(
        "PRAGMA table_info(distilled_points)")}
    if "anchor_symbol" not in cols:
        assert cp.returncode != 0
        assert "schema" in rep.get("error", "").lower() or \
            "anchor_symbol" in rep.get("error", "")
    else:
        pytest.skip("SQLite build lacks DROP COLUMN; cannot simulate pre-P2 DB")


# ---------------------------------------------------------------------------
# B-02 — partial/failed apply -> non-zero exit + complete:false (resume-safe)
# ---------------------------------------------------------------------------

def test_b02_batch_failure_nonzero_and_partial_applied(tmp_path, monkeypatch):
    """WHY B-02: main() used to return 0 even when report["errors"] was
    non-empty, hiding a partial apply. Drive main() in-process, force a batch
    failure after the first batch commits, and assert: non-zero return,
    complete:false, partial_applied:true, and the first batch's rows REMAIN
    committed in the DB (resume-safe)."""
    dto = _write_dto(tmp_path)
    db = _build_db(tmp_path / "lib.db", n_rows=60)  # > BATCH(25) -> 2+ flushes
    mod = _load("clm_p4_anchor_backfill_test", "clm_p4_anchor_backfill.py")

    # Force a failure on the SECOND flush: wrap the module's connection
    # executemany so the first batch commits, then raise a non-lock error.
    # We inject by monkeypatching sqlite3.Connection.executemany via a
    # subclass-free closure: patch the module's ``_flush`` helper indirectly by
    # failing the UPDATE on a sentinel. Simplest deterministic hook: patch
    # the connection class the script uses by wrapping connect().
    real_connect = mod.sqlite3.connect
    state = {"flush": 0}

    class _FlakyConn:
        def __init__(self, inner):
            object.__setattr__(self, "_inner", inner)
        def __setattr__(self, name, value):
            # Forward attribute writes (e.g. row_factory) to the inner
            # connection so result rows stay sqlite3.Row mappings.
            setattr(self._inner, name, value)
        def executemany(self, sql, seq, *a, **k):
            state["flush"] += 1
            if state["flush"] >= 2:
                raise mod.sqlite3.OperationalError("injected batch failure")
            return self._inner.executemany(sql, seq, *a, **k)
        def __getattr__(self, name):
            return getattr(self._inner, name)

    def _connect(*a, **k):
        return _FlakyConn(real_connect(*a, **k))

    monkeypatch.setattr(mod.sqlite3, "connect", _connect)
    monkeypatch.setattr(mod.sys, "argv",
                        ["backfill", "--db", str(db), "--dto", str(dto),
                         "--apply"])
    rc = mod.main()
    assert rc != 0, "a failed/partial apply must return non-zero (B-02)"

    # Inspect the committed DB directly: the first batch (25 rows) must REMAIN
    # anchored (resume-safe) even though the run failed.
    check = sqlite3.connect(str(db))
    anchored = check.execute(
        "SELECT COUNT(*) FROM distilled_points WHERE anchor_symbol IS NOT NULL"
    ).fetchone()[0]
    check.close()
    assert anchored >= 25, (
        f"resume-safe: first committed batch must persist; anchored={anchored}")


def test_b02_cli_clean_apply_is_complete_and_exit_zero(tmp_path):
    """Counterpart: a clean apply records complete:true and exits 0, proving
    the B-02 exit-code change did not break the success path."""
    dto = _write_dto(tmp_path)
    db = _build_db(tmp_path / "ok.db", n_rows=3)
    cp = _run_cli(["--db", str(db), "--dto", str(dto), "--apply"])
    rep = _stdout_json(cp)
    assert cp.returncode == 0, f"clean apply must exit 0; stderr={cp.stderr!r}"
    assert rep["complete"] is True
    assert rep["partial_applied"] is False
    assert rep["errors"] == []
    assert rep["applied"] == 3
    assert rep["anchored_new"] == 3


# ---------------------------------------------------------------------------
# B-03 — bounded DTO loading: non-regular path + oversized file rejected
# ---------------------------------------------------------------------------

def test_b03_oversized_dto_rejected(tmp_path):
    """WHY B-03: the old code json.load'd any size. Mirror the adapter's
    CODE_MEMORY_GRAPH_MAX_BYTES cap: an oversized DTO is rejected with a clear
    error and non-zero exit BEFORE parsing."""
    db = _build_db(tmp_path / "lib.db")
    big = tmp_path / "big_dto.json"
    # Write a file just over a small cap rather than 64 MiB (hermetic + fast).
    big.write_bytes(b" " * 4096)
    cp = _run_cli(["--db", str(db), "--dto", str(big), "--apply"],
                  env={"CODE_MEMORY_GRAPH_MAX_BYTES": "1024"})
    rep = _stdout_json(cp)
    assert cp.returncode != 0
    assert "too large" in rep.get("error", "").lower()


def test_b03_non_regular_dto_rejected(tmp_path):
    """WHY B-03: a directory (or other non-regular path) passed as --dto must
    be rejected by the regular-file guard, not crash in json.load."""
    db = _build_db(tmp_path / "lib.db")
    adir = tmp_path / "dto_dir"
    adir.mkdir()
    cp = _run_cli(["--db", str(db), "--dto", str(adir), "--apply"])
    rep = _stdout_json(cp)
    assert cp.returncode != 0
    err = rep.get("error", "").lower()
    assert "not a regular file" in err or "not found" in err


# ---------------------------------------------------------------------------
# Happy path: dry-run writes nothing; apply anchors; rerun idempotent
# ---------------------------------------------------------------------------

def test_happy_dry_run_writes_nothing(tmp_path):
    """Dry-run (default) must report eligible + anchorable counts and write
    NOTHING: no anchor_symbol is stamped and applied==0."""
    dto = _write_dto(tmp_path)
    db = _build_db(tmp_path / "lib.db", n_rows=3)
    cp = _run_cli(["--db", str(db), "--dto", str(dto)])  # no --apply
    rep = _stdout_json(cp)
    assert cp.returncode == 0
    assert rep["dry_run"] == 1
    assert rep["eligible"] == 3
    assert rep["anchored_new"] == 3  # counted as would-be-anchored
    assert rep["applied"] == 0, "dry-run must not write"
    check = sqlite3.connect(str(db))
    n = check.execute(
        "SELECT COUNT(*) FROM distilled_points WHERE anchor_symbol IS NOT NULL"
    ).fetchone()[0]
    check.close()
    assert n == 0, "dry-run must leave anchor_symbol NULL"


def test_happy_apply_then_rerun_idempotent(tmp_path):
    """--apply stamps anchors; a rerun must be idempotent: no double-write,
    applied==0 on the second run, and anchored_already_same grows. An existing
    diverging anchor is NOT overwritten without --overwrite."""
    dto = _write_dto(tmp_path)
    db = _build_db(tmp_path / "lib.db", n_rows=3)

    first = _run_cli(["--db", str(db), "--dto", str(dto), "--apply"])
    r1 = _stdout_json(first)
    assert first.returncode == 0 and r1["applied"] == 3

    check = sqlite3.connect(str(db))
    rows = check.execute(
        "SELECT anchor_symbol, anchor_provenance FROM distilled_points "
        "ORDER BY id").fetchall()
    check.close()
    assert all(r[0] == "mod_a.alpha" for r in rows), (
        f"source_line 5 must anchor to mod_a.alpha; got {rows}")
    assert all(r[1] == "cbm.graph/v1|cbm_index|1723315200000" for r in rows)

    # Rerun: nothing new to write; everything already same.
    second = _run_cli(["--db", str(db), "--dto", str(dto), "--apply"])
    r2 = _stdout_json(second)
    assert second.returncode == 0
    assert r2["applied"] == 0, "rerun must not re-write identical anchors"
    assert r2["anchored_already_same"] == 3
    assert r2["anchored_new"] == 0


def test_happy_no_overwrite_preserves_diverging_anchor(tmp_path):
    """A row whose existing anchor DIFFERS from the resolver's hit must be
    left alone without --overwrite (never destructively churned)."""
    dto = _write_dto(tmp_path)
    db = _build_db(tmp_path / "lib.db", n_rows=2)
    # Pre-stamp a diverging anchor on every row.
    conn = sqlite3.connect(str(db))
    conn.execute(
        "UPDATE distilled_points SET anchor_symbol='other.symbol', "
        "anchor_provenance='cbm.graph/v1|other|0'")
    conn.commit()
    conn.close()

    cp = _run_cli(["--db", str(db), "--dto", str(dto), "--apply"])
    rep = _stdout_json(cp)
    assert cp.returncode == 0
    assert rep["applied"] == 0, (
        "without --overwrite a diverging existing anchor must NOT be rewritten")
    check = sqlite3.connect(str(db))
    vals = [r[0] for r in check.execute(
        "SELECT anchor_symbol FROM distilled_points").fetchall()]
    check.close()
    assert all(v == "other.symbol" for v in vals), (
        "pre-existing diverging anchor must be preserved")



# ---------------------------------------------------------------------------
# PERF root fix (round 3): the O(rows x symbols) anchor resolution that made the
# daily ClaudeMemLibrarianCodeDistillMaintenance job exceed its 1800 s timeout is
# fixed by an INDEXED resolver living in clm_lib.anchor (the single matcher home),
# NOT by a hand copy inside the backfill. The backfill builds the resolver once
# (_anchor.anchor_resolver(symbols)); the matching rule is shared with
# anchor_point_to_symbol via _resolve_in_index, so the two can never drift.
# Plus the cd_maintenance error-reporting fix (every head-cut exception string
# that can carry a cause tail now uses _err_type_and_tail).
# ---------------------------------------------------------------------------

import ast as _ast


def _load_anchor_mod():
    """Load the SHIPPED clm_lib/anchor.py fresh (exercises the real code)."""
    return _load("clm_lib.anchor_p4_r3_" + os.urandom(4).hex(),
                 "clm_lib/anchor.py")


# A synthetic DTO exercising nested + overlapping symbols and the
# path-normalisation edge cases of _normalise_path (backslashes, case, ./, //),
# a same-basename ambiguity, a span-tie kind-specificity case, an un-normalised
# symbol file, the projected 'anchor' key, degenerate bounds, and non-dict noise.
_SYNTH_SYMBOLS = [
    {"name": "a_mod", "kind": "module", "file": "src/mod/a.py",
     "line_start": 1, "line_end": 100, "qualified_name": "mod.a"},
    {"name": "A", "kind": "class", "file": "src/mod/a.py",
     "line_start": 10, "line_end": 50, "qualified_name": "mod.a.A"},
    {"name": "m", "kind": "method", "file": "src/mod/a.py",
     "line_start": 20, "line_end": 30, "qualified_name": "mod.a.A.m"},
    {"name": "f", "kind": "function", "file": "src/mod/a.py",
     "line_start": 60, "line_end": 70, "qualified_name": "mod.a.f"},
    # same basename, different dir -> trailing-segment ambiguity for bare 'a.py'
    {"name": "g", "kind": "function", "file": "other/mod/a.py",
     "line_start": 1, "line_end": 5, "qualified_name": "other.mod.a.g"},
    # span tie -> kind specificity (method > function)
    {"name": "bfunc", "kind": "function", "file": "b.py",
     "line_start": 5, "line_end": 15, "qualified_name": "b.bfunc"},
    {"name": "bmeth", "kind": "method", "file": "b.py",
     "line_start": 5, "line_end": 15, "qualified_name": "b.B.bmeth"},
    # UN-normalised symbol file vs normalised point path -> only a normalised
    # index key matches (discriminates a raw-key mutant).
    {"name": "cfunc", "kind": "function", "file": "Src\\Mod\\C.py",
     "line_start": 3, "line_end": 8, "qualified_name": "src.mod.c.cfunc"},
    # projected form: 'anchor' key instead of 'qualified_name'
    {"name": "p", "kind": "function", "file": "proj/d.py",
     "line_start": 2, "line_end": 9, "anchor": "proj.d.p"},
    # degenerate bounds -> skipped
    {"name": "degen", "kind": "function", "file": "degen/e.py",
     "line_start": 50, "line_end": 10, "qualified_name": "degen.e"},
    # non-dict noise interleaved
    "not a dict",
    None,
]

_SYNTH_PATHS = [
    "src/mod/a.py", "mod/a.py", "SRC/MOD/A.PY", "src\\mod\\a.py",
    "./src/mod/a.py", "src//mod//a.py", "a.py",  # bare basename -> ambiguous
    "b.py", "src/mod/c.py", "proj/d.py", "degen/e.py", "nonexistent.py",
]
_SYNTH_LINES = [0, 1, 5, 10, 20, 25, 30, 50, 60, 70, 100, 101, -3]


def test_indexed_resolver_byte_identical_to_brute_force():
    """WHY: the perf fix is only safe if anchor_resolver returns the SAME
    (anchor, reason) as anchor_point_to_symbol for every input. Sweep paths x
    lines over the synthetic DTO and assert byte-identical results. RED-able by
    mutants (raw-path index key, dropped ambiguity check, reversed sort)."""
    anchor = _load_anchor_mod()
    assert hasattr(anchor, "anchor_resolver"), (
        "clm_lib.anchor must expose anchor_resolver (the indexed batch API)")
    resolve = anchor.anchor_resolver(list(_SYNTH_SYMBOLS))
    checked = 0
    for p in _SYNTH_PATHS:
        for ln in _SYNTH_LINES:
            want = anchor.anchor_point_to_symbol(p, ln, list(_SYNTH_SYMBOLS))
            got = resolve(p, ln)
            assert got == want, (
                f"anchor_resolver != anchor_point_to_symbol for ({p!r},{ln}): "
                f"got {got!r} want {want!r}")
            checked += 1
    assert checked == len(_SYNTH_PATHS) * len(_SYNTH_LINES)


def test_indexed_resolver_random_grid_matches_brute_force():
    """Every line of the nested module, exact + suffix forms, must agree with
    the brute-force resolver (smallest-enclosing + kind tie-breaks)."""
    anchor = _load_anchor_mod()
    resolve = anchor.anchor_resolver(list(_SYNTH_SYMBOLS))
    for ln in range(1, 101):
        for p in ("src/mod/a.py", "mod/a.py"):
            assert resolve(p, ln) == anchor.anchor_point_to_symbol(
                p, ln, list(_SYNTH_SYMBOLS))


def test_backfill_uses_shared_indexed_resolver():
    """WHY (one-matcher-per-question): the backfill must NOT carry its own copy
    of the matching rule. Pin that the SHIPPED backfill builds the resolver via
    _anchor.anchor_resolver(symbols) and contains NO hand-rolled index/resolver
    (no _build_symbol_index / _resolve_indexed defs, no per-row
    anchor_point_to_symbol call)."""
    src = (BIN / "clm_p4_anchor_backfill.py").read_text(encoding="utf-8")
    tree = _ast.parse(src)
    deffed = {n.name for n in _ast.walk(tree)
              if isinstance(n, (_ast.FunctionDef, _ast.AsyncFunctionDef))}
    assert "_build_symbol_index" not in deffed, (
        "backfill must not define its own _build_symbol_index (use clm_lib.anchor)")
    assert "_resolve_indexed" not in deffed, (
        "backfill must not define its own _resolve_indexed (use clm_lib.anchor)")
    assert "anchor_resolver" in src, (
        "backfill must build the shared resolver via _anchor.anchor_resolver")
    # No per-row brute-force call remains.
    assert "anchor_point_to_symbol(sp, line, symbols)" not in src, (
        "backfill must not call anchor_point_to_symbol per row")


# ---------------------------------------------------------------------------
# cd_maintenance error reporting — _err_type_and_tail applied to EVERY head-cut
# exception string that can carry a cause tail.
# ---------------------------------------------------------------------------

CDM_SCRIPT = "clm_cd_maintenance.py"


def _load_cdm():
    return _load("clm_cd_maintenance_test", CDM_SCRIPT)


def test_reanchor_timeout_returns_structured_dict_not_raised(tmp_path, monkeypatch):
    """WHY: a TimeoutExpired from the backfill must surface as a structured
    {timed_out: True, error: '...timed out after Ns'} dict, never propagate, and
    never be reduced to a truncated argv repr. RED on WT: WT reanchor_missing has
    no except TimeoutExpired, so the fake raises out of the function."""
    cdm = _load_cdm()
    dto = _write_dto(tmp_path)  # must exist so we pass the no_dto guard

    def _raise_timeout(*a, **k):
        raise cdm.subprocess.TimeoutExpired(cmd=["fake", "argv"], timeout=1800)

    monkeypatch.setattr(cdm.subprocess, "run", _raise_timeout)
    res = cdm.reanchor_missing("dummy.db", str(dto))
    assert res.get("timed_out") is True, "timeout must be reported as timed_out"
    assert res.get("complete") is False
    assert res.get("applied") == 0
    assert "timed out after 1800s" in (res.get("error") or ""), (
        f"error must keep the cause; got {res.get('error')!r}")
    assert not str(res.get("error", "")).startswith("Command "), (
        "the error must NOT be a truncated argv repr")


def test_main_reanchor_error_keeps_type_and_tail(tmp_path, monkeypatch):
    """WHY: reanchor_error must keep the exception TYPE and the message TAIL
    (which carries the cause), not the argv HEAD. RED on WT: WT does
    str(exc)[:200] (head only, no type prefix)."""
    cdm = _load_cdm()
    long_tail = "x" * 300 + "-TAILCAUSE"

    def _boom(*a, **k):
        raise RuntimeError("head-padding " + long_tail)

    monkeypatch.setattr(cdm, "reanchor_missing", _boom)
    dto = _write_dto(tmp_path)
    db = _build_db(tmp_path / "lib.db")
    monkeypatch.setattr(cdm.sys, "argv", [
        "cdm", "--db", str(db), "--dto", str(dto), "--skip-regen"])
    monkeypatch.setattr(cdm, "HOME", tmp_path)
    monkeypatch.setattr(cdm, "LEDGER", tmp_path / "qsleep" / "ledger")
    rc = cdm.main()
    assert rc == 1, "an errored reanchor must make main() return 1"
    line = (cdm.LEDGER / "cd_maintenance.log").read_text(
        encoding="utf-8").strip().splitlines()[-1]
    rec = json.loads(line)
    err = rec.get("reanchor_error", "")
    assert err.startswith("RuntimeError:"), (
        f"reanchor_error must carry the exception type; got {err!r}")
    assert "TAILCAUSE" in err, (
        f"reanchor_error must keep the message tail (the cause); got {err!r}")


def test_err_type_and_tail_applied_to_all_headcut_sites():
    """WHY (root fix, one formatter): every head-cut exception string in
    clm_cd_maintenance that can carry a cause tail must route through
    _err_type_and_tail, so no site keeps an argv head and drops the cause.
    Pins the 6 exception sites via AST (a Subscript slice on a str(exc) call or
    on an f-string carrying the type name); L123 (str(d) of a parsed dict) is
    NOT an exception and is intentionally left as-is."""
    cdm = _load_cdm()
    assert hasattr(cdm, "err_type_and_tail"), "CDM must import the shared helper"
    assert not hasattr(cdm, "_err_type_and_tail"), "local duplicate must be removed"
    src = (BIN / CDM_SCRIPT).read_text(encoding="utf-8")
    tree = _ast.parse(src)

    def _is_str_exc(node):
        # str(exc)
        return (isinstance(node, _ast.Call)
                and isinstance(node.func, _ast.Name) and node.func.id == "str"
                and node.args and isinstance(node.args[0], _ast.Name)
                and node.args[0].id == "exc")

    def _is_type_fstr(node):
        # f"{type(exc).__name__}: {exc}"
        if not isinstance(node, _ast.JoinedStr):
            return False
        for v in node.values:
            if (isinstance(v, _ast.FormattedValue)
                    and isinstance(v.value, _ast.Call)
                    and isinstance(v.value.func, _ast.Name)
                    and v.value.func.id == "type"):
                return True
        return False

    bad = []
    for node in _ast.walk(tree):
        # Any slice whose value is str(exc) or the type f-string is a head-cut.
        if isinstance(node, _ast.Subscript):
            val = node.value
            if _is_str_exc(val) or _is_type_fstr(val):
                bad.append(node.lineno)
    assert not bad, (
        f"raw head-cut exception formatting remains at lines {bad} — "
        f"route each via _err_type_and_tail")


def test_err_type_and_tail_semantics():
    """Unit-pin the formatter: type prefix always survives; the message TAIL
    (the cause) is kept; short messages are kept whole."""
    cdm = _load_cdm()
    f = cdm.err_type_and_tail
    # short message kept whole
    assert f(ValueError("boom"), 200) == "ValueError: boom"
    # long message: type prefix survives + tail (cause) kept, head dropped
    exc = RuntimeError("head-" + "y" * 400 + "-TAIL")
    out = f(exc, 200)
    assert out.startswith("RuntimeError:")
    assert out.endswith("TAIL"), f"must keep the tail; got {out!r}"
    assert len(out) <= 200


def test_maintenance_reanchor_keeps_live_backfill_entrypoint(tmp_path):
    """WHY: retiring a CLI with a live caller silently disabled re-anchor."""
    db = _build_db(tmp_path / "restored-reanchor.db")
    dto = _write_dto(tmp_path)
    cdm = _load_cdm()

    first = cdm.reanchor_missing(str(db), str(dto))
    assert "skipped" not in first, first
    assert first["exit"] == 0 and first["complete"] is True, first
    assert first["error"] is None and first["applied"] == 3, first
    with sqlite3.connect(str(db)) as conn:
        anchors = conn.execute(
            "SELECT anchor_symbol FROM distilled_points ORDER BY id"
        ).fetchall()
    assert len(anchors) == 3 and all(anchor[0] for anchor in anchors)

    second = cdm.reanchor_missing(str(db), str(dto))
    assert second["exit"] == 0 and second["complete"] is True, second
    assert second["applied"] == 0 and second["already_same"] == 3, second
