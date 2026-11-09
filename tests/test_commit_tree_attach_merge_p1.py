"""Attach-line + merge-relabel law (package 2, pair T2).

SOT: PLAN Q1 (attach-line cases, partial unique index on live lines,
merge law with the alpha exception CWC-1 and the beta restamp) +
EXEC_SPEC2 sections 2-3 + reports/pkg2_mechanism.md section 6.
Temp DBs only, built through ensure_schema; no production DB touched.
"""
from __future__ import annotations

import hashlib
import importlib.util
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"

from clm_lib import commit_tree as ct
from clm_lib.schema import ensure_schema

ZONE = "Z5"
MAIN = "code"
CAND = "code+pin-candidate"
QUAR = "code+quarantine"
T0 = "2026-11-09T00:00:00Z"
T1 = "2026-11-09T01:00:00Z"
T2 = "2026-11-09T02:00:00Z"
T3 = "2026-11-09T03:00:00Z"

CONTENT_X = (
    "Alpha main track note. The garden report describes roses, rain, "
    "and the morning watering schedule for the east beds.\n"
)
CONTENT_Y = (
    "Beta shadow track note. The harbour report describes tides, fog, "
    "and the evening ferry schedule for the north pier.\n"
)


def load_watcher() -> Any:
    os.environ.setdefault("CLM_VISION_INGEST", "1")
    os.environ.setdefault("CLM_WATCHER_RUN_MAX_SEC", "1800")
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_attach_merge_p1", MODULE_PATH
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def watcher() -> Any:
    return load_watcher()


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    ensure_schema(c)
    c.commit()
    try:
        yield c
    finally:
        c.close()


def _make_raw(conn: sqlite3.Connection, path: str, text: str) -> int:
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    ch = hashlib.sha256((path + "|" + digest).encode("utf-8")).hexdigest()
    cur = conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, "
        "turn_index, user_prompt, prompt_sha256, content_hash, created_at, "
        "zone, source_type) VALUES('A', 'watch-test', 'repo', ?, 0, ?, ?, "
        "?, ?, ?, 'file')",
        (path, text, digest, ch, T0, ZONE),
    )
    return int(cur.lastrowid) if cur.lastrowid is not None else -1


def _lines(conn: sqlite3.Connection, raw_id: int):
    """Every physical line of a row: (id, subzone, batch_id, deleted_at)."""
    return conn.execute(
        "SELECT id, subzone, batch_id, deleted_at FROM zone_index "
        "WHERE raw_turn_id=? ORDER BY id",
        (raw_id,),
    ).fetchall()


def _live(conn: sqlite3.Connection, raw_id: int):
    return [ln for ln in _lines(conn, raw_id) if ln[3] is None]


def _ingest(watcher: Any, conn: sqlite3.Connection, path: str,
            subzone: str, content: str) -> int:
    n = watcher.ingest_file(conn, path, ZONE, subzone, "root",
                            content=content)
    conn.commit()
    return int(n)


def _raws(conn: sqlite3.Connection, path: str):
    return conn.execute(
        "SELECT id, user_prompt FROM raw_turns WHERE source_path=? "
        "AND deleted_at IS NULL ORDER BY id",
        (path,),
    ).fetchall()


# ------------------------------------------------------- plan attach cases
def test_attach_unchanged_path_adds_line_without_new_raw_row(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """Path unchanged between pins: shadow ingest ATTACHES a candidate
    line to the existing row (found by (path, digest) on the rows
    themselves); no new raw_turn is inserted."""
    src = str(tmp_path / "shared.md")
    assert _ingest(watcher, conn, src, MAIN, CONTENT_X) == 1
    rows = _raws(conn, src)
    assert len(rows) == 1
    raw_id = rows[0][0]

    digest = hashlib.sha256(CONTENT_X.encode("utf-8")).hexdigest()
    found = ct.find_row_by_path_digest(conn, src, digest)
    assert found == raw_id
    assert ct.find_row_by_path_digest(conn, src, "0" * 64) is None

    assert ct.attach_line(conn, raw_id, ZONE, CAND, "batch-b", T1) == "attached"
    conn.commit()
    assert len(_raws(conn, src)) == 1  # still ONE raw row
    live = {(ln[1], ln[2]) for ln in _live(conn, raw_id)}
    assert live == {(MAIN, None), (CAND, "batch-b")}


def test_changed_content_creates_new_row_main_row_untouched(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """Path changed between pins: shadow ingest INSERTs a new raw_turn
    carrying the candidate line; the old row keeps its content and its
    main line (no in-place update)."""
    src = str(tmp_path / "changed.md")
    assert _ingest(watcher, conn, src, MAIN, CONTENT_X) == 1
    old_id, old_prompt = _raws(conn, src)[0]
    assert _ingest(watcher, conn, src, CAND, CONTENT_Y) == 1
    rows = _raws(conn, src)
    assert len(rows) == 2
    new_id = [r[0] for r in rows if r[0] != old_id][0]
    by_id = dict(rows)
    assert by_id[old_id] == CONTENT_X and by_id[new_id] == CONTENT_Y
    assert {(ln[1]) for ln in _live(conn, old_id)} == {MAIN}
    assert {(ln[1]) for ln in _live(conn, new_id)} == {CAND}


def test_attach_repeat_same_batch_is_noop(conn: sqlite3.Connection):
    raw_id = _make_raw(conn, r"D:\repo\repeat.md", "chunk")
    assert ct.attach_line(conn, raw_id, ZONE, CAND, "batch-1", T0) == "attached"
    assert ct.attach_line(conn, raw_id, ZONE, CAND, "batch-1", T1) == "no-op"
    conn.commit()
    lines = _lines(conn, raw_id)
    assert len(lines) == 1 and lines[0][2] == "batch-1"


def test_attach_orphan_candidate_is_adopted(conn: sqlite3.Connection):
    """A live candidate line left over from an earlier (cancelled)
    shadow batch is adopted: its batch_id moves to the current batch,
    no second physical line appears."""
    raw_id = _make_raw(conn, r"D:\repo\orphan.md", "chunk")
    assert ct.attach_line(conn, raw_id, ZONE, CAND, "batch-old", T0) == "attached"
    assert ct.attach_line(conn, raw_id, ZONE, CAND, "batch-new", T1) == "adopted"
    conn.commit()
    lines = _lines(conn, raw_id)
    assert len(lines) == 1
    assert lines[0][2] == "batch-new" and lines[0][3] is None


def test_two_pin_cycles_dead_line_keeps_old_batch_new_physical_line(
        conn: sqlite3.Connection):
    """Cycle 1's attach-merged candidate line stays soft-deleted with
    its original batch mark; cycle 2 attaches a NEW physical line for
    the same (row, zone, subzone) key (partial unique index covers
    live lines only)."""
    raw_id = _make_raw(conn, r"D:\repo\cycles.md", "chunk")
    ct.attach_line(conn, raw_id, ZONE, MAIN, "batch-main", T0)
    ct.attach_line(conn, raw_id, ZONE, CAND, "batch-c1", T0)
    assert ct.merge_relabel(conn, raw_id, ZONE, CAND, MAIN,
                            "batch-c1", T1) == "merged"
    dead_id = [ln[0] for ln in _lines(conn, raw_id) if ln[1] == CAND][0]

    assert ct.attach_line(conn, raw_id, ZONE, CAND, "batch-c2", T2) == "attached"
    conn.commit()
    cand_lines = [ln for ln in _lines(conn, raw_id) if ln[1] == CAND]
    assert len(cand_lines) == 2
    dead = [ln for ln in cand_lines if ln[3] is not None]
    live = [ln for ln in cand_lines if ln[3] is None]
    assert len(dead) == 1 and dead[0][0] == dead_id
    assert dead[0][2] == "batch-c1" and dead[0][3] == T1  # history intact
    assert len(live) == 1 and live[0][0] != dead_id
    assert live[0][2] == "batch-c2"


# ------------------------------------------------------------- merge law
def test_merge_alpha_existing_main_keeps_its_batch(
        conn: sqlite3.Connection):
    """(alpha) candidate -> main when a main line already exists: the
    candidate line is soft-deleted in place (its batch mark kept); the
    main line keeps ITS OWN batch_id (exception CWC-1)."""
    raw_id = _make_raw(conn, r"D:\repo\alpha.md", "chunk")
    ct.attach_line(conn, raw_id, ZONE, MAIN, "batch-main", T0)
    ct.attach_line(conn, raw_id, ZONE, CAND, "batch-b", T0)
    out = ct.merge_relabel(conn, raw_id, ZONE, CAND, MAIN, "batch-b", T1)
    conn.commit()
    assert out == "merged"
    live = _live(conn, raw_id)
    assert len(live) == 1 and live[0][1] == MAIN
    assert live[0][2] == "batch-main"
    dead = [ln for ln in _lines(conn, raw_id) if ln[3] is not None]
    assert len(dead) == 1 and dead[0][1] == CAND
    assert dead[0][2] == "batch-b" and dead[0][3] == T1


def test_merge_beta_existing_quarantine_restamps_target(
        conn: sqlite3.Connection):
    """(beta) -> +quarantine when a live quarantine line already
    exists: the source line is soft-deleted (mark kept); the existing
    quarantine line is restamped to the current batch."""
    raw_id = _make_raw(conn, r"D:\repo\beta.md", "chunk")
    ct.attach_line(conn, raw_id, ZONE, MAIN, "batch-main", T0)
    ct.attach_line(conn, raw_id, ZONE, QUAR, "batch-q-old", T0)
    out = ct.merge_relabel(conn, raw_id, ZONE, MAIN, QUAR,
                           "batch-fail-2", T1)
    conn.commit()
    assert out == "merged"
    live = _live(conn, raw_id)
    assert len(live) == 1 and live[0][1] == QUAR
    assert live[0][2] == "batch-fail-2"  # restamped: disposition restarts
    dead = [ln for ln in _lines(conn, raw_id) if ln[3] is not None]
    assert len(dead) == 1 and dead[0][1] == MAIN
    assert dead[0][2] == "batch-main" and dead[0][3] == T1


def test_merge_beta_relabels_in_place_when_no_target(
        conn: sqlite3.Connection):
    raw_id = _make_raw(conn, r"D:\repo\beta2.md", "chunk")
    ct.attach_line(conn, raw_id, ZONE, MAIN, "batch-main", T0)
    out = ct.merge_relabel(conn, raw_id, ZONE, MAIN, QUAR,
                           "batch-fail-1", T1)
    conn.commit()
    assert out == "relabeled"
    live = _live(conn, raw_id)
    assert len(live) == 1 and live[0][1] == QUAR
    assert live[0][2] == "batch-fail-1"
    assert ct.merge_relabel(conn, raw_id, ZONE, MAIN, QUAR,
                            "batch-x", T2) == "missing"


def test_fail_quarantine_repromote_fail_again_no_key_clash(
        conn: sqlite3.Connection):
    """FAIL -> quarantine -> re-promote (new main line) -> FAIL again:
    the second FAIL merges into the existing quarantine line instead of
    violating the live partial unique index."""
    raw_id = _make_raw(conn, r"D:\repo\cycle.md", "chunk")
    ct.attach_line(conn, raw_id, ZONE, MAIN, "batch-orig", T0)
    # FAIL #1: no quarantine line yet -> relabelled in place.
    assert ct.merge_relabel(conn, raw_id, ZONE, MAIN, QUAR,
                            "batch-fail-1", T1) == "relabeled"
    # Re-promote of the same content: a fresh physical main line.
    assert ct.attach_line(conn, raw_id, ZONE, MAIN, "batch-p2", T2) == "attached"
    # FAIL #2: quarantine line already live -> merge, no key clash.
    assert ct.merge_relabel(conn, raw_id, ZONE, MAIN, QUAR,
                            "batch-fail-2", T3) == "merged"
    conn.commit()
    live = _live(conn, raw_id)
    assert len(live) == 1 and live[0][1] == QUAR
    assert live[0][2] == "batch-fail-2"
    dead_mains = [ln for ln in _lines(conn, raw_id)
                  if ln[1] == MAIN and ln[3] is not None]
    assert len(dead_mains) == 1 and dead_mains[0][2] == "batch-p2"


def test_clear_orphan_quarantine_pass_variant_and_negative(
        conn: sqlite3.Connection):
    """PASS disposition (ii): a live main line beside a live quarantine
    line -> the orphan quarantine line is cleared (mark kept). Without
    a live main line nothing is cleared."""
    with_main = _make_raw(conn, r"D:\repo\pass.md", "chunk one")
    ct.attach_line(conn, with_main, ZONE, MAIN, "batch-main", T0)
    ct.attach_line(conn, with_main, ZONE, QUAR, "batch-q", T0)
    assert ct.clear_orphan_quarantine(conn, with_main, "batch-close", T1) == 1
    conn.commit()
    live = _live(conn, with_main)
    assert len(live) == 1 and live[0][1] == MAIN
    dead = [ln for ln in _lines(conn, with_main) if ln[3] is not None]
    assert len(dead) == 1 and dead[0][1] == QUAR
    assert dead[0][2] == "batch-q" and dead[0][3] == T1  # mark NOT restamped

    no_main = _make_raw(conn, r"D:\repo\nopass.md", "chunk two")
    ct.attach_line(conn, no_main, ZONE, QUAR, "batch-q2", T0)
    assert ct.clear_orphan_quarantine(conn, no_main, "batch-close", T1) == 0
    conn.commit()
    live2 = _live(conn, no_main)
    assert len(live2) == 1 and live2[0][1] == QUAR


# ------------------------------------------------------------- atomicity
def _snapshot(conn: sqlite3.Connection) -> dict:
    return {
        "pins": conn.execute(
            "SELECT pin_commit, state, promoted_at FROM ingest_pins "
            "ORDER BY pin_commit").fetchall(),
        "batches": conn.execute(
            "SELECT batch_id, phase, converted_count, retired_count "
            "FROM ingest_pin_batches ORDER BY batch_id").fetchall(),
        "lines": conn.execute(
            "SELECT id, subzone, batch_id, deleted_at FROM zone_index "
            "ORDER BY id").fetchall(),
    }


def test_promote_failure_mid_transaction_leaves_db_unchanged(
        conn: sqlite3.Connection):
    """A failure injected at the final ledger UPDATE of promote (after
    the relabels and the pin flips) rolls the whole transaction back:
    pins, lines and ledger are byte-identical to the pre-promote state."""
    root = r"D:\repo-atomic"
    ct.propose_pin(conn, root, "aaa111", ZONE, "tester", T0)
    ct.promote(conn, root, "aaa111", T1)
    batch_e = ct.propose_pin(conn, root, "eee555", ZONE, "tester", T1)
    raw_id = _make_raw(conn, root + r"\atomic.md", "chunk")
    ct.attach_line(conn, raw_id, ZONE, MAIN, "batch-main", T1)
    ct.attach_line(conn, raw_id, ZONE, CAND, batch_e, T1)
    conn.commit()
    before = _snapshot(conn)

    conn.execute(
        "CREATE TRIGGER pkg2_fail_batch_update BEFORE UPDATE ON "
        "ingest_pin_batches BEGIN SELECT RAISE(ABORT, "
        "'injected promote failure'); END")
    conn.commit()
    try:
        with pytest.raises(sqlite3.Error):
            ct.promote(conn, root, "eee555", T2)
    finally:
        conn.execute("DROP TRIGGER IF EXISTS pkg2_fail_batch_update")
        conn.commit()
    assert _snapshot(conn) == before
    active = ct.active_pin(conn, root)
    assert active is not None and active["pin_commit"] == "aaa111"
    live_subzones = {ln[1] for ln in _live(conn, raw_id)}
    assert live_subzones == {MAIN, CAND}  # relabel was rolled back too
