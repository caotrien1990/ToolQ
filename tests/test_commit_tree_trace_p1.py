"""TRACE tests for package 2 (pair T2): T4 runs protection, T1
candidate rollback, the per-root stop flag, and the no-in-place-update
rule for shadow ingest while a root is stopped.

SOT: PLAN TRACE-T4 / TRACE-T1 / Q8 stop window + EXEC_SPEC2 sections
4-5 + reports/pkg2_mechanism.md sections 1/6 (runs counted live at both
layers; the stop flag is read once at the top of watch_folder).
Temp DBs and temp folders only; no production DB is touched.
"""
from __future__ import annotations

import hashlib
import importlib.util
import os
import sqlite3
import sys
import time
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
DRAFT = "code+draft"
T0 = "2026-11-09T00:00:00Z"
T1 = "2026-11-09T01:00:00Z"
T2 = "2026-11-09T02:00:00Z"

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
        "clm_folder_watcher_trace_p1", MODULE_PATH
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    setattr(module, "RUN_MAX_SEC", 1800.0)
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


@pytest.fixture
def sandbox(watcher: Any, tmp_path: Path):
    db_path = tmp_path / "trace.db"
    c = sqlite3.connect(db_path)
    watcher.ensure_schema(c)
    c.commit()
    try:
        yield watcher, c, db_path, tmp_path
    finally:
        c.close()


def _write(path: Path, text: str) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    old = time.time() - 3600  # settle mtime so the fresh-mtime guard passes
    os.utime(path, (old, old))
    return str(path)


def _run_folder(watcher: Any, conn: sqlite3.Connection, db_path: Path,
                folder: Path, subzone: str = MAIN):
    watcher._RUN_T0 = time.monotonic()
    row = (str(folder), str(db_path), ZONE, subzone, 1, None, None, None)
    return watcher.watch_folder(
        conn, row, False, main_db_path=watcher.Path(str(db_path)))


def _insert_raw(conn: sqlite3.Connection, path: str, text: str,
                deleted_at: str | None = None) -> int:
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    ch = hashlib.sha256(
        (path + "|" + digest + "|" + str(deleted_at)).encode("utf-8")
    ).hexdigest()
    cur = conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, "
        "turn_index, user_prompt, prompt_sha256, content_hash, created_at, "
        "zone, source_type, deleted_at) VALUES('A', 'watch-test', 'repo', "
        "?, 0, ?, ?, ?, ?, ?, 'file', ?)",
        (path, text, digest, ch, T0, ZONE, deleted_at),
    )
    return int(cur.lastrowid) if cur.lastrowid is not None else -1


def _insert_point(conn: sqlite3.Connection, raw_id: int, text: str,
                  deleted_at: str | None = None) -> int:
    cur = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id, point, created_at, "
        "deleted_at) VALUES(?, ?, ?, ?)",
        (raw_id, text, T0, deleted_at),
    )
    return int(cur.lastrowid) if cur.lastrowid is not None else -1


def _seed_runs(conn: sqlite3.Connection) -> dict:
    """Synthetic corpus: two live runs raws (3 live points), one live
    non-runs raw (1 point), one dead point on a live runs raw, and one
    dead runs raw carrying a live point (excluded at both layers)."""
    base = r"D:\toolq"
    r1 = _insert_raw(conn, base + r"\qsleep\runs\run-1\a.md", "run one")
    r2 = _insert_raw(conn, base + r"\qsleep\runs\run-2\b.md", "run two")
    r3 = _insert_raw(conn, base + r"\notes\c.md", "ordinary note")
    r4 = _insert_raw(conn, base + r"\qsleep\runs\run-3\d.md", "dead run",
                     deleted_at=T0)
    _insert_point(conn, r1, "runs point one")
    _insert_point(conn, r1, "runs point two")
    _insert_point(conn, r2, "runs point three")
    _insert_point(conn, r3, "ordinary point")
    _insert_point(conn, r1, "dead runs point", deleted_at=T0)
    _insert_point(conn, r4, "point of a dead runs raw")
    conn.commit()
    return {"r1": r1, "r2": r2, "r3": r3, "r4": r4}


# ---------------------------------------------------------------- TRACE-T4
def test_trace_t4_runs_layers_counts_live_only(conn: sqlite3.Connection):
    """count_runs_layers: raw layer = live raw_turns under
    \\qsleep\\runs\\; points layer = live points joined to those live
    raws. Soft-deleting at either layer moves only that layer's count."""
    ids = _seed_runs(conn)
    assert ct.count_runs_layers(conn) == (2, 3)
    conn.execute(
        "UPDATE distilled_points SET deleted_at=? WHERE raw_turn_id=? "
        "AND point='runs point one'", (T1, ids["r1"]))
    conn.commit()
    assert ct.count_runs_layers(conn) == (2, 2)
    conn.execute("UPDATE raw_turns SET deleted_at=? WHERE id=?",
                 (T1, ids["r2"]))
    conn.commit()
    assert ct.count_runs_layers(conn) == (1, 1)


def test_trace_t4_counts_invariant_under_scan_and_other_track_delete(
        sandbox):
    """A normal watch scan of an ordinary root and a soft-delete on a
    line of another track must not move the runs counts at all."""
    watcher, conn, db_path, tmp_path = sandbox
    _seed_runs(conn)
    assert ct.count_runs_layers(conn) == (2, 3)

    folder = tmp_path / "normal"
    src = _write(folder / "n1.md", CONTENT_X)
    stats = _run_folder(watcher, conn, db_path, folder)
    assert stats["inserted"] >= 1
    assert ct.count_runs_layers(conn) == (2, 3)

    raw_id = conn.execute(
        "SELECT id FROM raw_turns WHERE source_path=?", (src,)
    ).fetchone()[0]
    assert ct.attach_line(conn, raw_id, ZONE, CAND, "batch-x", T1) == "attached"
    conn.execute(
        "UPDATE zone_index SET deleted_at=? WHERE raw_turn_id=? "
        "AND subzone=?", (T2, raw_id, CAND))
    conn.commit()
    assert ct.count_runs_layers(conn) == (2, 3)


# ---------------------------------------------------------------- TRACE-T1
def _served_ids(conn: sqlite3.Connection, subzone: str):
    """Serving presence at the line layer: raw rows reachable through a
    LIVE zone_index line of the given track (deleted_at IS NULL on the
    line and on the row) -- the Q5 counting/serving unit."""
    return [r[0] for r in conn.execute(
        "SELECT r.id FROM raw_turns r JOIN zone_index z "
        "ON z.raw_turn_id = r.id WHERE z.subzone=? "
        "AND z.deleted_at IS NULL AND r.deleted_at IS NULL ORDER BY r.id",
        (subzone,))]


def test_trace_t1_candidate_retire_keeps_main_servable(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """One raw_turn, two lines (main + candidate). Rolling the
    candidate line back (soft-delete at the line layer, Q1 (iii)) must
    leave the main line's serving presence untouched."""
    src = str(tmp_path / "t1.md")
    n = watcher.ingest_file(conn, src, ZONE, MAIN, "root",
                            content=CONTENT_X)
    conn.commit()
    assert n == 1
    raw_id = conn.execute(
        "SELECT id FROM raw_turns WHERE source_path=?", (src,)
    ).fetchone()[0]
    assert ct.attach_line(conn, raw_id, ZONE, CAND, "batch-b", T0) == "attached"
    conn.commit()
    assert _served_ids(conn, MAIN) == [raw_id]
    assert _served_ids(conn, CAND) == [raw_id]

    # Rollback of the shadow track: only its own line is retired.
    conn.execute(
        "UPDATE zone_index SET deleted_at=? WHERE raw_turn_id=? "
        "AND subzone=?", (T1, raw_id, CAND))
    conn.commit()
    assert _served_ids(conn, CAND) == []
    assert _served_ids(conn, MAIN) == [raw_id]
    assert conn.execute(
        "SELECT deleted_at FROM raw_turns WHERE id=?", (raw_id,)
    ).fetchone()[0] is None  # the row itself was never retired


# ------------------------------------------------------------ root stop flag
def test_root_stop_skips_root_completely_and_resumes(sandbox):
    """Stopped root: watch_folder returns early -- zero ingests, zero
    removals, previously ingested rows stay live -- while another root
    scans normally. Clearing the flag restores normal scanning."""
    watcher, conn, db_path, tmp_path = sandbox
    root_a = tmp_path / "rootA"
    root_b = tmp_path / "rootB"
    a1 = _write(root_a / "a1.md", CONTENT_X)
    _write(root_b / "b1.md", CONTENT_X)

    first = _run_folder(watcher, conn, db_path, root_a)
    assert first["inserted"] >= 1
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE source_path=? "
        "AND deleted_at IS NULL", (a1,)).fetchone()[0] == 1

    ct.set_root_stop(conn, str(root_a), True, "promote window", T0)
    conn.commit()
    assert ct.is_root_stopped(conn, str(root_a)) is True
    assert ct.is_root_stopped(conn, str(root_b)) is False

    # While stopped: a1 disappears from disk and a2 appears. The scan
    # must observe NEITHER (no ingest, no removal-detect).
    os.remove(a1)
    a2 = _write(root_a / "a2.md", CONTENT_Y)
    stopped = _run_folder(watcher, conn, db_path, root_a)
    assert stopped.get("root_stopped") is True
    assert stopped["inserted"] == 0 and stopped["deleted"] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE source_path=? "
        "AND deleted_at IS NULL", (a1,)).fetchone()[0] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE source_path=?", (a2,)
    ).fetchone()[0] == 0

    other = _run_folder(watcher, conn, db_path, root_b)
    assert not other.get("root_stopped")
    assert other["inserted"] >= 1

    ct.set_root_stop(conn, str(root_a), False, "", T1)
    conn.commit()
    assert ct.is_root_stopped(conn, str(root_a)) is False
    resumed = _run_folder(watcher, conn, db_path, root_a)
    assert not resumed.get("root_stopped")
    assert resumed["inserted"] >= 1
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE source_path=? "
        "AND deleted_at IS NULL", (a2,)).fetchone()[0] == 1


def test_shadow_ingest_while_stopped_inserts_new_row_not_inplace(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """Same path, changed content, shadow track, root stopped: the
    track ingest (commit_tree flag check + watcher.ingest_file) must
    INSERT a new raw_turn for the candidate track and leave the main
    track's row byte-identical -- never an in-place update."""
    root = str(tmp_path / "shadowroot")
    src = root + "\\file.md"
    n = watcher.ingest_file(conn, src, ZONE, MAIN, "shadowroot",
                            content=CONTENT_X)
    conn.commit()
    assert n == 1
    before = conn.execute(
        "SELECT id, user_prompt FROM raw_turns WHERE source_path=?",
        (src,)).fetchall()
    assert len(before) == 1

    ct.set_root_stop(conn, root, True, "promote window", T0)
    conn.commit()
    assert ct.is_root_stopped(conn, root) is True

    n2 = watcher.ingest_file(conn, src, ZONE, CAND, "shadowroot",
                             content=CONTENT_Y)
    conn.commit()
    assert n2 == 1
    after = conn.execute(
        "SELECT id, user_prompt FROM raw_turns WHERE source_path=? "
        "ORDER BY id", (src,)).fetchall()
    assert len(after) == 2
    assert after[0] == before[0]  # main row untouched, same id + prompt
    assert after[1][1] == CONTENT_Y and after[1][0] != before[0][0]

    def subzones(raw_id: int):
        return {r[0] for r in conn.execute(
            "SELECT subzone FROM zone_index WHERE raw_turn_id=? "
            "AND deleted_at IS NULL", (raw_id,))}

    assert subzones(after[0][0]) == {MAIN}
    assert subzones(after[1][0]) == {CAND}
