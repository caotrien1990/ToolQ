"""PURGE_STALL fix 25/11 - purge_remaining must count ACTIONABLE rows only.

WHY (the defect this pins): _purge_remaining_counts counted PARENT rows that its
own purge steps deliberately KEEP - skipped raw_turns stay as content_hash
tombstones against re-ingest (clm_folder_watcher.py:1567-1572), and the zone/fts
reconcile keeps the deleted PARENT after the child delete (:2118-2120). Live
25/11: 5,624 skipped tombstones + 4,653 fts parents + 384 zone parents, ALL with
zero remaining children, were counted as ~10.6k backlog -> absolute_ceiling
(10,000) fired on clean data and the episode refired every cycle for 22h+ while
the purge engine was actually deleting real junk every hour.

Gates (red-before measured on the pre-fix predicates: 1-6 RED, 7-8 GREEN):
  1. skipped tombstone with NO derived rows  -> hard_purge_skipped_derived == 0
  2. skipped tombstone WITH derived rows     -> count == dp + ch (incl via-point)
  3. deleted parent with NO zone children    -> reconcile_zone_index == 0
  4. deleted parent WITH zone children       -> count == children, not parents
  5. deleted chunk with NO fts row           -> reconcile_rag_chunks_fts == 0
  6. 2 deleted chunks, only 1 has fts        -> count == 1 (fts rows, not chunks)
  7. cursor lower bound stays in PARENT-id space for all three keys
  8. control: hard_purge_dead changed/grace STILL counts raw_turns (that step
     deletes the raw_turns themselves, so parent counts are correct there)
"""
from __future__ import annotations

import pytest

from test_folder_watcher_regressions import create_db, load_watcher

OLD = "2026-11-10T00:00:00+00:00"   # far past any grace window


@pytest.fixture
def fw(tmp_path, monkeypatch):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_PURGE_CURSOR", {})
    monkeypatch.setenv("CLM_PURGE_DEAD_RUN_DERIVED", "0")
    conn = create_db(tmp_path / "librarian.db")
    # production rag_chunks carries point_id (the skipped step deletes chunks
    # via their point link too, :1616-1623); add it only if the fixture lacks it.
    cols = [row[1] for row in conn.execute("PRAGMA table_info(rag_chunks)")]
    if "point_id" not in cols:
        conn.execute("ALTER TABLE rag_chunks ADD COLUMN point_id INTEGER")
    conn.commit()
    yield mod, conn
    conn.close()


_n = [0]


def _rt(conn, status="done", deleted_at=None, deleted_by=None, deleted_reason=None):
    _n[0] += 1
    cur = conn.execute(
        "INSERT INTO raw_turns(content_hash, status, source_type, deleted_at, "
        "deleted_by, deleted_reason) VALUES(?,?,?,?,?,?)",
        ("hash-%d" % _n[0], status, "conversation", deleted_at, deleted_by, deleted_reason))
    return int(cur.lastrowid)


def _dp(conn, rt, pid=None):
    # the fixture schema carries UNIQUE(raw_turn_id, point) - give each
    # point a distinct value so two points can share one raw turn.
    _n[0] += 1
    cur = conn.execute("INSERT INTO distilled_points(raw_turn_id, point) VALUES(?,?)",
                       (rt, _n[0]))
    return int(cur.lastrowid)


def _ch(conn, rt, point_id=None, deleted_at=None, deleted_by=None):
    cur = conn.execute(
        "INSERT INTO rag_chunks(raw_turn_id, point_id, deleted_at, deleted_by) "
        "VALUES(?,?,?,?)", (rt, point_id, deleted_at, deleted_by))
    return int(cur.lastrowid)


def _zone(conn, rt, zone="Z1"):
    conn.execute("INSERT INTO zone_index(raw_turn_id, zone, ingested_at) "
                 "VALUES(?,?,?)", (rt, zone, OLD))


def _fts(conn, chunk_id):
    conn.execute("INSERT INTO rag_chunks_fts(rowid, chunk_text) VALUES(?,?)",
                 (chunk_id, "text"))


def _counts(mod, conn):
    conn.commit()
    return mod._purge_remaining_counts(conn)


def test_1_skipped_tombstone_without_derived_is_not_backlog(fw):
    mod, conn = fw
    _rt(conn, status="skipped")
    assert _counts(mod, conn)["by_step"]["hard_purge_skipped_derived"] == 0


def test_2_skipped_derived_counts_dp_plus_chunks_incl_via_point(fw):
    mod, conn = fw
    live = _rt(conn)
    skip = _rt(conn, status="skipped")
    d1 = _dp(conn, skip)
    _dp(conn, skip)
    _ch(conn, skip)
    _ch(conn, skip)
    _ch(conn, live, point_id=d1)      # chunk reached via its point link
    _dp(conn, live)                   # live turn's derived must NOT count
    _ch(conn, live)
    assert _counts(mod, conn)["by_step"]["hard_purge_skipped_derived"] == 5


def test_3_deleted_parent_without_zone_children_is_not_backlog(fw):
    mod, conn = fw
    _rt(conn, deleted_at=OLD, deleted_by="muse1")
    assert _counts(mod, conn)["by_step"]["reconcile_zone_index"] == 0


def test_4_zone_counts_children_not_parents(fw):
    mod, conn = fw
    rt = _rt(conn, deleted_at=OLD, deleted_by="muse1")
    _zone(conn, rt, "Z1")
    _zone(conn, rt, "Z2")
    assert _counts(mod, conn)["by_step"]["reconcile_zone_index"] == 2


def test_5_deleted_chunk_without_fts_row_is_not_backlog(fw):
    mod, conn = fw
    rt = _rt(conn)
    _ch(conn, rt, deleted_at=OLD, deleted_by="apply_all")
    assert _counts(mod, conn)["by_step"]["reconcile_rag_chunks_fts"] == 0


def test_6_fts_counts_rows_not_deleted_chunks(fw):
    mod, conn = fw
    rt = _rt(conn)
    c1 = _ch(conn, rt, deleted_at=OLD, deleted_by="apply_all")
    _ch(conn, rt, deleted_at=OLD, deleted_by="apply_all")   # no fts row
    _fts(conn, c1)
    assert _counts(mod, conn)["by_step"]["reconcile_rag_chunks_fts"] == 1


def test_7_cursor_lower_bound_is_parent_id_space(fw):
    mod, conn = fw
    skip = _rt(conn, status="skipped")
    _dp(conn, skip)
    rt_del = _rt(conn, deleted_at=OLD, deleted_by="muse1")
    _zone(conn, rt_del)
    rt_live = _rt(conn)
    ch_del = _ch(conn, rt_live, deleted_at=OLD, deleted_by="apply_all")
    _fts(conn, ch_del)
    mod._PURGE_CURSOR.update({
        "hard_purge_skipped_derived": skip,
        "reconcile:zone_index": rt_del,
        "reconcile:rag_chunks_fts": ch_del,
    })
    c = _counts(mod, conn)["by_step"]
    assert c["hard_purge_skipped_derived"] == 0
    assert c["reconcile_zone_index"] == 0
    assert c["reconcile_rag_chunks_fts"] == 0
    # a NEW parent above the cursor with children is still counted
    skip2 = _rt(conn, status="skipped")
    _dp(conn, skip2)
    c2 = _counts(mod, conn)["by_step"]
    assert c2["hard_purge_skipped_derived"] == 1


def test_8_dead_steps_still_count_raw_turns_control(fw):
    mod, conn = fw
    _rt(conn, deleted_at=OLD, deleted_by="folder_watcher",
        deleted_reason="chunk changed (replaced)")
    _rt(conn, deleted_at=OLD, deleted_by="muse1", deleted_reason="too old")
    c = _counts(mod, conn)["by_step"]
    assert c["hard_purge_dead_changed"] == 1
    assert c["hard_purge_dead_grace"] == 1


def test_9_total_is_sum_of_by_step(fw):
    mod, conn = fw
    skip = _rt(conn, status="skipped")
    _dp(conn, skip)
    out = _counts(mod, conn)
    assert out["total"] == sum(int(v) for v in out["by_step"].values())
    assert out["count_errors"] == []
