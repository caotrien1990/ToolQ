"""FW v15 §7 audit D.2 - the collapse rescan shares Job 3's purge clock, so it
must honour the sub-budget, and Job 3 must hand the chunk loop its own window.

WHY (the defect, not a paraphrase of the fix): _step_budget_exhausted() (:151)
dispatches to _purge_budget_exhausted() whenever _PURGE_T0 is set, and that
predicate only ever compares against the OUTER CLM_PURGE_MAX_SEC net - it never
looks at purge_deadline. Both rescan loops in _collapse_rescan called it ALONE,
while the step-5 chunk loop (:1903/:1925) calls it PAIRED with _purge_stop_reason().
A slow rebuild therefore burned the whole 300s on the same _PURGE_T0 the purge
reads afterwards, and run_maintenance_purges stopped at chunk 0 having deleted
nothing.

Six gates, in file order. The four that need the patch (1, 2, 4, 6) go RED on a
textual revert of the three code hunks; the two that simulate the pre-fix state
by construction (3, 5) stay GREEN on BOTH versions - which is what makes them
the red half of the pair. They pin behaviour that must not change, so the green
gates cannot be explained away as a clock that was simply armed:
  1. the per-file rescan check  -> the walk stops at the 120s sub-budget, not at 300s
  2. the between-folders check  -> same rule between roots, so a second folder is
     never entered on an expired window
  3. the symptom at the purge end -> a chunk loop handed an already-expired
     sub-budget drains ZERO rows. Holds before AND after the patch: it locks
     _purge_stop_reason() ordering, not the fix.
  4. the fix end-to-end -> Job 3 re-arms the window after the rebuild, so a cycle
     containing a slow rescan still deletes real rows.
  5. red control, the bare pre-fix check -> neutralise _purge_stop_reason() and
     the same 30-file root walks all 30 and reaches the 300s outer net.
  6. red control, the paired check WITHOUT the re-arm -> the rescan is bounded
     and the purge still deletes zero rows, so the re-arm is the load-bearing half.
"""
import argparse
import json
import sqlite3
import sys
from pathlib import Path

import pytest

from test_folder_watcher_regressions import create_db, load_watcher

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_lib import input_pipeline as ip  # noqa: E402
from clm_lib import runlock  # noqa: E402
from clm_lib import writer_admission  # noqa: E402

BASE = 1000.0                        # arbitrary origin for the driven monotonic clock
STEP = 10.0                          # each walked file costs 10s -> 12 files = the window
SUB_BUDGET = 120.0                   # min(120s, 0.4 * CLM_PURGE_MAX_SEC) at the default
OUTER = 300.0                        # CLM_PURGE_MAX_SEC
PID = 77                             # pass_id under reconstruction
ABSENT = "Z:\\absent\\gone.txt"      # a cancelled job NO walk on this box can match


def _args(**kw):
    base = dict(db="unused.db", dry_run=False, full_rescan=False, job="",
                zone="", repair_missing_sources=False, repair_limit=1000,
                resubmit_job="", test_wedge=False)
    base.update(kw)
    return argparse.Namespace(**base)


@pytest.fixture
def purge_clock(monkeypatch, tmp_path):
    """Watcher on a driven clock; every runtime path stays inside tmp_path."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)   # _checkpoint (:199) returns early
    # The legacy SCAN clock is not what D.2 measures. Left armed, two independent
    # budgets could each explain a stopped walk and the assertion would prove
    # nothing; RUN_MAX_SEC = 0 switches it off, which :238 documents for tests.
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", OUTER)
    clock = [BASE]
    monkeypatch.setattr(mod.time, "monotonic", lambda: clock[0])
    db = tmp_path / "librarian.db"
    conn = create_db(db)
    ip.apply_schema(conn)
    conn.execute("INSERT OR IGNORE INTO zones(name, created_at) "
                 "VALUES('Z1','2026-01-01T00:00:00+00:00')")
    conn.commit()
    conn.close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    return mod, db, clock, tmp_path


def _job3_clock(monkeypatch, mod, clock):
    """Stamp the two module globals exactly as run_purge_job does at :4555-4556."""
    monkeypatch.setattr(mod, "_PURGE_T0", BASE)
    monkeypatch.setattr(mod, "purge_deadline", BASE + SUB_BUDGET)
    clock[0] = BASE


def _tick_walk(monkeypatch, mod, clock, step=STEP):
    """Wrap the REAL walk_files so every file it yields advances the clock."""
    real = mod.walk_files

    def ticking(root, *a, **k):
        for item in real(root, *a, **k):
            yield item
            clock[0] += step

    monkeypatch.setattr(mod, "walk_files", ticking)


def _folder(conn, home, db, name, n_files):
    root = home / name
    root.mkdir()
    for i in range(n_files):
        (root / ("f%02d.txt" % i)).write_text("content %d\n" % i, encoding="utf-8")
    conn.execute("INSERT INTO watched_folders VALUES(?,?,?,?,?,?,?,?)",
                 (str(root), str(db), "Z1", None, 1, None, "", None))
    conn.commit()
    return root


def _record(mod):
    """A fresh collapse record in exactly the shape the S7 rebuild writes (:4449)."""
    record = {"pass_id": PID, "created_at": 1700000000.0, "item_count": 1,
              "rejected_count": 0,
              "cancelled": [{"job_id": "job-%d" % PID, "source_path": ABSENT,
                             "zone": "Z1", "subzone": None, "project": None,
                             "writer": None}],
              "newly_cancelled": 0, "rescan_cursor": {}, "rescan_completed": False,
              "resubmit_pass_id": None, "purge_cursor": {}}
    rp = mod._collapse_record_path(PID)
    assert mod._write_collapse_record(record, rp)
    return record, rp


def _visited(mod):
    text = Path(str(mod._collapse_visited_path(PID))).read_text(encoding="utf-8")
    return [ln for ln in text.splitlines() if ln]


def _dead_raw_turn(conn):
    """One soft-deleted row the purge can really delete (no grace: 'chunk changed')."""
    conn.execute("INSERT INTO raw_turns(content_hash, deleted_at, deleted_reason, status) "
                 "VALUES(?,?,?,?)",
                 ("h-dead-1", "2026-11-23T00:00:00", "chunk changed", "ok"))
    conn.commit()


def _live_dead_rows(db):
    conn = sqlite3.connect(db)
    try:
        return conn.execute("SELECT COUNT(*) FROM raw_turns "
                            "WHERE deleted_at IS NOT NULL").fetchone()[0]
    finally:
        conn.close()


def _quarantine(mod, home, conn):
    """Marker + cancelled row + quarantine file: enough for ONE re-derivation."""
    (home / ("pass_%d.json" % PID)).write_text(json.dumps(
        {"completed_at": 1700000000.0, "item_count": 1, "rejected_count": 0}),
        encoding="utf-8")
    body = {"source_type": "file", "path": ABSENT, "zone": "Z1", "pass_id": PID}
    conn.execute(
        "INSERT INTO input_requests(job_id, identity, stream_key, state, body_json,"
        " source_path, zone, created_at, updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
        ("job-%d" % PID, "id%d" % PID, "sk%d" % PID, "cancelled", json.dumps(body),
         ABSENT, "Z1", 1700000001.0, 1700000001.0))
    conn.commit()
    (home / ("collapse_%d.json.corrupt-1700000000" % PID)).write_text(
        json.dumps({"pass_id": PID, "cancelled": []}), encoding="utf-8")


def test_rescan_per_file_check_stops_on_the_sub_budget(purge_clock, monkeypatch):
    # WHY gate 1: without the paired check the walk ran to the 300s net, so on a
    # 30-file root it consumed every file AND the whole outer budget, leaving the
    # purge that follows it with nothing. 12 walked files is the 120s window; 30
    # is the unbounded behaviour the audit found.
    mod, db, clock, home = purge_clock
    conn = sqlite3.connect(db)
    try:
        _folder(conn, home, db, "a_docs", 30)
        _job3_clock(monkeypatch, mod, clock)
        _tick_walk(monkeypatch, mod, clock)
        record, rp = _record(mod)
        assert mod._collapse_rescan(conn, record, rp, Path(db)) is False
        assert len(_visited(mod)) == int(SUB_BUDGET / STEP)
        final = json.loads(rp.read_text(encoding="utf-8"))
        assert final["rescan_completed"] is False
        assert final["rescan_cursor"]["last_path"].endswith("f11.txt")
        # the clock stopped inside the sub-budget, so the outer net is untouched
        assert clock[0] < BASE + OUTER
    finally:
        conn.close()


def test_rescan_between_folders_check_stops_on_the_sub_budget(purge_clock, monkeypatch):
    # WHY gate 2: the per-file check cannot cover a root that finishes exactly on
    # the boundary, so a SECOND folder would still be entered on an expired
    # window. Twelve files in a_docs burns the window; b_docs must never open.
    mod, db, clock, home = purge_clock
    conn = sqlite3.connect(db)
    try:
        _folder(conn, home, db, "a_docs", 12)
        _folder(conn, home, db, "b_docs", 12)
        _job3_clock(monkeypatch, mod, clock)
        _tick_walk(monkeypatch, mod, clock)
        record, rp = _record(mod)
        assert mod._collapse_rescan(conn, record, rp, Path(db)) is False
        walked = _visited(mod)
        assert len(walked) == int(SUB_BUDGET / STEP)
        assert all("a_docs" in p for p in walked), "an expired window opened a second root"
    finally:
        conn.close()


def test_expired_sub_budget_drains_zero_chunks(purge_clock, monkeypatch):
    # WHY gate 3 (the red half): this is the D.2 symptom measured at the purge
    # end. It passes with AND without the patch - it pins _purge_stop_reason()
    # ordering (sub-budget before outer) and the fact that the chunk loop checks
    # BEFORE selecting rows, so an expired window deletes nothing at all.
    mod, db, clock, home = purge_clock
    conn = sqlite3.connect(db)
    try:
        _dead_raw_turn(conn)
        _job3_clock(monkeypatch, mod, clock)
        _tick_walk(monkeypatch, mod, clock)          # burn the window off-clock-free
        clock[0] = BASE + SUB_BUDGET
        stats = mod.run_maintenance_purges(conn)
        assert stats["stopped_early"] == "purge_deadline"
        assert stats.get("hard_purged", 0) == 0
        assert _live_dead_rows(db) == 1, "an expired purge deleted a row"
    finally:
        conn.close()


def test_job3_rearms_the_window_so_a_slow_rescan_still_purges(
        purge_clock, monkeypatch, capsys):
    # WHY gate 4 (the green half, end-to-end through the real entry point): the
    # re-arm after the rebuild loop is what turns gate 3 into a cycle that does
    # work. Without it purge_deadline_sec stays at 120 and hard_purged stays 0.
    mod, db, clock, home = purge_clock
    conn = sqlite3.connect(db)
    try:
        _folder(conn, home, db, "a_docs", 30)
        _quarantine(mod, home, conn)
        _dead_raw_turn(conn)
    finally:
        conn.close()

    _stub_job3(monkeypatch, mod, home, db)
    _tick_walk(monkeypatch, mod, clock)

    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    # (b) the rescan was cut by the sub-budget, and the record survived for resume
    assert out["collapse_rebuilds"][0]["rebuild"] == "rescan_incomplete_record_kept"
    assert len(_visited(mod)) == int(SUB_BUDGET / STEP)
    # the re-arm: the chunk loop inherits BASE+240, not the expired BASE+120,
    # and it stays inside the outer net (240 < 300), so no time was bought
    # that the total budget did not already allow.
    assert out["purge_deadline_sec"] == SUB_BUDGET * 2
    assert out["purge_deadline_sec"] < OUTER
    # (a) and the purge really drains
    assert out["purge_stats"].get("hard_purged", 0) >= 1
    assert out["stopped_early"] != "purge_budget_exhausted"
    assert _live_dead_rows(db) == 0


def _stub_job3(monkeypatch, mod, home, db):
    """Drive run_purge_job for real. Lease, qnight gate and the state sidecars are
    stubbed; the purge connection is a plain handle on the tmp DB; every clock read
    is the driven one. Same shape as tests/test_qnight_admission_resident.py:70-99."""

    class _Lease:
        name = "folder_watcher_purge"
        lock_path = str(home / "purge.lock")
        identity = (1234, 1)

        def check_lease(self):
            return True

        def stop(self):
            pass

    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease", lambda name: _Lease())
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda: None)
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(mod, "_read_purge_state", lambda: {})
    monkeypatch.setattr(mod, "_write_purge_state", lambda state: None)
    monkeypatch.setattr(mod, "_load_purge_cursor", lambda: None)
    monkeypatch.setattr(mod, "_resume_purge_cursor_from_collapses", lambda: None)
    monkeypatch.setattr(mod, "_finish_run", lambda summary, target: None)
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: sqlite3.connect(str(db)))


def test_without_the_paired_check_the_rescan_burns_the_outer_net(purge_clock, monkeypatch):
    # WHY red control 1 - the defect as it stood. Neutralising _purge_stop_reason()
    # makes the paired check inert, which is exactly the pre-fix call site: a bare
    # _step_budget_exhausted(), and that predicate never reads purge_deadline
    # (:135-139). The same 30-file root gate 1 cuts at 12 files now runs all 30 and
    # reaches the 300s net, so anything purging behind it inherits an exhausted
    # clock. Without this control the green gates only prove the clock was armed;
    # with it they prove WHICH check did the bounding.
    mod, db, clock, home = purge_clock
    conn = sqlite3.connect(db)
    try:
        _folder(conn, home, db, "a_docs", 30)
        _job3_clock(monkeypatch, mod, clock)
        _tick_walk(monkeypatch, mod, clock)
        monkeypatch.setattr(mod, "_purge_stop_reason", lambda: None)
        record, rp = _record(mod)
        assert mod._collapse_rescan(conn, record, rp, Path(db)) is False
        assert len(_visited(mod)) == 30, "the sub-budget was invisible to the walk"
        assert clock[0] >= BASE + OUTER, "the bare check must have reached the outer net"
    finally:
        conn.close()


def test_without_the_rearm_a_slow_rescan_leaves_the_purge_at_zero(
        purge_clock, monkeypatch, capsys):
    # WHY red control 2 - the paired check alone does NOT produce gate 4. It cuts
    # the rescan at 120s, but purge_deadline was computed once at :4556, so it is
    # already expired when the chunk loop starts. Forcing the deadline back to its
    # pre-re-arm value reproduces that state through the real entry point: the
    # rescan is still bounded, and the purge still deletes zero rows. The re-arm is
    # the load-bearing half of the fix, and this gate is what says so.
    mod, db, clock, home = purge_clock
    conn = sqlite3.connect(db)
    try:
        _folder(conn, home, db, "a_docs", 30)
        _quarantine(mod, home, conn)
        _dead_raw_turn(conn)
    finally:
        conn.close()

    _stub_job3(monkeypatch, mod, home, db)
    _tick_walk(monkeypatch, mod, clock)
    real_purges = mod.run_maintenance_purges

    def pre_fix_purges(c):
        monkeypatch.setattr(mod, "purge_deadline", BASE + SUB_BUDGET)  # the :4556 value
        return real_purges(c)

    monkeypatch.setattr(mod, "run_maintenance_purges", pre_fix_purges)
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["collapse_rebuilds"][0]["rebuild"] == "rescan_incomplete_record_kept"
    assert len(_visited(mod)) == int(SUB_BUDGET / STEP), "rescan WAS bounded here"
    assert out["purge_stats"].get("hard_purged", 0) == 0
    assert out["stopped_early"] == "purge_deadline"
    assert _live_dead_rows(db) == 1, "rows were deleted on an expired window"
