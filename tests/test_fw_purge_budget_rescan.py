"""FW v15 §7 audit D.2 - the collapse rescan shares Job 3's purge clock, so it
must honour the sub-budget, and Job 3 must hand the chunk loop its own window.

WHY (the defect D.2 closed, and the residual it left behind): _step_budget_exhausted()
(:151) dispatched to _purge_budget_exhausted() whenever _PURGE_T0 was set, and that
predicate only ever compared against the OUTER CLM_PURGE_MAX_SEC net - it never looked
at purge_deadline. Both rescan loops in _collapse_rescan called it ALONE while the
step-5 chunk loop (:1903/:1925) called it PAIRED with _purge_stop_reason(), so a slow
rebuild burned the whole 300s on the same _PURGE_T0 the purge reads afterwards, and
run_maintenance_purges stopped at chunk 0 having deleted nothing. D.2 paired the two
loops; the residual was that the predicate itself still ignored the sub-budget, so a
third caller trusting it alone would repeat the defect. Gates 7-8 close that residual:
inside Job 3 the helper now delegates to _purge_stop_reason() and honours both watches.

Nine gates. Classes stated honestly; red-before was re-measured on this final gate text
(a revert of :162 alone, whole file: 3 failed / 6 passed). Gates 1, 2, 4 and 6 needed
the D.2 patch and go RED on a textual revert of its three hunks; gates 3 and 9 pin
behaviour that must not change and stay GREEN on BOTH versions, which is what makes
them the red half of the pair - the green gates cannot then be explained away as a
clock that was simply armed; gates 5, 7 and 8 all went RED on the unpatched predicate
and are GREEN after. Gate 5 is the control that shows HOW the delegation works: pre-
fix the helper kept its own outer watch, so blinding _purge_stop_reason() still bounded
the walk at 300s; post-fix it delegates, so that same blinding removes ALL bounding.
  1. the per-file rescan check  -> the walk stops at the 120s sub-budget, not at 300s
  2. the between-folders check  -> same rule between roots, so a second folder is
     never entered on an expired window
  3. the symptom at the purge end -> a chunk loop handed an already-expired
     sub-budget drains ZERO rows; locks _purge_stop_reason() ordering, not a fix
  4. the fix end-to-end -> Job 3 re-arms the window after the rebuild, so a cycle
     containing a slow rescan still deletes real rows
  5. control, blind the shared purge predicate -> nothing bounds the walk, so all 30
     files are visited and the rescan COMPLETES (inverted by the delegation)
  6. red control, the paired check WITHOUT the re-arm -> the rescan is bounded
     and the purge still deletes zero rows, so the re-arm is the load-bearing half
  7. the helper with NO paired check -> it stops at the sub-budget (RED pre-delegation)
  8. helper == pair at every reachable purge state -> the 4 call sites do not move,
     and the outer label stays shadowed by purge_deadline exactly as :144-147 orders it
  9. the legacy guard -> outside Job 3 the helper still ignores purge_deadline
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
    # WHY red-before AND a control - it blinds the SHARED purge predicate, the single
    # place the bounding now lives. Pre-fix the helper delegated to _purge_budget_
    # exhausted() (:135-139), which watches the OUTER net directly, so this stub left
    # the walk bounded at 300s and the gate went RED right here. Post-fix the helper
    # keeps no independent clock of its own: blinding the predicate removes BOTH
    # halves, so the same 30-file root that gate 1 cuts at 12 files now walks all 30
    # and COMPLETES. That is exactly what the fix does - it puts every purge-side stop
    # in one predicate - and gate 8 is what protects the four call sites. The D.2 name
    # is kept deliberately, since the close-out report cites it, even though "burns
    # the outer net" now describes the PRE-fix blinded one: blinded, the walk passes
    # the net entirely. What this gate pins is WHERE the bounding lives, and that
    mod, db, clock, home = purge_clock
    conn = sqlite3.connect(db)
    try:
        _folder(conn, home, db, "a_docs", 30)
        _job3_clock(monkeypatch, mod, clock)
        _tick_walk(monkeypatch, mod, clock)
        monkeypatch.setattr(mod, "_purge_stop_reason", lambda: None)
        record, rp = _record(mod)
        assert mod._collapse_rescan(conn, record, rp, Path(db)) is True, \
            "with the shared predicate blinded, nothing bounds the walk"
        assert len(_visited(mod)) == 30, "the walk did not visit every file"
        assert clock[0] >= BASE + OUTER, "the walk stopped short of the outer net"
        assert record.get("rescan_completed") is True, "the record was not marked done"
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


def test_step_budget_exhausted_honours_the_sub_budget(purge_clock, monkeypatch):
    # WHY gate 7 - the residual debt D.2 left open. The four rescan gates prove the
    # WALK stops at 120s, but each reaches that through the PAIRED check at
    # WALK stops at 120s, but each reaches that through the PAIRED check at
    # :1903/:1925/:3115/:3148. Pre-fix, called ALONE the helper read only the OUTER
    # net: it delegated to _purge_budget_exhausted() (:135-139), which never touched
    # This gate drives the helper directly with no paired check in sight, and it
    # went RED on the unpatched predicate: "the sub-budget is invisible to the
    # helper alone". Note what is NOT asserted here: once purge_deadline is armed
    # at all, _purge_stop_reason() (:144-145) returns "purge_deadline" before it
    # ever consults the outer net (:146-147), and :4593 clamps the re-arm to
    # _PURGE_T0 + CLM_PURGE_MAX_SEC - so the "purge_budget_exhausted" label is
    # unreachable inside Job 3 and gate 8 is what pins that instead.
    mod, db, clock, home = purge_clock
    _job3_clock(monkeypatch, mod, clock)
    assert mod._step_budget_exhausted() is False, "the window just opened"
    clock[0] = BASE + SUB_BUDGET - 0.001
    assert mod._step_budget_exhausted() is False, "one ms inside the window"
    clock[0] = BASE + SUB_BUDGET
    assert mod._purge_stop_reason() == "purge_deadline"
    assert mod._step_budget_exhausted() is True, "the sub-budget is invisible to the helper alone"
    clock[0] = BASE + OUTER
    assert mod._step_budget_exhausted() is True, "still stopped, and still on the sub-budget"
    assert mod._purge_stop_reason() == "purge_deadline", "the outer label stays shadowed"


def test_helper_alone_equals_the_paired_check_at_every_reachable_purge_state(
        purge_clock, monkeypatch):
    # WHY gate 8 - the proof that the four existing call sites do not move. Every
    # state Job 3 can actually reach (_PURGE_T0 and purge_deadline are armed and
    # cleared as a pair: :4555-4556, :4568-4569, :4618-4619, :4651-4652) is sampled
    # on both sides of both deadlines. If the helper agrees with the paired check
    # everywhere, collapsing the pair to a bare helper changes nothing - and the
    # sites that KEEP the pair keep it for the reason string alone, since :1904/
    # :1926 still need _purge_stop_reason() for the value, not for the decision.
    mod, db, clock, home = purge_clock
    _job3_clock(monkeypatch, mod, clock)
    for off in (0.0, SUB_BUDGET - 0.001, SUB_BUDGET, OUTER - 0.001, OUTER, OUTER + 1.0):
        clock[0] = BASE + off
        alone = mod._step_budget_exhausted()
        paired = alone or mod._purge_stop_reason() is not None
        assert alone == (off >= SUB_BUDGET), "offset %s: helper disagrees with the sub-budget" % off
        assert paired == alone, "offset %s: the pair diverged from the helper" % off


def test_legacy_guard_untouched_when_the_purge_clock_is_absent(purge_clock, monkeypatch):
    # WHY gate 9 - GREEN on both versions, like gate 3: it pins behaviour that
    # must not change. Outside Job 3 (_PURGE_T0 is None: monolith, Job 1, Job 2) the
    # helper must still dispatch straight to _budget_exhausted() and must NOT start
    # reading purge_deadline. A stray expired window is built here even though
    # production cannot reach it - the two globals are armed and cleared as a pair -
    # precisely to show the dispatch ignores it. _RUN_T0 is pinned so the legacy
    # clock is measurable instead of inheriting the import stamp at :76.
    mod, db, clock, home = purge_clock
    monkeypatch.setattr(mod, "_PURGE_T0", None)
    monkeypatch.setattr(mod, "purge_deadline", BASE - 1.0)
    monkeypatch.setattr(mod, "_RUN_T0", BASE)
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 50.0)
    assert mod._purge_stop_reason() is not None, "the stray window really is expired"
    clock[0] = BASE + 10.0
    assert mod._budget_exhausted() is False, "the legacy clock is 40s short of its cap"
    assert mod._step_budget_exhausted() is False, "the stray window must not bound the monolith"
    clock[0] = BASE + 50.0
    assert mod._budget_exhausted() is True, "the legacy cap must be reachable"
    assert mod._step_budget_exhausted() is True, "the legacy guard must still fire"
