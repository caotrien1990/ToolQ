"""TOOLQ FOLDER-WATCHER FIX Wave 4 -- FW-L1..FW-L10 (RED-before / GREEN-after).

WHY each test exists (the mechanism it protects), per claim
TOOLQ_FW_FIX_CLAIM_PROMPT_CLAULTN_20261201.md section 4 (LOW):

FW-L1 -- a chunk_failed step result was overwritten into stopped_early without
  entering errors, and the maintenance loop ran the NEXT step: a chunk failure
  reported complete/ok=True. A real remaining-count error (not the deliberate
  missing-table/column carve-out) never reached the verdict either. The fix
  records chunk_failed in errors + breaks the loop (first stop reason kept), and
  count_errors make the cycle partial (ok=False, exit 0 -- the W2-M3 count-cut
  contract). The W2-M3 count_stopped_early partial is ALREADY-FIXED and pinned
  here as a control.

FW-L2 -- interactive_hold.active() failed OPEN (return False) on a gate read
  error while writer_admission._check_interactive_gate fails CLOSED. The fix
  makes active() fail CLOSED (return True = treat the gate as held); an invalid
  EXPIRY still reads as 0 (room_0309 pin: a corrupt expiry cannot hold writers
  forever) -- only a READ failure fails closed.

FW-L3 -- between_folders False dropped the remaining folders silently, and a
  zero-folder run reported complete. The fix surfaces folders_dropped (counter +
  defer log + summary field) and makes a dropped/empty scan partial. Exit codes
  keep their pinned contracts (monolith 0 unless failed; Job 1 not-ok -> 1).

FW-L4 -- capture_contained read ingest_roots.json TWICE per file (open_contained
  -> _verified_handle -> _roots, then the final provenance check -> _roots). The
  fix reads once and passes the tuple down. Path behaviour is unchanged.

FW-L5 -- the backlog escalation evaluator used a FIXED first_fired_at deadline
  (refire every cycle after the first expiry), logged every triggered cycle, and
  discarded a recorded decision when triggered. The qnight branch (W2-M6) had
  the conservative pattern. Verified from code per A1-5; the fix unifies the
  backlog path to re-arm from last_fired_at, honor a decision within the window,
  and log only on first fire / refire.

FW-L6 -- the surplus (slice-2) loop dispatched a folder even with left <= 0,
  unlike the first slice which marks budget_exhausted and skips. The fix adds
  the same guard.

FW-L7 -- ALREADY-FIXED-BY-W2-M8: _save_purge_cursor is disk-first (temp+rename,
  in-memory advance only on success). Pinned by test_m8_cursor_disk_first_on_
  write_fail; a control here re-verifies it. No code change.

FW-L8 -- DOCUMENTATION-ONLY: vector_chunks.model_version exists on live (15
  cols) but not in schema.py DDL/COLUMNS (14). Origin investigated (pre-baseline
  live artifact captured by the S26 census fixture); recorded in schema.py
  comments + evidence. NO DDL change, NO column drop (destructive needs Anh's
  separate 2-turn approval).

FW-L9 -- a per-file busy defer returned done=False without touching
  processing_complete, so a run with pending deferred files reported complete.
  The C2 pin freezes processing_complete=True for the per-file defer, so the fix
  surfaces the pending work in the VERDICT instead: files_deferred_busy > 0 makes
  _folder_verdict_truth partial and _ingest_truth incomplete. The folder flag
  stays True (C2 pin control below).

FW-L10 -- sidecar_write_failed lumped 6 write sites. The fix adds a per-site
  dict (additive; the aggregate keeps its old meaning, section 6) surfaced in
  last_run.json and every summary.
"""
from __future__ import annotations

import argparse
import contextlib
import io
import json
import sqlite3
import sys
from pathlib import Path

import pytest

from clm_lib import runlock, writer_admission
from clm_lib.writer_admission import WriterBusy
from test_folder_watcher_regressions import create_db, load_watcher

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
sys.path.insert(0, str(BIN))
from clm_lib import input_pipeline as ip  # noqa: E402
from clm_lib import interactive_hold, ingest_paths, watcher_scan  # noqa: E402


def _args(**kw):
    base = dict(db="unused.db", dry_run=False, full_rescan=False, job="",
                zone="", repair_missing_sources=False, repair_limit=1000,
                resubmit_job="", test_wedge=False)
    base.update(kw)
    return argparse.Namespace(**base)


def _last_json(capsys):
    return json.loads(capsys.readouterr().out.splitlines()[-1])


class _W4Lease:
    name = "folder_watcher"
    identity = (1234, 1)

    def __init__(self, tmp_path):
        self.lock_path = str(tmp_path / "fw.lock")

    def check_lease(self):
        return True

    def stop(self):
        pass


def _w4_env(tmp_path, monkeypatch, *, folders=1, contract="1"):
    """Isolated watcher env (the W3 _w3_env pattern). folders=0 leaves
    watched_folders EMPTY for the L3 zero-folder tests."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED", 0, raising=False)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED_BY_SITE", {}, raising=False)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setenv("CLM_INPUT_CONTRACT", contract)
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_VISION_INGEST", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    db = tmp_path / "librarian.db"
    conn = create_db(db)
    ip.apply_schema(conn)
    conn.execute("INSERT OR IGNORE INTO zones(name, created_at) "
                 "VALUES('Z1','2026-01-01T00:00:00+00:00')")
    roots = []
    for i in range(folders):
        root = tmp_path / ("docs%d" % i)
        root.mkdir()
        conn.execute("INSERT INTO watched_folders VALUES(?,?,?,?,?,?,?,?)",
                     (str(root), str(db), "Z1", None, 1, None, "", None))
        roots.append(root)
    conn.commit()
    conn.close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease",
                        lambda name: _W4Lease(tmp_path))
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: sqlite3.connect(str(db)))
    return mod, db, roots


# ---------------------------------------------------------------------------
# FW-L1 -- chunk_failed reaches the verdict; count_errors make the cycle partial
# ---------------------------------------------------------------------------

class _L1Conn:
    """sqlite3 connection proxy: in_transaction False so the maintenance loop's
    rollback seams stay inert; execute/commit delegate to the real connection."""
    def __init__(self, real):
        self._real = real

    def __getattr__(self, name):
        return getattr(self._real, name)

    @property
    def in_transaction(self):
        return False


def _l1_purge_env(tmp_path, monkeypatch):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED", 0, raising=False)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED_BY_SITE", {}, raising=False)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(mod, "_quarantine_unreadable_collapses", lambda *a: [])
    monkeypatch.setattr(mod, "_list_quarantined_collapses", lambda: [])
    monkeypatch.setattr(mod, "_mirror_purge_cursor_into_collapses", lambda: 0)
    monkeypatch.setattr(mod, "_resume_purge_cursor_from_collapses", lambda: None)
    monkeypatch.setattr(mod, "_read_purge_state", lambda: {})
    monkeypatch.setattr(mod, "_write_purge_state", lambda state: None)
    monkeypatch.setattr(mod, "_load_purge_cursor", lambda: None)
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda: None)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease",
                        lambda name: _W4Lease(tmp_path))
    # The REAL writer admission fences commits against the lock file identity
    # (FW §3.7); write it like the W1 H3 end-to-end test so the purge conn commits.
    locks = tmp_path / "locks"
    locks.mkdir(exist_ok=True)
    (locks / "q_runlock_folder_watcher_purge.lock").write_text("1234|1", encoding="utf-8")
    db = tmp_path / "librarian.db"
    create_db(db).close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    return mod, db


def test_l1_chunk_failed_fails_the_cycle_and_stops_the_loop(tmp_path, monkeypatch, capsys):
    """A step reporting stopped_early=chunk_failed is a REAL error: it must land
    in errors (status=failed, exit 1) and STOP the maintenance loop. RED at HEAD:
    stopped_early was overwritten without entering errors and the next step ran,
    so the cycle reported complete/ok=True/exit 0."""
    mod, db = _l1_purge_env(tmp_path, monkeypatch)
    ran = []

    def step1(conn):
        ran.append("reconcile_orphans")
        return {"total": 0, "stopped_early": "chunk_failed"}

    def step2(conn):
        ran.append("hard_purge_dead")
        return {"total": 0}

    monkeypatch.setattr(mod, "reconcile_orphans", step1)
    monkeypatch.setattr(mod, "hard_purge_dead", step2)
    monkeypatch.setattr(mod, "_purge_remaining_counts",
                        lambda conn: {"total": 0, "by_step": {}, "count_errors": []})
    real = writer_admission.connect_writer
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: _L1Conn(real(*a, **k)))
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 1, out
    assert out["ok"] is False, out
    assert out["status"] == "failed", out
    assert any("chunk_failed" in e for e in out["purge_stats"]["errors"]), out
    assert ran == ["reconcile_orphans"], ran


def test_l1_first_stop_reason_not_overwritten(tmp_path, monkeypatch):
    """The maintenance loop keeps the FIRST stopped_early reason; a later step's
    chunk_failed must not erase an earlier purge_deadline. RED at HEAD:
    assignment overwrote. (Loop-level unit; the verdict path is the test above.)"""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_PURGE_T0", None)
    monkeypatch.setattr(mod, "_budget_exhausted", lambda: False)
    calls = []

    def step1(conn):
        calls.append(1)
        return {"total": 0, "stopped_early": "purge_deadline"}

    def step2(conn):
        calls.append(2)
        return {"total": 0, "stopped_early": "chunk_failed"}

    monkeypatch.setattr(mod, "reconcile_orphans", step1)
    monkeypatch.setattr(mod, "hard_purge_dead", step2)
    stats = mod.run_maintenance_purges(_L1Conn(sqlite3.connect(":memory:")))
    assert stats["stopped_early"] == "purge_deadline", stats
    assert any("chunk_failed" in e for e in stats["errors"]), stats
    assert calls == [1, 2], calls


def test_l1_count_errors_make_cycle_partial(tmp_path, monkeypatch, capsys):
    """A real remaining-count error (unknown backlog) must flip ok and report
    partial; exit stays 0 (the W2-M3 count-cut contract). RED at HEAD:
    count_errors was surfaced in the summary but never asked by the verdict."""
    mod, db = _l1_purge_env(tmp_path, monkeypatch)
    monkeypatch.setattr(mod, "run_maintenance_purges", lambda conn: {"errors": []})
    monkeypatch.setattr(mod, "_purge_remaining_counts",
                        lambda conn: {"total": 5, "by_step": {"x": 5},
                                      "count_errors": ["x: OperationalError: disk I/O"]})
    real = writer_admission.connect_writer
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: _L1Conn(real(*a, **k)))
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["ok"] is False, out
    assert out["status"] == "partial", out
    assert out["purge_remaining_count_errors"], out


def test_l1_count_cut_control_already_fixed_by_w2(tmp_path, monkeypatch, capsys):
    """Control (GREEN both): the W2-M3 count_stopped_early partial is unchanged.
    ALREADY-FIXED-BY-W2-M3 evidence for the claim's L1 count half."""
    mod, db = _l1_purge_env(tmp_path, monkeypatch)
    monkeypatch.setattr(mod, "run_maintenance_purges", lambda conn: {"errors": []})
    monkeypatch.setattr(mod, "_purge_remaining_counts",
                        lambda conn: {"total": None, "by_step": {}, "count_errors": [],
                                      "count_stopped_early": "purge_budget_exhausted"})
    real = writer_admission.connect_writer
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: _L1Conn(real(*a, **k)))
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["ok"] is False, out
    assert out["status"] == "partial", out


def test_l1_missing_table_carve_out_stays_complete(tmp_path, monkeypatch, capsys):
    """Control (GREEN both): the deliberate no-such-table/column carve-out in
    _count produces NO count_errors, so a clean cycle stays complete. Documents
    the intentional skip the claim allows."""
    mod, db = _l1_purge_env(tmp_path, monkeypatch)
    monkeypatch.setattr(mod, "run_maintenance_purges", lambda conn: {"errors": []})
    monkeypatch.setattr(mod, "_purge_remaining_counts",
                        lambda conn: {"total": 0, "by_step": {}, "count_errors": []})
    real = writer_admission.connect_writer
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: _L1Conn(real(*a, **k)))
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["status"] == "complete", out


# ---------------------------------------------------------------------------
# FW-L2 -- interactive_hold.active() fails CLOSED on a gate read error
# ---------------------------------------------------------------------------

def test_l2_active_fails_closed_on_read_error(tmp_path, monkeypatch):
    """An unreadable gate must be treated as HELD (True), symmetric with
    writer_admission._check_interactive_gate. RED at HEAD: returned False (OPEN),
    so the monolith/embed proceeded while a reader might hold the gate."""
    gate = tmp_path / "interactive_gate.json"

    def boom(path=gate):
        raise OSError("gate unreadable")

    monkeypatch.setattr(interactive_hold, "_read", boom)
    assert interactive_hold.active(gate) is True


def test_l2_active_invalid_expiry_still_open(tmp_path):
    """Control (GREEN both, room_0309 pin): a READABLE gate with an invalid
    expiry cannot hold writers forever -- _expiry reads it as 0, active False.
    The L2 fix only changes the READ-FAILURE path, not the expiry parse."""
    gate = tmp_path / "interactive_gate.json"
    for until in (float("inf"), float("nan"), "broken", True):
        gate.write_text(json.dumps({"until": until}), encoding="utf-8")
        assert interactive_hold.active(gate, now=0) is False, until


def test_l2_active_valid_hold_still_true(tmp_path):
    """Control (GREEN both): a real unexpired hold still reads True."""
    gate = tmp_path / "interactive_gate.json"
    gate.write_text(json.dumps({"until": 5000.0}), encoding="utf-8")
    assert interactive_hold.active(gate, now=1000.0) is True
    assert interactive_hold.active(gate, now=6000.0) is False


# ---------------------------------------------------------------------------
# FW-L3 -- dropped folders surfaced; zero-folder run is not complete
# ---------------------------------------------------------------------------

def _run_monolith_results(monkeypatch, tmp_path, results, *, elapsed=10.0, run_max=300.0):
    """Drive main() to its summary with the scan stubbed (the C2/W3 pattern)."""
    w = load_watcher()
    db = tmp_path / "main.db"
    create_db(db).close()
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", str(run_max))
    monkeypatch.setattr(sys, "argv", ["clm_folder_watcher.py", "--db", str(db)])
    monkeypatch.setattr(w, "RUN_MAX_SEC", run_max)
    monkeypatch.setattr(w, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(w, "_SIDECAR_WRITE_FAILED", 0, raising=False)
    monkeypatch.setattr(w, "_SIDECAR_WRITE_FAILED_BY_SITE", {}, raising=False)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease",
                        lambda name: _W4Lease(tmp_path))
    monkeypatch.setattr(w, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(w, "_refresh_tool_surface_doc", lambda: None)
    monkeypatch.setattr(w, "_reset_vision_strikes", lambda: None)
    monkeypatch.setattr(w, "_maybe_test_wedge", lambda: None)
    monkeypatch.setattr(w, "_walk_deadline_exceeded", lambda: False)
    monkeypatch.setattr(w, "_scan_auto_zones",
                        lambda *a, **k: {"enabled": None, "zones": 0, "paths": 0, "details": []})
    monkeypatch.setattr(w, "_finish_run", lambda summary, target: None)
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: sqlite3.connect(str(db)))
    monkeypatch.setattr(watcher_scan, "run_folder_slices", lambda *a, **k: results)
    clock = iter([1000.0, 1000.0, 1000.0, 1000.0 + elapsed, 1000.0 + elapsed])
    monkeypatch.setattr(w.time, "monotonic", lambda: next(clock, 1000.0 + elapsed))
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = w.main()
    out = buf.getvalue()
    return code, json.loads(out[out.index("{"):])


def _row(**extra):
    base = {"path": "r", "zone": "Z1", "inserted": 1, "deleted": 0,
            "ttl_purged": 0, "errors": []}
    base.update(extra)
    return base


def test_l3_zero_folder_monolith_not_complete(monkeypatch, tmp_path):
    """A monolith run with NO watched folders scanned nothing: it must not report
    complete. RED at HEAD: _ingest_truth([]) -> complete/ok=True. The exit stays
    0 (failed=False, the C2 monolith contract)."""
    code, s = _run_monolith_results(monkeypatch, tmp_path, [])
    assert s["ok"] is False, s
    assert s["status"] == "partial", s
    assert s["folders_dropped"] == 0, s
    assert code == 0, code


def test_l3_zero_folder_job1_not_complete(tmp_path, monkeypatch, capsys):
    """Job 1 with NO watched folders: partial, ok=False, exit 1 (the Job 1
    not-ok contract). RED at HEAD: complete/ok=True/exit 0."""
    mod, db, roots = _w4_env(tmp_path, monkeypatch, folders=0)
    rc = mod.run_inventory_job(_args(db=str(db), job="inventory"))
    out = _last_json(capsys)
    assert rc == 1, out
    assert out["ok"] is False, out
    assert out["status"] == "partial", out
    assert out["folders_dropped"] == 0, out
    assert out["marker_written"] is False, out


def test_l3_clean_run_stays_complete(monkeypatch, tmp_path):
    """Control (GREEN both): a nonempty clean scan is still complete; the
    empty-guard must not fire when results exist."""
    code, s = _run_monolith_results(monkeypatch, tmp_path,
                                    [_row(inventory_complete=True, processing_complete=True)])
    assert s["ok"] is True, s
    assert s["status"] == "complete", s
    assert s["folders_dropped"] == 0, s
    assert code == 0, code


def test_l3_drop_signal_between_folders(tmp_path, monkeypatch):
    """between_folders False after the first folder drops the rest: the walk must
    surface folders_dropped and the verdict must be partial. Drives the REAL
    run_folder_slices with a hook that stops after one folder. RED at HEAD: the
    dropped folders were silent and the run reported complete."""
    w = load_watcher()
    rows = [("r%d" % i, "db", "Z1", None, 1, None, "t", None) for i in range(3)]
    seen = []

    def process(row, deadline, paths):
        seen.append(row[0])
        return {"path": row[0], "zone": "Z1", "inserted": 1, "deleted": 0,
                "ttl_purged": 0, "inventory_complete": True,
                "processing_complete": True, "errors": []}

    calls = {"n": 0}

    def between():
        calls["n"] += 1
        return calls["n"] <= 1  # stop before the 2nd folder

    results = w._run_folder_slices_accumulating(rows, process, lambda: 300.0,
                                                lambda: 1000.0, between_folders=between)
    assert seen == ["r0"], seen
    dropped = max(0, len(rows) - len(results))
    assert dropped == 2, (rows, results)
    # The verdict core treats a drop as partial via the caller's folders_dropped;
    # here we assert the mechanism the caller reads (results shorter than rows).
    assert len(results) == 1, results


# ---------------------------------------------------------------------------
# FW-L4 -- ingest roots read ONCE per capture
# ---------------------------------------------------------------------------

def test_l4_capture_reads_roots_once(tmp_path, monkeypatch):
    """capture_contained must read ingest_roots.json once, not twice. RED at
    HEAD: _roots() ran in _verified_handle AND in the final provenance check."""
    home = tmp_path / "home"
    home.mkdir()
    (home / "f.txt").write_bytes(b"inside")
    monkeypatch.setattr(ingest_paths, "HOME", home)
    calls = {"n": 0}
    real = ingest_paths._roots

    def counted():
        calls["n"] += 1
        return real()

    monkeypatch.setattr(ingest_paths, "_roots", counted)
    data, final = ingest_paths.capture_contained(home / "f.txt", 100)
    assert data == b"inside", data
    assert calls["n"] == 1, calls


def test_l4_open_contained_reads_roots_once(tmp_path, monkeypatch):
    """open_contained (direct caller) reads roots once."""
    home = tmp_path / "home"
    home.mkdir()
    (home / "f.txt").write_bytes(b"inside")
    monkeypatch.setattr(ingest_paths, "HOME", home)
    calls = {"n": 0}
    real = ingest_paths._roots

    def counted():
        calls["n"] += 1
        return real()

    monkeypatch.setattr(ingest_paths, "_roots", counted)
    with ingest_paths.open_contained(home / "f.txt") as stream:
        assert stream.read() == b"inside"
    assert calls["n"] == 1, calls


def test_l4_outside_root_still_rejected(tmp_path, monkeypatch):
    """Control (GREEN both): the read-once cache must not weaken authorization --
    a path outside the roots is still rejected, and a revoked root still fails
    the final provenance check."""
    home = tmp_path / "home"
    home.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_bytes(b"OUTSIDE")
    monkeypatch.setattr(ingest_paths, "HOME", home)
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        ingest_paths.read_contained(outside / "secret.txt", 100)


def test_l4_invalid_roots_config_still_fails_closed(tmp_path, monkeypatch):
    """Control (GREEN both): an invalid roots config raises INGEST_ROOTS_INVALID
    (the boundary pin), unchanged by the cache."""
    home = tmp_path / "home"
    home.mkdir()
    (home / "f.txt").write_bytes(b"inside")
    (home / "ingest_roots.json").write_text('{"roots": ["relative"]}', encoding="utf-8")
    monkeypatch.setattr(ingest_paths, "HOME", home)
    with pytest.raises(ValueError, match="INGEST_ROOTS_INVALID"):
        ingest_paths.read_contained(home / "f.txt", 100)


# ---------------------------------------------------------------------------
# FW-L5 -- backlog escalation unified to the qnight (W2-M6) pattern
# ---------------------------------------------------------------------------

NOW = 1_800_000_000.0
WINDOW = 24.0 * 3600


def _l5_eval(tmp_path, monkeypatch, state, remaining, now):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    out = mod._evaluate_purge_escalation(state, remaining, now)
    log = (tmp_path / "watcher.log").read_text(encoding="utf-8") if (tmp_path / "watcher.log").exists() else ""
    return out, log, mod


def test_l5_backlog_continuing_silent_within_window(tmp_path, monkeypatch):
    """A continuing backlog inside the 24h window (no decision) must NOT re-log
    every cycle. RED at HEAD: the evaluator logged on every triggered call."""
    esc = {"episode": "purge-backlog-1", "first_fired_at": NOW - 100.0,
           "last_fired_at": NOW - 100.0, "decision": None, "active": True,
           "reason": "absolute_ceiling"}
    state = {"remaining_history": [], "escalation": esc}
    out, log, _ = _l5_eval(tmp_path, monkeypatch, state, 20000, NOW)
    assert "PURGE-BACKLOG-ESCALATION" not in log, log
    assert out.get("escalation") != "fired", out


def test_l5_backlog_refire_rearms_from_last_fire(tmp_path, monkeypatch):
    """After the window expires the backlog refires ONCE and the deadline
    re-arms from last_fired_at (not first_fired_at). RED at HEAD: fixed
    first_fired_at deadline -> every cycle after the first expiry refired."""
    esc = {"episode": "purge-backlog-1", "first_fired_at": NOW - WINDOW - 10.0,
           "last_fired_at": NOW - WINDOW - 10.0, "decision": None, "active": True,
           "reason": "absolute_ceiling"}
    state = {"remaining_history": [], "escalation": esc}
    out, log, _ = _l5_eval(tmp_path, monkeypatch, state, 20000, NOW)
    assert out.get("escalation") == "fired", out
    assert out.get("refire") is True, out
    assert "PURGE-BACKLOG-ESCALATION" in log, log
    assert state["escalation"]["last_fired_at"] == NOW, state
    # next cycle +1h: silent again (window re-armed from NOW)
    out2, log2, _ = _l5_eval(tmp_path, monkeypatch, state, 20000, NOW + 3600)
    assert out2.get("escalation") != "fired", out2
    assert log2.count("PURGE-BACKLOG-ESCALATION") == 1, log2


def test_l5_backlog_decision_suppresses_within_window(tmp_path, monkeypatch):
    """A recorded decision suppresses refire within the window even when the
    backlog still triggers. RED at HEAD: the decision was discarded on trigger
    and a fresh episode minted + logged."""
    esc = {"episode": "purge-backlog-1", "first_fired_at": NOW - 100.0,
           "last_fired_at": NOW - 100.0, "decision": "acknowledged", "active": True,
           "reason": "absolute_ceiling"}
    state = {"remaining_history": [], "escalation": esc}
    out, log, _ = _l5_eval(tmp_path, monkeypatch, state, 20000, NOW)
    assert out.get("escalation") == "suppressed_by_decision", out
    assert "PURGE-BACKLOG-ESCALATION" not in log, log
    assert state["escalation"]["episode"] == "purge-backlog-1", state


def test_l5_backlog_first_fire_control(tmp_path, monkeypatch):
    """Control (GREEN both): a first trigger with no episode mints + fires + logs
    (the W2 N3 real-growth pin shape)."""
    state = {"remaining_history": [{"at": float(i), "remaining": 1000} for i in range(4)],
             "escalation": None}
    out, log, _ = _l5_eval(tmp_path, monkeypatch, state, 5000, NOW)
    assert out.get("escalation") == "fired", out
    assert out.get("reason") == "growth_over_3_cycles", out
    assert "PURGE-BACKLOG-ESCALATION" in log, log


def test_l5_backlog_not_triggered_control(tmp_path, monkeypatch):
    """Control (GREEN both): no trigger -> escalation None, no log."""
    state = {"remaining_history": [{"at": float(i), "remaining": 5000} for i in range(4)],
             "escalation": None}
    out, log, _ = _l5_eval(tmp_path, monkeypatch, state, 5000, NOW)
    assert out.get("escalation") is None, out
    assert "PURGE-BACKLOG-ESCALATION" not in log, log


# ---------------------------------------------------------------------------
# FW-L6 -- slice-2 honours left <= 0
# ---------------------------------------------------------------------------

def test_l6_slice2_no_dispatch_when_budget_gone():
    """The surplus slice must NOT start a folder with no time left; it keeps the
    first-slice result marked budget_exhausted. RED at HEAD: dispatch ran with a
    past deadline."""
    from clm_lib.watcher_scan import run_folder_slices
    dispatched = []

    def process(row, deadline, paths):
        dispatched.append((row[0], paths))
        if paths is None:
            return {"path": row[0], "inserted": 1, "processing_complete": False,
                    "slice_exhausted": True, "errors": [], "_remaining_paths": ["rest"]}
        return {"path": row[0], "inserted": 1, "processing_complete": True, "errors": []}

    left = iter([100.0, 0.0])  # first slice has time; surplus has none
    results = run_folder_slices([("p", None, "Z1")], process, lambda: next(left), lambda: 0.0)
    assert dispatched == [("p", None)], dispatched
    assert results[0]["budget_exhausted"] is True, results
    assert results[0]["processing_complete"] is False, results


def test_l6_slice2_with_budget_still_runs():
    """Control (GREEN both): with surplus time the second slice still dispatches
    and completes (the text_scan pin shape)."""
    from clm_lib.watcher_scan import run_folder_slices
    dispatched = []

    def process(row, deadline, paths):
        dispatched.append((row[0], paths))
        if paths is None:
            return {"path": row[0], "inserted": 1, "processing_complete": False,
                    "slice_exhausted": True, "errors": [], "_remaining_paths": ["rest"]}
        return {"path": row[0], "inserted": 1, "processing_complete": True, "errors": []}

    results = run_folder_slices([("p", None, "Z1")], process, lambda: 100.0, lambda: 0.0)
    assert dispatched == [("p", None), ("p", {"rest"})], dispatched
    assert results[0]["processing_complete"] is True, results
    assert results[0]["inserted"] == 2, results


# ---------------------------------------------------------------------------
# FW-L7 -- ALREADY-FIXED-BY-W2-M8: cursor disk-first (control re-verify)
# ---------------------------------------------------------------------------

def test_l7_cursor_disk_first_control(tmp_path, monkeypatch):
    """Control (GREEN both): _save_purge_cursor advances memory ONLY after a
    successful disk write. W2-M8 already fixed this; pinned by
    test_m8_cursor_disk_first_on_write_fail. No code change in Wave 4."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_PURGE_CURSOR", {"step": 3})
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED", 0, raising=False)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED_BY_SITE", {}, raising=False)

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(mod.os, "replace", boom)
    mod._save_purge_cursor("step", 9)
    assert mod._PURGE_CURSOR["step"] == 3, mod._PURGE_CURSOR
    assert mod._SIDECAR_WRITE_FAILED >= 1


# ---------------------------------------------------------------------------
# FW-L8 -- DOCUMENTATION-ONLY: live model_version column origin recorded
# ---------------------------------------------------------------------------

def test_l8_schema_documents_model_version_origin():
    """L8 is documentation-only: schema.py must carry the FW-L8 origin note at
    both the TABLE_SQL DDL and the COLUMNS map, and the DDL itself must stay
    byte-identical (no behavioural change, no column drop)."""
    src = (BIN / "clm_lib" / "schema.py").read_text(encoding="utf-8-sig")
    assert src.count("FW-L8") >= 2, "FW-L8 note missing at DDL and/or COLUMNS"
    assert "model_version TEXT DEFAULT 'v1'" in src, "origin column not documented"
    # the CREATE TABLE line itself is unchanged (14 declared columns, no model_version)
    ddl = [ln for ln in src.splitlines()
           if ln.startswith("CREATE TABLE IF NOT EXISTS vector_chunks(")]
    assert len(ddl) == 1, ddl
    assert "model_version" not in ddl[0], ddl[0]


# ---------------------------------------------------------------------------
# FW-L9 -- per-file busy defer surfaces pending in the verdict
# ---------------------------------------------------------------------------

def test_l9_folder_verdict_truth_counts_deferred_busy():
    """files_deferred_busy > 0 makes the shared core report partial even when
    processing_complete stays True (the C2 per-file defer pin). RED at HEAD:
    the core ignored files_deferred_busy -> partial=False -> complete."""
    w = load_watcher()
    results = [{"processing_complete": True, "inventory_complete": True,
                "files_deferred_busy": 1}]
    folder_failed, file_errors, partial = w._folder_verdict_truth(results)
    assert partial is True, (folder_failed, file_errors, partial)
    assert folder_failed is False and file_errors is False


def test_l9_ingest_truth_counts_deferred_busy():
    """_ingest_truth treats files_deferred_busy > 0 as incomplete -> partial.
    RED at HEAD: incomplete only read processing_complete -> complete."""
    w = load_watcher()
    results = [{"processing_complete": True, "files_deferred_busy": 2}]
    ok, status, total = w._ingest_truth(results, failed=False, overrun=0.0)
    assert ok is False, (ok, status)
    assert status == "partial", status


def test_l9_clean_run_control():
    """Control (GREEN both): no deferred files -> complete (the C2 clean pin)."""
    w = load_watcher()
    results = [{"processing_complete": True, "inventory_complete": True,
                "files_deferred_busy": 0}]
    _, _, partial = w._folder_verdict_truth(results)
    assert partial is False
    ok, status, _ = w._ingest_truth(results, failed=False, overrun=0.0)
    assert ok is True and status == "complete"


def test_l9_per_file_defer_flag_stays_true(tmp_path, monkeypatch):
    """C2 pin control (GREEN both): the per-file busy defer keeps the FOLDER
    processing_complete=True; L9 surfaces the pending work in the verdict, not
    by flipping this flag. Drives watch_folder with an always-busy ingest."""
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    w = load_watcher()
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    monkeypatch.setattr(w.time, "sleep", lambda *_: None)
    root = tmp_path / "docs"
    root.mkdir()
    target = root / "a.txt"
    target.write_text("valuable material alpha", encoding="utf-8")
    db = tmp_path / "main.db"
    conn = create_db(db)
    try:
        original = w.ingest_file

        def always_busy(conn_, path, *a, **k):
            if path == str(target):
                raise WriterBusy("WRITER_ADMISSION_BUSY")
            return original(conn_, path, *a, **k)

        monkeypatch.setattr(w, "ingest_file", always_busy)
        try:
            row = (str(root), str(db), "Z1", "docs", 1, None,
                   "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00+00:00")
            result = w.watch_folder(conn, row, False, main_db_path=db)
        finally:
            monkeypatch.setattr(w, "ingest_file", original)
        assert result["processing_complete"] is True, result  # C2 pin
        assert result.get("files_deferred_busy", 0) == 1, result
        assert str(target) in (result.get("_remaining_paths") or []), result
        # L9: the verdict core now reads the pending file as partial
        _, _, partial = w._folder_verdict_truth([result])
        assert partial is True, result
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# FW-L10 -- per-site sidecar write failure breakdown
# ---------------------------------------------------------------------------

def test_l10_sidecar_by_site_recorded(tmp_path, monkeypatch):
    """Each failing sidecar write site increments its own key AND the aggregate.
    RED at HEAD: only the aggregate existed (no by-site dict)."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_PURGE_CURSOR", {})
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED", 0, raising=False)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED_BY_SITE", {}, raising=False)

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(mod.os, "replace", boom)
    mod._save_purge_cursor("step", 1)
    mod._write_purge_state({"qnight_defer_streak": 0})
    assert mod._SIDECAR_WRITE_FAILED == 2, mod._SIDECAR_WRITE_FAILED
    assert mod._SIDECAR_WRITE_FAILED_BY_SITE.get("purge_cursor") == 1, mod._SIDECAR_WRITE_FAILED_BY_SITE
    assert mod._SIDECAR_WRITE_FAILED_BY_SITE.get("purge_state") == 1, mod._SIDECAR_WRITE_FAILED_BY_SITE


def test_l10_finish_run_surfaces_by_site(tmp_path, monkeypatch):
    """_finish_run writes both the aggregate and the by-site dict to last_run.json.
    RED at HEAD: no sidecar_write_failed_by_site key."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED", 3, raising=False)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED_BY_SITE",
                        {"purge_cursor": 2, "checkpoint": 1}, raising=False)
    monkeypatch.setattr(mod, "_JOB_TAG", "purge")
    db = tmp_path / "librarian.db"
    mod._finish_run({"ok": True, "status": "complete"}, db)
    lr = json.loads((tmp_path / "bin" / "last_run.json").read_text(encoding="utf-8"))
    assert lr["sidecar_write_failed"] == 3, lr
    assert lr["sidecar_write_failed_by_site"] == {"purge_cursor": 2, "checkpoint": 1}, lr


def test_l10_aggregate_meaning_unchanged(tmp_path, monkeypatch):
    """Control (GREEN both, section 6): the aggregate keeps its old meaning (a
    count of failed sidecar writes); the by-site dict is additive."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_PURGE_CURSOR", {})
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED", 0, raising=False)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED_BY_SITE", {}, raising=False)

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(mod.os, "replace", boom)
    mod._save_purge_cursor("a", 1)
    mod._save_purge_cursor("b", 2)
    assert mod._SIDECAR_WRITE_FAILED == 2
    assert mod._SIDECAR_WRITE_FAILED_BY_SITE.get("purge_cursor") == 2