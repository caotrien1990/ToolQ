"""TOOLQ FOLDER-WATCHER FIX Wave 1 -- FW-H1 / FW-H2 / FW-H3 (RED-before / GREEN-after).

WHY each test exists (the mechanism it protects):

FW-H1 -- WriterBusy escaping the defer route at the final commit/flush step.
  The dispatch defer (watcher_scan.run_folder_slices) and the per-file C2 defer
  (_visit_with_busy_defer) already absorb transient admission busy. But a busy
  raised at a commit/flush point OUTSIDE the per-file handler -- rotation
  progress writes, cursor.save(), removal/TTL, the final commit -- reached the
  generic except Exception in watch_folder and set folder_failed=True (exit 1).
  _commit_file_batch also wrapped WriterBusy into _WatcherCommitError, destroying
  the defer identity. These tests pin: (a) _commit_file_batch preserves the busy
  identity, (b) a real storage error is still wrapped, (c) a commit-point busy
  DEFERS the folder (folder_deferred, processing_complete=False, file kept
  pending) instead of failing it, (d) the trial-insert busy stays PARTIAL.

FW-H2 -- the watcher reading its own runtime sidecars in bin/.
  bin/ holds BOTH real source (.py/.md knowledge) AND the watcher runtime
  sidecars (heartbeat, last_run, purge cursor/state, progress, pass/collapse
  markers). The sidecars are .json (in TEXT_EXT_ALLOWLIST) so the walk ingested
  them as data; a transient read error on a heartbeat being temp+rename-replaced
  raised OSError -> file_errors=1 -> exit 1. The fix FILTERS (not prunes) the
  exact sidecar names anchored to _HERE, so existing rows survive removal-detect
  / TTL and real bin/ source still enters the inventory.

FW-H3 -- the purge step has no WriterBusy defer route.
  Each purge step first write (the SAVEPOINT executed BEFORE the chunk try)
  needs writer admission; an active interactive gate raises WriterBusy there,
  which escaped to run_maintenance_purges generic except -> stats[errors] ->
  run_purge_job ok=False / status=failed / exit 1. The fix defers (stopped_early
  =writer_busy, no errors, ok=True / status=deferred / exit 0, cursor kept for
  the next cycle). FencingError/_LeaseLostError stay fatal; real errors stay
  failed.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from pathlib import Path

import pytest

from clm_lib import runlock, writer_admission
from clm_lib.writer_admission import WriterBusy, WriterDeadline
from test_folder_watcher_regressions import create_db, load_watcher, watch


# ---------------------------------------------------------------------------
# FW-H1
# ---------------------------------------------------------------------------

def test_h1_commit_file_batch_preserves_writer_busy():
    """A flush-point admission busy must keep its WriterBusy identity so the
    folder/file defer handlers can route it; wrapping it in _WatcherCommitError
    turned a transient busy into folder_failed=True (the FW-H1 defect)."""
    w = load_watcher()

    class _BusyCommit:
        def commit(self):
            raise WriterBusy("INTERACTIVE_READER_ACTIVE")

    with pytest.raises(WriterBusy):
        w._commit_file_batch(_BusyCommit())


def test_h1_commit_file_batch_preserves_writer_deadline():
    """WriterDeadline (the admission-wait timeout) is the same defer signal."""
    w = load_watcher()

    class _DeadlineCommit:
        def commit(self):
            raise WriterDeadline("WRITER_REQUEST_DEADLINE")

    with pytest.raises(WriterDeadline):
        w._commit_file_batch(_DeadlineCommit())


def test_h1_commit_file_batch_real_error_still_wrapped():
    """Control: a genuine storage failure still retries once then raises
    _WatcherCommitError (the pre-existing contract must not change)."""
    w = load_watcher()

    class _BrokenCommit:
        calls = 0

        def commit(self):
            self.calls += 1
            raise OSError("disk busy")

    conn = _BrokenCommit()
    with pytest.raises(w._WatcherCommitError, match="after one retry"):
        w._commit_file_batch(conn)
    assert conn.calls == 2


@pytest.fixture
def watch_env(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    w = load_watcher()
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    monkeypatch.setattr(w.time, "sleep", lambda *_: None)
    root = tmp_path / "docs"
    root.mkdir()
    db = tmp_path / "main.db"
    conn = create_db(db)
    return w, conn, db, root


def test_h1_commit_point_busy_defers_folder_not_fails(watch_env, monkeypatch):
    """Hold the writer admission busy at a commit/flush point: the folder must
    DEFER (folder_deferred, processing_complete=False, file kept pending for the
    next cycle), NOT be marked folder_failed. Before the fix the busy reached the
    generic except and set folder_failed=True."""
    w, conn, db, root = watch_env
    try:
        target = root / "a.txt"
        target.write_text("valuable material alpha", encoding="utf-8")

        def busy_commit(_conn):
            raise WriterBusy("INTERACTIVE_READER_ACTIVE")

        monkeypatch.setattr(w, "_commit_file_batch", busy_commit)
        result = watch(w, conn, db, root)
        assert not result.get("folder_failed"), result
        assert not result.get("commit_failed"), result
        assert result.get("folder_deferred") is True, result
        assert result["processing_complete"] is False, result
        assert result["file_errors"] == 0, result
        assert str(target) in (result.get("_remaining_paths") or []), result
        row = conn.execute("SELECT payload FROM watcher_inventory_cursor").fetchone()
        assert row is not None, "cursor must persist the pending file"
        payload = json.loads(row[0].partition(":")[2])
        assert str(target) in (payload.get("remaining") or [])
    finally:
        conn.close()


def test_h1_commit_point_busy_next_cycle_lands(watch_env, monkeypatch):
    """A commit-point defer keeps the file pending; once the gate frees, the next
    cycle ingests it (the defer never loses data)."""
    w, conn, db, root = watch_env
    try:
        target = root / "a.txt"
        target.write_text("valuable material alpha", encoding="utf-8")
        state = {"busy": True}
        real_commit = w._commit_file_batch

        def gated_commit(c):
            if state["busy"]:
                raise WriterBusy("INTERACTIVE_READER_ACTIVE")
            return real_commit(c)

        monkeypatch.setattr(w, "_commit_file_batch", gated_commit)
        first = watch(w, conn, db, root)
        assert first.get("folder_deferred") is True, first
        assert conn.execute(
            "SELECT COUNT(*) FROM raw_turns WHERE source_path=? AND deleted_at IS NULL",
            (str(target),)).fetchone()[0] == 0
        state["busy"] = False
        second = watch(w, conn, db, root)
        assert not second.get("folder_failed"), second
        assert conn.execute(
            "SELECT COUNT(*) FROM raw_turns WHERE source_path=? AND deleted_at IS NULL",
            (str(target),)).fetchone()[0] >= 1, "deferred file must land next cycle"
    finally:
        conn.close()


def test_h1_dispatch_insert_busy_stays_partial():
    """Control (claim H1 second test): a busy at the trial-insert / dispatch step
    stays PARTIAL (dispatch_deferred, not folder_failed) exactly as before."""
    w = load_watcher()
    from clm_lib.watcher_scan import run_folder_slices

    def process(row, deadline, paths):
        raise WriterBusy("INTERACTIVE_READER_ACTIVE")

    rows = [("root", "db", "Z1", None, 1, None, "t", None)]
    results = run_folder_slices(rows, process, lambda: 300.0, lambda: 1000.0)
    assert results[0]["dispatch_deferred"] is True
    assert not results[0]["folder_failed"]
    ok, status, _ = w._ingest_truth(results, failed=False, overrun=0.0)
    assert ok is False and status == "partial"


# ---------------------------------------------------------------------------
# FW-H2
# ---------------------------------------------------------------------------

_SIDECARS = (
    "folder_watcher_heartbeat_folder_watcher_purge.json",
    "folder_watcher_heartbeat_folder_watcher.json",
    "folder_watcher_progress_folder_watcher.json",
    "last_run.json",
    "purge_cursor.json",
    "purge_escalation_state.json",
    "pass_77.json",
    "collapse_77.json",
)


def test_h2_bin_sidecars_filtered_not_pruned(tmp_path, monkeypatch):
    """The watcher own bin/ runtime sidecars must be FILTERED (recorded in
    filtered_out, not yielded), while real .py/.md source in bin/ still enters
    the inventory. bin/ itself must NOT be pruned."""
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    for name in _SIDECARS:
        (bin_dir / name).write_text("{}", encoding="utf-8")
    (bin_dir / "tool.py").write_text("x = 1\n", encoding="utf-8")
    (bin_dir / "GUIDE.md").write_text("# guide\n", encoding="utf-8")
    errors: list = []
    filtered: set = set()
    got = [str(f[0]) for f in w.walk_files(
        tmp_path, recursive=True, scan_errors=errors, filtered_out=filtered)]
    for name in _SIDECARS:
        assert not any(p.endswith(name) for p in got), name + " was ingested as data"
        assert any(p.endswith(name) for p in filtered), name + " not recorded present"
    assert any(p.endswith("tool.py") for p in got), "real bin/ .py must stay ingestible"
    assert any(p.endswith("GUIDE.md") for p in got), "real bin/ .md must stay ingestible"
    assert errors == []


def test_h2_sidecar_filter_anchored_to_toolq_bin(tmp_path, monkeypatch):
    """A watched project that merely has a bin/ folder with similarly named files
    is NOT filtered -- the match is anchored to ToolQ own _HERE, not bare names."""
    w = load_watcher()
    real_bin = tmp_path / "toolq_bin"
    real_bin.mkdir()
    monkeypatch.setattr(w, "_HERE", real_bin)
    other = tmp_path / "project" / "bin"
    other.mkdir(parents=True)
    (other / "last_run.json").write_text("{}", encoding="utf-8")
    (other / "notes.md").write_text("# notes\n", encoding="utf-8")
    got = [str(f[0]) for f in w.walk_files(tmp_path, recursive=True, scan_errors=[],
                                           filtered_out=set())]
    assert any(p.endswith("last_run.json") for p in got), "other project file wrongly filtered"


def test_h2_heartbeat_read_error_no_longer_fails_scan(tmp_path, monkeypatch):
    """A transient read error on the purge heartbeat sidecar must not count as a
    file error: the sidecar is filtered out of the inventory before any read.
    Before the fix the heartbeat was visited, _read_file returned None -> OSError
    -> file_errors=1. A real .md in bin/ still ingests (positive control)."""
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    w = load_watcher()
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    (bin_dir / "folder_watcher_heartbeat_folder_watcher_purge.json").write_text(
        "{}", encoding="utf-8")
    (bin_dir / "GUIDE.md").write_text("# real guide\n", encoding="utf-8")
    db = tmp_path / "main.db"
    conn = create_db(db)
    real_read = w._read_file

    def flaky_read(fp, *a, **k):
        if "folder_watcher_heartbeat" in str(fp):
            return None
        return real_read(fp, *a, **k)

    monkeypatch.setattr(w, "_read_file", flaky_read)
    try:
        result = watch(w, conn, db, tmp_path)
        assert result["file_errors"] == 0, result
        assert not result.get("folder_failed"), result
        assert result["inserted"] >= 1, "real bin/ .md must still ingest"
    finally:
        conn.close()


def test_h2_flag_off_restores_old_behavior(tmp_path, monkeypatch):
    """CLM_SKIP_SELF_BIN_SIDECARS=0 restores the pre-fix walk (sidecars yielded)."""
    monkeypatch.setenv("CLM_SKIP_SELF_BIN_SIDECARS", "0")
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    (bin_dir / "last_run.json").write_text("{}", encoding="utf-8")
    got = [str(f[0]) for f in w.walk_files(tmp_path, recursive=True, scan_errors=[],
                                           filtered_out=set())]
    assert any(p.endswith("last_run.json") for p in got)


# ---------------------------------------------------------------------------
# FW-H3
# ---------------------------------------------------------------------------

def _args(**kw):
    import argparse
    base = dict(db="unused.db", dry_run=False, full_rescan=False, job="",
                zone="", repair_missing_sources=False, repair_limit=1000,
                resubmit_job="", test_wedge=False)
    base.update(kw)
    return argparse.Namespace(**base)


class _PurgeLease:
    name = "folder_watcher_purge"
    identity: tuple = (1234, 1)

    def __init__(self, tmp_path):
        self.lock_path = str(tmp_path / "purge.lock")

    def check_lease(self):
        return True

    def stop(self):
        pass


def _purge_base(monkeypatch, tmp_path, *, real_writer):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    db = tmp_path / "librarian.db"
    from clm_lib import input_pipeline as ip
    conn = create_db(db)
    ip.apply_schema(conn)
    conn.execute("INSERT OR IGNORE INTO zones(name, created_at) "
                 "VALUES('Z1','2026-01-01T00:00:00+00:00')")
    conn.commit()
    conn.close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease",
                        lambda name: _PurgeLease(tmp_path))
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda: None)
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(mod, "_read_purge_state", lambda: {})
    monkeypatch.setattr(mod, "_write_purge_state", lambda state: None)
    monkeypatch.setattr(mod, "_load_purge_cursor", lambda: None)
    monkeypatch.setattr(mod, "_resume_purge_cursor_from_collapses", lambda: None)
    monkeypatch.setattr(mod, "_finish_run", lambda summary, target: None)
    if not real_writer:
        monkeypatch.setattr(writer_admission, "connect_writer",
                            lambda *a, **k: sqlite3.connect(str(db)))
    return mod, db


def _raise(exc):
    def _fn(*a, **k):
        raise exc
    return _fn


def test_h3_purge_step_busy_defers_not_fails(tmp_path, monkeypatch, capsys):
    """A WriterBusy on a purge step is a DEFER (ok=True, status=deferred, exit 0,
    stopped_early=writer_busy, no errors), not a failure. Before the fix it landed
    in stats[errors] -> ok=False / status=failed / exit 1."""
    mod, db = _purge_base(monkeypatch, tmp_path, real_writer=False)
    monkeypatch.setattr(mod, "reconcile_orphans",
                        _raise(WriterBusy("INTERACTIVE_READER_ACTIVE")))
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["ok"] is True, out
    assert out["status"] == "deferred", out
    assert out["purge_stats"].get("stopped_early") == "writer_busy", out
    assert not out["purge_stats"].get("errors"), out


def test_h3_purge_writer_deadline_defers(tmp_path, monkeypatch, capsys):
    """WriterDeadline is the same defer signal as WriterBusy."""
    mod, db = _purge_base(monkeypatch, tmp_path, real_writer=False)
    monkeypatch.setattr(mod, "reconcile_orphans",
                        _raise(WriterDeadline("WRITER_REQUEST_DEADLINE")))
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["status"] == "deferred", out


def test_h3_purge_real_error_still_fails(tmp_path, monkeypatch, capsys):
    """Control: a genuine (non-busy) purge error still fails the cycle."""
    mod, db = _purge_base(monkeypatch, tmp_path, real_writer=False)
    monkeypatch.setattr(mod, "reconcile_orphans", _raise(ValueError("real purge failure")))
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 1, out
    assert out["ok"] is False, out
    assert out["status"] == "failed", out
    assert out["purge_stats"].get("errors"), out


def test_h3_purge_held_gate_defers_end_to_end(tmp_path, monkeypatch, capsys):
    """End-to-end: hold the REAL interactive write gate and run the real purge
    writer admission. The first purge step SAVEPOINT (executed before the chunk
    try) raises WriterBusy, which must DEFER the cycle, not fail it. A soft-deleted
    raw_turn gives the zone/fts reconcile phase a real write to attempt."""
    mod, db = _purge_base(monkeypatch, tmp_path, real_writer=True)
    locks = tmp_path / "locks"
    locks.mkdir(exist_ok=True)
    (locks / "q_runlock_folder_watcher_purge.lock").write_text(
        str(os.getpid()) + "|1", encoding="utf-8")
    lease = _PurgeLease(tmp_path)
    lease.identity = (os.getpid(), 1)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease", lambda name: lease)
    gate_dir = tmp_path / "qsleep" / "ledger"
    gate_dir.mkdir(parents=True, exist_ok=True)
    (gate_dir / "interactive_gate.json").write_text(
        json.dumps({"until": time.time() + 3600}), encoding="utf-8")
    conn = sqlite3.connect(str(db))
    conn.execute("INSERT INTO raw_turns(content_hash, deleted_at, deleted_reason, status) "
                 "VALUES(?,?,?,?)", ("h-dead-1", "2026-11-23T00:00:00", "chunk changed", "ok"))
    conn.commit()
    conn.close()
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["ok"] is True, out
    assert out["status"] == "deferred", out
    assert out["purge_stats"].get("stopped_early") == "writer_busy", out
    assert not out["purge_stats"].get("errors"), out