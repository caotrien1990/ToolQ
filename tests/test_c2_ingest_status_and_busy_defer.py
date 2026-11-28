"""WHY (C2, R3 2026-11-28): ingest truth must be separate from the cleanup-defer
safety hold, and a transient writer-busy admission must DEFER a file (bounded
retry, then pending for the next cycle) instead of counting it as a file error.

Two levels are tested:
  * _ingest_truth helper + the monolith summary wiring (R3 additive fields;
    R4 step 2 flip, muse confirmed B2: ok/status now follow ingest truth).
  * the watch_folder file handler, driven through the real watch() fixture with
    ingest_file monkeypatched to raise WriterBusy/WriterDeadline.
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import sys

import pytest

from clm_lib import writer_admission
from clm_lib.writer_admission import WriterBusy, WriterDeadline
from test_folder_watcher_regressions import create_db, load_watcher, watch, live_rows


# --- FIX A: _ingest_truth helper ------------------------------------------------

def test_cleanup_defer_alone_keeps_ingest_complete():
    # The crux of C2: a changed-directory cleanup hold is a safety protection,
    # NOT an ingest failure. ingest stays ok/complete while cleanup is deferred.
    w = load_watcher()
    results = [{"processing_complete": True, "cleanup_deferred_dirs": 3}]
    ok, status, total = w._ingest_truth(results, failed=False, overrun=0.0)
    assert ok is True
    assert status == "complete"
    assert total == 3


def test_processing_incomplete_is_partial():
    w = load_watcher()
    results = [{"processing_complete": False}]
    ok, status, total = w._ingest_truth(results, failed=False, overrun=0.0)
    assert ok is False
    assert status == "partial"
    assert total == 0


def test_failed_flag_is_failed():
    # failed aggregates file_errors / folder_failed / commit_failed upstream.
    w = load_watcher()
    results = [{"processing_complete": True, "file_errors": 2}]
    ok, status, _ = w._ingest_truth(results, failed=True, overrun=0.0)
    assert ok is False
    assert status == "failed"


def test_overrun_is_partial():
    w = load_watcher()
    results = [{"processing_complete": True}]
    ok, status, _ = w._ingest_truth(results, failed=False, overrun=1.5)
    assert ok is False
    assert status == "partial"


def test_failed_beats_incomplete_and_overrun():
    w = load_watcher()
    results = [{"processing_complete": False}]
    ok, status, _ = w._ingest_truth(results, failed=True, overrun=2.0)
    assert ok is False
    assert status == "failed"


def test_cleanup_total_sums_across_folders():
    w = load_watcher()
    results = [
        {"processing_complete": True, "cleanup_deferred_dirs": 2},
        {"processing_complete": True, "cleanup_deferred_dirs": 5},
        {"processing_complete": True},
    ]
    ok, status, total = w._ingest_truth(results, failed=False, overrun=0.0)
    assert ok is True and status == "complete"
    assert total == 7


def test_empty_results_complete():
    w = load_watcher()
    ok, status, total = w._ingest_truth([], failed=False, overrun=0.0)
    assert ok is True and status == "complete" and total == 0


# --- FIX A: monolith summary wiring (R4 flip: ok/status = ingest truth) ---------

def _run_monolith(monkeypatch, tmp_path, results, *, elapsed=10.0, run_max=300.0):
    """Drive main() far enough to emit the run summary, with the folder scan,
    auto-zone scan, lease and sidecars stubbed. Returns (exit_code, summary)."""
    w = load_watcher()
    db = tmp_path / "main.db"
    conn = create_db(db)
    conn.close()

    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", str(run_max))
    monkeypatch.setattr(sys, "argv", ["clm_folder_watcher.py", "--db", str(db)])
    monkeypatch.setattr(w, "RUN_MAX_SEC", run_max)
    monkeypatch.setattr(w, "_ACTIVE_LEASE", None)

    class _Lease:
        name = "folder_watcher"
        identity = (1234, 1)
        lock_path = str(tmp_path / "fw.lock")

        def check_lease(self):
            return True

        def stop(self):
            pass

    from clm_lib import runlock
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease", lambda name: _Lease())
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
    from clm_lib import watcher_scan
    monkeypatch.setattr(watcher_scan, "run_folder_slices", lambda *a, **k: results)

    # main() reads time.monotonic() for _RUN_T0, scan_seconds and elapsed. Feed a
    # controlled sequence so overrun is deterministic; extra reads use the last.
    clock = iter([1000.0, 1000.0, 1000.0, 1000.0 + elapsed, 1000.0 + elapsed])
    monkeypatch.setattr(w.time, "monotonic", lambda: next(clock, 1000.0 + elapsed))

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = w.main()
    out = buf.getvalue()
    summary = json.loads(out[out.index("{"):])
    return code, summary


def test_summary_cleanup_defer_keeps_ingest_ok_but_legacy_partial(monkeypatch, tmp_path):
    results = [{"path": "r", "zone": "Z1", "inserted": 1, "deleted": 0, "ttl_purged": 0,
                "processing_complete": True, "cleanup_deferred_dirs": 2, "errors": []}]
    code, s = _run_monolith(monkeypatch, tmp_path, results)
    # New ingest truth: cleanup defer is NOT an ingest failure.
    assert s["ingest_ok"] is True
    assert s["ingest_status"] == "complete"
    assert s["cleanup_deferred_total"] == 2
    # R4 step 2 flip (muse confirmed B2, 2026-11-28): ok/status follow ingest
    # truth; the R3 interim pin (ok=False/partial) is retired by the flip.
    # Name kept for history; the pinned contract is now the flipped one.
    assert s["ok"] is True
    assert s["status"] == "complete"
    assert code == 0  # exit code still keyed on failed, not cleanup defer


def test_summary_file_errors_fail_both_and_exit_1(monkeypatch, tmp_path):
    results = [{"path": "r", "zone": "Z1", "inserted": 0, "deleted": 0, "ttl_purged": 0,
                "processing_complete": False, "file_errors": 1, "errors": ["boom"]}]
    code, s = _run_monolith(monkeypatch, tmp_path, results)
    assert s["ingest_ok"] is False
    assert s["ingest_status"] == "failed"
    assert s["ok"] is False
    assert s["status"] == "failed"
    assert code == 1


def test_summary_overrun_partial_both(monkeypatch, tmp_path):
    results = [{"path": "r", "zone": "Z1", "inserted": 1, "deleted": 0, "ttl_purged": 0,
                "processing_complete": True, "errors": []}]
    code, s = _run_monolith(monkeypatch, tmp_path, results, elapsed=400.0, run_max=300.0)
    assert s["ingest_ok"] is False
    assert s["ingest_status"] == "partial"
    assert s["ok"] is False
    assert s["status"] == "partial"
    assert code == 0


def test_summary_clean_complete(monkeypatch, tmp_path):
    results = [{"path": "r", "zone": "Z1", "inserted": 1, "deleted": 0, "ttl_purged": 0,
                "processing_complete": True, "errors": []}]
    code, s = _run_monolith(monkeypatch, tmp_path, results)
    assert s["ingest_ok"] is True
    assert s["ingest_status"] == "complete"
    assert s["cleanup_deferred_total"] == 0
    assert s["ok"] is True
    assert s["status"] == "complete"
    assert code == 0


# --- FIX B: writer-busy file-level defer ----------------------------------------

@pytest.fixture
def busy_env(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    w = load_watcher()
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    monkeypatch.setattr(w.time, "sleep", lambda *_: None)  # no real 1s waits
    root = tmp_path / "docs"
    root.mkdir()
    db = tmp_path / "main.db"
    conn = create_db(db)
    return w, conn, db, root


def _write_file(root, name, text):
    p = root / name
    p.write_text(text, encoding="utf-8")
    return p


def test_busy_once_then_success_is_not_a_file_error(busy_env):
    w, conn, db, root = busy_env
    try:
        target = _write_file(root, "a.txt", "valuable material alpha")
        _write_file(root, "b.txt", "valuable material beta")
        original = w.ingest_file
        calls = {"n": 0}

        def flaky(*a, **k):
            calls["n"] += 1
            if calls["n"] == 1:
                raise WriterBusy("WRITER_ADMISSION_BUSY")
            return original(*a, **k)

        w.ingest_file = flaky
        try:
            result = watch(w, conn, db, root)
        finally:
            w.ingest_file = original
        assert result["file_errors"] == 0, result
        assert not result.get("folder_failed"), result
        assert result["processing_complete"] is True, result
        assert result.get("files_deferred_busy", 0) == 0, result
        assert result["inserted"] == 2, result
        assert live_rows(conn, target), "the busy-then-retried file must land"
    finally:
        conn.close()


def test_busy_always_defers_to_pending_not_error(busy_env):
    w, conn, db, root = busy_env
    try:
        target = _write_file(root, "a.txt", "valuable material alpha")
        _write_file(root, "b.txt", "valuable material beta")
        target_str = str(target)
        original = w.ingest_file

        def always_busy(conn_, path, *a, **k):
            if path == target_str:
                raise WriterBusy("WRITER_ADMISSION_BUSY")
            return original(conn_, path, *a, **k)

        w.ingest_file = always_busy
        try:
            result = watch(w, conn, db, root)
        finally:
            w.ingest_file = original
        assert result["file_errors"] == 0, result
        assert not result.get("folder_failed"), result
        assert result.get("files_deferred_busy", 0) == 1, result
        assert target_str in (result.get("_remaining_paths") or []), result
        # processing_complete stays True: a defer is not an ingest failure.
        assert result["processing_complete"] is True, result
        assert live_rows(conn, target) == [], "deferred file must not be ingested"
        # The cursor keeps the deferred file pending for the next cycle.
        row = conn.execute("SELECT payload FROM watcher_inventory_cursor").fetchone()
        assert row is not None, "cursor must persist the pending file"
        payload = json.loads(row[0].partition(":")[2])
        assert target_str in (payload.get("remaining") or [])
    finally:
        conn.close()


def test_busy_defer_retries_next_cycle_and_lands(busy_env):
    w, conn, db, root = busy_env
    try:
        target = _write_file(root, "a.txt", "valuable material alpha")
        target_str = str(target)
        original = w.ingest_file
        state = {"busy": True}

        def gated(conn_, path, *a, **k):
            if path == target_str and state["busy"]:
                raise WriterBusy("WRITER_ADMISSION_BUSY")
            return original(conn_, path, *a, **k)

        w.ingest_file = gated
        try:
            first = watch(w, conn, db, root)
            assert first.get("files_deferred_busy", 0) == 1, first
            assert live_rows(conn, target) == []
            state["busy"] = False
            second = watch(w, conn, db, root)
        finally:
            w.ingest_file = original
        assert second["file_errors"] == 0, second
        assert second.get("files_deferred_busy", 0) == 0, second
        assert live_rows(conn, target), "the deferred file must land on the next cycle"
    finally:
        conn.close()


def test_writer_deadline_also_defers(busy_env):
    w, conn, db, root = busy_env
    try:
        target = _write_file(root, "a.txt", "valuable material alpha")
        target_str = str(target)
        original = w.ingest_file

        def deadline(conn_, path, *a, **k):
            if path == target_str:
                raise WriterDeadline("admission wait ended")
            return original(conn_, path, *a, **k)

        w.ingest_file = deadline
        try:
            result = watch(w, conn, db, root)
        finally:
            w.ingest_file = original
        assert result["file_errors"] == 0, result
        assert result.get("files_deferred_busy", 0) == 1, result
        assert target_str in (result.get("_remaining_paths") or []), result
    finally:
        conn.close()


def test_real_error_still_counts_as_file_error(busy_env):
    # Control: a non-busy exception must still go through the failure channel.
    w, conn, db, root = busy_env
    try:
        target = _write_file(root, "a.txt", "valuable material alpha")
        target_str = str(target)
        original = w.ingest_file

        def broken(conn_, path, *a, **k):
            if path == target_str:
                raise ValueError("real ingest failure")
            return original(conn_, path, *a, **k)

        w.ingest_file = broken
        try:
            result = watch(w, conn, db, root)
        finally:
            w.ingest_file = original
        assert result["file_errors"] == 1, result
        assert result["processing_complete"] is False, result
        assert result.get("files_deferred_busy", 0) == 0, result
        assert any("real ingest failure" in e for e in result["errors"]), result
    finally:
        conn.close()


# --- F1 (R3B): retry must not start after the deadline/budget -------------------

class _FakeClock:
    """monotonic + sleep advance a controlled clock; other attrs delegate to time."""
    def __init__(self, start=100.0):
        self.now = start

    def monotonic(self):
        return self.now

    def sleep(self, n):
        self.now += n

    def __getattr__(self, name):
        import time as _time
        return getattr(_time, name)


@pytest.mark.parametrize("kind", ["slice", "run"])
def test_busy_retry_does_not_start_after_cutoff(tmp_path, monkeypatch, kind):
    # F1: the first attempt raises WriterBusy at t=100.0; sleep(1) crosses the
    # 100.5 cutoff. The retry must NOT run; the file defers instead.
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    w = load_watcher()
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    clk = _FakeClock(100.0)
    monkeypatch.setattr(w, "time", clk)
    monkeypatch.setattr(w, "_RUN_T0", 100.0)
    monkeypatch.setattr(w, "RUN_MAX_SEC", 0.5 if kind == "run" else 300.0)
    root = tmp_path / "docs"
    root.mkdir()
    target = root / "a.txt"
    target.write_text("valuable alpha", encoding="utf-8")
    db = tmp_path / "main.db"
    conn = create_db(db)
    try:
        original = w.ingest_file
        attempts = []

        def flaky(*a, **k):
            attempts.append(clk.now)
            if len(attempts) == 1:
                raise WriterBusy("fixture busy")
            return original(*a, **k)

        monkeypatch.setattr(w, "ingest_file", flaky)
        row = (str(root), str(db), "Z1", "docs", 1, None, "2026-01-01", "2026-01-01")
        try:
            result = w.watch_folder(conn, row, False, main_db_path=db,
                                    slice_deadline=100.5 if kind == "slice" else None)
        finally:
            monkeypatch.setattr(w, "ingest_file", original)
        assert attempts == [100.0], "no retry may start past the cutoff: %s" % attempts
        assert result.get("files_deferred_busy", 0) == 1, result
        assert result["file_errors"] == 0, result
        assert result["inserted"] == 0, result
        assert str(target) in (result.get("_remaining_paths") or []), result
        assert live_rows(conn, target) == [], "file must not ingest past the cutoff"
    finally:
        conn.close()


# --- F2 (R3B): busy-deferred verification must re-verify next cycle -------------

def test_busy_deferred_verification_lands_new_content_next_cycle(busy_env):
    # F2 regression (auditor A/B basis): same-size/same-mtime content change.
    # Cycle 1 replace_file_atomic raises WriterBusy on every attempt -> defer.
    # Cycle 2 MUST re-verify and ingest the new content, not skip as unchanged.
    w, conn, db, root = busy_env
    try:
        target = _write_file(root, "a.txt", "valuable alpha")
        watch(w, conn, db, root)  # baseline ingest
        st = target.stat()
        target.write_text("valuable bravo", encoding="utf-8")  # same size
        os.utime(target, ns=(st.st_atime_ns, st.st_mtime_ns))  # same mtime
        original = w.replace_file_atomic
        state = {"busy": True}
        calls = []

        def flaky(*a, **k):
            calls.append(1)
            if state["busy"]:
                raise WriterBusy("fixture busy")
            return original(*a, **k)

        w.replace_file_atomic = flaky
        try:
            first = watch(w, conn, db, root)
            assert first.get("files_deferred_busy", 0) == 1, first
            assert first["file_errors"] == 0, first
            assert [r["user_prompt"] for r in live_rows(conn, target)] == ["valuable alpha"]
            calls.clear()
            state["busy"] = False
            second = watch(w, conn, db, root)
        finally:
            w.replace_file_atomic = original
        assert len(calls) == 1, "cycle 2 must attempt the replace, not skip: %s" % calls
        assert second.get("text_verify_attempted", 0) >= 1, second
        assert second.get("text_skipped_unchanged", 0) == 0, second
        assert second["file_errors"] == 0, second
        assert [r["user_prompt"] for r in live_rows(conn, target)] == ["valuable bravo"],             "deferred verification must land the new content next cycle"
    finally:
        conn.close()


def test_busy_defer_keeps_rotation_pairing_and_window(busy_env):
    # F2 pairing: defer closes the active verification WITHOUT advancing offset,
    # so the file stays in the window; a later successful cycle pairs begin/end
    # and advances exactly once (no stuck active, no double advance).
    w, conn, db, root = busy_env
    try:
        target = _write_file(root, "a.txt", "valuable alpha")
        target_str = str(target)
        original = w.ingest_file
        state = {"busy": True}

        def gated(conn_, path, *a, **k):
            if path == target_str and state["busy"]:
                raise WriterBusy("fixture busy")
            return original(conn_, path, *a, **k)

        w.ingest_file = gated
        try:
            first = watch(w, conn, db, root)
            assert first.get("files_deferred_busy", 0) == 1, first
            # offset must NOT advance past the deferred file
            assert first.get("text_rotation_offset", 0) == 0, first
            state["busy"] = False
            second = watch(w, conn, db, root)
        finally:
            w.ingest_file = original
        assert second["file_errors"] == 0, second
        assert live_rows(conn, target), "file lands on the retry cycle"
        assert second.get("text_rotation_offset", 0) == 1, second
        # rotation state: no stuck active entry after the successful cycle
        row = conn.execute("SELECT state_json FROM watcher_text_rotation").fetchone()
        if row is not None:
            rstate = json.loads(row[0])
            assert rstate.get("active") is None, rstate
    finally:
        conn.close()
