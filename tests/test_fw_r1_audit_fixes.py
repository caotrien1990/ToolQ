"""TOOLQ FOLDER-WATCHER FIX R1 -- blind-audit R2 findings R2-F1..F4 (RED-before / GREEN-after).

WHY each test exists (the mechanism it protects):

R2-F1 (HIGH, NEW regression) -- _defer_folder_on_writer_busy rolls back the open
  batch transaction and then EXCLUDES every completed file from pending. A file
  that was visited but whose INSERT had not yet committed is rolled back AND
  dropped from the continuation list: the next cycle resumes only the remaining
  files and reports complete while the rolled-back file never lands. The fix
  tracks which files were durable at the last successful commit (durable_paths)
  and computes pending from ordered_paths - durable_paths, so a rolled-back
  completed file returns to pending.

R2-F2 (MEDIUM, NOT-FIXED) -- the FW-H2 sidecar filter only ran inside walk_files.
  An inventory cursor created BEFORE the fix (policy key unchanged) resumes
  current_files straight from cursor.state["files"] with dirs empty, so
  walk_files never runs and a heartbeat already in the cursor still reaches
  _read_file -> file_errors=1. The fix applies _is_self_bin_sidecar on the
  resume path too (filter current_files / remaining, record filtered_out),
  which is narrower than bumping the policy key.

R2-F3 (MEDIUM, NEW) -- the sidecar predicate used bare startswith() prefixes, so
  real sources sharing a prefix (pass_notes.md, collapse_analysis.py,
  folder_watcher_heartbeat_guide.md) were silently filtered out of the
  inventory. The fix constrains matching to the producer name forms:
  pass_<int>.json / collapse_<int>.json (+ .visited / .corrupt-* / .tmp forms),
  folder_watcher_heartbeat_<name>.json / folder_watcher_progress_<name>.json
  (+ .tmp). A .py / .md file is NEVER a sidecar.

R2-F4 (MEDIUM, NEW) -- run_purge_job used purge_stats.setdefault("stopped_early",
  "writer_busy") in the busy handler, so when a step had already recorded
  stopped_early=purge_deadline / chunk_failed the new busy was not stored, and
  the summary (deferred only on the exact value writer_busy) fell through to
  "complete" exit 0 -- a failed-to-complete regression. The fix sets a dedicated
  writer_busy_deferred flag in the busy handler and the summary reports deferred
  whenever that flag is set, regardless of any prior stopped_early. Real errors
  still fail; FencingError / _LeaseLostError stay fatal.

Criterion 7 (documented deliberate extension) -- last_scanned_at must not advance
  while work is still pending on the BUSY-DEFER path. The hold is scoped to
  folder_deferred only: the budget-partial path keeps advancing the stamp
  (pinned by test_p5_watcher_progress.py::test_partial_processing_finalizes_complete_inventory)
  and the file-error path keeps advancing it (pinned by
  test_ingest_watcher_reliability.py::test_one_failed_file_rolls_back_only_itself_and_continues).
"""
from __future__ import annotations

import argparse
import json
import sqlite3

import pytest

from clm_lib import runlock, watcher_inventory, watcher_scan, writer_admission
from clm_lib.writer_admission import WriterBusy, WriterDeadline
from test_folder_watcher_regressions import create_db, load_watcher, watch


@pytest.fixture
def watch_env(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    monkeypatch.setenv("CLM_SKIP_SELF_BIN_SIDECARS", "1")
    w = load_watcher()
    monkeypatch.setattr(w, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    monkeypatch.setattr(w.time, "sleep", lambda *_: None)
    root = tmp_path / "docs"
    root.mkdir()
    db = tmp_path / "main.db"
    conn = create_db(db)
    return w, conn, db, root


# ---------------------------------------------------------------------------
# R2-F1 -- rollback must return completed-but-not-durable files to pending
# ---------------------------------------------------------------------------

def test_f1_busy_flush_after_completed_file_keeps_it_pending(watch_env, monkeypatch):
    """Busy at the second file's pre-read flush rolls back file A's uncommitted
    INSERT. A was visited (completed) but not durable, so it MUST stay pending;
    the next cycle must land BOTH files. Before the fix pending excluded every
    completed file, so A was lost (live_count==1)."""
    w, conn, db, root = watch_env
    try:
        a = root / "a.txt"
        a.write_text("first file data alpha", encoding="utf-8")
        b = root / "b.txt"
        b.write_text("second file data beta", encoding="utf-8")
        monkeypatch.setattr(watcher_scan, "text_signature_enabled", lambda: False)
        old = w._commit_file_batch

        def flush(fdb):
            if fdb.in_transaction:
                raise WriterBusy("AUDIT_BEFORE_NEXT_FILE")
            return old(fdb)

        monkeypatch.setattr(w, "_commit_file_batch", flush)
        first = watch(w, conn, db, root)
        assert first.get("folder_deferred") is True, first
        assert not first.get("folder_failed"), first
        assert str(a) in (first.get("_remaining_paths") or []), \
            "rolled-back completed file dropped from pending: %s" % first
        monkeypatch.setattr(w, "_commit_file_batch", old)
        second = watch(w, conn, db, root)
        assert not second.get("folder_failed"), second
        live = conn.execute(
            "SELECT count(DISTINCT source_path) FROM raw_turns "
            "WHERE deleted_at IS NULL").fetchone()[0]
        assert live == 2, "next cycle landed only %d of 2 files" % live
    finally:
        conn.close()


def test_f1_busy_final_commit_keeps_all_pending(watch_env, monkeypatch):
    """Busy at the FINAL commit rolls back every uncommitted file of the batch.
    All visited files must return to pending and land next cycle."""
    w, conn, db, root = watch_env
    try:
        for name in ("a.txt", "b.txt", "c.txt"):
            (root / name).write_text("useful material " + name, encoding="utf-8")
        monkeypatch.setattr(watcher_scan, "text_signature_enabled", lambda: False)
        state = {"busy": True}
        old = w._commit_file_batch

        def flush(fdb):
            if state["busy"] and fdb.in_transaction:
                raise WriterBusy("AUDIT_FINAL_COMMIT")
            return old(fdb)

        monkeypatch.setattr(w, "_commit_file_batch", flush)
        first = watch(w, conn, db, root)
        assert first.get("folder_deferred") is True, first
        pending = set(first.get("_remaining_paths") or [])
        assert {str(root / n) for n in ("a.txt", "b.txt", "c.txt")} <= pending, first
        state["busy"] = False
        second = watch(w, conn, db, root)
        assert not second.get("folder_failed"), second
        live = conn.execute(
            "SELECT count(DISTINCT source_path) FROM raw_turns "
            "WHERE deleted_at IS NULL").fetchone()[0]
        assert live == 3, "next cycle landed only %d of 3 files" % live
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# R2-F2 -- a pre-existing inventory cursor must not bypass the sidecar filter
# ---------------------------------------------------------------------------

def test_f2_preexisting_cursor_cannot_bypass_sidecar_filter(watch_env, monkeypatch):
    """A cursor seeded under the HEAD policy (unchanged policy key) resumes
    current_files directly with dirs empty, so walk_files never runs. The
    heartbeat already in the cursor must still be filtered on the resume path:
    never read, file_errors==0, recorded in filtered (rows preserved)."""
    w, conn, db, root = watch_env
    try:
        monkeypatch.setattr(w, "_HERE", root)
        real = root / "real.txt"
        real.write_text("genuine knowledge alpha", encoding="utf-8")
        side = root / "folder_watcher_heartbeat_folder_watcher_purge.json"
        side.write_text("{}", encoding="utf-8")
        policy = ("Z1", "docs", True, w.VISION_INGEST_ENABLED, w.MAX_FILE_MB,
                  w.MAX_PDF_MB, w.MAX_IMAGE_MB, w._dead_run_dirs_enabled(),
                  w._skip_qsleep_runtime_enabled(), w._skip_self_logs_enabled(),
                  sorted(w.TEXT_EXT_ALLOWLIST), sorted(w.SKIP_DIRS),
                  sorted(w.DEAD_RUN_DIRS))
        cursor = watcher_inventory.Inventory(conn, str(root), policy, lambda: False)

        def observe(root_path, **kw):
            yield str(root_path), [], [real.name, side.name]

        for d, ds, fs in cursor.directories(observe, True, lambda e: None):
            for q in (real, side):
                st = q.stat()
                cursor.observe(str(q), st.st_mtime, st.st_size)
        cursor.state["remaining"] = [str(real), str(side)]
        cursor.save()
        conn.commit()
        normal = w._read_file
        reads = []

        def flaky(fp, *args, **kw):
            reads.append(str(fp))
            return None if str(fp) == str(side) else normal(fp, *args, **kw)

        monkeypatch.setattr(w, "_read_file", flaky)
        result = watch(w, conn, db, root)
        assert result["inventory_resumed"] is True, \
            "probe failed to seed a resumable HEAD-shaped cursor: %s" % result
        assert str(side) not in reads, "heartbeat reached _read_file via resume"
        assert result["file_errors"] == 0, result
        assert result["inserted"] >= 1, result
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# R2-F3 -- producer-form matching: real prefix-sharing sources must survive
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", [
    "pass_notes.md", "collapse_analysis.py", "folder_watcher_heartbeat_guide.md",
    "folder_watcher_progress_guide.md", "pass_abc.json", "collapse_notes.json",
])
def test_f3_real_prefix_source_is_not_sidecar(tmp_path, monkeypatch, name):
    """A real source sharing a sidecar prefix but NOT in a producer name form
    must stay ingestible. .py / .md are never sidecars; pass_/collapse_ require
    an integer id and a .json base. Before the fix startswith() filtered all."""
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    q = bin_dir / name
    q.write_text("genuine knowledge, not a runtime record", encoding="utf-8")
    filt = set()
    got = [f[0] for f in w.walk_files(bin_dir, scan_errors=[], filtered_out=filt)]
    assert str(q) in got, "real source sharing prefix was silently filtered: %s" % name
    assert str(q) not in filt


@pytest.mark.parametrize("name", [
    "pass_42.json", "collapse_42.json",
    "folder_watcher_heartbeat_folder_watcher_purge.json",
    "folder_watcher_progress_folder_watcher.json",
    "last_run.json", "purge_cursor.json", "purge_escalation_state.json",
])
def test_f3_true_sidecar_forms_still_filtered(tmp_path, monkeypatch, name):
    """Positive control: the genuine producer name forms must still be filtered
    (recorded present, not yielded) after the predicate is narrowed."""
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    (bin_dir / name).write_text("{}", encoding="utf-8")
    filt = set()
    got = [f[0] for f in w.walk_files(bin_dir, scan_errors=[], filtered_out=filt)]
    assert not any(p.endswith(name) for p in got), name + " was ingested as data"
    assert any(p.endswith(name) for p in filt), name + " not recorded present"


# ---------------------------------------------------------------------------
# R2-F4 -- a prior stopped_early must not hide a newly observed writer defer
# ---------------------------------------------------------------------------

def _purge_args(db):
    return argparse.Namespace(db=str(db), dry_run=False, full_rescan=False,
                              job="purge", zone="", repair_missing_sources=False,
                              repair_limit=1000, resubmit_job="", test_wedge=False)


class _R1Lease:
    name = "folder_watcher_purge"
    identity: tuple = (1234, 1)

    def __init__(self, tmp_path):
        self.lock_path = str(tmp_path / "purge.lock")

    def check_lease(self):
        return True

    def stop(self):
        pass


def _r1_purge_base(monkeypatch, tmp_path):
    w = load_watcher()
    side = tmp_path / "side"
    side.mkdir()
    monkeypatch.setattr(w, "_HERE", side)
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    monkeypatch.setattr(w, "_finish_run", lambda *a, **k: None)
    monkeypatch.setattr(w, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(w, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(w, "_quarantine_unreadable_collapses", lambda *a: [])
    monkeypatch.setattr(w, "_list_quarantined_collapses", lambda: [])
    monkeypatch.setattr(w, "_mirror_purge_cursor_into_collapses", lambda: None)
    monkeypatch.setattr(w, "_read_purge_state", lambda: {})
    monkeypatch.setattr(w, "_write_purge_state", lambda *a: None)
    monkeypatch.setattr(w, "_load_purge_cursor", lambda: None)
    monkeypatch.setattr(w, "_resume_purge_cursor_from_collapses", lambda: None)
    monkeypatch.setattr(w, "_verify_own_singleton_lock", lambda *a: True)
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda: None)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease",
                        lambda *a: _R1Lease(tmp_path))
    db = tmp_path / "fixture.db"
    c = create_db(db)
    c.close()
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: sqlite3.connect(str(db)))
    return w, db


@pytest.mark.parametrize("prior", [None, "purge_deadline", "chunk_failed"])
def test_f4_busy_final_commit_status_not_hidden(tmp_path, monkeypatch, capsys, prior):
    """A busy at the purge final commit must report deferred (exit 0) even when
    a step already recorded stopped_early=purge_deadline / chunk_failed. Before
    the fix setdefault kept the prior value and the summary fell to complete."""
    w, db = _r1_purge_base(monkeypatch, tmp_path)
    result = {"errors": []}
    if prior is not None:
        result["stopped_early"] = prior
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *a: result)
    real = writer_admission.connect_writer

    class _Proxy:
        def __init__(self, c):
            self.c = c

        def __getattr__(self, n):
            return getattr(self.c, n)

        def commit(self):
            raise WriterBusy("AUDIT_FINAL_BUSY")

    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: _Proxy(real()))
    rc = w.run_purge_job(_purge_args(db))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["status"] == "deferred", out
    assert not out["purge_stats"].get("errors"), out


def test_f4_real_error_still_fails_with_prior_stop(tmp_path, monkeypatch, capsys):
    """Control: a genuine (non-busy) error at the final commit still fails the
    cycle even when a prior stopped_early exists -- the defer flag must not
    mask a real failure."""
    w, db = _r1_purge_base(monkeypatch, tmp_path)
    monkeypatch.setattr(w, "run_maintenance_purges",
                        lambda *a: {"errors": [], "stopped_early": "purge_deadline"})
    real = writer_admission.connect_writer

    class _Proxy:
        def __init__(self, c):
            self.c = c

        def __getattr__(self, n):
            return getattr(self.c, n)

        def commit(self):
            raise OSError("AUDIT_REAL_FAILURE")

    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: _Proxy(real()))
    rc = w.run_purge_job(_purge_args(db))
    out = json.loads(capsys.readouterr().out)
    assert rc == 1, out
    assert out["status"] == "failed", out
    assert out["purge_stats"].get("errors"), out


@pytest.mark.parametrize("fatal", ["FencingError", "_LeaseLostError"])
def test_f4_fatal_final_commit_still_propagates(tmp_path, monkeypatch, capsys, fatal):
    """Control: FencingError / _LeaseLostError at the final commit stay fatal
    (failed, exit 1) -- the new defer flag must not swallow identity loss."""
    w, db = _r1_purge_base(monkeypatch, tmp_path)
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *a: {"errors": []})
    real = writer_admission.connect_writer
    exc = getattr(w, fatal)("AUDIT_FATAL")

    class _Proxy:
        def __init__(self, c):
            self.c = c

        def __getattr__(self, n):
            return getattr(self.c, n)

        def commit(self):
            raise exc

    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: _Proxy(real()))
    rc = w.run_purge_job(_purge_args(db))
    out = json.loads(capsys.readouterr().out)
    assert rc == 1, out
    assert out.get("error_name") == fatal, out


# ---------------------------------------------------------------------------
# Criterion 7 -- last_scanned_at must not advance on the busy-defer path
# ---------------------------------------------------------------------------

def test_stamp_hold_on_busy_defer_with_pending(watch_env, monkeypatch):
    """When a writer-busy defer leaves work pending, last_scanned_at must NOT
    advance (criterion 7). Mechanism: the C2 per-file busy defer -- file B's
    ingest raises WriterBusy, the bounded retry exhausts, B is left pending
    (files_deferred_busy), the folder still completes its inventory and commits.
    Pre-fix the stamp advanced while B was unprocessed. Scoped to the busy-defer
    path: a budget/slice partial keeps advancing the stamp (pinned by
    test_p5_watcher_progress) and a file-error run keeps it too (pinned by
    test_ingest_watcher_reliability) -- neither is a writer-busy defer."""
    w, conn, db, root = watch_env
    try:
        a = root / "a.txt"
        a.write_text("first useful file alpha", encoding="utf-8")
        b = root / "b.txt"
        b.write_text("second useful file beta", encoding="utf-8")
        conn.execute(
            "INSERT INTO watched_folders(path, db_path, zone, subzone, recursive, "
            "auto_delete_after_hours, added_at, last_scanned_at) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (str(root), str(db), "Z1", "docs", 1, 1, "2020", "OLD"))
        conn.commit()
        monkeypatch.setattr(watcher_scan, "text_signature_enabled", lambda: False)
        real_ingest = w.ingest_file

        def busy_on_b(folder_db, fp, *args, **kw):
            if str(fp) == str(b):
                raise WriterBusy("AUDIT_C2_FILE_BUSY")
            return real_ingest(folder_db, fp, *args, **kw)

        monkeypatch.setattr(w, "ingest_file", busy_on_b)
        first = watch(w, conn, db, root)
        assert first.get("files_deferred_busy", 0) >= 1, first
        assert str(b) in (first.get("_remaining_paths") or []), first
        assert not first.get("budget_exhausted"), first
        stamp = conn.execute(
            "SELECT last_scanned_at FROM watched_folders WHERE path=?",
            (str(root),)).fetchone()[0]
        assert stamp == "OLD", \
            "last_scanned_at advanced to %r while work still pending" % stamp
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# FW-H2-N1 (R3) -- .corrupt- variant must follow the producer form exactly
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", [
    "collapse_42.json.corrupt-notes.md",
    "folder_watcher_progress_notes.json.corrupt-design.py",
    "pass_42.json.corrupt-guide.py",
    "collapse_42.json.corrupt-123.md",
    "collapse_42.visited.corrupt-notes.md",
])
def test_n1_corrupt_variant_real_source_not_sidecar(tmp_path, monkeypatch, name):
    """FW-H2-N1: stripping '.corrupt-' before checking the base filtered REAL
    .py/.md sources whose names merely contain that string (silent data
    omission). The producer (_quarantine_unreadable_collapses) renames to
    <sidecar>.corrupt-<str(int(time.time()))> -- the tail is a DIGIT timestamp
    and nothing follows it. A non-digit tail, or any extension after the tail,
    is not a producer form and must stay ingestible.

    pass_42.json.corrupt-abc is deliberately NOT in this walk-level list: .abc
    is outside TEXT_EXT_ALLOWLIST so the walk drops it before the filter ever
    runs (filtered_out would misrecord it as policy-filtered). Its predicate
    behavior is pinned directly in test_n1_predicate_non_digit_tail below."""
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    q = bin_dir / name
    q.write_text("genuine knowledge, not a runtime record", encoding="utf-8")
    filt = set()
    got = [f[0] for f in w.walk_files(bin_dir, scan_errors=[], filtered_out=filt)]
    assert str(q) in got, "real source with .corrupt- substring was filtered: %s" % name
    assert str(q) not in filt


@pytest.mark.parametrize("name,expected", [
    ("pass_42.json.corrupt-abc", False),
    ("pass_42.json.corrupt-1796000000", True),
    ("collapse_42.json.corrupt-123.md", False),
    ("collapse_42.json.corrupt-1796000000", True),
    ("collapse_42.visited.corrupt-1796000000", True),
    ("folder_watcher_progress_notes.json.corrupt-design.py", False),
])
def test_n1_predicate_non_digit_tail(tmp_path, monkeypatch, name, expected):
    """Predicate-level oracle for forms the walk cannot reach (non-allowlisted
    extensions like .abc): the digit-tail rule is decided by the matcher itself,
    independent of TEXT_EXT_ALLOWLIST."""
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    assert w._is_self_bin_sidecar(bin_dir / name) is expected, name


@pytest.mark.parametrize("name", [
    "collapse_42.json.corrupt-1796000000",
    "collapse_42.visited.corrupt-1796000000",
])
def test_n1_true_quarantine_forms_still_filtered(tmp_path, monkeypatch, name):
    """Positive control: the real quarantine producer forms (record AND visited
    file, digit timestamp tail) must still be filtered after the narrowing.
    .visited is outside TEXT_EXT_ALLOWLIST so the walk never yields it either
    way; the predicate itself must still classify it as a sidecar."""
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    (bin_dir / name).write_text("{}", encoding="utf-8")
    assert w._is_self_bin_sidecar(bin_dir / name) is True, name
    filt = set()
    got = [f[0] for f in w.walk_files(bin_dir, scan_errors=[], filtered_out=filt)]
    assert not any(p.endswith(name) for p in got), name + " was ingested as data"


def test_n1_corrupt_real_source_ingests_end_to_end(watch_env, monkeypatch):
    """FW-H2-N1 mechanism at the ingestion seam (the auditor's measurement):
    a real .md source named collapse_42.json.corrupt-notes.md under _HERE must
    land a live row (HEAD live_count=1; pre-fix POST live_count=0 filtered=1)."""
    w, conn, db, root = watch_env
    try:
        monkeypatch.setattr(w, "_HERE", root)
        q = root / "collapse_42.json.corrupt-notes.md"
        q.write_text("genuine knowledge about collapse handling, in prose form.",
                     encoding="utf-8")
        result = watch(w, conn, db, root)
        assert result["file_errors"] == 0, result
        assert result["inserted"] >= 1, result
        live = conn.execute(
            "SELECT count(*) FROM raw_turns WHERE source_path=? AND deleted_at IS NULL",
            (str(q),)).fetchone()[0]
        assert live >= 1, "real .corrupt- named source was silently omitted"
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# FW-H2-N2 (R4) -- sidecar id/timestamp digits must be ASCII-only
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", [
    "pass_\u00b2.json",          # superscript two: isdigit True, int() ValueError
    "collapse_\u00b2.json",
    "collapse_\u2460.json",      # circled digit one
    "pass_\u0662.json",          # Arabic-Indic two: int() ACCEPTS it, but the
                                 # producer (_PASS_ID = int(time.time())) only
                                 # ever mints ASCII digits -- still not a sidecar
    "pass_\u0968.json",          # Devanagari two
    "collapse_\uff12.json",      # fullwidth two
    "pass_\u2082.json",          # subscript two
    "collapse_\u00b2.visited",
    "pass_42.json.corrupt-\u00b2",   # non-ASCII quarantine tail
    "collapse_42.json.corrupt-\u0662",
])
def test_n2_unicode_digit_source_not_sidecar(tmp_path, monkeypatch, name):
    """FW-H2-N2: str.isdigit() accepts Unicode digits (superscript/circled/
    Arabic-Indic/Devanagari/fullwidth/subscript) that are outside the producer's
    integer domain. _PASS_ID = int(time.time()) and the quarantine timestamp
    str(int(time.time())) only ever produce ASCII [0-9]; a real source named
    pass_<unicode-digit>.json was silently filtered (HEAD ingests it).
    Predicate-level oracle: some of these extensions/forms the walk may drop
    for other reasons, so the matcher itself is what must say False."""
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    assert w._is_self_bin_sidecar(bin_dir / name) is False, name


@pytest.mark.parametrize("name", [
    "pass_\u00b2.json",
    "collapse_\u00b2.json",
    "pass_\u0662.json",
])
def test_n2_unicode_digit_source_ingests(watch_env, monkeypatch, name):
    """FW-H2-N2 at the ingestion seam (the auditor's measurement): .json is in
    TEXT_EXT_ALLOWLIST, so pre-fix the walk filtered these real sources
    (live=0 filtered=1); they must land a live row like HEAD (live=1)."""
    w, conn, db, root = watch_env
    try:
        monkeypatch.setattr(w, "_HERE", root)
        q = root / name
        # Prose-like knowledge, NOT a bare key:value JSON object: the D1
        # code-dump filter would reject a short structured dump for reasons
        # unrelated to the sidecar matcher (measured: code_dump_rejected=1).
        q.write_text(
            "Genuine operational knowledge about pass handling.\n\n"
            "This document explains in plain prose how passes are numbered, "
            "why the identifier domain matters for ingestion, and how a "
            "real source sharing a marker prefix must never be treated as "
            "a runtime sidecar of the watcher itself.",
            encoding="utf-8")
        result = watch(w, conn, db, root)
        assert result["file_errors"] == 0, result
        live = conn.execute(
            "SELECT count(*) FROM raw_turns WHERE source_path=? AND deleted_at IS NULL",
            (str(q),)).fetchone()[0]
        assert live >= 1, "unicode-digit named source silently omitted: %s" % name
    finally:
        conn.close()


@pytest.mark.parametrize("name", [
    "pass_42.json",
    "collapse_42.json",
    "collapse_42.visited",
    "pass_42.json.tmp",
    "collapse_42.json.corrupt-1796000000",
    "collapse_42.visited.corrupt-1796000000",
    "pass_0.json",
    "collapse_007.json",
])
def test_n2_ascii_sidecar_forms_still_match(tmp_path, monkeypatch, name):
    """Positive control: every genuine ASCII producer form must still be a
    sidecar after the ASCII narrowing (including leading zeros, which
    str(int(...)) never emits but int() accepts -- kept permissive on ASCII)."""
    w = load_watcher()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(w, "_HERE", bin_dir)
    assert w._is_self_bin_sidecar(bin_dir / name) is True, name