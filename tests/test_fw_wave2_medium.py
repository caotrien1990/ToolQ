"""TOOLQ FOLDER-WATCHER FIX Wave 2 -- FW-M1..FW-M9 (RED-before / GREEN-after).

WHY each test exists (the mechanism it protects), per claim
TOOLQ_FW_FIX_CLAIM_PROMPT_CLAULTN_20261201.md section 2 (MEDIUM LIVE):

FW-M1 -- the runner classified 11 purge-defer summaries as "done OK". The
  DEFERRED regex only matched yielded|skipped_overlap; a purge qnight-defer
  summary carries status="deferred" + purge_deferred_qnight_blocked +
  yielded_for_sec, none of which the old regex saw. The fix recognises
  status="deferred" (and the Wave-1 writer_busy defer) as DEFERRED.

FW-M2 -- exit 75 (deliberate overlap defer) was logged ERROR because the
  exit-code branch ran BEFORE the content DEFERRED branch. The fix checks the
  defer content first; a non-defer nonzero exit still logs ERROR.

FW-M3 -- _purge_remaining_counts ran ~17 COUNT queries (167s live) with no
  budget check, and the phases around the purge loop were untimed. The fix
  bounds the count step by the OUTER purge budget and emits per-step / per-phase
  timing. With no budget armed the counts stay complete (control).

FW-M4 -- the scan budget was only checked BETWEEN files; one vision decode
  (<=180s) or a multi-page PDF could overrun the slice and swallow the next
  trigger. The fix threads slice_deadline into the read/vision path so a call
  is capped by the slice window (floor <60s -> no call) and the PDF page loop
  stops at the slice deadline.

FW-M5 -- a single transient heartbeat-write failure set _lease_error and it
  was never cleared, so check_lease stayed False for the whole run. The fix
  clears the flag on the next SUCCESSFUL heartbeat write; a persistent failure
  still fails the lease (control). The cumulative sidecar_write_failed counter
  is kept as a diagnostic.

FW-M6 -- the qnight-defer escalation refired EVERY cycle, ignoring a recorded
  decision and the 24h deadline the backlog evaluator already honours. The fix
  gives the qnight branch the same compression: a decision suppresses refire
  within 24h, an expired deadline refires once, and a continuing condition does
  not re-log every cycle.

FW-M7 -- the 3-consecutive-file-error abort set no flag the marker decision
  reads: inventory_complete stayed True, so Job 1 wrote a "complete" pass
  marker, last_scanned_at advanced and cursor.finish() wiped the continuation.
  The fix marks the inventory incomplete and keeps the unvisited tail pending.
  A single file error and a budget partial still advance the stamp (controls
  pinned by test_ingest_watcher_reliability / test_p5_watcher_progress).

FW-M8 -- purge state composite defects: the qnight streak was reset before the
  history was written, remaining_history was only recorded on the success path,
  state-file write errors were silent, and the cursor was updated in memory
  before it reached disk. The fix records history before the reset (even on a
  fatal cycle), logs state write errors, and writes the cursor to disk before
  treating it as saved.

FW-M9 -- _append_watcher_log lumped every line into event "file_error" (446
  events on 01/12: routine defers, escalations, instrumentation and real
  errors), so the monitor could not recount real errors. The fix separates
  event categories (error / defer / info) with per-category counters surfaced
  in the run summary. A consumer survey found NO in-repo reader of the old
  event name, so the rename is safe (recorded in the fixer evidence).
"""
from __future__ import annotations

import argparse
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from clm_lib import runlock, writer_admission
from clm_lib.writer_admission import FencingError, WriterBusy
from test_folder_watcher_regressions import create_db, load_watcher, watch

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
sys.path.insert(0, str(BIN))
from clm_lib import input_pipeline as ip  # noqa: E402


def _args(**kw):
    base = dict(db="unused.db", dry_run=False, full_rescan=False, job="",
                zone="", repair_missing_sources=False, repair_limit=1000,
                resubmit_job="", test_wedge=False)
    base.update(kw)
    return argparse.Namespace(**base)


# ---------------------------------------------------------------------------
# Runner harness (FW-M1 / FW-M2): drive the REAL runner.ps1 with a fake child.
# ---------------------------------------------------------------------------

def _run_runner(tmp_path, child_source):
    powershell = shutil.which("powershell")
    if powershell is None:
        pytest.skip("Windows PowerShell required")
    assert powershell is not None
    runner = (BIN / "clm_folder_watcher_runner.ps1").read_text(encoding="utf-8-sig")
    runner = "\n".join(
        ("$PY = '" + sys.executable.replace("'", "''") + "'")
        if line.startswith("$PY =") else line for line in runner.splitlines())
    script = tmp_path / "runner.ps1"
    script.write_text(runner, encoding="utf-8-sig")
    (tmp_path / "clm_folder_watcher.py").write_text(child_source, encoding="utf-8")
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__",
                "CLM_WATCHER_RUN_MAX_SEC", "CLM_WATCHER_YIELD_MAX_SEC", "CLM_INPUT_CONTRACT"):
        env.pop(key, None)
    env["CLAUDE_MEM_HOME"] = str(tmp_path)
    result = subprocess.run([powershell, "-NoProfile", "-NonInteractive", "-File", str(script)],
                            capture_output=True, text=True, env=env, timeout=60)
    log = (tmp_path / "clm_folder_watcher.log").read_text(encoding="utf-8-sig")
    return result, log


def _child_prints(payload, exit_code):
    return ("import json, sys\nprint(json.dumps(" + repr(payload) + "))\n"
            + f"sys.exit({exit_code})\n")


def test_m1_runner_purge_qnight_defer_is_deferred(tmp_path):
    """FW-M1: a purge qnight-defer summary (status=deferred, no yielded /
    skipped_overlap key) must be labelled DEFERRED, not 'done OK'. RED at HEAD:
    the old regex only saw yielded|skipped_overlap, so this fell to done OK."""
    payload = {"ok": True, "status": "deferred", "job": "purge",
               "purge_deferred_qnight_blocked": True, "blocked_by": "embed(pid=1)",
               "yielded_for_sec": 1800.0, "qnight_defer_streak": 3}
    result, log = _run_runner(tmp_path, _child_prints(payload, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_m1_runner_writer_busy_defer_is_deferred(tmp_path):
    """FW-M1: the Wave-1 writer_busy purge defer (status=deferred,
    stopped_early=writer_busy) must also be DEFERRED, not done OK."""
    payload = {"ok": True, "status": "deferred", "job": "purge",
               "stopped_early": "writer_busy",
               "purge_stats": {"stopped_early": "writer_busy", "errors": []}}
    result, log = _run_runner(tmp_path, _child_prints(payload, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_m2_runner_overlap_exit75_is_deferred(tmp_path):
    """FW-M2: exit 75 + skipped_overlap is a DELIBERATE defer. The content check
    must run before the exit-code check so it is DEFERRED, not ERROR. The exit
    code itself still propagates (75) for Task Scheduler LastTaskResult."""
    payload = {"ok": True, "skipped_overlap": True, "job": "purge",
               "error_name": "WATCHER_OVERLAP_DEFERRED"}
    result, log = _run_runner(tmp_path, _child_prints(payload, 75))
    assert result.returncode == 75, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "ERROR" not in log, log


def test_m2_runner_nondefer_exit7_still_error(tmp_path):
    """FW-M2 control (GREEN both): a nonzero exit with NO defer content is still
    ERROR and the code propagates. Pins that the reorder did not swallow real
    failures (test_ingest_watcher_reliability exit-7 pin)."""
    child = "import sys\nprint('CHILD_FINISHED', flush=True)\nsys.exit(7)\n"
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 7, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log, log


# ---------------------------------------------------------------------------
# FW-M3 -- purge count budget + timing
# ---------------------------------------------------------------------------

@pytest.fixture
def m3_conn(tmp_path, monkeypatch):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_PURGE_CURSOR", {})
    monkeypatch.setenv("CLM_PURGE_DEAD_RUN_DERIVED", "0")
    conn = create_db(tmp_path / "librarian.db")
    cols = [r[1] for r in conn.execute("PRAGMA table_info(rag_chunks)")]
    if "point_id" not in cols:
        conn.execute("ALTER TABLE rag_chunks ADD COLUMN point_id INTEGER")
    conn.commit()
    yield mod, conn
    conn.close()


def test_m3_remaining_counts_stops_on_outer_budget(m3_conn, monkeypatch):
    """FW-M3: with the OUTER purge budget already exhausted, the count step must
    stop instead of running all ~17 queries. RED at HEAD: no budget check, the
    full count runs and no count_stopped_early key exists."""
    mod, conn = m3_conn
    monkeypatch.setattr(mod, "_PURGE_T0", 1000.0)
    monkeypatch.setattr(mod, "purge_deadline", None)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(mod.time, "monotonic", lambda: 1301.0)  # 301s elapsed
    out = mod._purge_remaining_counts(conn)
    assert out.get("count_stopped_early") == "purge_budget_exhausted", out
    assert out["total"] == sum(int(v) for v in out["by_step"].values()), out


def test_m3_remaining_counts_mid_query_cut(m3_conn, monkeypatch):
    """FW-M3: the budget is checked PER QUERY, so a count that starts inside the
    window is cut once the clock crosses the outer cap mid-sequence. RED at HEAD:
    all queries run regardless of the clock."""
    mod, conn = m3_conn
    clock = [1000.0]
    monkeypatch.setattr(mod, "_PURGE_T0", 1000.0)
    monkeypatch.setattr(mod, "purge_deadline", None)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(mod.time, "monotonic", lambda: clock[0])

    def tick(sql):
        clock[0] += 40.0  # each query burns 40s -> crosses 300 after ~8 queries

    conn.set_trace_callback(tick)
    try:
        out = mod._purge_remaining_counts(conn)
    finally:
        conn.set_trace_callback(None)
    assert out.get("count_stopped_early") == "purge_budget_exhausted", out
    assert 0 < len(out["by_step"]) < 17, out


def test_m3_no_budget_counts_full(m3_conn, monkeypatch):
    """FW-M3 control (GREEN both): with no purge clock armed (_PURGE_T0 None) the
    count step is inert to the budget and stays complete -- total == sum(by_step)
    and no count_stopped_early key (test_purge_remaining_actionable test_9 pin)."""
    mod, conn = m3_conn
    monkeypatch.setattr(mod, "_PURGE_T0", None)
    monkeypatch.setattr(mod, "purge_deadline", None)
    conn.execute("INSERT INTO raw_turns(content_hash, status) VALUES('h1','skipped')")
    conn.commit()
    out = mod._purge_remaining_counts(conn)
    assert "count_stopped_early" not in out, out
    assert out["total"] == sum(int(v) for v in out["by_step"].values()), out
    assert out["count_errors"] == [], out


def test_m3_step_timings_present(m3_conn, monkeypatch):
    """FW-M3: run_maintenance_purges must emit per-step timing so a long purge can
    be attributed (S1). RED at HEAD: no step_timings key."""
    mod, conn = m3_conn
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "_PURGE_T0", None)
    monkeypatch.setattr(mod, "purge_deadline", None)
    stats = mod.run_maintenance_purges(conn)
    assert "step_timings" in stats, stats
    assert isinstance(stats["step_timings"], dict) and len(stats["step_timings"]) > 0, stats


class _M3Lease:
    name = "folder_watcher_purge"
    identity = (1234, 1)

    def __init__(self, tmp_path):
        self.lock_path = str(tmp_path / "purge.lock")

    def check_lease(self):
        return True

    def stop(self):
        pass


def test_m3_phase_timings_present(tmp_path, monkeypatch, capsys):
    """FW-M3: run_purge_job must emit per-phase timing (quarantine / rebuild /
    purge loop / mirror / counts / commit). RED at HEAD: no purge_phase_timings."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    db = tmp_path / "librarian.db"
    conn = create_db(db)
    ip.apply_schema(conn)
    conn.execute("INSERT OR IGNORE INTO zones(name, created_at) "
                 "VALUES('Z1','2026-01-01T00:00:00+00:00')")
    conn.commit()
    conn.close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease", lambda name: _M3Lease(tmp_path))
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda: None)
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(mod, "_read_purge_state", lambda: {})
    monkeypatch.setattr(mod, "_write_purge_state", lambda state: None)
    monkeypatch.setattr(mod, "_load_purge_cursor", lambda: None)
    monkeypatch.setattr(mod, "_resume_purge_cursor_from_collapses", lambda: None)
    monkeypatch.setattr(mod, "_finish_run", lambda summary, target: None)
    monkeypatch.setattr(writer_admission, "connect_writer", lambda *a, **k: sqlite3.connect(str(db)))
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert "purge_phase_timings" in out, out
    assert isinstance(out["purge_phase_timings"], dict) and out["purge_phase_timings"], out


# ---------------------------------------------------------------------------
# FW-M4 -- slice_deadline threaded into the read / vision path
# ---------------------------------------------------------------------------

def test_m4_vision_slice_floor_no_call(monkeypatch, tmp_path):
    """FW-M4: a slice with <60s left must NOT start a vision call (the 9.2 floor
    applied to the slice window), so the file visit cannot swallow the next
    trigger. RED at HEAD: _vision_describe has no slice_deadline parameter."""
    import urllib.request
    w = load_watcher()
    monkeypatch.setattr(w, "VISION_INGEST_ENABLED", True)
    monkeypatch.setattr(w, "RUN_MAX_SEC", 300.0)
    monkeypatch.setattr(w, "_RUN_T0", 0.0)
    monkeypatch.setattr(w, "_VISION_FAILURES", 0, raising=False)
    monkeypatch.setattr(w, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(w, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(w, "time", SimpleNamespace(time=lambda: 1_000_000.0, monotonic=lambda: 0.0))
    calls = []
    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout: calls.append(timeout))
    assert w._vision_describe(b"png", "prompt", slice_deadline=30.0) is None
    assert calls == [], "a <60s slice must not start a vision call"


def test_m4_vision_slice_caps_timeout(monkeypatch, tmp_path):
    """FW-M4: the vision timeout is capped by the slice remaining, not just the
    run remaining. slice=100s -> timeout=100 (not 180). RED at HEAD: no kwarg."""
    import urllib.request
    w = load_watcher()
    monkeypatch.setattr(w, "VISION_INGEST_ENABLED", True)
    monkeypatch.setattr(w, "RUN_MAX_SEC", 300.0)
    monkeypatch.setattr(w, "_RUN_T0", 0.0)
    monkeypatch.setattr(w, "_VISION_FAILURES", 0, raising=False)
    monkeypatch.setattr(w, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(w, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(w, "time", SimpleNamespace(time=lambda: 1_000_000.0, monotonic=lambda: 0.0))
    body = b'{"choices":[{"message":{"content":"description"}}]}'
    calls = []
    monkeypatch.setattr(urllib.request, "urlopen",
                        lambda req, timeout: calls.append(timeout) or io.BytesIO(body))
    assert w._vision_describe(b"png", "prompt", slice_deadline=100.0) == "description"
    assert calls == [100.0], calls


def test_m4_pdf_per_page_slice_cut(monkeypatch, tmp_path):
    """FW-M4: the PDF page loop stops at the slice deadline, bounding a multi-page
    visit. RED at HEAD: _read_pdf_text has no slice_deadline parameter."""
    w = load_watcher()
    monkeypatch.setattr(w, "VISION_INGEST_ENABLED", True)
    monkeypatch.setattr(w, "VISION_PDF_AUGMENT_MODE", "off")
    monkeypatch.setattr(w, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(w, "_VISION_FAILURES", 0, raising=False)
    monkeypatch.setattr(w, "_WATCHER_LOG", tmp_path / "watcher.log")
    clock = [1000.0]
    monkeypatch.setattr(w, "time", SimpleNamespace(time=lambda: 1_000_000.0,
                                                   monotonic=lambda: clock[0]))
    pages = [SimpleNamespace(extract_text=lambda: "") for _ in range(3)]
    reader = SimpleNamespace(pages=pages, close=lambda: None)

    class Doc:
        def __getitem__(self, i):
            return SimpleNamespace(get_pixmap=lambda **kw: SimpleNamespace(tobytes=lambda fmt: b"png"))

        def close(self):
            pass

    from clm_lib import ingest_paths
    monkeypatch.setattr(ingest_paths, "read_contained", lambda path, max_bytes: b"pdf fixture")
    monkeypatch.setitem(sys.modules, "pypdf", SimpleNamespace(PdfReader=lambda stream: reader))
    monkeypatch.setitem(sys.modules, "pymupdf", SimpleNamespace(open=lambda **kw: Doc()))
    vision_calls = []

    def vision(*a, **kw):
        vision_calls.append(1)
        clock[0] += 40.0  # each decode burns 40s
        return "desc"

    monkeypatch.setattr(w, "_vision_describe", vision)
    # slice_deadline = 1050: page1 at 1000 (ok) -> clock 1040; page2 at 1040 (ok)
    # -> clock 1080; page3 check 1080 >= 1050 -> stop. Bounded to 2 vision calls.
    assert w._read_pdf_text("fake.pdf", slice_deadline=1050.0) is None
    assert len(vision_calls) == 2, vision_calls


def test_m4_read_file_threads_slice(monkeypatch, tmp_path):
    """FW-M4: _read_file forwards slice_deadline to the image reader / vision.
    RED at HEAD: _read_file has no slice_deadline parameter."""
    w = load_watcher()
    monkeypatch.setattr(w, "VISION_INGEST_ENABLED", True)
    monkeypatch.setattr(w, "_WATCHER_LOG", tmp_path / "watcher.log")
    from clm_lib import ingest_paths
    monkeypatch.setattr(ingest_paths, "read_contained", lambda path, max_bytes: b"img")
    seen = {}

    def vision(image_bytes, prompt, mime="image/png", outcome=None, *, slice_deadline=None):
        seen["slice_deadline"] = slice_deadline
        return "desc"

    monkeypatch.setattr(w, "_vision_describe", vision)
    w._read_file("x.png", slice_deadline=42.0)
    assert seen.get("slice_deadline") == 42.0, seen


# ---------------------------------------------------------------------------
# FW-M5 -- transient heartbeat error cleared on next successful write
# ---------------------------------------------------------------------------

def _lease_under_tmp(tmp_path, monkeypatch):
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(runlock, "_audit", lambda *a, **k: None)
    (tmp_path / "locks").mkdir(exist_ok=True)
    lock_path = str(tmp_path / "locks" / "q_runlock_m5.lock")
    pid, epoch = os.getpid(), 1
    Path(lock_path).write_text(f"{pid}|{epoch}", encoding="utf-8")
    return runlock.SingletonLease("m5", lock_path, pid, epoch)


def test_m5_transient_heartbeat_error_cleared(tmp_path, monkeypatch):
    """FW-M5: one transient heartbeat-write failure followed by a successful
    write must clear _lease_error so the run survives. RED at HEAD: the flag is
    set once and never cleared, so check_lease stays False."""
    lease = _lease_under_tmp(tmp_path, monkeypatch)
    outcomes = iter([OSError("transient"), None])

    def write():
        result = next(outcomes)
        if isinstance(result, Exception):
            raise result

    monkeypatch.setattr(lease, "_write_heartbeat", write)
    countdown = iter([False, False, True])
    monkeypatch.setattr(lease, "_stop", SimpleNamespace(wait=lambda interval: next(countdown),
                                                        set=lambda: None))
    lease._renew_loop()
    assert lease.sidecar_write_failed == 1, lease.sidecar_write_failed
    assert lease.lease_error is None, lease.lease_error
    assert lease.check_lease() is True


def test_m5_persistent_heartbeat_error_stays_fatal(tmp_path, monkeypatch):
    """FW-M5 control (GREEN both): a PERSISTENT heartbeat failure keeps the lease
    failed -- clearing on success must not mask an ongoing failure."""
    lease = _lease_under_tmp(tmp_path, monkeypatch)

    def write():
        raise OSError("persistent")

    monkeypatch.setattr(lease, "_write_heartbeat", write)
    countdown = iter([False, False, True])
    monkeypatch.setattr(lease, "_stop", SimpleNamespace(wait=lambda interval: next(countdown),
                                                        set=lambda: None))
    lease._renew_loop()
    assert lease.sidecar_write_failed == 2
    assert lease.lease_error is not None
    assert lease.check_lease() is False


# ---------------------------------------------------------------------------
# FW-M6 -- qnight-defer escalation compression + 24h refire gate
# ---------------------------------------------------------------------------

NOW = 1_800_000_000.0
WINDOW = 24.0 * 3600


def _m6_run(tmp_path, monkeypatch, capsys, state):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(mod, "PURGE_QNIGHT_WAIT_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "PURGE_QNIGHT_POLL_SEC", 0.0)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(mod, "time", SimpleNamespace(time=lambda: NOW, monotonic=lambda: 1000.0,
                                                     sleep=lambda s: None))
    written = {}
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease", lambda name: _M3Lease(tmp_path))
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda: "embed(pid=1)")
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    if state is not None:
        monkeypatch.setattr(mod, "_read_purge_state", lambda: state)
    # state=None -> keep the REAL _read_purge_state (reads the on-disk sidecar
    # under _HERE); used by the N2 nested-corrupt tests that exercise validation.
    monkeypatch.setattr(mod, "_write_purge_state", lambda s: written.update(s))
    monkeypatch.setattr(mod, "_finish_run", lambda summary, target: None)
    db = tmp_path / "librarian.db"
    create_db(db).close()
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    log = (tmp_path / "watcher.log").read_text(encoding="utf-8") if (tmp_path / "watcher.log").exists() else ""
    return rc, out, log, written


def test_m6_qnight_first_fire(tmp_path, monkeypatch, capsys):
    """FW-M6: the first time the streak reaches 3 with no prior episode, the
    escalation fires once (log + summary). GREEN both (first fire is correct)."""
    state = {"qnight_defer_streak": 2, "remaining_history": [], "escalation": None}
    rc, out, log, written = _m6_run(tmp_path, monkeypatch, capsys, state)
    assert rc == 0, out
    assert out["qnight_defer_streak"] == 3, out
    assert "PURGE-BACKLOG-ESCALATION" in log, log
    assert out.get("escalation"), out


def test_m6_qnight_refire_blocked_within_24h(tmp_path, monkeypatch, capsys):
    """FW-M6: a continuing qnight defer with an existing episode (no decision)
    inside the 24h window must NOT re-log every cycle. RED at HEAD: the branch
    logs unconditionally whenever streak>=3."""
    esc = {"episode": "purge-qnight-1", "reason": "qnight_defer_3_cycles",
           "first_fired_at": NOW - 100.0, "last_fired_at": NOW - 100.0,
           "decision": None, "active": True}
    state = {"qnight_defer_streak": 2, "remaining_history": [], "escalation": esc}
    rc, out, log, written = _m6_run(tmp_path, monkeypatch, capsys, state)
    assert rc == 0, out
    assert "PURGE-BACKLOG-ESCALATION" not in log, log


def test_m6_qnight_decision_suppresses(tmp_path, monkeypatch, capsys):
    """FW-M6: a recorded decision suppresses refire within the 24h deadline.
    RED at HEAD: the branch ignores the decision and logs every cycle."""
    esc = {"episode": "purge-qnight-1", "reason": "qnight_defer_3_cycles",
           "first_fired_at": NOW - 100.0, "last_fired_at": NOW - 100.0,
           "decision": "acknowledged", "active": True}
    state = {"qnight_defer_streak": 2, "remaining_history": [], "escalation": esc}
    rc, out, log, written = _m6_run(tmp_path, monkeypatch, capsys, state)
    assert rc == 0, out
    assert "PURGE-BACKLOG-ESCALATION" not in log, log
    assert out.get("escalation", {}).get("suppressed_by_decision") is True, out


def test_m6_qnight_expired_refires_once(tmp_path, monkeypatch, capsys):
    """FW-M6: once the 24h deadline expires, the escalation refires (once)."""
    esc = {"episode": "purge-qnight-1", "reason": "qnight_defer_3_cycles",
           "first_fired_at": NOW - WINDOW - 10.0, "last_fired_at": NOW - WINDOW - 10.0,
           "decision": "acknowledged", "active": True}
    state = {"qnight_defer_streak": 2, "remaining_history": [], "escalation": esc}
    rc, out, log, written = _m6_run(tmp_path, monkeypatch, capsys, state)
    assert rc == 0, out
    assert "PURGE-BACKLOG-ESCALATION" in log, log


# ---------------------------------------------------------------------------
# FW-M7 -- 3-error abort must not write a complete marker / advance the stamp
# ---------------------------------------------------------------------------

@pytest.fixture
def m7_env(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    w = load_watcher()
    monkeypatch.setattr(w, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    db = tmp_path / "main.db"
    conn = create_db(db)
    root = tmp_path / "docs"
    root.mkdir()
    conn.execute("INSERT INTO watched_folders VALUES(?,?,'Z1','docs',1,NULL,'old','OLD')",
                 (str(root), str(db)))
    conn.commit()
    yield w, conn, db, root
    conn.close()


def test_m7_abort_holds_stamp_and_keeps_continuation(m7_env, monkeypatch):
    """FW-M7: 3 consecutive file errors abort the folder. The inventory must be
    marked incomplete, the unvisited tail kept pending, the stamp NOT advanced
    and the cursor NOT finished. RED at HEAD: inventory_complete stays True, no
    _remaining_paths, stamp advances, cursor.finish() wipes the continuation."""
    w, conn, db, root = m7_env
    paths = [root / f"{i}.txt" for i in range(8)]
    for p in paths:
        p.write_text("text", encoding="utf-8")
    monkeypatch.setattr(w, "walk_files", lambda *a, **kw: iter(
        (str(p), p.stat().st_mtime, p.stat().st_size) for p in paths))

    def failing(*a, **k):
        raise OSError("source unavailable")

    monkeypatch.setattr(w, "_read_file", failing)
    stats = watch(w, conn, db, root)
    assert stats["file_errors"] == 3, stats
    assert stats["processing_complete"] is False, stats
    assert stats["inventory_complete"] is False, stats
    remaining = stats.get("_remaining_paths") or []
    assert len(remaining) == 5, stats  # 8 files - 3 visited = 5 unvisited
    stamp = conn.execute("SELECT last_scanned_at FROM watched_folders").fetchone()[0]
    assert stamp == "OLD", stamp
    assert conn.execute("SELECT COUNT(*) FROM watcher_inventory_cursor").fetchone()[0] == 1


def test_m7_job1_abort_suppresses_marker(tmp_path, monkeypatch, capsys):
    """FW-M7: Job 1's pass marker is written only for a COMPLETED inventory. A
    3-error abort must suppress the marker and report status partial. RED at
    HEAD: inventory_complete stays True so the marker is written and status is
    'complete' even though ok=False."""
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "1")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_VISION_INGEST", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    db = tmp_path / "librarian.db"
    conn = create_db(db)
    ip.apply_schema(conn)
    conn.execute("INSERT OR IGNORE INTO zones(name, created_at) "
                 "VALUES('Z1','2026-01-01T00:00:00+00:00')")
    root = tmp_path / "docs"
    root.mkdir()
    for i in range(8):
        (root / f"{i}.txt").write_text("valuable material", encoding="utf-8")
    conn.execute("INSERT INTO watched_folders VALUES(?,?,?,?,?,?,?,?)",
                 (str(root), str(db), "Z1", None, 1, None, "", None))
    conn.commit()
    conn.close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease", lambda name: _M3Lease(tmp_path))
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(writer_admission, "connect_writer", lambda *a, **k: sqlite3.connect(str(db)))

    def boom(*a, **k):
        raise OSError("submit unavailable")

    monkeypatch.setattr(mod, "_process_contract_file", boom)
    mod.run_inventory_job(_args(db=str(db), job="inventory"))
    out = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert out["ok"] is False, out
    assert out["marker_written"] is False, out
    assert out["status"] == "partial", out
    assert not list(tmp_path.glob("pass_*.json")), "a complete marker was written on abort"


# ---------------------------------------------------------------------------
# FW-M8 -- purge state: history before reset, history on failure, loud state
#          errors, cursor disk-first
# ---------------------------------------------------------------------------

@pytest.fixture
def m8_base(tmp_path, monkeypatch):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(mod, "_PURGE_CURSOR", {})
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED", 0, raising=False)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    db = tmp_path / "librarian.db"
    conn = create_db(db)
    ip.apply_schema(conn)
    conn.execute("INSERT OR IGNORE INTO zones(name, created_at) "
                 "VALUES('Z1','2026-01-01T00:00:00+00:00')")
    conn.commit()
    conn.close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease", lambda name: _M3Lease(tmp_path))
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda: None)
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(mod, "_quarantine_unreadable_collapses", lambda *a: [])
    monkeypatch.setattr(mod, "_list_quarantined_collapses", lambda: [])
    monkeypatch.setattr(mod, "_mirror_purge_cursor_into_collapses", lambda: None)
    monkeypatch.setattr(mod, "_resume_purge_cursor_from_collapses", lambda: None)
    monkeypatch.setattr(mod, "_finish_run", lambda summary, target: None)
    monkeypatch.setattr(writer_admission, "connect_writer", lambda *a, **k: sqlite3.connect(str(db)))
    return mod, db, tmp_path


def test_m8_fatal_records_history(m8_base, monkeypatch, capsys):
    """FW-M8: a fatal mid-purge cycle must still record a remaining_history entry
    (before the streak reset) so the trend survives the crash. RED at HEAD: the
    fatal path writes state with no history (the evaluator never ran)."""
    mod, db, home = m8_base
    (home / "purge_escalation_state.json").write_text(
        json.dumps({"qnight_defer_streak": 2, "remaining_history": [], "escalation": None}),
        encoding="utf-8")

    def fatal(conn):
        raise FencingError("identity lost mid-purge")

    monkeypatch.setattr(mod, "run_maintenance_purges", fatal)
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 1, out
    state = json.loads((home / "purge_escalation_state.json").read_text(encoding="utf-8"))
    assert len(state["remaining_history"]) >= 1, state
    assert state["qnight_defer_streak"] == 0, state


def test_m8_cursor_disk_first_on_write_fail(m8_base, monkeypatch):
    """FW-M8: the cursor is only 'saved' once it is on disk. A failed disk write
    must NOT advance the in-memory cursor. RED at HEAD: memory is updated before
    the temp+rename, so a failed write still advances it."""
    mod, db, home = m8_base
    mod._PURGE_CURSOR["step"] = 3

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(mod.os, "replace", boom)
    mod._save_purge_cursor("step", 9)
    assert mod._PURGE_CURSOR["step"] == 3, mod._PURGE_CURSOR
    assert mod._SIDECAR_WRITE_FAILED >= 1


def test_m8_state_write_error_logged(m8_base, monkeypatch):
    """FW-M8: a purge-state write failure must be LOUD (logged), not a silent
    counter bump. RED at HEAD: _write_purge_state only increments the counter."""
    mod, db, home = m8_base

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(mod.os, "replace", boom)
    mod._write_purge_state({"qnight_defer_streak": 0})
    log = (home / "watcher.log").read_text(encoding="utf-8") if (home / "watcher.log").exists() else ""
    assert "purge state write failed" in log, log


# ---------------------------------------------------------------------------
# FW-M9 -- separate event categories / counters for real errors vs routine defers
# ---------------------------------------------------------------------------

def test_m9_separate_error_defer_counters(tmp_path, monkeypatch):
    """FW-M9: a run with both a real file error and a routine writer-busy defer
    must produce TWO separate counters and distinct log event names; the real
    error count must match a hand count of the error lines. RED at HEAD: every
    line is event 'file_error' and no category counter exists."""
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    w = load_watcher()
    monkeypatch.setattr(w, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(w.time, "sleep", lambda *_: None)
    db = tmp_path / "main.db"
    conn = create_db(db)
    root = tmp_path / "docs"
    root.mkdir()
    a = root / "a.txt"
    b = root / "b.txt"
    a.write_text("valuable alpha", encoding="utf-8")
    b.write_text("valuable beta", encoding="utf-8")
    conn.execute("INSERT INTO watched_folders VALUES(?,?,'Z1','docs',1,NULL,'old',NULL)",
                 (str(root), str(db)))
    conn.commit()
    real_read = w._read_file
    real_ingest = w.ingest_file

    def read(fp, *a_, **k):
        if str(fp) == str(a):
            raise OSError("real read failure")
        return real_read(fp, *a_, **k)

    def ingest(conn_, path, *a_, **k):
        if path == str(b):
            raise WriterBusy("routine busy")
        return real_ingest(conn_, path, *a_, **k)

    monkeypatch.setattr(w, "_read_file", read)
    monkeypatch.setattr(w, "ingest_file", ingest)
    try:
        watch(w, conn, db, root)
    finally:
        conn.close()
    counts = getattr(w, "_WATCHER_EVENT_COUNTS", {})
    assert counts.get("error", 0) >= 1, counts
    assert counts.get("defer", 0) >= 1, counts
    lines = [json.loads(ln) for ln in
             (tmp_path / "watcher.log").read_text(encoding="utf-8").splitlines() if ln.strip()]
    error_lines = [ln for ln in lines if ln.get("event") == "error"]
    defer_lines = [ln for ln in lines if ln.get("event") == "defer"]
    assert len(error_lines) == counts["error"], (error_lines, counts)
    assert len(defer_lines) == counts["defer"], (defer_lines, counts)
    assert any("real read failure" in ln.get("detail", "") for ln in error_lines), error_lines
    assert any("writer busy" in ln.get("detail", "") for ln in defer_lines), defer_lines

# ---------------------------------------------------------------------------
# W2-R1 (blind-audit interim CHANGES REQUESTED, verdict
# TOOLQ_FW_W2_BLIND_AUDIT_INTERIM_20261203.md SHA CB98F943...):
#   R1-M3  -- the count step only checked the budget BEFORE each query, so a
#             RUNNING long query was never cut, and count_stopped_early did not
#             affect the summary verdict (ok=True / status=complete over cap).
#   R1-M8  -- _read_purge_state normalised a corrupt-but-parseable state file
#             silently; the claim requires READ errors to be loud too.
#   R1-RUN -- the runner matched the deferred/partial regexes on the ENTIRE raw
#             output BEFORE the exit code, so defer-shaped strings inside any
#             diagnostic prose could label a FAILING process DEFERRED.
# ---------------------------------------------------------------------------


def _slow_first_count(conn, clock, tick=40.0):
    """Wrap a sqlite3.Connection so the FIRST remaining-count query becomes a
    Python-UDF-driven long scan: each row burns `tick` seconds of the driven
    clock. sqlite3.Connection.execute is read-only (cannot monkeypatch), so a
    delegating wrapper supplies the swap; every other attribute passes through.
    The trace callback fires only at statement START, so it cannot model time
    spent INSIDE one statement -- the UDF can."""
    conn.execute("INSERT INTO raw_turns(content_hash, status, deleted_at, deleted_reason) "
                 "VALUES('h-cut','ok','2026-11-01T00:00:00','chunk changed')")
    conn.execute("INSERT INTO raw_turns(content_hash, status, deleted_at, deleted_reason) "
                 "VALUES('h-cut2','ok','2026-11-01T00:00:00','chunk changed')")
    conn.commit()

    def slow_marker(a, b):
        clock[0] += tick
        return 1 if (a is not None and b is not None and "chunk changed" in b) else 0

    conn.create_function("slow_marker", 2, slow_marker)
    src_first = ("SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NOT NULL "
                 "AND deleted_reason LIKE '%chunk changed%' AND id > ?")
    long_sql = ("SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NOT NULL "
                "AND slow_marker(deleted_at, deleted_reason)=1 AND id > ?")

    class _SlowFirst:
        def execute(self, sql, params=()):
            return conn.execute(long_sql if sql == src_first else sql, params)

        def __getattr__(self, name):
            return getattr(conn, name)

    return _SlowFirst()


def test_r1_m3_running_query_is_cut_mid_flight(m3_conn, monkeypatch):
    """R1-M3(a): a count query that STARTS inside the window but runs past the
    outer cap must be CUT mid-flight (sqlite3 progress_handler), not merely
    followed by a pre-query skip. RED at W2-POST: no progress_handler, the
    single long query completes at clock 1400 (>1300 cap), its count is
    recorded (=2), and count_stopped_early is only set before the NEXT query
    -- the overrun itself is never cut."""
    mod, conn = m3_conn
    clock = [1000.0]
    monkeypatch.setattr(mod, "_PURGE_T0", 1000.0)
    monkeypatch.setattr(mod, "purge_deadline", None)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(mod.time, "monotonic", lambda: clock[0])
    wrapped = _slow_first_count(conn, clock, tick=100.0)
    # 5 rows x 100s: the clock crosses the 300s cap at row 3 (clock 1300).
    for i in range(3):
        conn.execute("INSERT INTO raw_turns(content_hash, status, deleted_at, deleted_reason) "
                     "VALUES(?,?,?,?)", ("h-cut-x%d" % i, "ok",
                                         "2026-11-01T00:00:00", "chunk changed"))
    conn.commit()
    out = mod._purge_remaining_counts(wrapped)
    assert out.get("count_stopped_early") == "purge_budget_exhausted", out
    assert out["by_step"].get("hard_purge_dead_changed", 0) == 0, out  # CUT: no count recorded (=5 at POST)
    assert clock[0] <= 1400.0, clock  # cut at/just after the cap, not after all rows
    assert out["count_errors"] == [], out  # the cut is a stop, not an error
    assert out["total"] == sum(int(v) for v in out["by_step"].values()), out


def test_r1_m3_connection_survives_the_cut(m3_conn, monkeypatch):
    """R1-M3(a) WHY progress_handler over conn.interrupt(): the abort must leave
    the connection usable -- the caller still commits and closes it after the
    count step. A progress_handler abort raises OperationalError('interrupted')
    for THAT statement only; no cross-thread interrupt, no broken state.
    5 rows x 100s so the cap is crossed MID-statement (a 2-row scan finishes
    before its 3rd row -- probed: no opcode boundary after the last UDF call)."""
    mod, conn = m3_conn
    clock = [1000.0]
    monkeypatch.setattr(mod, "_PURGE_T0", 1000.0)
    monkeypatch.setattr(mod, "purge_deadline", None)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(mod.time, "monotonic", lambda: clock[0])
    wrapped = _slow_first_count(conn, clock, tick=100.0)
    for i in range(3):
        conn.execute("INSERT INTO raw_turns(content_hash, status, deleted_at, deleted_reason) "
                     "VALUES(?,?,?,?)", ("h-cut-x%d" % i, "ok",
                                         "2026-11-01T00:00:00", "chunk changed"))
    conn.commit()
    out = mod._purge_remaining_counts(wrapped)
    assert out.get("count_stopped_early") == "purge_budget_exhausted", out
    conn.commit()  # must not raise: the connection survives the aborted statement
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 5


def test_r1_m3_count_cut_makes_summary_partial(m8_base, monkeypatch, capsys):
    """R1-M3(b): count_stopped_early must affect the verdict. A purge whose
    count step was cut over the outer cap may NOT report ok=True /
    status=complete -- the cycle did not finish its measured work inside the
    budget. It is a PARTIAL cycle (exit 0, like the wave-1 purge_deadline
    partial: the budget stop is expected, the work resumes next cycle).
    RED at W2-POST: ok stayed True and status stayed 'complete'."""
    mod, db, home = m8_base
    clock = [1000.0]
    real_counts = mod._purge_remaining_counts

    def slow_counts(conn):
        # burn the outer budget DURING the count step, then run the real one
        clock[0] = 1301.0
        return real_counts(conn)

    monkeypatch.setattr(mod.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(mod, "_purge_remaining_counts", slow_counts)
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert out["purge_remaining_count_stopped_early"] == "purge_budget_exhausted", out
    assert out["status"] == "partial", out
    assert out["ok"] is False, out
    assert rc == 0, out  # budget partial keeps the wave-1 exit-0 semantics
    assert "remaining_counts" in out["purge_phase_timings"], out


def test_r1_m3_full_count_inside_budget_stays_complete(m8_base, monkeypatch, capsys):
    """R1-M3(b) control (GREEN both): a count that finishes INSIDE the budget
    still reports ok=True / status=complete -- the partial verdict must not
    fire without count_stopped_early."""
    mod, db, home = m8_base
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["ok"] is True, out
    assert out["status"] == "complete", out
    assert out.get("purge_remaining_count_stopped_early") is None, out  # N5: .get() -- the field is absent at HEAD, a GREEN-both control must not KeyError there


def test_r1_m8_corrupt_state_read_is_loud(m8_base, monkeypatch, capsys):
    """R1-M8: a state file that EXISTS but is corrupt (valid JSON, wrong shape)
    must be LOUD on the READ path, while purge still runs safely on defaults
    (treat-as-absent fail-safe kept). RED at W2-POST: _read_purge_state
    normalised non-dict / missing keys silently."""
    mod, db, home = m8_base
    (home / "purge_escalation_state.json").write_text("[1, 2, 3]", encoding="utf-8")
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    log = (home / "watcher.log").read_text(encoding="utf-8") if (home / "watcher.log").exists() else ""
    assert "purge state" in log and "unreadable" in log.lower() or "corrupt" in log.lower(), log
    assert rc == 0, out  # fail-safe: purge ran on defaults despite the corrupt state
    assert out["status"] == "complete", out
    state = json.loads((home / "purge_escalation_state.json").read_text(encoding="utf-8"))
    assert isinstance(state, dict) and state["qnight_defer_streak"] == 0, state


def test_r1_m8_unparseable_state_read_is_loud(m8_base, monkeypatch, capsys):
    """R1-M8: truncated / non-JSON state must also be loud on read (the shared
    sidecar reader already logs it; this pins the purge state path uses it)."""
    mod, db, home = m8_base
    (home / "purge_escalation_state.json").write_text('{"qnight_defer_st', encoding="utf-8")
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    log = (home / "watcher.log").read_text(encoding="utf-8") if (home / "watcher.log").exists() else ""
    assert "sidecar unreadable" in log, log
    assert rc == 0, out


def test_r1_m8_absent_state_is_not_loud(m8_base, monkeypatch, capsys):
    """R1-M8 control (GREEN both): an ABSENT state file is the normal first run
    -- no false warning may be logged for it."""
    mod, db, home = m8_base
    assert not (home / "purge_escalation_state.json").exists()
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    log = (home / "watcher.log").read_text(encoding="utf-8") if (home / "watcher.log").exists() else ""
    assert rc == 0, out
    assert "unreadable" not in log.lower() and "corrupt" not in log.lower(), log


def test_r1_runner_defer_string_in_error_prose_is_error(tmp_path):
    """R1-RUN adversarial: a FAILING child (exit 3) whose diagnostic prose
    merely CONTAINS '"status":"deferred"' must be ERROR, not DEFERRED. RED at
    W2-POST: the raw-text regex matched the prose before the exit-code check."""
    child = ("import sys\n"
             "print('example failing payload: {\"status\":\"deferred\"}', flush=True)\n"
             "print('Traceback: simulated crash', flush=True)\n"
             "sys.exit(3)\n")
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 3, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log, log


def test_r1_runner_overlap_string_in_error_prose_is_error(tmp_path):
    """R1-RUN adversarial: same false positive via skipped_overlap prose on a
    failing child. RED at W2-POST."""
    child = ("import sys\n"
             "print('diagnostic: {\"skipped_overlap\": true} was NOT this run', flush=True)\n"
             "sys.exit(4)\n")
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 4, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log, log


def test_r1_runner_partial_string_in_error_prose_is_error(tmp_path):
    """R1-RUN adversarial: partial-shaped prose on a failing child stays ERROR
    (the exit-code branch must win over any content branch)."""
    child = ("import sys\n"
             "print('note: {\"inventory_complete\": false} appears in docs', flush=True)\n"
             "sys.exit(5)\n")
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 5, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "PARTIAL" not in log, log


def test_r1_runner_real_deferred_summary_still_deferred(tmp_path):
    """R1-RUN control (GREEN keep): a REAL deferred summary JSON on its own line
    is still DEFERRED at exit 0 and exit 75 -- the parse must not lose M1/M2."""
    payload = {"ok": True, "status": "deferred", "job": "purge",
               "purge_deferred_qnight_blocked": True, "qnight_defer_streak": 3}
    result, log = _run_runner(tmp_path, _child_prints(payload, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log and "done OK" not in log, log


def test_r1_runner_pretty_printed_summary_is_classified(tmp_path):
    """R1-RUN: run_purge_job prints its summary with indent=2 (multi-line JSON).
    The classifier must still see it -- parse the whole output as one JSON
    document when no single line parses. RED risk if only single lines were
    considered; this pins the real production shape."""
    payload = {"ok": True, "status": "deferred", "job": "purge",
               "stopped_early": "writer_busy",
               "purge_stats": {"stopped_early": "writer_busy", "errors": []}}
    child = ("import json, sys\nprint(json.dumps(" + repr(payload) + ", indent=2))\n"
             "sys.exit(0)\n")
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log and "done OK" not in log, log


def test_r1_runner_pretty_partial_summary_is_partial(tmp_path):
    """R1-RUN: the new purge count-cut partial summary (indent=2) must classify
    PARTIAL, not done OK."""
    payload = {"ok": False, "status": "partial", "job": "purge",
               "purge_remaining_count_stopped_early": "purge_budget_exhausted",
               "purge_stats": {"errors": []}}
    child = ("import json, sys\nprint(json.dumps(" + repr(payload) + ", indent=2))\n"
             "sys.exit(0)\n")
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "PARTIAL" in log and "done OK" not in log, log

# ---------------------------------------------------------------------------
# R1 re-verification (auditor NOT VERIFIED items): M6 multi-cycle chain after
# expiry, driven through the REAL run_purge_job qnight branch cycle by cycle.
# ---------------------------------------------------------------------------


def _m6_cycle(tmp_path, monkeypatch, capsys, state, now):
    """One qnight-defer cycle at wall clock `now`, state carried in/out."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "RUN_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "CLM_PURGE_MAX_SEC", 300.0)
    monkeypatch.setattr(mod, "PURGE_QNIGHT_WAIT_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "PURGE_QNIGHT_POLL_SEC", 0.0)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(mod, "time", SimpleNamespace(time=lambda: now, monotonic=lambda: 1000.0,
                                                     sleep=lambda s: None))
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease", lambda name: _M3Lease(tmp_path))
    monkeypatch.setattr(runlock, "qnight_phase_running", lambda: "embed(pid=1)")
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(mod, "_read_purge_state", lambda: state)
    written = {}
    monkeypatch.setattr(mod, "_write_purge_state", lambda s: written.update(s))
    monkeypatch.setattr(mod, "_finish_run", lambda summary, target: None)
    db = tmp_path / "librarian.db"
    if not db.exists():
        create_db(db).close()
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    return rc, out, written


def test_r1_m6_multi_cycle_chain_after_expiry(tmp_path, monkeypatch, capsys):
    """R1 re-verify M6: a CHAIN of cycles -- first fire, continuing cycles inside
    the 24h window stay silent, the cycle that crosses the deadline refires
    ONCE, and the cycles AFTER that refire are silent again until the NEXT
    24h boundary. The auditor verified single-cycle states only; this pins the
    episode's last_fired_at/deadline arithmetic across consecutive cycles."""
    log_path = tmp_path / "watcher.log"
    state = {"qnight_defer_streak": 2, "remaining_history": [], "escalation": None}
    fires = []

    def run_cycle(now):
        rc, out, written = _m6_cycle(tmp_path, monkeypatch, capsys, state, now)
        assert rc == 0, out
        state.clear()
        state.update(written)
        log = log_path.read_text(encoding="utf-8") if log_path.exists() else ""
        n = log.count("PURGE-BACKLOG-ESCALATION")
        fires.append(n)
        return out

    t0 = NOW
    run_cycle(t0)                      # streak 3: FIRST fire
    assert fires[-1] == 1, fires
    first_fired = state["escalation"]["first_fired_at"]
    assert first_fired == t0, state
    run_cycle(t0 + 3600)               # +1h: continuing, silent
    run_cycle(t0 + 7200)               # +2h: continuing, silent
    assert fires[-1] == 1, fires
    run_cycle(t0 + WINDOW + 60)        # past 24h deadline: refire ONCE
    assert fires[-1] == 2, fires
    assert state["escalation"]["last_fired_at"] == t0 + WINDOW + 60, state
    run_cycle(t0 + WINDOW + 3660)      # +1h after refire: silent again
    run_cycle(t0 + WINDOW + 7260)      # +2h after refire: silent
    assert fires[-1] == 2, fires
    run_cycle(t0 + 2 * WINDOW + 120)   # next 24h boundary: refire again
    assert fires[-1] == 3, fires
    assert state["qnight_defer_streak"] == 9, state  # 7 cycles, streak 2 -> 9

# ---------------------------------------------------------------------------
# W2-R2 (blind-audit verdict TOOLQ_FW_W2R2_BLIND_AUDIT_VERDICT_20261203.md
# SHA 797BC2AC...): N1 runner summary identification, N2 nested state corrupt,
# N3 history-None phantom growth, N4 reaper taxonomy, N5 control .get().
# ---------------------------------------------------------------------------


def _child_lines(lines, exit_code):
    """A fake child printing the given stdout lines verbatim, then exiting."""
    src = "import sys\n"
    for ln in lines:
        src += "print(" + repr(ln) + ", flush=True)\n"
    src += f"sys.exit({exit_code})\n"
    return src


def test_r2_n1_example_json_then_failed_pretty_summary_is_error(tmp_path):
    """N1 probe 1: prose + a ONE-LINE example JSON {"status":"deferred"} +
    the real FAILED summary printed indent=2, exit 5. The single-line example
    must not shadow the later multi-line summary; a failed summary on a
    nonzero exit is ERROR. RED at R1-POST: the example line parsed, the pretty
    block was never tried, DEFERRED masked the failure."""
    failed = {"ok": False, "status": "failed", "job": "purge",
              "purge_stats": {"errors": ["purge_job: simulated crash"]}}
    pretty = json.dumps(failed, indent=2).splitlines()
    lines = ["starting purge cycle", '{"status":"deferred"}'] + pretty
    result, log = _run_runner(tmp_path, _child_lines(lines, 5))
    assert result.returncode == 5, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log, log


def test_r2_n1_prose_then_deferred_pretty_summary_is_deferred(tmp_path):
    """N1 probe 2: prose first, then the real deferred summary indent=2, exit 0.
    The whole-output fallback only ran when NO line parsed AND the output
    STARTED with '{' -- prose broke both. Must be DEFERRED. RED at R1-POST:
    done OK."""
    deferred = {"ok": True, "status": "deferred", "job": "purge",
                "purge_deferred_qnight_blocked": True, "qnight_defer_streak": 3}
    lines = ["purge cycle starting", "qnight gate held"] + json.dumps(deferred, indent=2).splitlines()
    result, log = _run_runner(tmp_path, _child_lines(lines, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_r2_n1_compact_diagnostic_then_deferred_pretty_is_deferred(tmp_path):
    """N1 probe 3: a compact JSON DIAGNOSTIC line, then the deferred summary
    indent=2, exit 0. The last VALID summary must win over the earlier
    diagnostic object. RED at R1-POST: done OK (pretty block never parsed)."""
    diag = {"event": "folder_watcher_skip", "reason": "operational_source", "path": "x"}
    deferred = {"ok": True, "status": "deferred", "job": "purge",
                "stopped_early": "writer_busy"}
    lines = [json.dumps(diag)] + json.dumps(deferred, indent=2).splitlines()
    result, log = _run_runner(tmp_path, _child_lines(lines, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_r2_n1_status_array_is_not_a_valid_summary(tmp_path):
    """N1 probe 4: {"status":["deferred"],"error":"crash"} exit 7. status is an
    ARRAY, not a string -- ConvertFrom-Json success is not summary validity.
    Must be ERROR. RED at R1-POST: -eq coerced the array, DEFERRED."""
    child = _child_prints({"status": ["deferred"], "error": "crash"}, 7)
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 7, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log, log


def test_r2_n1_deferred_summary_plus_stderr_traceback_is_error(tmp_path):
    """N1 probe 5: a valid deferred summary on stdout BUT a traceback on stderr
    and exit 8. The child crashed after printing the summary -- that is a
    failure, not a defer. Must be ERROR. RED at R1-POST: isDeferred ran before
    the exit-code check, DEFERRED."""
    deferred = {"ok": True, "status": "deferred", "job": "purge",
                "purge_deferred_qnight_blocked": True}
    child = ("import json, sys\n"
             "print(json.dumps(" + repr(deferred) + "))\n"
             "print('Traceback (most recent call last):', file=sys.stderr)\n"
             "print('RuntimeError: crashed after summary', file=sys.stderr)\n"
             "sys.exit(8)\n")
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 8, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log, log


def test_r2_n1_nested_diagnostic_failed_summary_exit6_is_error(tmp_path):
    """N1 control (auditor green list): a nested diagnostic object plus a real
    status=failed summary, exit 6 -> ERROR, code propagates."""
    diag = {"event": "watcher_log_error", "detail": {"status": "deferred"}}
    failed = {"ok": False, "status": "failed", "job": "monolith",
              "details": [{"file_errors": 1}]}
    lines = [json.dumps(diag), json.dumps(failed)]
    result, log = _run_runner(tmp_path, _child_lines(lines, 6))
    assert result.returncode == 6, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log, log


def test_r2_n1_deferred_json_only_on_stderr_is_error(tmp_path):
    """N1 control (auditor green list): the deferred-shaped JSON appears ONLY
    on stderr, exit 4 -> ERROR (stderr is never summary material)."""
    child = ("import sys\n"
             "print('{\"status\":\"deferred\"}', file=sys.stderr)\n"
             "sys.exit(4)\n")
    result, log = _run_runner(tmp_path, child)
    assert result.returncode == 4, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log, log


def test_r2_n2_history_non_dict_elements_loud_not_crash(m8_base, monkeypatch, capsys):
    """N2 case 1: remaining_history=[1,1,1,1] -- elements are ints, not dicts.
    The evaluator's .get() crashed with AttributeError (pre-existing HEAD, but
    the M8 fail-safe must close it): corrupt nested state must be LOUD and
    normalised, purge still completes rc=0. RED at R1-POST: AttributeError."""
    mod, db, home = m8_base
    (home / "purge_escalation_state.json").write_text(
        json.dumps({"qnight_defer_streak": 0, "remaining_history": [1, 1, 1, 1],
                    "escalation": None}), encoding="utf-8")
    rc = mod.run_purge_job(_args(db=str(db), job="purge"))
    out = json.loads(capsys.readouterr().out)
    log = (home / "watcher.log").read_text(encoding="utf-8") if (home / "watcher.log").exists() else ""
    assert rc == 0, out
    assert out["status"] == "complete", out
    assert "corrupt" in log.lower(), log
    state = json.loads((home / "purge_escalation_state.json").read_text(encoding="utf-8"))
    assert all(isinstance(h, dict) for h in state["remaining_history"]), state


def test_r2_n2_escalation_bad_timestamp_loud_not_crash(tmp_path, monkeypatch, capsys):
    """N2 case 2: escalation first_fired_at='not-a-timestamp' with the qnight
    reason, streak 2 -> the M6 rolling float() arithmetic crashed (NEW
    regression). Must be loud corrupt + fail-safe: the cycle still defers
    rc=0 with a freshly minted episode. RED at R1-POST: ValueError.
    The corrupt state is written to DISK; _m6_run(state=None) keeps the REAL
    _read_purge_state so the deep validation under test actually runs."""
    esc = {"episode": "purge-qnight-1", "reason": "qnight_defer_3_cycles",
           "first_fired_at": "not-a-timestamp", "decision": None}
    state = {"qnight_defer_streak": 2, "remaining_history": [], "escalation": esc}
    (tmp_path / "purge_escalation_state.json").write_text(json.dumps(state), encoding="utf-8")
    rc, out, log, written = _m6_run(tmp_path, monkeypatch, capsys, None)
    assert rc == 0, out
    assert out["status"] == "deferred", out
    assert "corrupt" in log.lower(), log
    assert isinstance(written["escalation"]["first_fired_at"], (int, float)), written


def test_r2_n2_escalation_missing_episode_loud_not_crash(tmp_path, monkeypatch, capsys):
    """N2 case 3: escalation with the qnight reason and a valid old timestamp
    but NO episode key -> esc['episode'] KeyError (NEW regression). HEAD
    self-healed by minting; POST must be loud corrupt + fail-safe rc=0.
    RED at R1-POST: KeyError. State read through the REAL _read_purge_state."""
    esc = {"reason": "qnight_defer_3_cycles", "first_fired_at": NOW - 100.0,
           "decision": None}
    state = {"qnight_defer_streak": 2, "remaining_history": [], "escalation": esc}
    (tmp_path / "purge_escalation_state.json").write_text(json.dumps(state), encoding="utf-8")
    rc, out, log, written = _m6_run(tmp_path, monkeypatch, capsys, None)
    assert rc == 0, out
    assert out["status"] == "deferred", out
    assert "corrupt" in log.lower(), log
    assert isinstance(written["escalation"].get("episode"), str), written


def test_r2_n3_none_history_no_phantom_growth(tmp_path, monkeypatch):
    """N3: history 4x5000, then a None observation (failed count), then 3
    cycles at 5000, in PRODUCER order (run_purge_job appends the current
    observation BEFORE evaluating, so history[-4] is the baseline 3 cycles
    back). At cycle 3 the baseline is the None entry; the growth rule read
    None as 0 and fired a phantom growth_over_3_cycles of 5000. A failed
    count is evidence of NEITHER shrink NOR growth: with no valid numeric
    baseline the growth rule must not fire. RED at R1-POST: fired at cycle 3."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    history = [{"at": float(i), "remaining": 5000} for i in range(4)]
    history.append({"at": 4.0, "remaining": None})
    state = {"remaining_history": history, "qnight_defer_streak": 0, "escalation": None}
    for i in range(3):
        # producer order: append the current cycle's count, THEN evaluate
        mod._append_remaining_history(state, 5000, 10.0 + i)
        out = mod._evaluate_purge_escalation(state, 5000, 10.0 + i)
        assert out.get("escalation") is None, (i, out, state)
    log = (tmp_path / "watcher.log").read_text(encoding="utf-8") if (tmp_path / "watcher.log").exists() else ""
    assert "PURGE-BACKLOG-ESCALATION" not in log, log


def test_r2_n3_real_growth_still_fires(tmp_path, monkeypatch):
    """N3 control (GREEN both): a REAL numeric growth over 3 cycles still
    fires -- the None fix must not blind the growth rule."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    history = [{"at": float(i), "remaining": 1000} for i in range(4)]
    state = {"remaining_history": history, "qnight_defer_streak": 0, "escalation": None}
    out = mod._evaluate_purge_escalation(state, 5000, 10.0)
    assert out.get("escalation") == "fired", out
    assert out.get("reason") == "growth_over_3_cycles", out


def _reaper_env(tmp_path, monkeypatch):
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "MAIN_DB", tmp_path / "librarian.db")
    monkeypatch.setattr(mod, "_WATCHER_EVENT_COUNTS", {"error": 0, "defer": 0, "info": 0}, raising=False)
    return mod


def _reaper_log_events(home):
    p = home / "watcher.log"
    if not p.exists():
        return []
    return [json.loads(ln) for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]


def test_r2_n4_reaper_connect_busy_is_defer(tmp_path, monkeypatch):
    """N4 control (GREEN both): WriterBusy at reaper connect is a ROUTINE
    defer. HEAD labels every line 'file_error' (pre-M9 taxonomy), POST labels
    it 'defer'; both are the SAME routine-defer behaviour, so the control
    accepts either name and only requires it is NOT the real-error category."""
    mod = _reaper_env(tmp_path, monkeypatch)
    from clm_lib import writer_admission as wa

    def busy(*a, **k):
        raise WriterBusy("routine busy")

    monkeypatch.setattr(wa, "connect_writer", busy)
    stats = mod._reaper_pass(tmp_path / "librarian.db")
    assert stats["blocked"] is True, stats
    events = _reaper_log_events(tmp_path)
    assert any(e.get("event") in ("defer", "file_error") and "reaper connect deferred" in e.get("detail", "")
               for e in events), events
    assert mod._WATCHER_EVENT_COUNTS["error"] == 0, mod._WATCHER_EVENT_COUNTS


def test_r2_n4_reaper_connect_file_not_found_is_error(tmp_path, monkeypatch):
    """N4: FileNotFoundError at reaper connect is a REAL error, not a routine
    defer. RED at R1-POST: the broad except tagged every connect failure
    event=defer, error counter stayed 0."""
    mod = _reaper_env(tmp_path, monkeypatch)
    from clm_lib import writer_admission as wa

    def gone(*a, **k):
        raise FileNotFoundError("database disappeared")

    monkeypatch.setattr(wa, "connect_writer", gone)
    stats = mod._reaper_pass(tmp_path / "librarian.db")
    assert stats["blocked"] is True, stats
    events = _reaper_log_events(tmp_path)
    assert any(e.get("event") == "error" and "database disappeared" in e.get("detail", "")
               for e in events), events
    assert mod._WATCHER_EVENT_COUNTS["error"] >= 1, mod._WATCHER_EVENT_COUNTS
    assert mod._WATCHER_EVENT_COUNTS["defer"] == 0, mod._WATCHER_EVENT_COUNTS


def test_r2_n4_reaper_operational_no_table_is_error(tmp_path, monkeypatch):
    """N4: OperationalError('no such table') in the reaper body is a REAL
    error (schema missing), not the busy_timeout defer the branch was named
    for. RED at R1-POST: event=defer."""
    mod = _reaper_env(tmp_path, monkeypatch)
    from clm_lib import writer_admission as wa
    db = tmp_path / "librarian.db"
    sqlite3.connect(str(db)).close()

    class _NoTable:
        def execute(self, *a, **k):
            raise sqlite3.OperationalError("no such table: input_requests")

        def rollback(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(wa, "connect_writer", lambda *a, **k: _NoTable())
    stats = mod._reaper_pass(db)
    assert stats["blocked"] is True, stats
    events = _reaper_log_events(tmp_path)
    assert any(e.get("event") == "error" and "no such table" in e.get("detail", "")
               for e in events), events
    assert mod._WATCHER_EVENT_COUNTS["defer"] == 0, mod._WATCHER_EVENT_COUNTS


def test_r2_n4_reaper_busy_timeout_still_defer(tmp_path, monkeypatch):
    """N4 control (GREEN both): the DESIGNED busy_timeout wedge
    (OperationalError 'database is locked') stays a routine defer. HEAD labels
    every line 'file_error' (pre-M9 taxonomy), POST labels it 'defer'; both are
    the SAME routine-defer behaviour, so the control accepts either name and
    only requires it is NOT the real-error category."""
    mod = _reaper_env(tmp_path, monkeypatch)
    from clm_lib import writer_admission as wa
    db = tmp_path / "librarian.db"
    sqlite3.connect(str(db)).close()

    class _Locked:
        def execute(self, sql, *a, **k):
            if sql.startswith("PRAGMA"):
                return self
            raise sqlite3.OperationalError("database is locked")

        def rollback(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(wa, "connect_writer", lambda *a, **k: _Locked())
    stats = mod._reaper_pass(db)
    assert stats["blocked"] is True, stats
    events = _reaper_log_events(tmp_path)
    assert any(e.get("event") in ("defer", "file_error") and "busy_timeout" in e.get("detail", "")
               for e in events), events
    assert mod._WATCHER_EVENT_COUNTS["error"] == 0, mod._WATCHER_EVENT_COUNTS


def test_r2_n4_reaper_connect_fencing_propagates(tmp_path, monkeypatch):
    """N4: FencingError at reaper connect must PROPAGATE as the fatal lease
    signal (the body branch already documents FencingError as fatal; the
    connect-side broad except swallowed it -- pre-existing HEAD, closed here
    in the narrow scope). RED at R1-POST: swallowed as defer."""
    mod = _reaper_env(tmp_path, monkeypatch)
    from clm_lib import writer_admission as wa

    def fenced(*a, **k):
        raise FencingError("lost identity")

    monkeypatch.setattr(wa, "connect_writer", fenced)
    with pytest.raises(FencingError):
        mod._reaper_pass(tmp_path / "librarian.db")
    assert mod._WATCHER_EVENT_COUNTS["defer"] == 0, mod._WATCHER_EVENT_COUNTS

# ---------------------------------------------------------------------------
# W2-R3 (verdict TOOLQ_FW_W2R3_BLIND_AUDIT_VERDICT_20261203.md SHA feff5f4f...):
#   N1 -- the runner brace scanner counted EVERY {/} including those INSIDE a
#         JSON string value, so a valid purge summary (indent=2) whose error
#         string carries an unbalanced brace (err_type_and_tail truncation)
#         was cut/swallowed -> ConvertFrom-Json fail -> done OK. The scanner
#         must be STRING-AWARE (JSON escapes) and a failed candidate block
#         must not swallow the next valid summary.
#   L1 -- reaper taxonomy substring busy/locked mislabels a schema error on a
#         table whose NAME contains busy/locked as a routine defer.
# ---------------------------------------------------------------------------


def test_r3_n1_brace_error_partial_pretty_is_partial(tmp_path):
    """R3-N1 probe 1 (BRACE_ERROR_PARTIAL, highest priority -- HEAD->POST
    regression): a partial purge summary indent=2 whose count_errors string
    contains an unbalanced '}' (real producer shape: err_type_and_tail keeps
    the message TAIL, which can end mid dict-repr). Must be PARTIAL.
    RED at R2-POST: the in-string '}' closed the block early, parse failed,
    done OK. HEAD's old regex matched status:partial -> PARTIAL."""
    payload = {"ok": False, "status": "partial", "job": "purge",
               "purge_remaining_count_stopped_early": "purge_budget_exhausted",
               "purge_remaining_count_errors": [
                   'reconcile_x: OperationalError: near "}": syntax error'],
               "purge_stats": {"errors": []}}
    lines = json.dumps(payload, indent=2).splitlines()
    result, log = _run_runner(tmp_path, _child_lines(lines, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "PARTIAL" in log, log
    assert "done OK" not in log, log


def test_r3_n1_brace_close_pretty_deferred_is_deferred(tmp_path):
    """R3-N1 probe 2: deferred summary indent=2 with note='close } brace'.
    The in-string '}' must not cut the block. RED at R2-POST: done OK."""
    payload = {"ok": True, "status": "deferred", "job": "purge",
               "purge_deferred_qnight_blocked": True, "qnight_defer_streak": 3,
               "note": "close } brace"}
    lines = json.dumps(payload, indent=2).splitlines()
    result, log = _run_runner(tmp_path, _child_lines(lines, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_r3_n1_brace_open_compact_deferred_is_deferred(tmp_path):
    """R3-N1 probe 3: deferred COMPACT summary with note='open { brace' plus
    trailing prose. The in-string '{' must not keep the block open and swallow
    the prose (parse fail). RED at R2-POST: done OK."""
    payload = {"ok": True, "status": "deferred", "job": "purge",
               "note": "open { brace"}
    lines = [json.dumps(payload), "trailing prose"]
    result, log = _run_runner(tmp_path, _child_lines(lines, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_r3_n1_prose_brace_start_then_deferred_is_deferred(tmp_path):
    """R3-N1 probe 4: a PROSE line that starts with '{' followed by the real
    deferred summary. The prose candidate fails to parse; the scanner must
    resume after the opening '{' and still find the next valid summary, not
    swallow it. RED at R2-POST: done OK."""
    lines = ["{ partial diagnostic", '{"ok":true,"status":"deferred","job":"purge"}']
    result, log = _run_runner(tmp_path, _child_lines(lines, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_r3_n1_balanced_brace_deferred_control(tmp_path):
    """R3-N1 POST-control (GREEN at R2-POST and R3-POST; RED at HEAD, whose
    pre-M1 regex never classified a pretty deferred summary): a deferred
    summary whose error string has a BALANCED brace pair 'gate {held}' --
    depth is unaffected, must stay DEFERRED. Pins that the string-aware fix
    does not over-correct the already-working balanced case."""
    payload = {"ok": True, "status": "deferred", "job": "purge",
               "stopped_early": "writer_busy",
               "purge_stats": {"stopped_early": "writer_busy",
                               "errors": ["folder deferred (writer busy): WriterBusy: gate {held}"]}}
    lines = json.dumps(payload, indent=2).splitlines()
    result, log = _run_runner(tmp_path, _child_lines(lines, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_r3_n1_escaped_quote_brace_deferred_control(tmp_path):
    """R3-N1 control: a string with an ESCAPED quote followed by a brace
    ('say \\"hi\\" } now') -- the scanner must honour JSON escapes so the
    escaped quote does not end the string early and the brace is still
    treated as in-string. DEFERRED expected."""
    payload = {"ok": True, "status": "deferred", "job": "purge",
               "note": 'say "hi" } now { open'}
    lines = json.dumps(payload, indent=2).splitlines()
    result, log = _run_runner(tmp_path, _child_lines(lines, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "DEFERRED" in log, log
    assert "done OK" not in log, log


def test_r3_l1_reaper_busy_table_name_is_error(tmp_path, monkeypatch):
    """R3-L1: OperationalError('no such table: busy_queue') -- the table NAME
    contains 'busy' but this is a SCHEMA error, not the busy_timeout wedge.
    Must be error, not defer. RED at R2-POST: substring 'busy' matched ->
    defer. (LOW: no producer table is named busy/locked, adversarial edge.)"""
    mod = _reaper_env(tmp_path, monkeypatch)
    from clm_lib import writer_admission as wa
    db = tmp_path / "librarian.db"
    sqlite3.connect(str(db)).close()

    class _BusyTable:
        def execute(self, sql, *a, **k):
            if sql.startswith("PRAGMA"):
                return self
            raise sqlite3.OperationalError("no such table: busy_queue")

        def rollback(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(wa, "connect_writer", lambda *a, **k: _BusyTable())
    stats = mod._reaper_pass(db)
    assert stats["blocked"] is True, stats
    events = _reaper_log_events(tmp_path)
    assert any(e.get("event") == "error" and "no such table" in e.get("detail", "")
               for e in events), events
    assert mod._WATCHER_EVENT_COUNTS["defer"] == 0, mod._WATCHER_EVENT_COUNTS