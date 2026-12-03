"""TOOLQ FOLDER-WATCHER FIX Wave 3 -- FW-M10..FW-M14 (RED-before / GREEN-after).

WHY each test exists (the mechanism it protects), per claim
TOOLQ_FW_FIX_CLAIM_PROMPT_CLAULTN_20261201.md section 3 (MEDIUM HIDDEN):

Job 1 (Inventory) and Job 2 (Processor) are DISABLED tasks (LastRun 11/30/1999).
Every test here drives the job entry points DIRECTLY -- nothing waits for the
scheduler. The monolith and the purge job stay live; their defer paths (154
busy-defers + 166 processing-defers absorbed, claim section 6) must not change.

FW-M10 -- the Job 1 / Job 2 finally blocks reset _JOB_TAG="monolith" BEFORE the
  summary is built and _finish_run stamps obj["job"]=_JOB_TAG, so last_run.json
  carried the wrong job label. Job 2 also wrote last_run.json twice (inner
  run_processor + wrapper). The fix resets the tag AFTER _finish_run (the purge
  ordering) and removes the inner double write.

FW-M11 -- the same finally ordering zeroed _PASS_ITEM_COUNT/_PASS_REJECTED_COUNT
  before the summary read them: a no-marker pass reported submitted=0/rejected=0
  even when it really submitted. The fix snapshots the counters before the
  finally resets them; the marker path (completed pass) is unchanged.

FW-M12 -- the FencingError/_LeaseLostError fatal paths of monolith/Job1/Job2
  printed + returned 1 WITHOUT _finish_run, leaving last_run.json describing the
  PREVIOUS run after a crash (the purge fatal path already calls it -- control).
  The fix records an honest fatal summary (ok=False, status="failed", the same
  error_name/error stdout carries) on all three paths. Exit stays 1, so the
  Wave-2 runner still classifies ERROR (never DEFERRED / done OK).

FW-M13 -- the Processor summary had no "status" key and ok = not failed, where
  failed never included failed_items: a run whose queue items failed reported
  ok=True / exit 0 / "done OK". The fix adds status (failed / partial / complete)
  and counts failed_items into ok and the exit code. A budget/claim cut with
  work still owed stays exit 0 (the Wave-2 M3 count-cut partial semantics).

FW-M14 -- two verdict paths read different conditions from the same result
  dict: the monolith never asked inventory_complete, Job 1 did. And the slice-2
  merge overwrote folder_failed/commit_failed with the retry slice's values
  while accumulating file_errors, erasing a first-slice folder failure.
  DESIGN DECISION (recorded, not guessed):
  (a) ONE shared condition core (_folder_verdict_truth) feeds both paths:
      failed = any(file_errors or folder_failed or commit_failed);
      partial = any(inventory_complete is False) or any(processing_complete
      is False). The monolith keeps the muse-confirmed C2 flip on top (cleanup
      defer is stats, never a downgrade; overrun is partial; exit keyed on
      failed only). Job 1 keeps its M7 pin (file errors -> partial + exit 1,
      marker suppressed). Same dict -> same ok/status on both paths.
  (b) A folder failure is DURABLE EVIDENCE about the pass: the slice-2 merge
      ORs folder_failed/commit_failed instead of overwriting them. The fix
      lives in watcher.py (_run_folder_slices_accumulating, the wrapper both
      call sites use) because watcher_scan.py is OUT of the Wave-3 write
      scope; the library merge itself is unchanged.
"""
from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from clm_lib import runlock, writer_admission
from clm_lib.writer_admission import FencingError
from test_folder_watcher_regressions import create_db, load_watcher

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


def _last_json(capsys):
    return json.loads(capsys.readouterr().out.splitlines()[-1])


def _last_run(home):
    return json.loads((home / "bin" / "last_run.json").read_text(encoding="utf-8"))


class _W3Lease:
    name = "folder_watcher"
    identity = (1234, 1)

    def __init__(self, tmp_path):
        self.lock_path = str(tmp_path / "fw.lock")

    def check_lease(self):
        return True

    def stop(self):
        pass


def _w3_env(tmp_path, monkeypatch):
    """Isolate every runtime path and drive the REAL lease/admission seams with
    stubs, exactly like the Wave-2 m7/m8 fixtures. _finish_run stays REAL so
    last_run.json is the measured artifact."""
    mod = load_watcher()
    monkeypatch.setattr(mod, "_HERE", tmp_path)
    monkeypatch.setattr(mod, "_WATCHER_LOG", tmp_path / "watcher.log")
    monkeypatch.setattr(mod, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(mod, "_SIDECAR_WRITE_FAILED", 0, raising=False)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "1")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_VISION_INGEST", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    db = tmp_path / "librarian.db"
    conn = create_db(db)
    ip.apply_schema(conn)
    conn.execute("INSERT OR IGNORE INTO zones(name, created_at) "
                 "VALUES('Z1','2026-01-01T00:00:00+00:00')")
    root = tmp_path / "docs"
    root.mkdir()
    conn.execute("INSERT INTO watched_folders VALUES(?,?,?,?,?,?,?,?)",
                 (str(root), str(db), "Z1", None, 1, None, "", None))
    conn.commit()
    conn.close()
    monkeypatch.setattr(mod, "MAIN_DB", db)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease",
                        lambda name: _W3Lease(tmp_path))
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(writer_admission, "connect_writer",
                        lambda *a, **k: sqlite3.connect(str(db)))
    return mod, db, root


def _finish_recorder(mod, monkeypatch):
    """Record every REAL _finish_run call: (summary, job tag at write time)."""
    calls = []
    real = mod._finish_run

    def rec(summary, target):
        calls.append((dict(summary), mod._JOB_TAG))
        return real(summary, target)

    monkeypatch.setattr(mod, "_finish_run", rec)
    return calls


# ---------------------------------------------------------------------------
# Runner harness (same shape as Wave-2): drive the REAL runner.ps1, fake child.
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


# ---------------------------------------------------------------------------
# FW-M10 -- last_run.json job label + exactly one write
# ---------------------------------------------------------------------------

def test_m10_job1_last_run_label_and_single_write(tmp_path, monkeypatch, capsys):
    """Job 1 direct run: last_run.json must say job=inventory and be written
    exactly once. RED at HEAD: the finally reset _JOB_TAG before _finish_run,
    so the sidecar said monolith."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    (root / "a.txt").write_text("valuable material alpha", encoding="utf-8")
    calls = _finish_recorder(mod, monkeypatch)
    rc = mod.run_inventory_job(_args(db=str(db), job="inventory"))
    out = _last_json(capsys)
    assert rc == 0, out
    assert out["job"] == "inventory"
    lr = _last_run(tmp_path)
    assert lr["job"] == "inventory", lr
    assert len(calls) == 1, calls
    assert calls[0][1] == "inventory", calls


def test_m10_job2_last_run_label_and_single_write(tmp_path, monkeypatch, capsys):
    """Job 2 direct run: last_run.json must say job=processor and be written
    exactly once. RED at HEAD: the inner run_processor wrote the counts dict
    first, then the wrapper wrote the summary under the reset monolith tag."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    (root / "a.txt").write_text("valuable material alpha", encoding="utf-8")
    assert mod.run_inventory_job(_args(db=str(db), job="inventory")) == 0
    _last_json(capsys)
    calls = _finish_recorder(mod, monkeypatch)
    rc = mod.run_processor_job(_args(db=str(db), job="processor"))
    out = _last_json(capsys)
    assert rc == 0, out
    assert out["job"] == "processor"
    lr = _last_run(tmp_path)
    assert lr["job"] == "processor", lr
    assert len(calls) == 1, calls
    assert calls[0][1] == "processor", calls
    assert "claimed" in lr and "processed" in lr, lr


def test_m10_job1_tag_reset_after_finish(tmp_path, monkeypatch, capsys):
    """Ordering pin (the purge pattern): the tag is still inventory while
    _finish_run stamps, and back to monolith after the job returns."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    (root / "a.txt").write_text("valuable material alpha", encoding="utf-8")
    seen = []
    real = mod._finish_run

    def rec(summary, target):
        seen.append(mod._JOB_TAG)
        return real(summary, target)

    monkeypatch.setattr(mod, "_finish_run", rec)
    assert mod.run_inventory_job(_args(db=str(db), job="inventory")) == 0
    _last_json(capsys)
    assert seen == ["inventory"], seen
    assert mod._JOB_TAG == "monolith", mod._JOB_TAG


# ---------------------------------------------------------------------------
# FW-M11 -- no-marker pass reports the real submitted/rejected counts
# ---------------------------------------------------------------------------

def test_m11_no_marker_counts_are_real(tmp_path, monkeypatch, capsys):
    """Job 1 with an INCOMPLETE inventory (no pass marker): submitted/rejected
    must report the real pass counters. RED at HEAD: the finally zeroed them
    before the summary read them, so a real 3-submit/1-reject pass said 0/0.
    The fake submit keeps the real counter semantics (non-duplicate counts,
    rejected counts too); the folder is marked incomplete so no marker lands."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    for name in ("a.txt", "b.txt", "c.txt"):
        (root / name).write_text("valuable material " + name, encoding="utf-8")
    states = {"a.txt": "queued", "b.txt": "rejected", "c.txt": "queued"}

    def fake_submit(folder_db, db_path, path, zone, subzone, project):
        name = Path(path).name
        state = states[name]
        # setattr mirrors the producer's global increment; pyright cannot see
        # module globals assigned inside functions (the Wave-2 raising=False
        # pattern), so the write goes through setattr like the fixtures do.
        monkeypatch.setattr(mod, "_PASS_ITEM_COUNT", mod._PASS_ITEM_COUNT + 1)
        if state == "rejected":
            monkeypatch.setattr(mod, "_PASS_REJECTED_COUNT", mod._PASS_REJECTED_COUNT + 1)
        return {"state": state, "job_id": name, "duplicate": False}

    monkeypatch.setattr(mod, "_process_contract_file", fake_submit)
    real_watch = mod.watch_folder

    def incomplete_watch(*a, **k):
        stats = real_watch(*a, **k)
        stats["inventory_complete"] = False
        return stats

    monkeypatch.setattr(mod, "watch_folder", incomplete_watch)
    rc = mod.run_inventory_job(_args(db=str(db), job="inventory"))
    out = _last_json(capsys)
    assert out["marker_written"] is False, out
    assert out["submitted"] == 3, out
    assert out["rejected"] == 1, out
    assert rc == 1, out  # incomplete inventory is partial -> Job 1 exits 1 (M7 pin)
    lr = _last_run(tmp_path)
    assert lr["submitted"] == 3 and lr["rejected"] == 1, lr


def test_m11_marker_path_unchanged(tmp_path, monkeypatch, capsys):
    """Control (GREEN both): a COMPLETED pass still reports the marker counts
    and writes the marker; the snapshot fix must not disturb the marker path."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    (root / "a.txt").write_text("valuable material alpha", encoding="utf-8")
    rc = mod.run_inventory_job(_args(db=str(db), job="inventory"))
    out = _last_json(capsys)
    assert rc == 0, out
    assert out["marker_written"] is True, out
    assert out["submitted"] == 1 and out["rejected"] == 0, out
    marker = json.loads((tmp_path / ("pass_%s.json" % out["pass_id"])).read_text(encoding="utf-8"))
    assert marker["item_count"] == 1 and marker["rejected_count"] == 0


# ---------------------------------------------------------------------------
# FW-M12 -- fatal paths record last_run.json (purge fatal is the control)
# ---------------------------------------------------------------------------

def _fatal_on_watch(mod, monkeypatch, exc):
    # The fatal must escape watch_folder AND the library dispatch (which
    # catches Exception into a folder_failed result). FencingError is a
    # RuntimeError, so stub the scan entry too -- the real mid-walk fatal
    # escapes via the between_folders lease check, outside dispatch's try.
    def boom(*a, **k):
        raise exc
    monkeypatch.setattr(mod, "watch_folder", boom)
    from clm_lib import watcher_scan
    monkeypatch.setattr(watcher_scan, "run_folder_slices", boom)


def test_m12_job1_fatal_updates_last_run(tmp_path, monkeypatch, capsys):
    """Job 1 fatal (FencingError mid-walk): last_run.json must describe THIS
    failed run (job=inventory, ok=False, status=failed, error_name). RED at
    HEAD: the fatal path printed + returned 1 without _finish_run, so the
    sidecar kept the previous run's summary."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    (root / "a.txt").write_text("valuable material alpha", encoding="utf-8")
    stale = {"ok": True, "status": "complete", "job": "inventory", "stale_marker": True}
    (tmp_path / "bin").mkdir(parents=True, exist_ok=True)
    (tmp_path / "bin" / "last_run.json").write_text(json.dumps(stale), encoding="utf-8")
    _fatal_on_watch(mod, monkeypatch, FencingError("identity lost mid-walk"))
    rc = mod.run_inventory_job(_args(db=str(db), job="inventory"))
    out = _last_json(capsys)
    assert rc == 1, out
    assert out["ok"] is False and out["error_name"] == "FencingError", out
    lr = _last_run(tmp_path)
    assert lr.get("stale_marker") is not True, lr
    assert lr["job"] == "inventory", lr
    assert lr["ok"] is False, lr
    assert lr["status"] == "failed", lr
    assert lr["error_name"] == "FencingError", lr
    assert "finished_at" in lr, lr


def test_m12_job2_fatal_updates_last_run(tmp_path, monkeypatch, capsys):
    """Job 2 fatal (_LeaseLostError inside run_processor): same contract.
    _LeaseLostError is a BaseException subclass; the job's fatal except catches
    it explicitly. RED at HEAD: no _finish_run on the fatal path."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    (root / "a.txt").write_text("valuable material alpha", encoding="utf-8")
    assert mod.run_inventory_job(_args(db=str(db), job="inventory")) == 0
    _last_json(capsys)
    before = _last_run(tmp_path)

    def boom(conn, db_path):
        raise mod._LeaseLostError("lease lost between processor batches")

    monkeypatch.setattr(mod, "run_processor", boom)
    rc = mod.run_processor_job(_args(db=str(db), job="processor"))
    out = _last_json(capsys)
    assert rc == 1, out
    assert out["ok"] is False and out["error_name"] == "_LeaseLostError", out
    lr = _last_run(tmp_path)
    assert lr["job"] == "processor", lr
    assert lr["ok"] is False and lr["status"] == "failed", lr
    assert lr["error_name"] == "_LeaseLostError", lr
    assert lr["finished_at"] >= before["finished_at"], lr


def test_m12_monolith_fatal_updates_last_run(tmp_path, monkeypatch, capsys):
    """Monolith fatal (FencingError mid-walk): last_run.json must describe the
    failed run (job=monolith). RED at HEAD: the fatal path skipped _finish_run.
    The lease/hold/schema seams are stubbed like the C2 _run_monolith driver;
    _finish_run stays REAL."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setattr(sys, "argv", ["clm_folder_watcher.py", "--db", str(db)])
    monkeypatch.setattr(mod, "_refresh_tool_surface_doc", lambda: None)
    monkeypatch.setattr(mod, "_reset_vision_strikes", lambda: None)
    monkeypatch.setattr(mod, "_maybe_test_wedge", lambda: None)
    monkeypatch.setattr(mod, "_scan_auto_zones",
                        lambda *a, **k: {"enabled": None, "zones": 0, "paths": 0, "details": []})
    import clm_lib.interactive_hold as gate
    monkeypatch.setattr(gate, "active", lambda: False)
    stale = {"ok": True, "status": "complete", "job": "monolith", "stale_marker": True}
    (tmp_path / "bin").mkdir(parents=True, exist_ok=True)
    (tmp_path / "bin" / "last_run.json").write_text(json.dumps(stale), encoding="utf-8")
    _fatal_on_watch(mod, monkeypatch, FencingError("identity lost mid-scan"))
    rc = mod.main()
    out = _last_json(capsys)
    assert rc == 1, out
    assert out["ok"] is False and out["error_name"] == "FencingError", out
    lr = _last_run(tmp_path)
    assert lr.get("stale_marker") is not True, lr
    assert lr["job"] == "monolith", lr
    assert lr["ok"] is False and lr["status"] == "failed", lr
    assert lr["error_name"] == "FencingError", lr


def test_m12_fatal_summary_runner_classifies_error(tmp_path):
    """Runner cross-check (GREEN both, Wave-2 taxonomy): the fatal summary
    shape on exit 1 is ERROR -- never DEFERRED / done OK. The runner is
    unchanged in Wave 3; this pins the compatibility the M12 fix must keep."""
    payload = {"ok": False, "status": "failed", "job": "inventory",
               "error_name": "FencingError", "error": "identity lost mid-walk"}
    result, log = _run_runner(tmp_path, _child_prints(payload, 1))
    assert result.returncode == 1, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "DEFERRED" not in log and "done OK" not in log, log


# ---------------------------------------------------------------------------
# FW-M13 -- Processor status + failed_items into ok/exit
# ---------------------------------------------------------------------------

def _fake_proc(mod, monkeypatch, **counts):
    base = {"batches": 1, "claimed": 0, "done": 0, "failed": 0, "other": 0,
            "collapse": [], "reaper": []}
    base.update(counts)

    def fake(conn, db_path):
        return dict(base)

    monkeypatch.setattr(mod, "run_processor", fake)
    return base


def test_m13_failed_items_fail_the_run(tmp_path, monkeypatch, capsys):
    """Processor with failed_items>0: ok=False, status=failed, exit 1, and the
    sidecar agrees. RED at HEAD: no status key, ok = not failed (failed never
    included failed_items) -> ok=True / exit 0 / done OK."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    _fake_proc(mod, monkeypatch, claimed=2, done=1, failed=1)
    rc = mod.run_processor_job(_args(db=str(db), job="processor"))
    out = _last_json(capsys)
    assert out["failed_items"] == 1, out
    assert out["ok"] is False, out
    assert out["status"] == "failed", out
    assert rc == 1, out
    lr = _last_run(tmp_path)
    assert lr["ok"] is False and lr["status"] == "failed", lr


def test_m13_clean_run_complete(tmp_path, monkeypatch, capsys):
    """Control: a clean processor run stays ok=True / exit 0 and reports
    status=complete (the status key itself is new at POST)."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    _fake_proc(mod, monkeypatch, claimed=1, done=1)
    rc = mod.run_processor_job(_args(db=str(db), job="processor"))
    out = _last_json(capsys)
    assert out["ok"] is True, out
    assert out["status"] == "complete", out
    assert rc == 0, out


def test_m13_budget_cut_partial_exit0(tmp_path, monkeypatch, capsys):
    """A run-budget cut with work still owed is PARTIAL: ok=False, exit 1 --
    the same not-ok contract Job 1 uses (an unfinished cycle is not a success;
    the queue resumes next cycle). RED at HEAD: no status key, ok=True/exit 0.
    (Name kept from the first draft; the pinned contract is partial-not-ok.)"""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    _fake_proc(mod, monkeypatch, claimed=1, done=1)
    monkeypatch.setattr(mod, "_budget_exhausted", lambda: True)
    rc = mod.run_processor_job(_args(db=str(db), job="processor"))
    out = _last_json(capsys)
    assert out["ok"] is False, out
    assert out["status"] == "partial", out
    assert out["budget_exhausted"] is True, out
    assert rc == 1, out


def test_m13_runner_failed_summary_is_error(tmp_path):
    """Runner cross-check (GREEN both): the new failed processor summary on
    exit 1 classifies ERROR under the Wave-2 taxonomy."""
    payload = {"ok": False, "status": "failed", "job": "processor",
               "failed_items": 1, "claimed": 2, "processed": 1}
    result, log = _run_runner(tmp_path, _child_prints(payload, 1))
    assert result.returncode == 1, (result.stdout, result.stderr, log)
    assert "ERROR" in log, log
    assert "done OK" not in log and "DEFERRED" not in log, log


def test_m13_runner_partial_summary_is_partial(tmp_path):
    """Runner cross-check: the new partial processor summary on exit 0
    classifies PARTIAL (status string), never done OK. GREEN both (the Wave-2
    runner already knows status=partial); pins the M13 summary shape fits it."""
    payload = {"ok": False, "status": "partial", "job": "processor",
               "failed_items": 0, "budget_exhausted": True}
    result, log = _run_runner(tmp_path, _child_prints(payload, 0))
    assert result.returncode == 0, (result.stdout, result.stderr, log)
    assert "PARTIAL" in log, log
    assert "done OK" not in log, log


# ---------------------------------------------------------------------------
# FW-M14 -- one verdict condition core for both paths + durable slice flags
# ---------------------------------------------------------------------------

def _run_monolith_results(monkeypatch, tmp_path, results, *, elapsed=10.0, run_max=300.0):
    """Drive main() to its summary with the scan stubbed to return `results`
    (the C2 _run_monolith pattern). Returns (exit_code, summary)."""
    w = load_watcher()
    db = tmp_path / "main.db"
    conn = create_db(db)
    conn.close()
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", str(run_max))
    monkeypatch.setattr(sys, "argv", ["clm_folder_watcher.py", "--db", str(db)])
    monkeypatch.setattr(w, "RUN_MAX_SEC", run_max)
    monkeypatch.setattr(w, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(runlock, "acquire_singleton_lock_with_lease",
                        lambda name: _W3Lease(tmp_path))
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
    clock = iter([1000.0, 1000.0, 1000.0, 1000.0 + elapsed, 1000.0 + elapsed])
    monkeypatch.setattr(w.time, "monotonic", lambda: next(clock, 1000.0 + elapsed))
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = w.main()
    out = buf.getvalue()
    summary = json.loads(out[out.index("{"):])
    return code, summary


def _run_job1_results(monkeypatch, tmp_path, results):
    """Drive run_inventory_job with the scan stubbed to return `results`.
    Returns (exit_code, summary)."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)
    from clm_lib import watcher_scan
    monkeypatch.setattr(watcher_scan, "run_folder_slices", lambda *a, **k: results)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = mod.run_inventory_job(_args(db=str(db), job="inventory"))
    out = buf.getvalue()
    summary = json.loads(out[out.index("{"):])
    return code, summary


def _row(**extra):
    base = {"path": "r", "zone": "Z1", "inserted": 1, "deleted": 0,
            "ttl_purged": 0, "errors": []}
    base.update(extra)
    return base


@pytest.mark.parametrize("row", [
    _row(inventory_complete=False, processing_complete=True),
    _row(inventory_complete=True, processing_complete=False),
    _row(inventory_complete=False, processing_complete=False),
    _row(inventory_complete=True, processing_complete=True),
    _row(inventory_complete=False, processing_complete=False, file_errors=1, folder_failed=True),
    _row(inventory_complete=True, processing_complete=True, folder_failed=True),
    _row(inventory_complete=True, processing_complete=True, commit_failed=True),
])
def test_m14_same_dict_same_verdict(monkeypatch, tmp_path, row):
    """The claim's core test: the SAME result dict must give the monolith and
    Job 1 the same ok/status. RED at HEAD: the monolith never asked
    inventory_complete (row 1: complete vs partial) and never downgraded ok on
    file_errors alone (row 5: ok True vs False). row 4 pairs file_errors with
    folder_failed: the file_errors-only dict is the ONE shape where two frozen
    pins (C2 vs M7) collide and is pinned separately by the documented-divergence
    test below, so it is deliberately absent from this same-verdict matrix."""
    (tmp_path / "m").mkdir()
    (tmp_path / "j").mkdir()
    mcode, ms = _run_monolith_results(monkeypatch, tmp_path / "m", [dict(row)])
    jcode, js = _run_job1_results(monkeypatch, tmp_path / "j", [dict(row)])
    assert ms["ok"] == js["ok"], (ms, js)
    assert ms["status"] == js["status"], (ms, js)


def test_m14_file_errors_only_documented_divergence(monkeypatch, tmp_path):
    """DESIGN DECISION (recorded, claim M14 'intent undetermined'): the ONE
    dict where two FROZEN pins collide -- file_errors>0 with BOTH completion
    flags True. The C2 pin (test_summary_file_errors_fail_both_and_exit_1 /
    test_flip_failed_beats_everything, muse-confirmed) freezes the monolith at
    status=failed/exit 1; the Wave-2 M7 pin (test_m7_job1_abort_suppresses_marker)
    freezes Job 1 at status=partial. Both pins are frozen mechanisms, so the
    unification keeps ok=False on BOTH paths (the shared core reads the same
    file_errors flag) and records the residual status divergence here instead
    of guessing one intent away. The divergence holds for EVERY file_errors-only
    dict regardless of completion flags, so the same-verdict matrix carries no
    file_errors-only row (row4 pairs file_errors with folder_failed, where both
    frozen paths agree on failed). ok=False and exit 1 agree on both paths --
    the Wave-2 runner taxonomy keys on those, not on the status label."""
    (tmp_path / "m").mkdir()
    (tmp_path / "j").mkdir()
    row = _row(inventory_complete=True, processing_complete=True, file_errors=1)
    mcode, ms = _run_monolith_results(monkeypatch, tmp_path / "m", [dict(row)])
    jcode, js = _run_job1_results(monkeypatch, tmp_path / "j", [dict(row)])
    assert ms["ok"] is False and js["ok"] is False, (ms, js)
    assert ms["status"] == "failed", ms   # C2 frozen pin
    assert js["status"] == "partial", js  # M7 frozen pin
    assert mcode == 1 and jcode == 1, (mcode, jcode)


def test_m14_monolith_asks_inventory_complete(monkeypatch, tmp_path):
    """Focused RED: an incomplete inventory with complete processing is PARTIAL
    on the monolith too (it used to say complete/ok=True)."""
    code, s = _run_monolith_results(
        monkeypatch, tmp_path,
        [_row(inventory_complete=False, processing_complete=True)])
    assert s["ok"] is False, s
    assert s["status"] == "partial", s
    assert code == 0, s  # exit keyed on failed only (C2 pin, unchanged)


def test_m14_cleanup_defer_still_not_a_downgrade(monkeypatch, tmp_path):
    """C2 flip control (GREEN both): cleanup-defer is stats, never a downgrade;
    the unification must keep the muse-confirmed B2 semantics."""
    code, s = _run_monolith_results(
        monkeypatch, tmp_path,
        [_row(inventory_complete=True, processing_complete=True, cleanup_deferred_dirs=9)])
    assert s["ok"] is True and s["status"] == "complete", s
    assert s["cleanup_deferred_total"] == 9, s
    assert code == 0, s


def test_m14_slice2_merge_keeps_folder_failed():
    """Slice-2 merge: a first-slice folder failure is durable evidence about
    the pass; the retry slice's clean result must NOT erase it. RED at HEAD:
    the merge overwrote folder_failed/commit_failed with the retry values
    (the live 01/12 partial blocks all showed folderFailedTrue=0). The fix is
    the watcher-side accumulating wrapper (watcher_scan.py is out of scope)."""
    w = load_watcher()
    from clm_lib import watcher_scan

    def process(row, deadline, pending):
        if pending is None:
            return {"inserted": 0, "folder_failed": True, "commit_failed": True,
                    "processing_complete": False, "errors": ["first slice failed"],
                    "_remaining_paths": ["later"]}
        return {"inserted": 1, "folder_failed": False, "commit_failed": False,
                "processing_complete": True, "errors": []}

    rows = [("p", "db", "Z1", None, 1, None, "t", None)]
    raw = watcher_scan.run_folder_slices(rows, process, lambda: 100.0, lambda: 0.0)[0]
    assert raw["folder_failed"] is False  # library merge unchanged (out of scope)
    wrapped = w._run_folder_slices_accumulating(rows, process, lambda: 100.0, lambda: 0.0)[0]
    assert wrapped["folder_failed"] is True, wrapped
    assert wrapped["commit_failed"] is True, wrapped
    assert wrapped["inserted"] == 1, wrapped
    assert wrapped["errors"] == ["first slice failed"], wrapped
    assert wrapped["processing_complete"] is False, wrapped


def test_m14_slice2_merge_clean_stays_clean():
    """Control (GREEN both): two clean slices stay clean; the OR must not
    invent a failure, and counters still accumulate."""
    w = load_watcher()

    def process(row, deadline, pending):
        if pending is None:
            return {"inserted": 1, "processing_complete": False, "errors": [],
                    "_remaining_paths": ["later"]}
        return {"inserted": 1, "processing_complete": True, "errors": []}

    rows = [("p", "db", "Z1", None, 1, None, "t", None)]
    wrapped = w._run_folder_slices_accumulating(rows, process, lambda: 100.0, lambda: 0.0)[0]
    assert not wrapped.get("folder_failed"), wrapped
    assert not wrapped.get("commit_failed"), wrapped
    assert wrapped["inserted"] == 2, wrapped
    assert wrapped["processing_complete"] is True, wrapped


def test_m14_job1_uses_accumulating_slices(tmp_path, monkeypatch, capsys):
    """Integration: Job 1's walk goes through the accumulating wrapper, so a
    first-slice folder failure survives a clean retry and the verdict is
    failed (exit 1), not the erased complete/ok the HEAD merge produced.
    watch_folder is stubbed to the two-slice producer; the REAL library merge
    runs inside the job, then the wrapper ORs the durable flags back."""
    mod, db, root = _w3_env(tmp_path, monkeypatch)

    def two_slice_watch(conn, row, dry_run, **k):
        if k.get("resume_paths") is None:
            return {"path": row[0], "zone": row[2], "inserted": 0,
                    "folder_failed": True, "processing_complete": False,
                    "inventory_complete": False, "errors": ["first slice failed"],
                    "_remaining_paths": ["later"]}
        return {"path": row[0], "zone": row[2], "inserted": 1,
                "folder_failed": False, "processing_complete": True,
                "inventory_complete": True, "errors": []}

    monkeypatch.setattr(mod, "watch_folder", two_slice_watch)
    rc = mod.run_inventory_job(_args(db=str(db), job="inventory"))
    out = _last_json(capsys)
    assert rc == 1, out
    assert out["ok"] is False, out
    assert out["status"] == "failed", out
    assert out["details"][0]["folder_failed"] is True, out