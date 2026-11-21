# pyright: reportAttributeAccessIssue=false, reportOptionalMemberAccess=false, reportArgumentType=false, reportGeneralTypeIssues=false
"""B25b adopted hunks: one test per behaviour, fake processes + fake clocks only.

Each test pins ONE adopted hunk and the failure it closes (the WHY):
- common: unknown tasklist never authorizes a flag steal; a claim carries an
  owner_token so only the owning instance re-enters/cleans (PID equality was not
  proof -- a reused PID read as self); the cap clock counts from SPAWN.
- runner: the producer's retry kind wins over the reason text (#44); inherited
  phase results are tagged carried_from_pass so a two-day-old failure cannot
  read as this pass's outcome.
- resident: failure diagnostics come from the parsed summary (a raw tail only
  ever shows the end of the unbounded results blob); a hard-killed QSleep
  session's borrowed pause is reclaimed.
- qwake: an inspection failure is not evidence of exit; teardown never kills an
  unknown image on the port; the pause file is published without clobbering a
  user pause.
- loop_orchestrator: a transport fault must not be relabelled by check_stop's
  DATA thresholds (a proxy timeout at max_versions quarantined a good group).

No real runner/resident/service/port: subprocess.run is monkeypatched, clocks
are monkeypatched, all paths under tmp_path. conftest guards stay on.
"""
import importlib.util
import json
import os
import subprocess
import sys
import time
import types
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
for _rel in ("bin", "qsleep/bin", "qsleep/controller", "qsleep/ledger", "tests"):
    if str(REPO / _rel) not in sys.path:
        sys.path.insert(0, str(REPO / _rel))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, REPO / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


# qsleep/bin modules import each other by bare name; load common first so the
# ledger path is on sys.path, then the rest. _qbackend_shim is a real path shim
# (it only inserts bin/ and re-exports backend_guard), so it loads for real;
# only mode_manager is faked. The runner is registered under its bare name so
# the resident's `from clm_qnight_runner import _run_capture_tree` reuses it.
common = _load("_b25b_common", "qsleep/bin/clm_qnight_common.py")
runner = _load("clm_qnight_runner", "qsleep/bin/clm_qnight_runner.py")


def _load_resident():
    fake_mode = types.ModuleType("mode_manager")
    fake_mode.job_running_snapshot = lambda: False
    fake_mode.set_mode = lambda *a, **k: {"ok": True, "mode": "low"}
    saved = sys.modules.get("mode_manager")
    sys.modules["mode_manager"] = fake_mode
    try:
        return _load("_b25b_resident", "qsleep/bin/clm_qnight_resident.py")
    finally:
        if saved is None:
            sys.modules.pop("mode_manager", None)
        else:
            sys.modules["mode_manager"] = saved


resident = _load_resident()
qwake = _load("_b25b_qwake", "qsleep/controller/qwake.py")
orch = _load("_b25b_orch", "qsleep/controller/loop_orchestrator.py")


class _Completed:
    def __init__(self, returncode=0, stdout=""):
        self.returncode = returncode
        self.stdout = stdout


# -- common._proc_alive: unknown is alive -----------------------------------

def test_proc_alive_tasklist_failure_means_alive(monkeypatch):
    def boom(*a, **k):
        raise OSError("tasklist unavailable")
    monkeypatch.setattr(subprocess, "run", boom)
    assert common._proc_alive(12345) is True


def test_proc_alive_nonzero_rc_means_alive(monkeypatch):
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **k: _Completed(returncode=1, stdout=""))
    assert common._proc_alive(12345) is True


def test_proc_alive_exact_csv_match(monkeypatch):
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **k: _Completed(returncode=0, stdout='"Image","12345"\r\n'))
    assert common._proc_alive(12345) is True
    assert common._proc_alive(1234) is False  # 1234 in "12345" is a superstring


# -- common QNightJob claim: owner_token proves self-ownership --------------

def _job(tmp_path, name="p1"):
    ledger = tmp_path / "ledger"
    queue = tmp_path / "queue"
    ledger.mkdir(parents=True, exist_ok=True)
    return common.QNightJob(name, db=str(tmp_path / "x.db"),
                            ledger=ledger, queue=queue)


def _flag(job, pid, token, created):
    job.flag.write_text(json.dumps(
        {"pid": pid, "job": job.job, "create_time": created,
         "owner_token": token, "started": created}), encoding="utf-8")


def _run_empty(job):
    """Drive run_clusters() through the claim/reentry gate with no cluster work.

    track_processed=False keeps the processed-set query out of it; an empty
    cluster list means the body never runs, so what is measured is exactly the
    claim gate and the cap-clock assignment.
    """
    return job.run_clusters([], lambda *a, **k: None, track_processed=False)


def test_reentry_when_self_owns_flag(tmp_path, monkeypatch):
    # Drives the PRODUCTION _reentry(): re-entering run_clusters on the same job
    # instance must not make the process yield to itself. Asserting a copy of the
    # predicate in the test body (the first version of this test) pinned nothing --
    # it passed with the owner_token check deleted from the source.
    monkeypatch.setattr(common, "_proc_alive", lambda pid: True)
    monkeypatch.setattr(common, "process_create_time", lambda pid: 1000.0)
    job = _job(tmp_path)
    job._flag_token = "tok-self"
    _flag(job, os.getpid(), "tok-self", 1000.0)
    _run_empty(job)
    assert getattr(job, "_yielded", False) is False


def test_reentry_refuses_a_foreign_token_in_the_same_pid(tmp_path, monkeypatch):
    # The contention this guard exists for: a SECOND QNightJob in the SAME pid mints
    # another uuid, so pid equality alone must not grant reentry.
    monkeypatch.setattr(common, "_proc_alive", lambda pid: True)
    monkeypatch.setattr(common, "process_create_time", lambda pid: 1000.0)
    job = _job(tmp_path)
    job._flag_token = "tok-mine"
    _flag(job, os.getpid(), "tok-other", 1000.0)
    with pytest.raises(common.QNightYielded):
        _run_empty(job)
    assert job._yielded is True
    assert json.loads(job.flag.read_bytes())["owner_token"] == "tok-other"


def test_cleanup_refuses_foreign_token(tmp_path, monkeypatch):
    monkeypatch.setattr(common, "_proc_alive", lambda pid: True)
    job = _job(tmp_path)
    job._flag_token = "tok-mine"
    _flag(job, os.getpid(), "tok-other", 1000.0)
    job.cleanup(release_after=False)
    assert job.flag.exists()  # a foreign claim is never unlinked


def test_cleanup_removes_own_claim(tmp_path, monkeypatch):
    monkeypatch.setattr(common, "_proc_alive", lambda pid: True)
    job = _job(tmp_path)
    job._flag_token = "tok-mine"
    _flag(job, os.getpid(), "tok-mine", 1000.0)
    job.cleanup(release_after=False)
    assert not job.flag.exists()
    assert job._flag_token is None


# -- common: the cap clock counts from SPAWN (Fix-MQ) ------------------------

def test_spawned_at_from_env_marks_cap_clock(tmp_path, monkeypatch):
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "600")
    monkeypatch.setenv("QNIGHT_PHASE_SPAWNED_AT", repr(500.0))
    monkeypatch.setattr(common.time, "time", lambda: 1000.0)
    job = _job(tmp_path)
    assert job._spawned_at == 500.0


def test_spawned_at_ignored_without_max_sec(tmp_path, monkeypatch):
    monkeypatch.delenv("QNIGHT_PHASE_MAX_SEC", raising=False)
    monkeypatch.setenv("QNIGHT_PHASE_SPAWNED_AT", repr(500.0))
    job = _job(tmp_path)
    assert job._spawned_at is None


def test_cap_started_uses_spawn_not_loop_start(tmp_path, monkeypatch):
    # Drives the PRODUCTION assignment in run_clusters(). The first version of this
    # test recomputed min(1000.0, job._spawned_at) in the test body and asserted its
    # OWN arithmetic, so it stayed green with the source pinned to the loop start.
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "600")
    monkeypatch.setenv("QNIGHT_PHASE_SPAWNED_AT", repr(500.0))
    monkeypatch.setattr(common, "_proc_alive", lambda pid: True)
    monkeypatch.setattr(common, "process_create_time", lambda pid: 1000.0)
    monkeypatch.setattr(common.time, "time", lambda: 1000.0)
    monkeypatch.setattr(common.time, "monotonic", lambda: 2000.0)
    job = _job(tmp_path)
    assert job._spawned_at == 500.0
    _run_empty(job)
    # 500s of pre-loop work is charged, using a local monotonic origin.
    assert job._cap_started == 1500.0


def test_cap_started_is_the_loop_start_without_a_spawn_mark(tmp_path, monkeypatch):
    monkeypatch.delenv("QNIGHT_PHASE_SPAWNED_AT", raising=False)
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "600")
    monkeypatch.setattr(common, "_proc_alive", lambda pid: True)
    monkeypatch.setattr(common, "process_create_time", lambda pid: 1000.0)
    job = _job(tmp_path)
    assert job._spawned_at is None
    monkeypatch.setattr(common.time, "monotonic", lambda: 2000.0)
    _run_empty(job)
    assert job._cap_started == 2000.0


# -- runner: producer retry kind wins over reason text (#44) -----------------

def test_retry_kind_producer_verdict_wins():
    # text smells 'invalid', the producer says recoverable -> recoverable
    assert runner._retry_kind("json_corrupt: unexpected token", "recoverable") == "recoverable"
    # producer silent -> the text decides
    assert runner._retry_kind("json_corrupt: unexpected token", None) == "invalid"
    # producer said something unknown -> fall back to the text
    assert runner._retry_kind("json_corrupt: x", "bogus") == "invalid"


def test_defer_group_records_the_producer_kind(tmp_path, monkeypatch):
    monkeypatch.setattr(runner.time, "time", lambda: 1000.0)
    path = tmp_path / "failed.jsonl"
    runner._defer_group(path, [1, 2], "http 500 boom", kind="recoverable")
    rec = json.loads(path.read_text(encoding="utf-8").splitlines()[-1])
    assert rec["kind"] == "recoverable"


def test_carry_results_tags_inherited_entries():
    previous = {"updated_at": 1234.5,
                "results": {"p1": {"ok": True}, "p2": {"ok": False}}}
    carried = runner._carry_results(previous)
    assert carried["p1"]["carried_from_pass"] == 1234.5
    assert carried["p1"]["ok"] is True
    assert carried["p2"]["carried_from_pass"] == 1234.5

def test_carry_results_empty_when_nothing_prior():
    assert runner._carry_results({}) == {}
    assert runner._carry_results({"results": "not-a-dict"}) == {}


def test_last_result_splits_carried_phases_out_of_this_pass(tmp_path, monkeypatch):
    # The CONSUMER of the carry tag. _carry_results() tagging an inherited entry only
    # helps if _write_state() then keeps it out of last_result.results; nothing pinned
    # that split, so a mutant that reported every carried phase as this pass's own
    # outcome survived -- which is the exact 2026-09-21 p2_dedup defect the hunk fixed.
    # _read_pipeline_config is stubbed because _write_state resolves model provenance
    # over :8088; this test is about the split, and must reach no live service.
    state = tmp_path / "qnight_state.json"
    state.write_text(json.dumps({
        "run_id": "run-x",
        "results": {"p1_enrich": {"ok": True},
                    "p2_dedup": {"ok": False, "carried_from_pass": 1111.0}},
    }), encoding="utf-8")
    monkeypatch.setattr(runner, "STATE", state)
    monkeypatch.setattr(runner, "_read_pipeline_config",
                        lambda target, persist_migration=False: {"backend": "stub"})
    runner._write_state({"finished": True, "current": "p5", "run_id": "run-x"})
    last = json.loads(state.read_text(encoding="utf-8"))["last_result"]
    assert "p2_dedup" not in last["results"]      # inherited, not this pass
    assert "p1_enrich" in last["results"]         # really ran here
    assert last["carried_phases"] == ["p2_dedup"]  # dropped, but still auditable
    state = tmp_path / "qnight_state.json"
    state.write_text(json.dumps({
        "run_id": "run-x",
        "results": {"p1_enrich": {"ok": True},
                    "p2_dedup": {"ok": False, "carried_from_pass": 1111.0}},
    }), encoding="utf-8")
    monkeypatch.setattr(runner, "STATE", state)
    runner._write_state({"finished": True, "current": "p5", "run_id": "run-x"})
    last = json.loads(state.read_text(encoding="utf-8"))["last_result"]
    assert "p2_dedup" not in last["results"]      # inherited, not this pass
    assert "p1_enrich" in last["results"]         # really ran here
    assert last["carried_phases"] == ["p2_dedup"]  # dropped, but still auditable
    assert runner._carry_results({"results": "not-a-dict"}) == {}


# -- resident: bounded failure diagnostics -----------------------------------

def test_pass_summary_parses_last_line_only():
    out = 'noise\n{"ok": false, "failed_phases": [{"phase": "p2_dedup"}]}'
    summary = resident._pass_summary(out)
    assert summary["failed_phases"][0]["phase"] == "p2_dedup"
    assert resident._pass_summary("") == {}
    assert resident._pass_summary("not json") == {}


def test_summary_diagnostics_names_the_failed_phase():
    summary = {"failed_phases": [{"phase": "p2_dedup"}],
               "done": ["p1_metadata", "p3"]}
    diag = resident._summary_diagnostics(summary)
    assert "failed_phases=p2_dedup" in diag
    assert "done=2" in diag


def test_summary_diagnostics_empty_summary_falls_back():
    assert resident._summary_diagnostics({}) == ""
    assert resident._summary_diagnostics({"ok": True}) == "no_failure_fields"


def test_run_post_dedup_returns_bool(tmp_path, monkeypatch):
    logs = []
    monkeypatch.setattr(resident, "_log", logs.append)
    # check=True turns a nonzero dedup rc into CalledProcessError -> False
    def run_fails(*a, **k):
        raise subprocess.CalledProcessError(1, a[0] if a else "dedup")
    monkeypatch.setattr(subprocess, "run", run_fails)
    assert resident._run_post_dedup() is False
    assert len(logs) == 1 and logs[0].startswith("post-dedup err")

    # dedup ok but the apply_all POST fails -> False (an exception is not success)
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: _Completed(returncode=0))
    import _http_deadline as hd

    def boom(*a, **k):
        raise OSError("no service")
    monkeypatch.setattr(hd, "urlopen_deadline", boom)
    assert resident._run_post_dedup() is False
    assert len(logs) == 2 and all(line.startswith("post-dedup err") for line in logs)


def test_run_post_dedup_keeps_stderr_tail(monkeypatch):
    # Fix 4: dedup stderr survives as a bounded tail on the error line.
    logs = []
    monkeypatch.setattr(resident, "_log", logs.append)
    import re as _re
    traceback_tail = "Traceback (most recent call last):\n  File \"clm_qtask_dedup.py\", line 683, in build_clusters\nRuntimeError: boom-test\n"

    def run_writes(cmd, **kwargs):
        kwargs["stderr"].write(traceback_tail.encode("utf-8"))
        raise subprocess.CalledProcessError(1, cmd)
    monkeypatch.setattr(subprocess, "run", run_writes)
    assert resident._run_post_dedup() is False
    assert len(logs) == 1
    line = logs[0]
    assert "RuntimeError: boom-test" in line
    assert "dedup_stderr_truncated=False" in line
    assert "rc=1" in line
    m = _re.search(r"dedup_stderr_bytes=(\d+)", line)
    assert m and int(m.group(1)) == len(traceback_tail.encode("utf-8"))


def test_run_post_dedup_bounds_long_stderr(monkeypatch):
    # Fix 4 bound: 100 KiB of stderr -> only the last 2048 bytes kept, flagged.
    logs = []
    monkeypatch.setattr(resident, "_log", logs.append)

    def run_writes(cmd, **kwargs):
        kwargs["stderr"].write(b"x" * (100 * 1024 - 25) + b"\nRuntimeError: boom-test\n")
        raise subprocess.CalledProcessError(1, cmd)
    monkeypatch.setattr(subprocess, "run", run_writes)
    assert resident._run_post_dedup() is False
    assert len(logs) == 1
    line = logs[0]
    assert "dedup_stderr_truncated=True" in line
    assert "dedup_stderr_bytes=102400" in line
    assert "RuntimeError: boom-test" in line


def test_run_post_dedup_survives_timeout_with_partial_tail(monkeypatch):
    # Fix 4 finally: a TimeoutExpired still leaves the partial tail readable.
    logs = []
    monkeypatch.setattr(resident, "_log", logs.append)

    def run_times_out(cmd, **kwargs):
        kwargs["stderr"].write(b"partial words before timeout\n")
        raise subprocess.TimeoutExpired(cmd, 1800)
    monkeypatch.setattr(subprocess, "run", run_times_out)
    assert resident._run_post_dedup() is False
    assert len(logs) == 1
    assert "partial words before timeout" in logs[0]
    assert "TimeoutExpired" in logs[0]


def test_resident_start_lines_anchor_pid_and_date(monkeypatch, tmp_path):
    # Fix 1d/1d-once: both start paths log pid + full date stamp + mode token,
    # so an error line's pid= can be attributed from the log alone.
    logs = []
    monkeypatch.setattr(resident, "_log", logs.append)
    monkeypatch.setattr(resident, "LED", tmp_path)
    monkeypatch.setattr(resident, "LOCK", tmp_path / "qnight_resident.lock")
    monkeypatch.setattr(resident, "PAUSE", tmp_path / "qnight_pause.json")
    monkeypatch.setattr(resident, "SESSION_PAUSE", tmp_path / "qnight_session_pause.json")
    monkeypatch.setattr(resident, "QSLOCK", tmp_path / "qsleep.lock")
    monkeypatch.setattr(resident, "STATE", tmp_path / "qnight_state.json")
    monkeypatch.setattr(resident, "DB", str(tmp_path / "librarian.db"))
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "has_work", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 0)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: False)
    monkeypatch.setattr(resident, "singleton", lambda: True)

    # --once arm: the branch returns the cycle result, so the stub must answer, not raise.
    monkeypatch.setattr(resident, "_cycle_with_backoff", lambda: "idle")
    monkeypatch.setattr(sys, "argv", ["clm_qnight_resident.py", "--once"])
    assert resident.main() == 0
    assert len(logs) == 1
    line = logs[0]
    assert "qnight resident start pid=%d" % os.getpid() in line
    assert "mode=once" in line
    assert time.strftime("%Y-%m-%d") in line

    # daemon arm: the anchor lands before the loop; KeyboardInterrupt escapes the
    # except-Exception guard, which is why the assertion is on the ONE logged start line.
    logs.clear()
    monkeypatch.setattr(sys, "argv", ["clm_qnight_resident.py"])

    def boom(*a, **k):
        raise KeyboardInterrupt
    monkeypatch.setattr(resident, "_cycle_with_backoff", boom)
    with pytest.raises(KeyboardInterrupt):
        resident.main()
    assert len(logs) == 1
    line = logs[0]
    assert "qnight resident start pid=%d" % os.getpid() in line


def test_qsleep_active_reclaims_dead_session_claim(tmp_path, monkeypatch):
    monkeypatch.setattr(resident, "PAUSE", tmp_path / "qnight_pause.json")
    monkeypatch.setattr(resident, "SESSION_PAUSE", tmp_path / "qnight_session_pause.json")
    monkeypatch.setattr(resident, "QSLOCK", tmp_path / "qsleep.lock")
    # a claim by a dead pid, published through session_pause's own writer shape
    from qsleep.ledger import session_pause as sp
    claim = {"pid": 424242, "create_time": 1.0, "token": "deadbeef",
             "source": sp.SESSION_SOURCE, "paused_at": 1.0}
    (tmp_path / "qnight_pause.json").write_text(json.dumps(claim), encoding="utf-8")
    monkeypatch.setattr(sp, "process_create_time", lambda pid: 9999.0)
    monkeypatch.setattr(sp, "pid_exists", lambda pid: True)
    # birth mismatch (9999 != 1.0) = a REUSED pid: the stale claim is reclaimed
    assert resident.qsleep_active() is False
    assert not (tmp_path / "qnight_pause.json").exists()


# -- qwake: fail-closed inspection + the pause fence -------------------------

def test_qwake_pid_alive_unknown_means_alive(monkeypatch):
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **k: _Completed(returncode=1, stdout=""))
    assert qwake._pid_alive(4321) is True

    def boom(*a, **k):
        raise OSError("down")
    monkeypatch.setattr(subprocess, "run", boom)
    assert qwake._pid_alive(4321) is True


def test_ensure_qnight_pause_never_clobbers_user_pause(tmp_path):
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    pause = ledger / "qnight_pause.json"
    pause.write_text(json.dumps({"paused_at": 1.0, "source": "user"}), encoding="utf-8")
    qwake._ensure_qnight_pause(str(ledger))
    data = json.loads(pause.read_text(encoding="utf-8"))
    assert data["source"] == "user"  # an existing pause is never replaced
    assert data["paused_at"] == 1.0


def test_ensure_qnight_pause_publishes_when_absent(tmp_path):
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    qwake._ensure_qnight_pause(str(ledger))
    pause = ledger / "qnight_pause.json"
    assert pause.is_file()
    data = json.loads(pause.read_text(encoding="utf-8"))
    assert data["source"] == "qwake_cli"
    assert isinstance(data["paused_at"], float)


def test_teardown_never_kills_unknown_image(tmp_path, monkeypatch):
    # no pid file: the port fallback finds a pid, but its image is unknown
    monkeypatch.setattr(qwake, "_pid_on_port", lambda port=8088: 4321)
    monkeypatch.setattr(qwake, "_image_name", lambda pid: "")
    killed = []
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **k: killed.append(a[0]) or _Completed())
    assert qwake.teardown_model_server(str(tmp_path)) is False
    assert killed == []  # unknown/foreign image never authorizes termination


# -- loop_orchestrator: transport faults keep their reason ------------------

def _orch_run_dir(tmp_path):
    run_dir = tmp_path / "run"
    (run_dir).mkdir()
    return run_dir


def test_classify_phase_error_uses_exception_type():
    import urllib.error
    err = urllib.error.URLError(TimeoutError("timed out"))
    assert orch._classify_phase_error(err) == "api_timeout"
    assert orch._classify_phase_error(subprocess.TimeoutExpired("c", 1)) == "hermes_timeout"


def test_stop_on_phase_error_transient_skips_data_thresholds(tmp_path, monkeypatch):
    run_dir = _orch_run_dir(tmp_path)
    meta = {"status": "running", "json_error_count": 99}
    (run_dir / "run.meta.json").write_text(json.dumps(meta), encoding="utf-8")

    def check_stop(state):
        # DATA thresholds WOULD stop+relabel as max_versions; transient must not ask
        return {"should_stop": True, "reason": "max_versions", "bail_out": True}
    monkeypatch.setattr(orch, "check_stop", check_stop)
    state = {"json_error_count": 99}
    out = orch._stop_on_phase_error(run_dir, state, subprocess.TimeoutExpired("c", 1))
    assert out["stopped_reason"] == "hermes_timeout"
    assert out["stopped_reason"] != "max_versions"


def test_stop_on_phase_error_data_error_asks_check_stop(tmp_path, monkeypatch):
    run_dir = _orch_run_dir(tmp_path)
    meta = {"status": "running", "json_error_count": 1}
    (run_dir / "run.meta.json").write_text(json.dumps(meta), encoding="utf-8")
    asked = {"n": 0}

    def check_stop(state):
        asked["n"] += 1
        return {"should_stop": True, "reason": "max_versions", "bail_out": True}
    monkeypatch.setattr(orch, "check_stop", check_stop)
    state = {"json_error_count": 1}
    out = orch._stop_on_phase_error(run_dir, state, ValueError("Expecting value: json corrupt"))
    assert asked["n"] == 1
    assert out["stopped_reason"] == "max_versions"
