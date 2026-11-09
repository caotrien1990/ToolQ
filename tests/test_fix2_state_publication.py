"""WHY: a blocked observer must not kill work or become its alleged failure cause."""
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def runner(monkeypatch, tmp_path):
    for path in (ROOT / "bin", ROOT / "qsleep", ROOT / "qsleep/bin"):
        monkeypatch.syspath_prepend(str(path))
    mod = load("fix2_runner", "qsleep/bin/clm_qnight_runner.py")
    monkeypatch.setattr(mod, "STATE", tmp_path / "qnight_state.json")
    monkeypatch.setattr(mod, "_RUN_ID", "fix2-run")
    monkeypatch.setattr(mod, "_read_pipeline_config", lambda *a, **k: {})
    monkeypatch.setattr(mod, "time", SimpleNamespace(
        time=lambda: 123.0, sleep=lambda _: None))
    monkeypatch.delenv("QNIGHT_PASS_TOKEN", raising=False)
    return mod


def sharing_error(code=32):
    exc = PermissionError("observer denies delete sharing")
    exc.winerror = code
    return exc


def test_short_contention_retries_publication_without_losing_progress(runner, monkeypatch):
    real = runner.atomic_write_json
    attempts = []
    def write(path, payload):
        attempts.append(path)
        if len(attempts) < 3:
            raise sharing_error()
        return real(path, payload)
    monkeypatch.setattr(runner, "atomic_write_json", write)
    runner._state({"running": True, "current": "p2_dedup", "done": ["p1_metadata"]})
    assert len(attempts) == 3
    assert runner.read_json(runner.STATE)["done"] == ["p1_metadata"]


def test_persistent_contention_is_durable_and_next_write_merges_pending(runner, monkeypatch):
    runner._state({"running": True, "current": "start", "done": []})
    real = runner.atomic_write_json
    monkeypatch.setattr(runner, "atomic_write_json", lambda *a: (_ for _ in ()).throw(sharing_error()))
    runner._state({"running": True, "current": "qsleep:deferred",
                   "deferred_phases": [{"phase": "qsleep"}], "done": ["p2_dedup"]})
    journal = runner.STATE.with_suffix(".write_events.jsonl")
    record = json.loads(journal.read_text(encoding="utf-8").splitlines()[-1])
    assert record["event"] == "state_write_deferred"
    assert record["run_id"] == "fix2-run" and record["path"] == str(runner.STATE)
    assert record["step"] == "state_publish" and record["timestamp"]
    assert record["snapshot"]["deferred_phases"] == [{"phase": "qsleep"}]
    monkeypatch.setattr(runner, "atomic_write_json", real)
    runner._state({"running": False, "partial": True, "incomplete": True})
    saved = runner.read_json(runner.STATE)
    assert saved["done"] == ["p2_dedup"]
    assert saved["deferred_phases"] == [{"phase": "qsleep"}]
    assert saved["state_publication"]["pending"] is False
    assert saved["state_publication"]["failures"] == 1


def test_terminal_contention_is_in_pass_record_not_reported_clean(runner, monkeypatch):
    real = runner.atomic_write_json
    token = "a" * 32
    monkeypatch.setenv("QNIGHT_PASS_TOKEN", token)
    def write(path, payload):
        if Path(path) == runner.STATE:
            raise sharing_error()
        return real(path, payload)
    monkeypatch.setattr(runner, "atomic_write_json", write)
    runner._state({"running": False, "finished": True, "done": ["p2_dedup"]})
    runner._emit_result(json.dumps({"ok": True, "done": ["p2_dedup"]}))
    record = runner.read_json(runner.STATE.parent / "qnight_pass_results" / (token + ".json"))
    assert record["summary"]["state_publication"]["pending"] is True
    assert record["summary"]["state_publication"]["failures"] == 1


@pytest.mark.parametrize("code", [5, 112])
def test_acl_or_disk_failure_is_not_disguised_as_contention(runner, monkeypatch, code):
    attempts = []
    def write(*a):
        attempts.append(1)
        raise sharing_error(code)
    monkeypatch.setattr(runner, "atomic_write_json", write)
    with pytest.raises(OSError):
        runner._state({"running": True})
    assert attempts == [1]


def test_cannot_contain_without_durable_loss_record(runner, monkeypatch):
    monkeypatch.setattr(runner, "atomic_write_json", lambda *a: (_ for _ in ()).throw(sharing_error()))
    # Deny only the event journal: in-memory-only success is forbidden.
    import builtins
    real = builtins.open
    def denied(path, *a, **k):
        if str(path).endswith(".write_events.jsonl"):
            raise PermissionError("journal ACL")
        return real(path, *a, **k)
    monkeypatch.setattr(builtins, "open", denied)
    with pytest.raises(RuntimeError, match="STATE_RECOVERY_JOURNAL_FAILED"):
        runner._state({"running": True})


def test_terminal_pending_state_cannot_be_revived_by_heartbeat(runner, monkeypatch):
    runner._state({"running": True, "current": "p2_dedup"})
    monkeypatch.setattr(runner, "atomic_write_json", lambda *a: (_ for _ in ()).throw(sharing_error()))
    runner._state({"running": False, "finished": True})
    assert runner._heartbeat_once() is False


@pytest.fixture
def resident(monkeypatch, tmp_path, runner):
    mod = load("fix2_resident", "qsleep/bin/clm_qnight_resident.py")
    monkeypatch.setattr(mod, "STATE", runner.STATE)
    monkeypatch.setattr(mod, "LED", runner.STATE.parent)
    monkeypatch.setattr(mod, "HOME", tmp_path)
    monkeypatch.setattr(mod, "session_pause_active", lambda _: False)
    monkeypatch.setattr(mod, "require_local", lambda _: None)
    logs = []
    monkeypatch.setattr(mod, "_log", logs.append)
    return mod, logs

def test_pass_record_beats_truncated_stdout_and_heartbeat_stderr(resident, runner, monkeypatch):
    mod, logs = resident
    def capture(*a, env, **k):
        monkeypatch.setenv("QNIGHT_PASS_TOKEN", env["QNIGHT_PASS_TOKEN"])
        runner._emit_result(json.dumps({"ok": False, "failed_at": "p2_dedup",
            "failed_phases": ["p2_dedup"], "results": {"huge": "x" * 30000}}))
        return 1, 'x' * 16000, "qnight_heartbeat_write_failed: unrelated", None
    monkeypatch.setattr(mod, "_run_capture_tree", capture)
    assert mod.run_qnight_low() is False
    assert "failed_at=p2_dedup" in logs[-1]
    assert "summary_source=pass_record" in logs[-1]
    assert "heartbeat_write_failed" not in logs[-1]


def test_unavailable_summary_keeps_cause_unknown_and_stderr_labelled(resident, monkeypatch):
    mod, logs = resident
    monkeypatch.setattr(mod, "_run_capture_tree",
        lambda *a, **k: (1, 'x' * 16000, "heartbeat_write_failed", None))
    assert mod.run_qnight_low() is False
    assert "cause=unknown" in logs[-1] and "stderr_tail=" in logs[-1]
    assert "summary_source=unavailable" in logs[-1]


def test_wrong_token_record_is_not_used_for_attribution(resident, runner, monkeypatch):
    mod, logs = resident
    def capture(*a, env, **k):
        path = runner.STATE.parent / "qnight_pass_results" / (env["QNIGHT_PASS_TOKEN"] + ".json")
        runner.atomic_write_json(path, {"token": "wrong", "summary": {"failed_at": "fake"}})
        return 1, "", "", None
    monkeypatch.setattr(mod, "_run_capture_tree", capture)
    assert mod.run_qnight_low() is False
    assert "failed_at=fake" not in logs[-1]
    assert "cause=unknown" in logs[-1]


def test_pending_state_publication_defers_resident_without_failure_inference(resident, runner, monkeypatch):
    mod, logs = resident
    monkeypatch.setattr(mod, "_run_capture_tree", lambda *a, **k: (0, json.dumps({
        "ok": True, "state_publication": {"pending": True, "failures": 1}}), "", None))
    assert mod.run_qnight_low() is None
    assert "RESULT=completed" in logs[-1] and "state_publication=" in logs[-1]
    assert "pending" in logs[-1], "pending defers post work, not the pass classification"


@pytest.mark.skipif(os.name != "nt", reason="real Windows DELETE-sharing veto")
def test_windows_blocker_reports_replace_step_path_and_time(tmp_path):
    state = load("fix2_state", "qsleep/state_io.py")
    path = tmp_path / "state.json"
    state.atomic_write_json(path, {"value": "old"})
    # Normal Python open omits FILE_SHARE_DELETE; use a real held handle.
    with path.open("rb"):
        with pytest.raises(OSError) as caught:
            state.atomic_write_json(path, {"value": "new"})
    exc = caught.value
    assert exc.state_io_step == "replace_target"
    assert exc.state_io_path == str(path)
    assert exc.state_io_at
    assert state.read_json(path) == {"value": "old"}
    assert not list(tmp_path.glob("*.tmp"))


@pytest.mark.skipif(os.name != "nt", reason="Windows source handle failure")
def test_windows_missing_temp_has_distinct_open_step(tmp_path):
    state = load("fix2_state_open", "qsleep/state_io.py")
    target = tmp_path / "state.json"
    with pytest.raises(OSError) as caught:
        state._replace_json(tmp_path / "missing.tmp", target)
    assert caught.value.state_io_step == "open_replace_source"
    assert caught.value.state_io_path == str(target)


def test_next_process_recovers_unpublished_snapshot_once(runner, monkeypatch):
    runner._state({"running": True, "current": "start", "done": []})
    real = runner.atomic_write_json
    monkeypatch.setattr(runner, "atomic_write_json",
                        lambda *a: (_ for _ in ()).throw(sharing_error()))
    runner._state({"running": False, "partial": True, "incomplete": True,
                   "done": ["p2_dedup"], "deferred_phases": ["qsleep"]})
    recovered = load("fix2_restarted_runner", "qsleep/bin/clm_qnight_runner.py")
    monkeypatch.setattr(recovered, "STATE", runner.STATE)
    monkeypatch.setattr(recovered, "_read_pipeline_config", lambda *a, **k: {})
    state = recovered._runner_state()
    assert state["done"] == ["p2_dedup"]
    assert state["deferred_phases"] == ["qsleep"]
    recovered._state({"running": False, "partial": True})
    again = load("fix2_restarted_again", "qsleep/bin/clm_qnight_runner.py")
    monkeypatch.setattr(again, "STATE", runner.STATE)
    assert again._runner_state()["state_publication"]["pending"] is False
    assert again._STATE_PENDING is None
    monkeypatch.setattr(runner, "atomic_write_json", real)


def test_recovery_refuses_conflicting_external_state(runner, monkeypatch):
    real = runner.atomic_write_json
    monkeypatch.setattr(runner, "atomic_write_json",
                        lambda *a: (_ for _ in ()).throw(sharing_error()))
    runner._state({"running": True, "done": ["p2_dedup"]})
    real(runner.STATE, {"run_id": "different", "done": []})
    restarted = load("fix2_conflicting_runner", "qsleep/bin/clm_qnight_runner.py")
    monkeypatch.setattr(restarted, "STATE", runner.STATE)
    with pytest.raises(RuntimeError, match="STATE_RECOVERY_CONFLICT"):
        restarted._runner_state()
    assert runner.read_json(runner.STATE)["run_id"] == "different"


def test_result_file_failure_keeps_compact_failure_cause(runner, monkeypatch, capsys):
    monkeypatch.setenv("QNIGHT_PASS_TOKEN", "b" * 32)
    monkeypatch.setattr(runner, "atomic_write_json",
                        lambda *a: (_ for _ in ()).throw(PermissionError("ACL")))
    runner._emit_result(json.dumps({"ok": False, "failed_at": "qsleep",
                                   "results": {"huge": "x" * 30000}}))
    out = capsys.readouterr()
    summary = json.loads(out.out)
    assert len(out.out.encode()) < 16000
    assert summary["failed_at"] == "qsleep"
    assert "ACL" in summary["result_record_error"]
    assert "qnight_result_record_failed" in out.err


def test_real_child_capture_keeps_failure_record_over_16k_payload(runner, tmp_path):
    import sys
    token = "c" * 32
    env = dict(os.environ, QNIGHT_PASS_TOKEN=token)
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
        env.pop(key, None)
    code = (
        "import sys,json; from pathlib import Path; "
        f"sys.path.insert(0, {str(ROOT / 'qsleep/bin')!r}); "
        "import clm_qnight_runner as r; "
        f"r.STATE=Path({str(tmp_path / 'state.json')!r}); "
        "r._emit_result(json.dumps({'ok':False,'failed_at':'p2_dedup',"
        "'results':{'huge':'x'*40000}})); sys.exit(1)"
    )
    rc, out, err, problem = runner._run_capture_tree(
        [sys.executable, "-c", code], timeout=30, env=env, cwd=str(tmp_path))
    assert rc == 1 and problem is None and not err
    assert len(out.encode()) < runner._CAPTURE_STDOUT_LIMIT
    assert json.loads(out)["failed_at"] == "p2_dedup"
    record = runner.read_json(tmp_path / "qnight_pass_results" / (token + ".json"))
    assert len(record["summary"]["results"]["huge"]) == 40000

def test_large_pending_snapshot_recovers_without_parsing_old_journal(runner, monkeypatch):
    journal = runner.STATE.with_suffix(".write_events.jsonl")
    journal.write_text("old evidence need not be reparsed\n", encoding="utf-8")
    # This process already passed startup recovery before a historical line exists.
    monkeypatch.setattr(runner, "_STATE_RECOVERY_CHECKED", True)
    monkeypatch.setattr(runner, "atomic_write_json",
                        lambda *a: (_ for _ in ()).throw(sharing_error()))
    runner._state({"running": True, "results": {"large": "x" * 160000}})
    fresh = load("fix2_large_recovery", "qsleep/bin/clm_qnight_runner.py")
    monkeypatch.setattr(fresh, "STATE", runner.STATE)
    assert len(fresh._runner_state()["results"]["large"]) == 160000


def test_corrupt_recovery_record_never_silently_becomes_fresh_pass(runner):
    runner.STATE.with_suffix(".write_events.jsonl").write_text("{", encoding="utf-8")
    with pytest.raises(RuntimeError, match="STATE_RECOVERY_JOURNAL_INVALID"):
        runner._runner_state()


def test_oversize_summary_is_explicit_and_full_record_is_retained(runner, monkeypatch, capsys):
    monkeypatch.setenv("QNIGHT_PASS_TOKEN", "d" * 32)
    summary = {"ok": False, "failed_at": "qsleep", "detail": "long" * 10000}
    runner._emit_result(json.dumps(summary))
    compact = capsys.readouterr().out
    assert len(compact.encode()) < 16000
    assert json.loads(compact)["summary_oversize"] is True
    record = runner.read_json(runner.STATE.parent / "qnight_pass_results" / ("d"*32 + ".json"))
    assert record["summary"] == summary
