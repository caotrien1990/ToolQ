# pyright: reportArgumentType=false, reportAttributeAccessIssue=false, reportOptionalMemberAccess=false
"""Nightly admission must wait for a writer, not lose P1-P3 or bypass locks."""
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]

def load_runner():
    spec = importlib.util.spec_from_file_location("writer_admission_runner", ROOT / "qsleep/bin/clm_qnight_runner.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod

@pytest.fixture
def runner(monkeypatch, tmp_path):
    mod = load_runner()
    monkeypatch.setattr(mod, "LEDGER", tmp_path / "qsleep/ledger")
    monkeypatch.setattr(mod, "qpause_requested", lambda: False)
    monkeypatch.setattr(mod, "_qc_other_job_running", lambda *a, **k: None, raising=False)
    clock = [0.0]
    monkeypatch.setattr(mod, "time", SimpleNamespace(monotonic=lambda:clock[0], sleep=lambda s:clock.__setitem__(0,clock[0]+s)))
    mod.test_clock = clock
    return mod

@pytest.mark.parametrize("payload", [
    '{"ok":false,"skipped":"job_running:folder_watcher(pid=7680)"}',
    'err: exit=1 {"ok":false,"job":"rerank","error_name":"JOB_RUNNING","error":"job_running:folder_watcher(pid=7680)"}',
])
def test_busy_then_released_runs_same_phase(runner, monkeypatch, payload):
    calls = []
    def watchdog(*a, **k):
        calls.append(1)
        return payload if len(calls)==1 else '{"ok":true,"candidates":2}'
    monkeypatch.setattr(runner, "_run_with_watchdog", watchdog)
    states = []
    out, _, _ = runner._run_phase_with_retry(["fake"],"metadata","p1_metadata",states.append,
                                             hard_cap_sec=100,budget_left_cb=lambda:1000)
    assert runner._normalize_phase_result(out)["ok"] is True
    assert len(calls)==2
    assert any(s.get("waiting_for_writer") for s in states)

def test_live_writer_waits_without_repeated_child_spawns(runner, monkeypatch):
    calls=[]
    busy='{"ok":false,"skipped":"job_running:folder_watcher(pid=7680)"}'
    monkeypatch.setattr(runner,"_run_with_watchdog",lambda *a,**k:calls.append(1) or (busy if len(calls)==1 else '{"ok":true}'))
    monkeypatch.setattr(runner,"_qc_other_job_running",lambda *a,**k:"folder_watcher" if runner.test_clock[0]<15 else None)
    out,_,_=runner._run_phase_with_retry(["fake"],"metadata","p1_metadata",lambda _:None,
                                        hard_cap_sec=100,budget_left_cb=lambda:1000)
    assert runner._normalize_phase_result(out)["ok"] is True
    assert len(calls)==2 and runner.test_clock[0]>=15

def test_busy_exhaustion_is_pending_not_success(runner, monkeypatch):
    monkeypatch.setattr(runner,"_run_with_watchdog",lambda *a,**k:'{"ok":false,"skipped":"job_running:folder_watcher"}')
    monkeypatch.setattr(runner,"_qc_other_job_running",lambda *a,**k:"folder_watcher")
    out,_,_=runner._run_phase_with_retry(["fake"],"metadata","p1_metadata",lambda _:None,
                                        hard_cap_sec=100,budget_left_cb=lambda:1000)
    result=runner._normalize_phase_result(out)
    assert result["ok"] is False and result["deferred"] is True
    assert result["error_name"]=="WRITER_BUSY"
    assert runner.test_clock[0]<=300

def test_blocked_retry_consumes_remaining_pass_budget_only(runner, monkeypatch):
    caps = []
    monkeypatch.setattr(runner, "_run_with_watchdog",
        lambda *a, **k: caps.append(k["hard_cap_sec"]) or '{"ok":false,"skipped":"job_running:folder_watcher"}')
    monkeypatch.setattr(runner, "_qc_other_job_running", lambda *a, **k: "folder_watcher")
    out, _, _ = runner._run_phase_with_retry(["fake"], "metadata", "p1_metadata", lambda _: None,
        hard_cap_sec=100, budget_left_cb=lambda: 50 - runner.test_clock[0])
    assert caps == [50] and runner.test_clock[0] == 50
    assert runner._normalize_phase_result(out)["deferred"] is True

def test_pause_during_wait_does_not_spawn(runner, monkeypatch):
    calls=[]
    monkeypatch.setattr(runner,"_run_with_watchdog",lambda *a,**k:calls.append(1) or '{"ok":false,"skipped":"job_running:folder_watcher"}')
    monkeypatch.setattr(runner,"qpause_requested",lambda:True)
    out,_,_=runner._run_phase_with_retry(["fake"],"metadata","p1_metadata",lambda _:None,
                                        hard_cap_sec=100,budget_left_cb=lambda:1000)
    assert runner._normalize_phase_result(out)["paused"] is True and len(calls)==1

@pytest.mark.parametrize("result", [
    'err: exit=1 database is locked',
    '{"ok":false,"error":"MODEL_REQUEST_FAILURES"}',
    'err: exit=1 malformed JOB_RUNNING job_running:folder_watcher',
    '{"ok":false,"skipped":"job_running:folder_watcher","candidates":4}',
])
def test_real_error_or_partial_work_is_not_replayed(runner, monkeypatch, result):
    calls=[]
    monkeypatch.setattr(runner,"_run_with_watchdog",lambda *a,**k:calls.append(1) or result)
    out,_,_=runner._run_phase_with_retry(["fake"],"metadata","p1_metadata",lambda _:None,
                                        hard_cap_sec=100,budget_left_cb=lambda:1000)
    assert out==result and len(calls)==1

def test_purge_writer_also_blocks_nightly(monkeypatch,tmp_path):
    load_runner()
    import clm_qnight_common as common
    (tmp_path/"q_runlock_folder_watcher_purge.lock").write_text("7680|123")
    monkeypatch.setattr(common,"_proc_alive",lambda _:True)
    from clm_lib import runlock as rl
    monkeypatch.setattr(rl, "_BIRTH", lambda pid: None)
    assert common.runlock_writer_running("metadata",tmp_path)=="folder_watcher_purge(pid=7680)"

@pytest.mark.parametrize("pending", [
    # WRITER_BUSY: folder_watcher/lease contention (ok:False, has error_name).
    {"ok":False,"deferred":True,"retryable":True,"error_name":"WRITER_BUSY","blocked_by":"folder_watcher"},
    # HDD admission guard defers (bin/clm_lib/disk_pressure.py): writer prints ok:True
    # so its process succeeds, but the phase did no work. Reason (not error_name) is the
    # only signal. Before the L2205 fix these fell through to done.append + apply_all -> a
    # deferred pass was reported as completed. These two cases lock that hole shut.
    {"ok":True,"deferred":True,"incomplete":True,"runner":"capture","reason":"DISK_PRESSURE_DEFERRED"},
    {"ok":True,"deferred":True,"incomplete":True,"runner":"metadata","reason":"BOOT_WRITER_STAGGER_DEFERRED"},
])
def test_deferred_main_never_applies_or_marks_phase_done(pending,monkeypatch,tmp_path,capsys):
    mod=load_runner()
    args=SimpleNamespace(skip_qsleep=True,p5_only=False,p2_llm=False,release_after=False,
                         qsleep_max=0,qsleep_max_audit_fails=1,qsleep_hermes_timeout_sec=10,
                         gpu_mode="low",no_auto_apply=False)
    monkeypatch.setattr(mod.argparse.ArgumentParser,"parse_args",lambda _:args)
    monkeypatch.setattr(mod,"acquire_singleton_lock",lambda *a,**k:object())
    monkeypatch.setattr(mod,"qpause_requested",lambda:False)
    monkeypatch.setattr(mod,"wait_interactive_hold",lambda:None)
    monkeypatch.setattr(mod,"_calibrate_pass",lambda:None)
    monkeypatch.setattr(mod,"_ensure_local_model_mode",lambda *a,**k:{"ok":True})
    monkeypatch.setattr(mod,"LEDGER",tmp_path/"ledger")
    monkeypatch.setattr(mod,"HOME",tmp_path)
    monkeypatch.setattr(mod,"read_json",lambda _: {})
    states=[];posts=[]
    monkeypatch.setattr(mod,"_state",lambda d:states.append(d))
    monkeypatch.setattr(mod,"_run_phase_with_retry",lambda *a,**k:(pending,0,[pending]))
    monkeypatch.setattr(mod,"_maintenance",lambda *a:{"ok":True})
    monkeypatch.setattr(mod,"_embed_pending",lambda *a,**k:{"ok":True})
    monkeypatch.setattr(mod,"_live_apply_generation",lambda:"test")
    monkeypatch.setattr(mod,"_ka_post",lambda *a,**k:posts.append(a) or b'{"ok":true,"failed":0}')
    result=mod.main()
    last=json.loads(capsys.readouterr().out.splitlines()[-1])
    assert result==75 and last["incomplete"] is True
    assert states[-1]["partial"] is True and not states[-1].get("finished")
    assert not last.get("failed_phases")
    assert all(p not in last["done"] for p in ["p1_metadata","p2_dedup","p3_rerank","p4_purge"])
    assert len(last["deferred_phases"])==4
    assert not posts, "deferred admission must not apply old candidates"
