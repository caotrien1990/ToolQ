# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""A deferred pass must never trigger post-dedup or open a watcher DB."""
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def resident(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    spec = importlib.util.spec_from_file_location("admission_resident", ROOT / "qsleep/bin/clm_qnight_resident.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "HOME", tmp_path)
    monkeypatch.setattr(mod, "LED", tmp_path / "qsleep/ledger")
    monkeypatch.setattr(mod, "STATE", mod.LED / "qnight_state.json")
    monkeypatch.setattr(mod, "SESSION_PAUSE", mod.LED / "session_pause.json")
    monkeypatch.setattr(mod, "require_local", lambda _: None)
    monkeypatch.setattr(mod, "_log", lambda _: None)
    return mod

@pytest.mark.parametrize("code,payload,expected", [
    (75, {"ok": True, "incomplete": True, "deferred_phases": ["p1_metadata"]}, None),
    (0, {"ok": True, "incomplete": True, "deferred_phases": ["p2_dedup"]}, True),
    (75, {"ok": True}, False),
    (75, {"incomplete": True, "deferred_phases": "invalid"}, False),
    (1, {"error": "MODEL_REQUEST_FAILURES"}, False),
    (0, {"ok": True, "done": ["p1_metadata"]}, True),
])
def test_resident_classifies_exit_and_summary(resident, monkeypatch, code, payload, expected):
    monkeypatch.setattr(resident, "_run_capture_tree", lambda *a, **k: (code, json.dumps(payload), "", None))
    assert resident.run_qnight_low() is expected


@pytest.mark.parametrize("distill", [0, 1])
def test_deferred_cycle_never_runs_post_dedup(resident, monkeypatch, distill):
    import clm_qnight_common as common
    monkeypatch.setattr(common, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "distill_pending", lambda: distill)
    monkeypatch.setattr(resident, "resume_pending", lambda: True)
    monkeypatch.setattr(resident, "has_work", lambda: True)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "run_qnight_low", lambda **k: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: pytest.fail("post-dedup after incomplete pass"))
    assert resident.cycle() == "deferred(writer)"


@pytest.mark.parametrize("blocker", ["embed(pid=47996)", "probe_unknown", None])
def test_watcher_purge_admission_precedes_database_open(blocker, capsys, monkeypatch, tmp_path):
    # WHY (unchanged): admission must precede the DB open, and a blocked cycle
    # must return 0 with blocked_by WITHOUT opening a writer connection.
    # FW v15 §7 moved the purge out of main() into Job 3, so the admission is
    # now the folder_watcher_purge LEASE + the qnight wait-then-skip gate. This
    # drives run_purge_job's REAL prefix (the old main() _plock block is gone).
    import os
    from test_folder_watcher_regressions import load_watcher
    import clm_lib.runlock as locks
    from clm_lib import writer_admission
    mod = load_watcher()
    calls = []

    class _Lease:
        name = "folder_watcher_purge"
        lock_path = str(tmp_path / "purge.lock")
        identity = (os.getpid(), 1)

        def check_lease(self):
            return True

        def stop(self):
            calls.append("stop")

    monkeypatch.setattr(locks, "acquire_singleton_lock_with_lease",
                        lambda name: calls.append(name) or _Lease())
    monkeypatch.setattr(locks, "qnight_phase_running", lambda: blocker)
    monkeypatch.setattr(mod, "_verify_own_singleton_lock", lambda path: True)
    monkeypatch.setattr(mod, "_read_purge_state", lambda: {})
    monkeypatch.setattr(mod, "_write_purge_state", lambda state: None)
    monkeypatch.setattr(mod, "_load_purge_cursor", lambda: None)
    monkeypatch.setattr(mod, "_resume_purge_cursor_from_collapses", lambda: None)
    monkeypatch.setattr(mod, "_finish_run", lambda summary, db: None)
    # No real waiting in a unit test: the wait budget is 0, so a blocked phase
    # goes straight to the SKIP branch (never "purge anyway").
    monkeypatch.setattr(mod, "PURGE_QNIGHT_WAIT_MAX_SEC", 0.0)
    monkeypatch.setattr(mod, "PURGE_QNIGHT_POLL_SEC", 0.0)

    def connect(*a, **k):
        calls.append("connect")
        raise RuntimeError("PROBE_STOP_AFTER_ADMISSION")

    monkeypatch.setattr(writer_admission, "connect_writer", connect)
    args = SimpleNamespace(db=str(tmp_path / "isolated.db"))
    if blocker is not None:
        assert mod.run_purge_job(args) == 0
        assert calls[0] == "folder_watcher_purge"
        assert "connect" not in calls, "a qnight-blocked purge must not open the DB"
        assert json.loads(capsys.readouterr().out)["blocked_by"] == blocker
    else:
        with pytest.raises(RuntimeError, match="PROBE_STOP_AFTER_ADMISSION"):
            mod.run_purge_job(args)
        assert calls == ["folder_watcher_purge", "connect"]


@pytest.mark.parametrize(
    "recovered, expected, expected_calls",
    [
        ("paused(orphan)", "paused(orphan)", ["recovery"]),
        (None, "paused(interactive)", ["recovery", "gate"]),
    ],
    ids=["recovery_wins", "no_recovery"],
)
def test_cycle_recovers_before_interactive_gate(
    resident, monkeypatch, recovered, expected, expected_calls
):
    # WHY: an active query must not prevent reconciliation of an earlier pass.
    import clm_qnight_common as common

    calls: list[str] = []

    def recover():
        calls.append("recovery")
        return recovered

    def gate():
        calls.append("gate")
        return True

    monkeypatch.setattr(resident, "_recover_passes", recover)
    monkeypatch.setattr(common, "interactive_gate_active", gate)
    monkeypatch.setattr(
        resident, "qsleep_active", lambda: pytest.fail("cycle passed its stopping gate")
    )

    assert resident.cycle() == expected
    assert calls == expected_calls
