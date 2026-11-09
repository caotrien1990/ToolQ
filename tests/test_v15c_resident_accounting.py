"""WHY: kills/restarts must not turn completed work into FAIL or silently lose post-dedup."""
import importlib.util
import json
from pathlib import Path

import pytest

from clm_lib import qnight_accounting as accounting
from qsleep.state_io import atomic_write_json, read_json

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def resident(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep/bin"))
    spec = importlib.util.spec_from_file_location("v15c_resident", ROOT / "qsleep/bin/clm_qnight_resident.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    for name, path in {
        "HOME": tmp_path, "LED": tmp_path / "qsleep/ledger",
        "STATE": tmp_path / "qsleep/ledger/qnight_state.json",
        "SESSION_PAUSE": tmp_path / "qsleep/ledger/qnight_session_pause.json",
    }.items():
        monkeypatch.setattr(mod, name, path)
    mod.LED.mkdir(parents=True)
    monkeypatch.setattr(mod, "require_local", lambda _: None)
    monkeypatch.setattr(mod, "_log", lambda _: None)
    monkeypatch.setattr(mod, "session_pause_active", lambda _: False)
    return mod


def record(token, *, final=False, body=None, stamp=1000):
    return dict(token=token, run_id="test-pass", pid=12345, timestamp=stamp,
                final=final, **({"summary": body or {}} if final else {"evidence": body or {}}))


def progress_body(*, age=1, failed=False):
    return dict(done=["p1_metadata"], failed_phases=["p2"] if failed else [],
                progress=dict(with_qsleep=True, completed_clusters=1, last_completed_at=1000-age),
                calibration=dict(fresh_seconds=100, phase_fresh_seconds=20))


@pytest.mark.parametrize("age,failed,expected", [(1, False, "interrupted_progressing"),
                                               (101, False, "failed"), (1, True, "failed")])
def test_resident_kill_uses_completion_not_heartbeat(resident, monkeypatch, age, failed, expected):
    def run(cmd, **kwargs):
        token = kwargs["env"]["QNIGHT_PASS_TOKEN"]
        assert kwargs["env"]["QNIGHT_PASS_ID"].endswith(token[:8])
        assert float(kwargs["env"]["QNIGHT_PASS_SPAWNED_AT"]) == 1000
        atomic_write_json(resident.LED / "qnight_pass_results" / (token + ".json"),
                          record(token, body=progress_body(age=age, failed=failed)))
        return 1, "", "killed", "timeout"
    monkeypatch.setattr(resident, "_run_capture_tree", run)
    monkeypatch.setattr(resident, "time", __import__("types").SimpleNamespace(
        time=lambda: 1000., monotonic=lambda: 5., strftime=lambda _: "run"))
    resident.run_qnight_low(with_qsleep=True)
    book = accounting.load_book(resident.LED)
    token, item = next(iter(book["applied"].items()))
    assert item["outcome"] == expected
    terminal = read_json(resident.LED / "qnight_pass_results" / (token + ".terminal.json"))
    assert terminal["record_type"] == "resident_terminal" and terminal["final"] is False
    assert "summary" not in terminal
    assert terminal["evidence"]["final"] is False
    assert read_json(resident.LED / "qnight_pass_results" / (token + ".json"))["final"] is False
    assert book["counts"]["interruptions"] == int(expected == "interrupted_progressing")


def test_checkpoint_never_becomes_successful_final(resident, monkeypatch):
    def run(*args, **kwargs):
        token = kwargs["env"]["QNIGHT_PASS_TOKEN"]
        atomic_write_json(resident.LED / "qnight_pass_results" / (token + ".json"),
                          record(token, body={"ok": True, "done": ["p1"]}))
        return 0, "", "", None
    monkeypatch.setattr(resident, "_run_capture_tree", run)
    assert resident.run_qnight_low() is False
    assert next(iter(accounting.load_book(resident.LED)["applied"].values()))["outcome"] == "failed"


def test_pending_budget_debt_survives_restart(resident, monkeypatch):
    token = "a" * 32
    body = dict(ok=True, incomplete=True, outcome="budget_exhausted", done=["p1"],
                state_publication={"pending": True},
                progress=dict(with_qsleep=False, completed_phases=1, phase_completion_in_slice=True))
    book = accounting.load_book(resident.LED)
    accounting.account(resident.LED, book, token, record(token, final=True, body=body), 0, False,
                       1001, source="pass_record")
    calls = []
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: calls.append("post") or True)
    monkeypatch.setattr(accounting, "singleton_owner", lambda _: None)
    # The next resident cycle reloads the debt from disk before scheduling a new pass.
    assert resident._recover_passes() is None
    assert calls == ["post"]
    assert accounting.load_book(resident.LED)["debt"] == {}


def test_sweep_dead_checkpoint_uses_checkpoint_clock_exactly_once(tmp_path, monkeypatch):
    led = tmp_path / "qsleep/ledger"
    token = "b" * 32
    atomic_write_json(led / "qnight_pass_results" / (token + ".json"),
                      record(token, body=progress_body()))
    monkeypatch.setattr(accounting, "owner_state", lambda *a, **k: False)
    book = accounting.load_book(led)
    first = accounting.sweep(led, book, lambda _: None)
    assert first[0]["outcome"] == "interrupted_progressing"
    assert accounting.sweep(led, accounting.load_book(led), lambda _: None) == []
    assert accounting.load_book(led)["counts"]["interruptions"] == 1


def test_orphan_final_keeps_error_precedence_and_post_debt(tmp_path, monkeypatch):
    led = tmp_path / "qsleep/ledger"
    monkeypatch.setattr(accounting, "owner_state", lambda *a, **k: False)
    for char, body in [("c", {"ok": True, "done": ["p1"]}),
                       ("d", {"ok": True, "paused": True, "failed_phases": ["p2"]})]:
        token = char * 32
        atomic_write_json(led / "qnight_pass_results" / (token + ".json"), record(token, final=True, body=body))
    book = accounting.load_book(led)
    outcomes = accounting.sweep(led, book, lambda _: None)
    assert {o["outcome"] for o in outcomes} == {"completed", "failed"}
    assert set(book["debt"]) == {"c" * 32}
    assert not list((led / "qnight_pass_results").glob("*.terminal.json"))


def test_live_unknown_owner_parks_without_resetting_start(tmp_path):
    led = tmp_path / "qsleep/ledger"
    log = []
    owner = {"key": "42|900", "alive": None}
    assert accounting.parked(led, accounting.load_book(led), owner, 1000, log.append)
    reloaded = accounting.load_book(led)
    assert accounting.parked(led, reloaded, owner, 22601, log.append)
    assert reloaded["parks"][owner["key"]]["since"] == 1000
    assert "escalation=True" in log[-1]
    assert reloaded["counts"] == {}


def test_resume_retry_does_not_recount_accounted_orphan(resident, monkeypatch):
    token = "e" * 32
    book = accounting.load_book(resident.LED)
    accounting.account(resident.LED, book, token,
                       record(token, final=True, body={"ok": False, "failed_phases": ["p2"]}),
                       1, False, resident.time.time(), source="startup_sweep")
    monkeypatch.setattr(resident, "cycle", lambda: "idle")
    monkeypatch.setattr(resident, "_recover_passes", lambda: None)
    assert resident._cycle_with_backoff() == "deferred(backoff)"
    state = json.loads((resident.LED / "resident_retry.json").read_text())
    assert state["failures"] == 1
    assert resident._cycle_with_backoff() == "deferred(backoff)"
    assert json.loads((resident.LED / "resident_retry.json").read_text())["failures"] == 1


@pytest.mark.parametrize("jump", [-100000., 100000.])
def test_resident_budget_and_completion_age_survive_wall_jump(resident, monkeypatch, jump):
    from types import SimpleNamespace
    clock = {"wall": 1000., "mono": 20.}
    monkeypatch.setattr(resident, "time", SimpleNamespace(
        time=lambda: clock["wall"], monotonic=lambda: clock["mono"], strftime=lambda _: "run"))
    def child(*args, env, **kwargs):
        assert env["QNIGHT_PASS_SPAWNED_MONO"] == "20.0"
        clock.update(wall=1000. + jump, mono=60.)
        rec = record(env["QNIGHT_PASS_TOKEN"], body=progress_body(), stamp=1039)
        atomic_write_json(resident.LED / "qnight_pass_results" / (env["QNIGHT_PASS_TOKEN"] + ".json"), rec)
        return "timeout", "", "", "kick_timeout"
    monkeypatch.setattr(resident, "_run_capture_tree", child)
    resident.run_qnight_low()
    item = next(iter(accounting.load_book(resident.LED)["applied"].values()))
    assert item["accounted_at"] == 1040. and item["outcome"] == "interrupted_progressing"
    assert item["cause"] == "timeout_progressing"
