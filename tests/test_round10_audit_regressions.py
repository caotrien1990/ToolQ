"""WHY: invalid wake signals and busy embeddings cannot stall an otherwise usable lane."""
import ast
import json
import os
import time
from pathlib import Path

import pytest

from clm_lib import qnight_control as control, routes_write as routes
from clm_lib.ingest_content_policy import operational_file_reason
from test_round9_qnight_control import resident, handler  # noqa: F401 -- shared pytest fixtures
from test_round9_ingest_content_gate import turn
import clm_librarian_distill as distill
import clm_folder_watcher as watcher

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("name", ["realuse_log.jsonl"])
def test_realuse_producer_path_is_blocked_before_read(tmp_path, monkeypatch, name):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    path = tmp_path / "laya/weblaya" / name
    assert watcher._is_self_log(str(path))
    assert distill._turn_is_code_dump(turn(path, "Useful looking telemetry prose"))[0]
    assert distill.distill_turn(turn(path, "Useful looking telemetry prose"), 3) == []


@pytest.mark.parametrize("record", [
    {"intent": "lam phu de srt cho video", "winner": "captions", "gap": .953, "abstain": True, "kind": "mcp", "ts": 1790484182.534},
    {"state": '{"task":"open calculator"}', "questions": "...", "answers": "...", "kind": "chat", "ts": 1790484181.949},
])
def test_copied_realuse_events_are_rejected_at_both_ingest_gates(tmp_path, monkeypatch, record):
    from types import SimpleNamespace
    from clm_lib import input_contract, input_pipeline
    body = json.dumps(record)
    path = tmp_path / "import/copy.jsonl"
    monkeypatch.setattr(input_contract, "contract_enabled", lambda: True)
    monkeypatch.setattr(input_pipeline, "submit", lambda *a, **k: pytest.fail("event queued"))
    conn = SimpleNamespace(execute=lambda *a, **k: pytest.fail("event inserted"))
    assert watcher.ingest_file(conn, str(path), "Z1", None, "ToolQ", content=body) == 0
    item = turn(path, body)
    assert distill._turn_is_code_dump(item)[0]
    assert distill.distill_turn(item, 3) == []


def test_kind_and_timestamp_alone_do_not_ban_documents(tmp_path):
    body = json.dumps({"kind": "chat", "ts": 123, "lesson": "Release transactions before retrying."})
    assert operational_file_reason(str(tmp_path / "notes.jsonl"), body) is None
    assert operational_file_reason(str(ROOT / "laya/weblaya/realuse_log.jsonl.notes.md"), "design notes") is None


@pytest.mark.parametrize("body", ["{broken", "[]", '{"token":null}', '{"token":""}'])
@pytest.mark.parametrize("backoff", [False, True])
def test_bad_wake_record_is_loud_but_does_not_kill_cycle_or_reset_backoff(resident, monkeypatch, body, backoff):
    state_path = resident.LED / "resident_retry.json"
    state_path.write_text(json.dumps({"failures": 4, "next_retry_at": resident.time.time() + 1000 if backoff else 0,
                                      "resume_token": "consumed"}))
    (resident.LED / "qnight_resume.json").write_text(body)
    calls, logs = [], []
    monkeypatch.setattr(resident, "cycle", lambda: calls.append(1) or "idle")
    monkeypatch.setattr(resident, "_log", logs.append)
    result = resident._cycle_with_backoff()
    assert result == ("deferred(backoff)" if backoff else "idle")
    assert calls == ([] if backoff else [1])
    assert any("wake signal unreadable" in line for line in logs)
    assert json.loads(state_path.read_text())["resume_token"] == "consumed"


def test_auto_resume_without_own_pause_is_idempotent(handler, monkeypatch):
    token = control.request_resume(handler)
    monkeypatch.setattr(control, "ensure_resident", lambda *a: pytest.fail("no transition to wake"))
    result = routes.handle_qjobs_resume({"only_source": "a_council_auto"})
    assert result["ok"] and not result["resumed"]
    assert not result.get("wake_queued")
    assert control.resume_token(handler) == token


def test_manual_resume_can_wake_unpaused_resident(handler, monkeypatch):
    monkeypatch.setattr(control, "ensure_resident", lambda *a: {"ok": True})
    result = routes.handle_qjobs_resume({})
    assert result["ok"] and result["wake_queued"]


def test_busy_embed_cannot_pin_next_lane_forever(resident, monkeypatch):
    import clm_qnight_common as common
    monkeypatch.setattr(common, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "distill_pending", lambda: 42)
    monkeypatch.setattr(resident, "resume_pending", lambda: False)
    monkeypatch.setattr(resident, "has_work", lambda: True)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: True)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: True)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: True)
    calls = []
    monkeypatch.setattr(resident, "run_qnight_low", lambda **kw: calls.append(kw) or True)
    assert [resident._cycle_with_backoff() for _ in range(4)] == ["ran", "paused(embed)", "ran", "paused(embed)"]
    assert len(calls) == 2 and all(not c.get("p5_only") for c in calls)


@pytest.mark.parametrize("supplied", ["x" * 32, "minted", "", "wrong"])
def test_backend_switch_propagates_capability_without_weakening_guard(handler, monkeypatch, supplied):
    monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", "1")
    monkeypatch.setenv("CLM_QAGENT_CONTROL_TOKEN", "x" * 32)
    calls = []
    def forward(method, path, *a, **kw):
        calls.append((method, path))
        return {"ok": True, "provider": {"base_url": "https://example.invalid/v1"}}
    monkeypatch.setattr(routes, "_qagent_forward", forward)
    body = {"backend": "api", "model_id": "test", "api_key": "synthetic"}
    monkeypatch.setattr(routes, "_control_capability", None)
    routes.initialize_qagent_control()
    allowed = supplied in ("minted", "x" * 32)
    token = routes.qagent_control_token() if supplied == "minted" else supplied
    result = routes.handle_qnight_backend(body, control_token=token)
    assert result["ok"] is allowed
    assert any(m == "PUT" for m, _ in calls) is allowed
    assert (handler / "qsleep/ledger/qnight_backend.json").exists() is allowed


def test_backend_switch_http_preserves_header_capability():
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and isinstance(n.func, ast.Name) and n.func.id == "handle_qnight_backend"]
    assert calls
    assert all(any(k.arg == "control_token" and "X-ToolQ-Control-Token" in ast.unparse(k.value)
                   for k in call.keywords) for call in calls)


def test_cli_backend_does_not_require_provider_save(handler, monkeypatch):
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("CLI must not save API provider"))
    result = routes.handle_qnight_backend({"backend": "cli", "model_id": "test"})
    assert result["ok"]


@pytest.mark.parametrize("age", [3600, 21600 + 299, 21600 + 301])
@pytest.mark.parametrize("birth_known", [True, False])
def test_qnight_live_hung_reclaim_matches_pass_deadline_and_owner(monkeypatch, tmp_path, age, birth_known):
    """WHY: elapsed age proves neither a hang nor authority to terminate a live pass."""
    import os
    import time
    from types import SimpleNamespace
    from clm_lib import runlock
    from clm_lib.qnight_control import QNIGHT_PASS_TIMEOUT_SEC
    assert QNIGHT_PASS_TIMEOUT_SEC == 21600
    pid = 987654
    lock = tmp_path / "q_runlock_qnight.lock"
    lock.write_text("%d|%d" % (pid, int(time.time()) - age))
    stamp = time.time() - age
    os.utime(lock, (stamp, stamp))
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path))
    monkeypatch.setattr(runlock, "_lock_holder_alive", lambda *a: True)
    monkeypatch.setattr(runlock, "_birth_matches", lambda *a, **k: True if birth_known else None)
    monkeypatch.setattr(runlock, "_reclaim_grace_s", lambda: 300)
    calls = []
    monkeypatch.setattr(runlock.subprocess, "run", lambda cmd, **k: calls.append(cmd) or SimpleNamespace(returncode=0))
    monkeypatch.setattr(runlock, "_pid_alive", lambda _: False)
    monkeypatch.setattr(runlock.atexit, "register", lambda *a: None)
    got = runlock.acquire_singleton_lock("qnight", stale_after_s=QNIGHT_PASS_TIMEOUT_SEC, reclaim_tree=True)
    assert got is None
    assert calls == [], "WHY: only the owning watchdog may cancel a live pass"
    assert lock.read_text().startswith(str(pid) + "|")


def test_runner_lock_uses_same_bound_as_resident(monkeypatch, tmp_path):
    from clm_lib.qnight_control import QNIGHT_PASS_TIMEOUT_SEC
    monkeypatch.setenv("QNIGHT_PASS_ID", "round10-a5-test-run")
    tree = ast.parse((ROOT / "qsleep/bin/clm_qnight_runner.py").read_text(encoding="utf-8-sig"))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    end = next(i for i, n in enumerate(fn.body) if isinstance(n, ast.Assign)
               and any(isinstance(t, ast.Name) and t.id == "ap" for t in n.targets))
    fn.body = fn.body[:end]
    calls = []
    # main() prologue (runner) resolves these globals from the exec namespace:
    # os (Frame env + QNIGHT_PASS_ID lookup) and time (Frame clocks).
    # Third prologue name: new_run_id (runner:2615, from state_io) -- bypassed
    # via the QNIGHT_PASS_ID env set above, because state_io lives in qsleep/
    # and is not importable from this test context (plan fallback route).
    ns = {"HOME": tmp_path, "json": json, "_emit_result": lambda *a, **k: None,
          "os": os, "time": time,
          "acquire_singleton_lock": lambda *a, **k: calls.append(k)}
    exec(compile(ast.fix_missing_locations(ast.Module(body=[fn], type_ignores=[])), "<main>", "exec"), ns)
    assert ns["main"]() == 3
    (kwargs,) = calls
    assert callable(kwargs["prepare_owner"])
    assert kwargs["stale_after_s"] == QNIGHT_PASS_TIMEOUT_SEC
    assert kwargs["reclaim_tree"] is True
