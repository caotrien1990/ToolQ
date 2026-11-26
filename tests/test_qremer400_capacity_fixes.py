# -*- coding: utf-8 -*-
"""WHY: QNIGHT_QREMER400 (2026-11-26) - a deterministic server-capacity 400
(exceed_context_size_error, n_ctx=2048 after an out-of-band relaunch) was
retried blindly 3x, logged without its body, classified json_corrupt, and
quarantined HEALTHY raw groups as invalid for 24h while the pass budget burned.

Each test pins one link of the fix chain:
  fix 2  preflight /props shrinks context or raises BackendCapacityError once;
  fix 3  the 400 body is logged, capacity != json_corrupt, json_error_count
         is not charged, and defer kind=backend gets a short cooldown;
  fix 4  3 consecutive capacity faults open the circuit breaker;
  fix 1b the watchdog reports /props-vs-ledger drift without touching either.
"""
from __future__ import annotations

import io
import json
import os
import sys
import time
import http.client
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT / "qsleep" / "controller", ROOT / "qsleep" / "schema",
           ROOT / "qsleep" / "ledger", ROOT / "qsleep", ROOT / "qsleep" / "bin"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import loop_orchestrator as lo  # noqa: E402
import clm_qnight_runner as qnight  # noqa: E402
import _http_deadline as hd  # noqa: E402

CAPACITY_BODY = json.dumps({"error": {
    "code": 400,
    "message": "request (2875 tokens) exceeds the available context size (2048 tokens), try increasing it",
    "type": "exceed_context_size_error", "n_prompt_tokens": 2875, "n_ctx": 2048}})


# ── fix 3: classification ────────────────────────────────────────────

def test_capacity_error_classifies_distinctly_and_transient():
    exc = lo.BackendCapacityError("api_context_exceeded: " + CAPACITY_BODY[:120])
    assert lo._classify_phase_error(exc) == "api_context_exceeded"
    assert "api_context_exceeded" in lo._TRANSIENT_PHASE_REASONS
    # substring fallback for a stringified server body
    assert lo._classify_phase_error(RuntimeError(CAPACITY_BODY)) == "api_context_exceeded"


def test_plain_400_without_capacity_body_still_json_corrupt():
    # regression: the old fallthrough must stay for genuinely unknown faults
    assert lo._classify_phase_error(RuntimeError("HTTP Error 400: Bad Request")) == "json_corrupt"


def test_capacity_body_detection():
    assert lo._capacity_error_body(CAPACITY_BODY) is True
    assert lo._capacity_error_body(json.dumps({"error": {"type": "invalid_request_error"}})) is False
    assert lo._capacity_error_body("") is False
    assert lo._capacity_error_body("not json at all") is False
    assert lo._capacity_error_body("exceeds the available context size") is True


def test_stop_does_not_charge_json_error_count_for_capacity(tmp_path):
    state = {"json_error_count": 0}
    meta = lo._stop_on_phase_error(tmp_path, state, lo.BackendCapacityError("api_context_exceeded"))
    assert state["json_error_count"] == 0, "capacity is the backend fault, not bad JSON"
    assert meta["stopped_reason"] == "api_context_exceeded"
    assert meta["bail_out"] is True


def test_stop_still_charges_other_transients(tmp_path):
    # regression: hermes_timeout kept its old json_error_count charge
    state = {"json_error_count": 0}
    lo._stop_on_phase_error(tmp_path, state, RuntimeError("hermes_timeout"))
    assert state["json_error_count"] == 1


# ── fix 3: runner defer kind=backend ─────────────────────────────────

def test_retry_kind_backend_accepted_and_text_fallback():
    assert qnight._retry_kind("api_context_exceeded", "backend") == "backend"
    assert "backend" in qnight._RETRY_KINDS
    # text-only path (no producer kind) must not quarantine capacity as invalid
    assert qnight._retry_kind("HTTP 400 exceed_context_size_error", None) == "recoverable"


def test_defer_backend_short_cooldown_never_quarantines(tmp_path):
    path = tmp_path / "failed.jsonl"
    for _ in range(5):
        qnight._defer_group(path, [1, 2], "api_context_exceeded", kind="backend")
    entries = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines()]
    assert len(entries) == 5
    for e in entries:
        assert e["kind"] == "backend"
        assert e["next_retry_at"] - e["failed_at"] <= qnight._BACKEND_DEFER_SEC
        assert "quarantined" not in e, "healthy raw groups must never be quarantined for capacity"


def test_defer_invalid_still_quarantines_after_cap(tmp_path):
    # regression: the invalid-data quarantine path is unchanged
    path = tmp_path / "failed.jsonl"
    for _ in range(qnight.MAX_INVALID_ATTEMPTS):
        qnight._defer_group(path, [7], "json_corrupt", kind="invalid")
    last = json.loads(path.read_text(encoding="utf-8").splitlines()[-1])
    assert last.get("quarantined") == 1


def test_kick_emits_backend_kind_for_capacity_bail():
    src = (ROOT / "qsleep" / "controller" / "kick_qsleep.py").read_text(encoding="utf-8-sig")
    assert 'if reason == \'api_context_exceeded\'' in src
    assert '"retry_kind": "backend"' in src


# ── fix 2: preflight ─────────────────────────────────────────────────

def test_prompt_budget_override_shrinks_context(tmp_path):
    packet = tmp_path / "raw_packet.json"
    packet.write_text("y" * 50000, encoding="utf-8")
    task = {"raw_packet_path": str(packet)}
    default = lo._api_prompt_with_context("BASE", task, tmp_path)
    shrunk = lo._api_prompt_with_context("BASE", task, tmp_path, char_budget_override=200)
    assert len(shrunk) < len(default)
    assert shrunk.startswith("BASE")
    assert len(default) > 35000  # default budget = 3000*3*4 = 36000 chars


def test_preflight_raises_once_when_base_prompt_cannot_fit(tmp_path, monkeypatch):
    monkeypatch.setenv("QSLEEP_API_ATTEMPTS", "1")
    monkeypatch.setenv("QSLEEP_DISTILL_MODEL", "test-model")
    monkeypatch.setattr(lo, "_extract_task_from_prompt", lambda p: {})
    monkeypatch.setattr(lo, "_api_capacity_props", lambda url, rd, ph: (2048, 4))
    events = []
    monkeypatch.setattr(lo, "_log_event", lambda rd, ev, **kw: events.append(ev))
    with pytest.raises(lo.BackendCapacityError):
        lo._run_api_model("x" * 30000, tmp_path, 60, "qremer")
    assert "api_context_preflight_shrink" not in events


def test_preflight_shrinks_inline_context_to_fit(tmp_path, monkeypatch):
    packet = tmp_path / "raw_packet.json"
    packet.write_text("y" * 40000, encoding="utf-8")
    task = {"raw_packet_path": str(packet), "output_file": "qremer.json"}
    monkeypatch.setenv("QSLEEP_API_ATTEMPTS", "1")
    monkeypatch.setenv("QSLEEP_DISTILL_MODEL", "test-model")
    monkeypatch.setattr(lo, "_extract_task_from_prompt", lambda p: task)
    monkeypatch.setattr(lo, "_api_capacity_props", lambda url, rd, ph: (2048, 4))
    events = []
    monkeypatch.setattr(lo, "_log_event", lambda rd, ev, **kw: events.append((ev, kw)))
    captured = []
    def fake_urlopen(req, deadline):
        captured.append(json.loads(req.data.decode("utf-8")))
        raise urllib.error.URLError("stop-after-preflight")
    monkeypatch.setattr(hd, "urlopen_deadline", fake_urlopen)
    with pytest.raises(urllib.error.URLError):
        lo._run_api_model("BASE " * 100, tmp_path, 60, "qremer")
    assert any(ev == "api_context_preflight_shrink" for ev, _ in events)
    sent = captured[0]["messages"][0]["content"]
    assert len(sent) < 10000, "inline context must shrink to the live n_ctx"
    assert sent.startswith("BASE")


def test_capacity_400_raises_immediately_without_blind_retry(tmp_path, monkeypatch):
    monkeypatch.setenv("QSLEEP_API_ATTEMPTS", "3")
    monkeypatch.setenv("QSLEEP_DISTILL_MODEL", "test-model")
    monkeypatch.setattr(lo, "_extract_task_from_prompt", lambda p: {})
    monkeypatch.setattr(lo, "_api_capacity_props", lambda url, rd, ph: None)
    events = []
    monkeypatch.setattr(lo, "_log_event", lambda rd, ev, **kw: events.append((ev, kw)))
    calls = []
    def fake_urlopen(req, deadline):
        calls.append(1)
        raise urllib.error.HTTPError("http://x", 400, "Bad Request", http.client.HTTPMessage(),
                                     io.BytesIO(CAPACITY_BODY.encode("utf-8")))
    monkeypatch.setattr(hd, "urlopen_deadline", fake_urlopen)
    with pytest.raises(lo.BackendCapacityError):
        lo._run_api_model("short prompt", tmp_path, 60, "qremer")
    assert len(calls) == 1, "a deterministic capacity 400 must never be retried"
    retry_events = [kw for ev, kw in events if ev == "api_retry"]
    assert retry_events and "exceed_context_size_error" in retry_events[0].get("error_body", "")


def test_non_capacity_400_keeps_retry_and_logs_body(tmp_path, monkeypatch):
    monkeypatch.setenv("QSLEEP_API_ATTEMPTS", "3")
    monkeypatch.setenv("QSLEEP_DISTILL_MODEL", "test-model")
    monkeypatch.setattr(lo, "_extract_task_from_prompt", lambda p: {})
    monkeypatch.setattr(lo, "_api_capacity_props", lambda url, rd, ph: None)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    events = []
    monkeypatch.setattr(lo, "_log_event", lambda rd, ev, **kw: events.append((ev, kw)))
    calls = []
    body = json.dumps({"error": {"type": "invalid_request_error", "message": "bad field"}})
    def fake_urlopen(req, deadline):
        calls.append(1)
        raise urllib.error.HTTPError("http://x", 400, "Bad Request", http.client.HTTPMessage(),
                                     io.BytesIO(body.encode("utf-8")))
    monkeypatch.setattr(hd, "urlopen_deadline", fake_urlopen)
    with pytest.raises(urllib.error.HTTPError):
        lo._run_api_model("short prompt", tmp_path, 60, "qremer")
    assert len(calls) == 3, "non-capacity faults keep the bounded retry"
    retry_events = [kw for ev, kw in events if ev == "api_retry"]
    assert len(retry_events) == 3
    assert all("invalid_request_error" in kw.get("error_body", "") for kw in retry_events)


# ── fix 4: circuit breaker in run_qsleep_loop ────────────────────────

def _patch_loop_env(monkeypatch, tmp_path, kick_results):
    led = tmp_path / "qsleep" / "ledger"
    led.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(qnight, "HOME", tmp_path)
    monkeypatch.setattr(qnight, "LEDGER", led)
    monkeypatch.setattr(qnight, "_PASS_FRAME", None)
    monkeypatch.setattr(qnight, "_load_deferred_raw", lambda p: set())
    monkeypatch.setattr(qnight, "qpause_requested", lambda: False)
    monkeypatch.setattr(qnight, "_runner_interactive_checkpoint", lambda: False)
    monkeypatch.setattr(qnight, "_drain_published_queues", lambda qroot: ({}, {}, False, None))
    monkeypatch.setattr(qnight, "_resolve_distill_env", lambda: ({}, "api", "test-model"))
    selection = {
        "groups": [{"raw_ids": [i], "zone": "Z"} for i in range(len(kick_results))],
        "eligible_groups_total": len(kick_results), "eligible_raw_total": len(kick_results),
        "eligible_by_zone": {}, "selected_by_zone": {}, "zone_quota_default": 0,
        "zone_quotas": {}, "group_size": 1,
    }
    monkeypatch.setattr(qnight, "_select_qsleep_groups", lambda *a, **kw: selection)
    seq = iter(kick_results)
    def fake_capture(cmd, timeout, env=None):
        return (0, json.dumps(next(seq)), "", None)
    monkeypatch.setattr(qnight, "_run_capture_tree", fake_capture)
    seals = []
    monkeypatch.setattr(qnight, "_seal_budget", lambda phase, payload: seals.append(payload))
    return led, seals


def test_breaker_opens_after_three_consecutive_capacity_faults(tmp_path, monkeypatch):
    bail = {"bail": "api_context_exceeded", "retry_kind": "backend"}
    led, seals = _patch_loop_env(monkeypatch, tmp_path, [bail] * 10)
    res = qnight.run_qsleep_loop(10)
    assert res["ok"] is False
    assert res["error_name"] == "QSLEEP_BACKEND_CAPACITY"
    assert res["groups_tried"] == 3, "breaker must stop the phase, not burn the budget"
    assert res["not_attempted"] == "backend_capacity_circuit_open"
    assert seals and seals[0]["error_name"] == "QSLEEP_BACKEND_CAPACITY"
    entries = [json.loads(l) for l in (led / "qsleep_failed_groups.jsonl").read_text(encoding="utf-8").splitlines()]
    assert len(entries) == 3 and all(e["kind"] == "backend" for e in entries)
    log_text = (led / "qsleep.log").read_text(encoding="utf-8")
    assert "backend_capacity_circuit_open" in log_text


def test_breaker_resets_on_intervening_success(tmp_path, monkeypatch):
    bail = {"bail": "api_context_exceeded", "retry_kind": "backend"}
    ok = {"ok": True, "approved": 1, "cluster_id": "c1"}
    results = [bail, bail, ok, bail, bail, bail, bail]
    led, seals = _patch_loop_env(monkeypatch, tmp_path, results)
    res = qnight.run_qsleep_loop(7)
    assert res["error_name"] == "QSLEEP_BACKEND_CAPACITY"
    assert res["groups_tried"] == 6, "the ok at position 3 resets the streak"


def test_non_capacity_errors_do_not_open_breaker(tmp_path, monkeypatch):
    bad = {"error": "json_corrupt: bad output", "retry_kind": "invalid"}
    led, seals = _patch_loop_env(monkeypatch, tmp_path, [bad] * 6)
    res = qnight.run_qsleep_loop(6)
    assert res["groups_tried"] == 6
    assert res["error_name"] == "QSLEEP_GROUP_FAILED"
    assert res.get("not_attempted") != "backend_capacity_circuit_open"


# ── fix 1b: watchdog capacity drift ──────────────────────────────────

class _FakeResp:
    def __init__(self, payload):
        self._b = json.dumps(payload).encode("utf-8")
    def read(self, n=-1):
        return self._b
    def __enter__(self):
        return self
    def __exit__(self, *a):
        return False


def _watchdog():
    import model_sync_watchdog as wd
    return wd


def test_watchdog_reports_ctx_and_slot_drift(tmp_path, monkeypatch):
    wd = _watchdog()
    ledger = tmp_path / "llama_launch_8088.json"
    ledger.write_text(json.dumps({"pid": os.getpid(), "args": "-c 32768 --parallel 1"}), encoding="utf-8")
    before = ledger.read_bytes()
    monkeypatch.setattr(wd, "LLAMA_LEDGER", ledger)
    props = {"default_generation_settings": {"n_ctx": 2048}, "total_slots": 4}
    monkeypatch.setattr("urllib.request.urlopen", lambda url, timeout=0: _FakeResp(props))
    actions = []
    status = wd._capacity_drift_check(actions)
    assert status == "drift"
    joined = ";".join(actions)
    assert "n_ctx live=2048 ledger=32768" in joined
    assert "total_slots live=4 ledger=1" in joined
    assert ledger.read_bytes() == before, "watchdog must never hand-edit the ledger"


def test_watchdog_ok_when_capacity_matches(tmp_path, monkeypatch):
    wd = _watchdog()
    ledger = tmp_path / "llama_launch_8088.json"
    ledger.write_text(json.dumps({"pid": os.getpid(), "args": "-c 32768 --parallel 1"}), encoding="utf-8")
    monkeypatch.setattr(wd, "LLAMA_LEDGER", ledger)
    props = {"default_generation_settings": {"n_ctx": 32768}, "total_slots": 1}
    monkeypatch.setattr("urllib.request.urlopen", lambda url, timeout=0: _FakeResp(props))
    actions = []
    assert wd._capacity_drift_check(actions) == "ok"
    assert actions == [], "ok must not flip the existing drift=y/n semantics"


def test_watchdog_flags_out_of_band_owner_when_ledger_pid_gone(tmp_path, monkeypatch):
    wd = _watchdog()
    ledger = tmp_path / "llama_launch_8088.json"
    ledger.write_text(json.dumps({"pid": 999999999, "args": "-c 32768 --parallel 1"}), encoding="utf-8")
    monkeypatch.setattr(wd, "LLAMA_LEDGER", ledger)
    props = {"default_generation_settings": {"n_ctx": 32768}, "total_slots": 1}
    monkeypatch.setattr("urllib.request.urlopen", lambda url, timeout=0: _FakeResp(props))
    actions = []
    status = wd._capacity_drift_check(actions)
    assert status == "drift"
    assert any("ledger_pid" in a for a in actions)


def test_watchdog_props_unreachable_and_ledger_missing(tmp_path, monkeypatch):
    wd = _watchdog()
    def boom(url, timeout=0):
        raise OSError("connection refused")
    monkeypatch.setattr("urllib.request.urlopen", boom)
    actions = []
    assert wd._capacity_drift_check(actions) == "props_unreachable"
    assert actions and "props_unreachable" in actions[0]
    monkeypatch.setattr("urllib.request.urlopen", lambda url, timeout=0: _FakeResp(
        {"default_generation_settings": {"n_ctx": 32768}, "total_slots": 1}))
    monkeypatch.setattr(wd, "LLAMA_LEDGER", tmp_path / "absent.json")
    actions = []
    assert wd._capacity_drift_check(actions) == "ledger_missing"

