"""Leftover Codo P0/P1 isolated tests (2026-09-02).

Covers disk patches only. Never touches live librarian.db or qnight_state.json.
"""
from __future__ import annotations

import importlib.util
import inspect
import json
import sys
import urllib.request
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "qsleep" / "bin"
sys.path.insert(0, str(ROOT / "qsleep"))

from state_io import apply_derived  # noqa: E402


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def runner():
    return _load("clm_qnight_runner_leftover", BIN / "clm_qnight_runner.py")


@pytest.fixture(scope="module")
def resident():
    return _load("clm_qnight_resident_leftover", BIN / "clm_qnight_resident.py")


def _resume_decision(previous, runner):
    # Mirrors the leftover-P1 block in runner.main (mint run_id BEFORE copy) for the
    # run_id half ONLY. The results half now DELEGATES to runner._carry_results,
    # because a hand-written copy of it drifted silently once already: the real
    # function tags every inherited entry with carried_from_pass, this mirror kept
    # returning an untagged dict, and every assertion in this file stayed green while
    # describing behaviour the producer no longer had. Delegating means any future
    # change to how a pass carries results breaks THIS file -- which is the point.
    prior_run = str(previous.get("run_id") or "").strip()
    resumable = bool(prior_run) and previous.get("status") in (
        "running", "paused", "failed", "partial",
    )
    run_id = prior_run if resumable else "NEW"
    results = runner._carry_results(previous) if resumable else {}
    return resumable, run_id, results
    return resumable, run_id, results


def test_classify_leftover_quality_reasons_are_invalid(runner):
    for reason in ("no_converge", "no_approved", "self_log",
                   "no_converge: cluster=raw-1", "unknown_quality_fail"):
        assert runner._classify_reason(reason) == "invalid", reason
    assert runner._classify_reason("kick_timeout") == "recoverable"
    assert runner._classify_reason("hermes_timeout") == "recoverable"
    assert "no_converge" in runner._INVALID_REASONS
    assert "no_approved" in runner._INVALID_REASONS
    assert "self_log" in runner._INVALID_REASONS


def test_no_converge_quarantines_after_max(runner, tmp_path):
    fp = tmp_path / "failed.jsonl"
    for _ in range(runner.MAX_INVALID_ATTEMPTS):
        runner._defer_group(fp, [2167584], "no_converge")
    recs = [json.loads(x) for x in fp.read_text(encoding="utf-8").splitlines() if x.strip()]
    last = recs[-1]
    assert last["kind"] == "invalid"
    assert last["quarantined"] == 1
    assert last["attempt_count"] == runner.MAX_INVALID_ATTEMPTS


def test_live_apply_generation_fail_closed_without_field(runner, resident, monkeypatch):
    monkeypatch.setattr(runner, "urlopen_deadline", lambda req, deadline: urllib.request.urlopen(req))
    import _http_deadline
    monkeypatch.setattr(_http_deadline, "urlopen_deadline", lambda req, deadline: urllib.request.urlopen(req))
    class _Resp:
        def __init__(self, body: bytes):
            self._body = body
            self.headers = {}
            self.length = 0
            self.chunked = False

        def read(self, size=-1):
            return self._body if size < 0 else self._body[:size]

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    monkeypatch.setattr(
        urllib.request, "urlopen",
        lambda *a, **k: _Resp(b'{"ok":true,"pid":14020}'),
    )
    assert runner._live_apply_generation() == ""
    assert resident._live_apply_generation() == ""

    monkeypatch.setattr(
        urllib.request, "urlopen",
        lambda *a, **k: (_ for _ in ()).throw(OSError("refused")),
    )
    assert runner._live_apply_generation() == ""
    assert resident._live_apply_generation() == ""

    monkeypatch.setattr(
        urllib.request, "urlopen",
        lambda *a, **k: _Resp(b'{"generation":"ca82954c5acf"}'),
    )
    assert runner._live_apply_generation() == "ca82954c5acf"
    assert resident._live_apply_generation() == "ca82954c5acf"


def test_kick_timeout_default_is_7200(runner):
    src = inspect.getsource(runner.run_qsleep_loop)
    assert 'QSLEEP_KICK_TIMEOUT_SEC", "7200"' in src


def test_stale_abandoned_new_run_drops_leftover_results(runner):
    previous = apply_derived(
        {
            "run_id": "qnight-old",
            "status": "stale_abandoned",
            "running": False,
            "results": {
                "p4_purge_apply": {"applied": 423},
                "p5_embed": {"inserted": 1948},
            },
            "heartbeat_at": "2026-08-01T00:00:00Z",
            "current_worker": {
                "pid": 32288,
                "run_id": "qnight-old",
                "phase": "p5_embed",
                "heartbeat_at": "2026-08-01T00:00:00Z",
            },
        },
        pid_alive_fn=lambda _pid: False,
        stale_seconds=1800,
    )
    assert previous["status"] == "stale_abandoned"
    resumable, run_id, results = _resume_decision(previous, runner)
    assert resumable is False
    assert run_id == "NEW"
    assert results == {}


def test_live_partial_run_keeps_results(runner):
    previous = {
        "run_id": "qnight-live",
        "status": "partial",
        "updated_at": "2026-09-21T21:47:50Z",
        "results": {"p4_purge_apply": {"applied": 1}},
    }
    resumable, run_id, results = _resume_decision(previous, runner)
    assert resumable is True
    assert run_id == "qnight-live"
    # A carried entry MUST arrive TAGGED. A resume reuses the prior run_id on purpose,
    # so carried_from_pass is the only thing separating "this phase ran in this pass"
    # from "this phase was inherited". Asserting the bare {"applied": 1} here is exactly
    # what let the old hand-written mirror drift away from runner._carry_results while
    # every assertion in this file stayed green.
    assert results == {"p4_purge_apply": {"applied": 1,
                                         "carried_from_pass": "2026-09-21T21:47:50Z"}}
    # The tag must never be written back into the prior state dict.
    assert previous["results"]["p4_purge_apply"] == {"applied": 1}
