# pyright: reportAttributeAccessIssue=false
"""ST06 ops_progress qsleep_progress dead-PID fence.

Invariant: qsleep_progress.json running=true + qremer_running
+ dead pid must NOT reach /ops/progress as running:true.

P%5 fixes embed.running via _p5_from_embed_flag. Sleep progress
is still read raw (rj('qsleep_progress.json')). Handover #4:
qremer_running pid 39364 DEAD still looked live.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def _load_routes():
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    path = BIN / "clm_lib" / "routes_read.py"
    spec = importlib.util.spec_from_file_location("test_st06_qsleep_prog_routes", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _seed_ledger(tmp_path):
    led = tmp_path / "qsleep" / "ledger"
    led.mkdir(parents=True)
    prog = {
        "running": True,
        "job": "qsleep",
        "step": "qremer_running",
        "cluster": "qs-20260908-deadpid",
        "pid": 39364,
        "loop": 1,
        "updated_at": "2026-09-08T00:00:00Z",
    }
    (led / "qsleep_progress.json").write_text(
        json.dumps(prog), encoding="utf-8"
    )
    return led


def test_ops_progress_qsleep_dead_pid_is_not_running(tmp_path, monkeypatch):
    rr = _load_routes()
    _seed_ledger(tmp_path)
    import clm_lib.runlock as _l
    monkeypatch.setattr(_l, "_pid_alive", lambda pid: False)
    rr._bind_api_globals = lambda: None
    rr.HOME = tmp_path
    monkeypatch.setattr(rr, "_distill_progress", lambda: None)
    monkeypatch.setattr(rr, "_qgen_heartbeat", lambda led: None)
    # handle_ops_progress calls _embed_throughput() (fail-open urlopen to
    # 127.0.0.1:8088/slots and :8093) and mode_manager.llama_status()
    # (:8088/v1/models). Stub both; no assertion inspects out["embed"]/out["llama"].
    monkeypatch.setattr(rr, "_embed_throughput", lambda: {})
    import types as _types
    monkeypatch.setitem(sys.modules, "mode_manager", _types.SimpleNamespace(
        llama_status=lambda: {"state": "ready"}, read_mode=lambda: {},
        job_running_snapshot=lambda: False))
    class _State:
        def apply_derived(self, state, **k):
            return state
    monkeypatch.setattr(rr, "_load_state_io", lambda: _State())
    got = rr.handle_ops_progress({})
    qs = got.get("qsleep") or {}
    assert qs ["running"] is False, qs
    assert qs.get("reason") == "dead_pid"
    assert qs.get("pid") == 39364
    assert qs.get("step") == "qremer_running"
