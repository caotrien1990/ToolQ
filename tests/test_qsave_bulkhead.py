# -*- coding: utf-8 -*-
"""QSAVE S3 - M4 bulkhead verification (plan FINAL S3(C), draft 15.3).

Enrichment raising still returns a 200-shaped forwarded reply with
dormant_state_unknown true, dormant keys ABSENT, control present, and an M15
record with degraded=True. Forward FAILURE PACKETS propagate UNCHANGED.
No live I/O: forward, _bind_api_globals and _dormant_provider_state are stubbed.
"""
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))

import clm_lib.routes_write as rw
import clm_lib.handler_health as hh

FORWARDED = {"ok": True, "provider": {"name": "stub", "version": "1"}}
DOWN = {"ok": False, "error_name": "QAGENT_DOWN", "retryable": True}


@pytest.fixture
def sealed(monkeypatch):
    """Save/restore every global the bulkhead leg mutates."""
    saved = {k: getattr(rw, k) for k in ("_qagent_forward", "_bind_api_globals",
                                         "_dormant_provider_state", "_record_handler_error",
                                         "_control_disabled")}
    rec = hh._RECENT
    counted = list(rec._counted)
    degraded = list(rec._degraded)
    counters = (rec._dropped, rec._evicted, rec._snapshot_failures, rec._last_good)
    monkeypatch.setattr(rw, "_qagent_forward", lambda *a, **k: dict(FORWARDED))
    monkeypatch.setattr(rw, "_control_disabled", lambda: False)
    yield
    for k, v in saved.items():
        setattr(rw, k, v)
    rec._counted.clear(); rec._counted.extend(counted)
    rec._degraded.clear(); rec._degraded.extend(degraded)
    rec._dropped, rec._evicted, rec._snapshot_failures, rec._last_good = counters


def _record_spy(monkeypatch):
    calls = []
    monkeypatch.setattr(rw, "_record_handler_error",
                        lambda *a, **k: calls.append((a, k)))
    return calls


def test_enrichment_raise_keeps_forwarded_reply(sealed, monkeypatch):
    calls = _record_spy(monkeypatch)
    monkeypatch.setattr(rw, "HOME", Path("/tmp/qsave-bulkhead"), raising=False)
    monkeypatch.setattr(rw, "_bind_api_globals", lambda: None)
    def boom(_home):
        raise RuntimeError("enrichment-boom")
    monkeypatch.setattr(rw, "_dormant_provider_state", boom)
    reply = rw.handle_qagent_status({})
    assert reply.get("ok") is True
    assert reply["provider"] == FORWARDED["provider"]
    assert reply["dormant_state_unknown"] is True
    assert "has_dormant_saved_config" not in reply
    assert "dormant_unreadable" not in reply
    assert reply["control"] == {"kill_switch": False}
    assert len(calls) == 1
    assert calls[0][0] == ("/qagent_status", "RuntimeError")
    assert calls[0][1] == {"degraded": True}


def test_bind_raise_degrades_same_shape(sealed, monkeypatch):
    calls = _record_spy(monkeypatch)
    def boom():
        raise OSError("bind-boom")
    monkeypatch.setattr(rw, "_bind_api_globals", boom)
    monkeypatch.setattr(rw, "_dormant_provider_state", lambda _h: {"untouched": True})
    reply = rw.handle_qagent_status({})
    assert reply.get("ok") is True
    assert reply["provider"] == FORWARDED["provider"]
    assert reply["dormant_state_unknown"] is True
    assert "has_dormant_saved_config" not in reply
    assert "dormant_unreadable" not in reply
    assert "untouched" not in reply
    assert reply["control"] == {"kill_switch": False}
    assert len(calls) == 1
    assert calls[0][0] == ("/qagent_status", "OSError")
    assert calls[0][1] == {"degraded": True}


def test_forward_failure_packet_propagates_unchanged(sealed, monkeypatch):
    calls = _record_spy(monkeypatch)
    monkeypatch.setattr(rw, "_qagent_forward", lambda *a, **k: dict(DOWN))
    def must_not_run():
        raise AssertionError("enrichment must be skipped on non-ok reply")
    monkeypatch.setattr(rw, "_bind_api_globals", must_not_run)
    monkeypatch.setattr(rw, "_dormant_provider_state", must_not_run)
    reply = rw.handle_qagent_status({})
    assert all(reply[k] == v for k, v in DOWN.items())
    assert reply["control"] == {"kill_switch": False}
    assert "dormant_state_unknown" not in reply
    assert calls == []


def test_real_binding_records_degraded(sealed, monkeypatch):
    """The module-level binding (not a spy) lands in the M15 store."""
    rec = hh._RECENT
    before = len(rec._degraded)
    monkeypatch.setattr(rw, "HOME", Path("/tmp/qsave-bulkhead"), raising=False)
    monkeypatch.setattr(rw, "_bind_api_globals", lambda: None)
    def boom(_home):
        raise ValueError("module-binding-boom")
    monkeypatch.setattr(rw, "_dormant_provider_state", boom)
    assert rw._HANDLER_RECORD_NOOP is False
    reply = rw.handle_qagent_status({})
    assert reply["dormant_state_unknown"] is True
    assert len(rec._degraded) == before + 1
    assert rec._degraded[-1][1:4] == ("/qagent_status", "ValueError", True)