"""WHY: a reader's renewed lease must defer model work without blaming raw content."""
import pytest
from clm_lib import interactive_hold as hold
from test_qsleep_audit_clean_lease_ttl import lo


def test_model_wait_has_phase_budget_and_never_runs_under_hold(tmp_path, monkeypatch):
    monkeypatch.delenv("QSLEEP_QREMER_TIMEOUT_SEC", raising=False)
    monkeypatch.delenv("QSLEEP_HERMES_TIMEOUT_SEC", raising=False)
    monkeypatch.setenv("QSLEEP_DISTILL_BACKEND", "local")
    monkeypatch.setattr(hold, "active", lambda *a: True)
    waits, logs = [], []
    monkeypatch.setattr(hold, "wait_clear", lambda **kw: waits.append(kw) or 2.)
    monkeypatch.setattr(lo, "_log_event", lambda *a, **kw: logs.append((a, kw)))
    monkeypatch.setattr(lo, "_run_api_model", lambda *a: pytest.fail("LLM while reader active"))
    with pytest.raises(Exception) as caught:
        lo._run_hermes("fixture", tmp_path, timeout=2, phase="qremer")
    assert lo._classify_phase_error(caught.value) == "interactive_deferred"
    assert waits[0]["max_wait"] == 2.
    assert logs[-1][1]["waited_s"] == 2.


def test_yield_deferral_does_not_increment_data_error_counters(tmp_path, monkeypatch):
    state = {"json_error_count": 0}
    meta = {}
    monkeypatch.setattr(lo, "_update_meta", lambda _, **kw: meta.update(kw))
    monkeypatch.setattr(lo, "_load_meta", lambda _: dict(meta))
    monkeypatch.setattr(lo, "check_stop", lambda *a: pytest.fail("data stop policy on reader yield"))
    error_cls = getattr(lo, "InteractiveYieldDeferred", RuntimeError)
    result = lo._stop_on_phase_error(tmp_path, state, error_cls("interactive"))
    assert state["json_error_count"] == 0
    assert result["stopped_reason"] == "interactive_deferred"
    assert result["stopped_reason"] in lo._TRANSIENT_PHASE_REASONS
