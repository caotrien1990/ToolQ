"""WHY: a mid-phase reader yield is unfinished work, not poison input or success."""
from contextlib import ExitStack
from unittest.mock import MagicMock, patch

from test_dra0203_ownership import kick, _kick_happy_patches
from test_qnight_runner_p5_regressions import runner
from test_ws2_distill_pending import _qsleep_pass
from test_qsleep_audit_clean_lease_ttl import lo


def test_kick_reports_typed_defer_and_releases_own_lease(tmp_path):
    lm = MagicMock()
    lm.acquire.return_value = lm.renew.return_value = True
    with ExitStack() as stack:
        for item in _kick_happy_patches(tmp_path, lm):
            stack.enter_context(item)
        stack.enter_context(patch.object(kick.loop_orchestrator, "loop_until_clean",
            return_value={"status": "stopped", "stopped_reason": "interactive_deferred"}))
        result = kick.run_one_cluster("fixture", str(tmp_path), str(tmp_path), str(tmp_path / "queue"))
    assert result["deferred"] and result["incomplete"] and result["retryable"]
    assert result["ok"] is False and result["error_name"] == "WRITER_BUSY"
    lm.rollback_pending.assert_called_once()
    assert not result.get("published")


def test_runner_does_not_charge_or_continue_groups_after_midphase_yield(tmp_path, monkeypatch):
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    deferred = {"ok": False, "deferred": True, "incomplete": True,
                "retryable": True, "error_name": "WRITER_BUSY",
                "reason": "INTERACTIVE_READER_ACTIVE", "bail": "interactive_deferred"}
    result, calls, kicks, charged = _qsleep_pass(
        runner, monkeypatch, tmp_path, [deferred, {"ok": True, "approved": 1}])
    assert result["deferred"] and not result["drained"] and not result["ok"]
    assert result["errors"] == 0 and charged == [] and len(kicks) == 1
    assert calls.count("review_ingest") == 1, "do not start the closing drain under a reader"


def test_phase_model_receives_only_budget_left_after_yield(tmp_path, monkeypatch):
    monkeypatch.delenv("QSLEEP_QREMER_TIMEOUT_SEC", raising=False)
    monkeypatch.delenv("QSLEEP_HERMES_TIMEOUT_SEC", raising=False)
    monkeypatch.setenv("QSLEEP_DISTILL_BACKEND", "local")
    monkeypatch.setattr(lo, "_yield_to_interactive", lambda *a, **kw: 3.5)
    calls = []
    monkeypatch.setattr(lo, "_run_api_model", lambda p, r, t, ph: calls.append(t))
    lo._run_hermes("fixture", tmp_path, timeout=10, phase="qremer")
    assert calls == [6], "yield + model must fit one phase budget"
