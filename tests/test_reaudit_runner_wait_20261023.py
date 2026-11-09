"""WHY: a renewed reader lease must leave phases pending, never trap or authorize a writer."""
import json
import pytest

from test_qnight_runner_p5_regressions import runner, _prepare_runner_main


_CAP = 2.0


def _small_cap():
    # Calibration seam for the deferral test below: shrink both wait metrics
    # on the pass frame so the in-process wait is capped at _CAP seconds
    # instead of the production 600s writer cap.
    metrics = runner._PASS_FRAME.metrics
    metrics["inprocess_wait_s"] = _CAP
    metrics["writer_wait_s"] = _CAP


def test_runner_defers_before_model_or_phase_when_reader_remains(monkeypatch, tmp_path, capsys):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    monkeypatch.setattr(runner, "_calibrate_pass", _small_cap)
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: True, raising=False)
    waits = []
    monkeypatch.setattr(runner, "wait_interactive_hold",
                        lambda **kw: waits.append(kw) or 1.)
    monkeypatch.setattr(runner, "_ensure_local_model_mode",
                        lambda *a, **kw: pytest.fail("model action while reader held"))
    assert runner.main() == 75
    payload = json.loads(capsys.readouterr().out)
    assert payload["deferred"] is True
    assert payload["deferred_phases"] == ["gpu_mode"]
    assert payload["done"] == []
    assert payload["error_name"] == "WRITER_BUSY"
    assert payload["reason"] == "INTERACTIVE_READER_ACTIVE"
    assert payload["wait_seconds"] == pytest.approx(_CAP, abs=max(1.0, _CAP / 2))
    events = runner._PASS_FRAME.wait_events
    assert len(events) == 1
    assert events[0]["lane"] == "inprocess"
    assert events[0]["censored"] is True
    assert events[0]["reason"] == "INTERACTIVE_READER_ACTIVE"
    assert events[0]["seconds"] == pytest.approx(_CAP, abs=max(1.0, _CAP / 2))
    assert waits == []


def test_reader_arriving_between_phases_defers_without_running_them(monkeypatch, tmp_path, capsys):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    monkeypatch.setattr(runner, "_calibrate_pass", _small_cap)
    probes = [False]
    monkeypatch.setattr(runner, "interactive_gate_active",
                        lambda: probes.pop() if probes else True, raising=False)
    monkeypatch.setattr(runner, "wait_interactive_hold", lambda **kw: 1.)
    monkeypatch.setattr(runner, "_ensure_local_model_mode", lambda *a: {"ok": True})
    monkeypatch.setattr(runner, "_run_phase_with_retry",
                        lambda *a, **kw: pytest.fail("phase launched under reader"))
    monkeypatch.setattr(runner, "_maintenance", lambda *a: pytest.fail("maintenance under reader"))
    monkeypatch.setattr(runner, "_embed_pending", lambda *a, **kw: pytest.fail("embed under reader"))
    assert runner.main() == 75
    payload = json.loads(capsys.readouterr().out)
    assert len(payload["deferred_phases"]) == 6
    assert payload["done"] == []
