"""WHY: a renewed reader lease must leave phases pending, never trap or authorize a writer."""
import json
import pytest

from test_qnight_runner_p5_regressions import runner, _prepare_runner_main


def test_runner_defers_before_model_or_phase_when_reader_remains(monkeypatch, tmp_path, capsys):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: True, raising=False)
    waits = []
    monkeypatch.setattr(runner, "wait_interactive_hold",
                        lambda **kw: waits.append(kw) or 1.)
    monkeypatch.setattr(runner, "_ensure_local_model_mode",
                        lambda *a, **kw: pytest.fail("model action while reader held"))
    assert runner.main() == 75
    payload = json.loads(capsys.readouterr().out)
    assert payload["incomplete"] and payload["deferred_phases"]
    assert payload["done"] == []
    assert waits == [{"max_wait": 1.0}]
    assert payload["interactive_wait_seconds"] == 1.


def test_reader_arriving_between_phases_defers_without_running_them(monkeypatch, tmp_path, capsys):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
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
