"""Cold loading is a retryable deferral, not successful work or an unnamed failure."""
import json
from types import SimpleNamespace

import pytest

from test_qnight_writer_admission import load_runner
from test_qnight_admission_resident import resident  # noqa: F401


@pytest.mark.parametrize("state,exit_code,error", [
    ("loading", 75, "MODEL_LOADING"),
    ("foreign", 2, "GPU_MODE_SWITCH_FAILED"),
    ("down", 2, "GPU_MODE_SWITCH_FAILED"),
])
@pytest.mark.parametrize("prior_done", [[], ["p1_metadata", "p5_embed"]])
def test_model_gate_main_reports_typed_result(state, exit_code, error, prior_done, monkeypatch, tmp_path, capsys):
    mod = load_runner()
    args = SimpleNamespace(skip_qsleep=False, p5_only=False, p2_llm=False,
                           release_after=False, qsleep_max=1, qsleep_max_audit_fails=1,
                           qsleep_hermes_timeout_sec=10, gpu_mode="low", no_auto_apply=True)
    monkeypatch.setattr(mod.argparse.ArgumentParser, "parse_args", lambda _: args)
    monkeypatch.setattr(mod, "acquire_singleton_lock", lambda *a, **k: object())
    monkeypatch.setattr(mod, "wait_interactive_hold", lambda: None)
    monkeypatch.setattr(mod, "_calibrate_pass", lambda: None)
    monkeypatch.setattr(mod, "qpause_requested", lambda: False)
    monkeypatch.setattr(mod, "read_json", lambda _: {
        "run_id": "prior-pass", "status": "paused", "done": prior_done,
    })
    monkeypatch.setattr(mod, "_ensure_local_model_mode",
                        lambda *a, **k: {"ok": False, "state": state, "detail": "probe evidence"})
    states = []
    monkeypatch.setattr(mod, "_state", states.append)
    monkeypatch.setattr(mod, "_run_phase_with_retry", lambda *a, **k: pytest.fail("gate ran work"))
    assert mod.main() == exit_code
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert result["error_name"] == error and result["detail"] == "probe evidence"
    if state == "loading":
        assert result["incomplete"] and result["deferred_phases"] == ["gpu_mode"]
        assert result["done"] == prior_done and not states[-1].get("failed")
        assert states[-1]["error"] is None and states[-1]["failed_at"] is None
    else:
        assert result["failed_at"] == "gpu_mode"
        assert states[-1]["failed"] and not result.get("deferred")


def test_loading_summary_defers_resident_without_post_work(resident, monkeypatch):
    data = {"ok": True, "incomplete": True, "deferred": True,
            "deferred_phases": ["gpu_mode"], "error_name": "MODEL_LOADING",
            "detail": "weights still loading", "done": []}
    monkeypatch.setattr(resident, "_run_capture_tree",
                        lambda *a, **k: (75, json.dumps(data), "", None))
    assert resident.run_qnight_low() is None
    assert "MODEL_LOADING" in resident._summary_diagnostics(data)


def test_model_failure_diagnostic_is_not_no_failure_fields(resident):
    out = resident._summary_diagnostics({"ok": False, "error": "gpu_mode_switch_failed",
                                        "detail": "foreign model"})
    assert "gpu_mode_switch_failed" in out and "foreign model" in out
    assert "no_failure_fields" not in out


def test_resume_clears_loading_diagnostics(monkeypatch):
    mod = load_runner()
    previous = {"run_id": "prior", "status": "partial", "done": ["p1_metadata"],
                "error_name": "MODEL_LOADING", "detail": "old probe",
                "model_state": "loading", "deferred": True}
    monkeypatch.setattr(mod, "read_json", lambda _: previous)
    monkeypatch.setattr(mod, "_read_pipeline_config", lambda *a, **k: {})
    writes = []
    monkeypatch.setattr(mod, "atomic_write_json", lambda path, data: writes.append(data))
    mod._write_state({"running": True, "current": "start", "done": ["p1_metadata"]})
    state = writes[-1]
    assert state["done"] == ["p1_metadata"]
    for key in ("error_name", "detail", "model_state", "deferred"):
        assert key not in state
