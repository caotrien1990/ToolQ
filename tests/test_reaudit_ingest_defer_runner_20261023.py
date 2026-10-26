"""WHY: a bounded partial ingest must resume, not trigger apply or poison new groups."""
import json
from test_qnight_runner_p5_regressions import runner, _prepare_runner_main
from test_ws2_distill_pending import _qsleep_pass

def deferred():
    return {"ok": False, "deferred": True, "retryable": True, "incomplete": True,
            "error_name": "REVIEW_INGEST_DEADLINE", "ingested": 64, "error_count": 0}


def test_drain_keeps_typed_partial_and_never_applies(monkeypatch, tmp_path):
    calls = []
    def post(url, *args):
        calls.append(url)
        return json.dumps(deferred()).encode()
    monkeypatch.setattr(runner, "_ka_post", post)
    ingest, apply, paused, fault = runner._drain_published_queues(tmp_path)
    assert ingest == dict(deferred(), stage="review_ingest")
    assert apply["skipped"] == "review_ingest_deferred"
    assert len(calls) == 1 and not paused and fault


def test_preflight_deadline_stops_groups_without_charging_data(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(runner, "_drain_published_queues",
        lambda *a: (deferred(), {"skipped": "review_ingest_deferred"}, False, "review_ingest_deferred"))
    result, calls, kicks, charged = _qsleep_pass(
        runner, monkeypatch, tmp_path, [{"ok": True, "approved": 1}])
    assert result.get("deferred") and result["error_name"] == "REVIEW_INGEST_DEADLINE"
    assert result["errors"] == 0 and kicks == charged == [] and not result["drained"]


def test_runner_keeps_deadline_phase_pending(monkeypatch, tmp_path, capsys):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "isolated-test")
    monkeypatch.setattr(runner, "_maintenance", lambda *a: deferred())
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    assert runner.main() == 75
    result = json.loads(capsys.readouterr().out)
    assert "maintenance" not in result["done"]
    assert any(row["phase"] == "maintenance" for row in result["deferred_phases"])


def test_conflicts_plus_deadline_remain_data_failure(monkeypatch, tmp_path):
    fault = dict(deferred(), error_count=1)
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(runner, "_drain_published_queues",
        lambda *a: (fault, {}, False, "conflict"))
    result, _, _, _ = _qsleep_pass(runner, monkeypatch, tmp_path, [{"ok": True}])
    assert result["errors"] == 1 and not result.get("deferred")
