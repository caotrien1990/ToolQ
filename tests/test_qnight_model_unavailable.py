"""WHY: a down shared model must defer unfinished work, not poison each cluster."""
import json
from email.message import Message
import urllib.error

import pytest

from test_room_1809_dedup_livelock_budget import d, _Job, _run, db, ledger  # noqa: F401
from test_qnight_common_cluster_failed import job  # noqa: F401
from test_memory_pipeline_progress import prepare


@pytest.mark.parametrize("error", [
    ConnectionRefusedError("model offline"),
    urllib.error.URLError(ConnectionRefusedError("model offline")),
    urllib.error.HTTPError("http://local", 503, "loading", Message(), None),
    urllib.error.HTTPError("http://local", 429, "overloaded", Message(), None),
])
def test_down_model_defers_without_advancing_cluster(db, ledger, monkeypatch, error):
    def failed(*args, **kwargs):
        raise error
    monkeypatch.setattr(d, "llm_same", failed)
    candidates, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert candidates == [] and stats.get("deferred") is True
    assert stats["error_name"] == "MODEL_UNAVAILABLE" and stats["incomplete"]
    assert not stats.get("cluster_failed")
    assert not (ledger / d._PROGRESS_FILE).exists()
    assert db.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0


@pytest.mark.parametrize("error", [
    TimeoutError("DEDUP_REQUEST_DEADLINE"),
    ValueError("DEDUP_RESPONSE_INVALID: expected unambiguous YES or NO"),
    urllib.error.HTTPError("http://local", 401, "unauthorized", Message(), None),
])
def test_local_or_permanent_failure_is_not_masked_as_service_defer(db, ledger, monkeypatch, error):
    def failed(*args, **kwargs):
        raise error
    monkeypatch.setattr(d, "llm_same", failed)
    _, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert stats.get("cluster_failed") and not stats.get("deferred")
    if isinstance(error, urllib.error.HTTPError):
        assert not stats["retryable"], "unchanged credentials cannot repair authentication"


def test_model_defer_keeps_pending_cluster_for_next_pass(job):
    _, work = job
    calls = []
    def process(conn, cid):
        calls.append(cid)
        return [], {"deferred": True, "incomplete": True,
                    "error_name": "MODEL_UNAVAILABLE", "reason": "connection refused"}
    result = work.run_clusters(["first", "second"], process, track_processed=True)
    assert calls == ["first"], "one shared outage must not be retried on every cluster"
    assert result["completed"] == 0 and result["error_name"] == "MODEL_UNAVAILABLE"
    assert not result["finished"]
    retry = work.run_clusters(["first", "second"], lambda c, cid: ([], {}), track_processed=True)
    assert retry["completed"] == 2 and retry["skipped_processed"] == 0


def test_runner_model_defer_preserves_other_phases(monkeypatch, tmp_path, capsys):
    mod, states, calls = prepare(monkeypatch, tmp_path)
    original = mod._run_phase_with_retry
    def run(cmd, job_key, name, *args, **kwargs):
        if name == "p2_dedup":
            return {"ok": False, "deferred": True, "incomplete": True,
                    "error_name": "MODEL_UNAVAILABLE", "reason": "connection refused"}, 0, []
        return original(cmd, job_key, name, *args, **kwargs)
    monkeypatch.setattr(mod, "_run_phase_with_retry", run)
    assert mod.main() == 75
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert "p2_dedup" not in result["done"]
    assert "p2_dedup_apply" not in result["results"]
    assert "p5_embed" in result["done"]
    assert result["deferred_phases"][0]["phase"] == "p2_dedup"
    assert not result.get("failed_phases")
