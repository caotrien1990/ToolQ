"""WHY: successful provider trials must not leave stale model markers or erase unrelated settings."""
import json

import pytest
from clm_lib import routes_write as routes
from test_qagent_control_issuance import capability  # noqa: F401


def markers(tmp_path, values=None):
    ledger = tmp_path / "qsleep/ledger"
    ledger.mkdir(parents=True, exist_ok=True)
    for name in ["qnight_backend.json", "qgen_backend.json"]:
        (ledger / name).write_text(json.dumps(values or {"backend": "local", "model": "old", "keep": 42}))
    return ledger


def test_save_and_probe_default_to_canonical_and_reject_unknown_target(capability, monkeypatch, tmp_path):
    calls = []
    def forward(method, path, payload=None, **kw):
        calls.append((method, path, payload))
        return {"ok": True, "model": "new"}
    monkeypatch.setattr(routes, "_qagent_forward", forward)
    ledger = markers(tmp_path)
    assert routes.handle_qagent_save({"model": "new", "base_url": "https://example.invalid"},
                                    control_token=capability)["ok"]
    assert calls[-1][2]["target"] == "qnight"
    assert json.loads((ledger / "qnight_backend.json").read_text()) == {"backend": "local", "model": "new", "keep": 42}
    assert json.loads((ledger / "qgen_backend.json").read_text())["model"] == "new"
    result = routes.handle_qagent_probe({}, control_token=capability)
    assert result["target"] == "qnight" and calls[-1][2] == {"target": "qnight"}
    calls.clear()
    for handler in (routes.handle_qagent_save, routes.handle_qagent_probe):
        assert handler({"target": "unknown"}, control_token=capability)["error_name"] == "WRONG_ARGUMENTS"
    assert not calls


@pytest.mark.parametrize("broken", ["qnight_backend.json", "qgen_backend.json"])
@pytest.mark.parametrize("body", ['broken', '[]'])
def test_invalid_marker_blocks_before_trial_and_store(capability, monkeypatch, tmp_path, broken, body):
    ledger = markers(tmp_path)
    (ledger / broken).write_text(body)
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("store touched"))
    result = routes.handle_qagent_save({"model": "new"}, control_token=capability)
    assert result["error_name"] == "PROVIDER_MARKER_ERROR" and result["file"] == broken
    assert not result["store_committed"]


def test_marker_publish_failure_reports_committed_store_for_safe_retry(capability, monkeypatch, tmp_path):
    markers(tmp_path)
    calls = []
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: calls.append("store") or {"ok": True})
    def fail(path, value):
        raise PermissionError("fixture")
    monkeypatch.setattr(routes, "_write_pipeline_marker", fail)
    result = routes.handle_qagent_save({"model": "new"}, control_token=capability)
    assert calls == ["store"]
    assert result["store_committed"] is True
    assert result["file"] == "qnight_backend.json"


def test_failed_upstream_trial_keeps_marker_bytes(capability, monkeypatch, tmp_path):
    ledger = markers(tmp_path)
    before = {p.name: p.read_bytes() for p in ledger.iterdir()}
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: {"ok": False, "error_name": "PROVIDER_AUTH_FAILED"})
    assert not routes.handle_qagent_save({"model": "new"}, control_token=capability)["ok"]
    assert before == {p.name: p.read_bytes() for p in ledger.iterdir()}


def test_save_same_model_does_not_rewrite_markers(capability, monkeypatch, tmp_path):
    markers(tmp_path)
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: {"ok": True})
    monkeypatch.setattr(routes, "_write_pipeline_marker", lambda *a: pytest.fail("unchanged marker rewritten"))
    assert routes.handle_qagent_save({"model": "old"}, control_token=capability)["ok"]


def test_blank_key_never_clears_stored_key(capability, monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: calls.append(a) or {"ok": True})
    assert routes.handle_qagent_save({"model": "new", "key": "  "}, control_token=capability)["ok"]
    assert "key" not in calls[-1][2]


def test_backend_switch_uses_saved_model_and_keeps_marker_extensions(capability, monkeypatch, tmp_path):
    ledger = markers(tmp_path)
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("CLI should not write provider"))
    result = routes.handle_qnight_backend({"backend": "cli"})
    assert result["ok"] and result["model_id"] == "old"
    assert result["model_source"] == "qnight_backend.json"
    assert json.loads((ledger / "qnight_backend.json").read_text())["keep"] == 42


def test_invalid_inherited_backend_falls_back_and_names_field_sources(capability, tmp_path):
    ledger = markers(tmp_path, {"backend": "bogus", "model": "old"})
    (ledger / "qbackend_cloud.flag").write_text("1")
    resolved = routes._read_pipeline_config("qsleep")
    assert resolved == {"backend": "api", "model": "old",
                        "backend_source": "_fallback", "model_source": "qgen_backend.json"}


def test_dormant_discovery_is_read_only_and_reports_invalid_json(capability, tmp_path):
    ledger = markers(tmp_path)
    assert not routes._dormant_provider_state(tmp_path)["has_dormant_saved_config"]
    file = ledger / "qsleep_backend.json"
    file.write_text('{"model":"saved"}')
    before = file.read_bytes()
    assert routes._dormant_provider_state(tmp_path)["has_dormant_saved_config"]
    assert file.read_bytes() == before
    file.write_text("[]")
    assert routes._dormant_provider_state(tmp_path)["dormant_unreadable"]


def test_model_save_preserves_changes_made_during_trial(capability, monkeypatch, tmp_path):
    ledger = markers(tmp_path)
    def forward(*a, **k):
        path = ledger / "qnight_backend.json"
        path.write_text(json.dumps({"backend": "local", "model": "old", "keep": 99}))
        return {"ok": True}
    monkeypatch.setattr(routes, "_qagent_forward", forward)
    assert routes.handle_qagent_save({"model": "new"}, control_token=capability)["ok"]
    assert json.loads((ledger / "qnight_backend.json").read_text())["keep"] == 99


def test_status_read_can_finish_while_a_provider_trial_is_pending(capability, monkeypatch, tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    import io
    import urllib.request

    markers(tmp_path)
    trial, finish = Event(), Event()
    def slow_trial(*args, **kwargs):
        trial.set()
        assert finish.wait(10)
        return {"ok": True}
    monkeypatch.setattr(routes, "_qagent_forward", slow_trial)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: io.BytesIO(b"{}"))
    with ThreadPoolExecutor(max_workers=2) as pool:
        saved = pool.submit(routes.handle_qagent_save, {"model": "new"}, control_token=capability)
        try:
            assert trial.wait(5)
            status = pool.submit(routes.handle_qnight_backend, {"target": "qnight"})
            assert status.result(timeout=2)["model_id"] == "old"
        finally:
            finish.set()
        assert saved.result(timeout=2)["ok"]


def test_rotation_while_waiting_to_save_protects_new_settings(capability, monkeypatch):
    class Queue:
        def __enter__(self):
            assert routes.lock_qagent_control(capability)["ok"]

        def __exit__(self, *_exc):
            return False

    monkeypatch.setattr(routes, "_provider_settings_lock", Queue())
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("stale save reached store"))
    assert routes.handle_qagent_save({"model": "queued"}, control_token=capability)["error_name"] == "QAGENT_CONTROL_UNAUTHORIZED"
