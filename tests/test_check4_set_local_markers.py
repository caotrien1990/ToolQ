"""CHECK-4: a model-less SET to local must never blank model/updated_at in the
provider markers (claim CHECK4_FIX_CLAIM_OPE_20261121.md, sections 4.1-4.6).

WHY: the SET path resolved a model only for api/cli and stamped `now_iso` which
was never bound server-side, so every SET published model:"" + updated_at:"".
The recorded model identity is what GET/heartbeat/qtask and a later api/cli
switch rely on; blanking it is self-reinforcing lock-in, not a cosmetic loss.

All I/O is fixture-HOME (tmp_path); the production server is never touched.
"""
import importlib.util
import json
import sys
from datetime import datetime
from pathlib import Path

import pytest

from clm_lib import routes_write as routes

ROOT = Path(__file__).resolve().parents[1]
QNIGHT = "qnight_backend.json"
QGEN = "qgen_backend.json"
QSLEEP = "qsleep_backend.json"
MODEL = "Qwen3.6-35B-A3B-MXFP4_MOE.gguf"


@pytest.fixture
def led(monkeypatch, tmp_path):
    monkeypatch.setattr(routes, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "_control_capability", None)
    monkeypatch.delenv("CLM_QAGENT_CONTROL_ENABLED", raising=False)
    monkeypatch.delenv("CLM_QAGENT_CONTROL_TOKEN", raising=False)
    routes.initialize_qagent_control()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    return ledger


def seed(ledger, names, values=None):
    payload = values if values is not None else {
        "backend": "local", "model": MODEL,
        "updated_at": "2026-11-19T20:50:52.697545Z", "keep": 42}
    for name in names:
        (ledger / name).write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


def fingerprint(ledger, names):
    return {n: (ledger / n).read_bytes() for n in names}


def token():
    return routes.qagent_control_token()


def iso_ok(stamp):
    assert isinstance(stamp, str) and stamp.strip(), "updated_at must be non-empty"
    datetime.fromisoformat(stamp.replace("Z", "+00:00"))  # raises if not ISO-8601


def test_modelless_local_set_preserves_marker_bytes_and_reports_model(led, monkeypatch):
    seed(led, [QNIGHT, QGEN])
    before = fingerprint(led, [QNIGHT, QGEN])
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("local SET must not touch provider"))
    result = routes.handle_qnight_backend({"target": "qnight", "backend": "local"}, control_token=token())
    assert result["ok"] and result["model_id"] == MODEL
    assert fingerprint(led, [QNIGHT, QGEN]) == before


def test_modelless_local_set_qsleep_preserves_marker_bytes(led, monkeypatch):
    seed(led, [QSLEEP])
    before = fingerprint(led, [QSLEEP])
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("local SET must not touch provider"))
    result = routes.handle_qnight_backend({"target": "qsleep", "backend": "local"}, control_token=token())
    assert result["ok"] and result["model_id"] == MODEL
    assert fingerprint(led, [QSLEEP]) == before


@pytest.mark.parametrize("backend", ["local", "api", "cli"])
@pytest.mark.parametrize("target", ["qnight", "qsleep"])
def test_stamp_nonempty_iso_after_set_on_every_backend_and_target(led, monkeypatch, backend, target):
    names = [QSLEEP] if target == "qsleep" else [QNIGHT, QGEN]
    # A blank stored stamp forces the rewrite path even for a no-op switch.
    seed(led, names, {"backend": "local", "model": MODEL, "updated_at": ""})
    def forward(method, path, payload=None, **kw):
        if method == "GET":
            return {"ok": True, "provider": {"base_url": "https://stub.invalid/v1"}}
        return {"ok": True}
    monkeypatch.setattr(routes, "_qagent_forward", forward)
    body = {"target": target, "backend": backend}
    if backend != "local":
        body["model_id"] = "cloud-model"
    result = routes.handle_qnight_backend(body, control_token=token())
    assert result["ok"], result
    for name in names:
        data = json.loads((ledger_path := led / name).read_text(encoding="utf-8"))
        assert data["model"], "model must never be blanked"
        iso_ok(data["updated_at"])


def test_local_set_without_token_refused_before_markers(led, monkeypatch):
    seed(led, [QNIGHT, QGEN])
    before = fingerprint(led, [QNIGHT, QGEN])
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("refused SET must not forward"))
    result = routes.handle_qnight_backend({"target": "qnight", "backend": "local"}, control_token="")
    assert result["ok"] is False and result["error_name"] == "QAGENT_CONTROL_UNAUTHORIZED"
    assert fingerprint(led, [QNIGHT, QGEN]) == before


def test_cli_set_without_token_stays_allowed_pinned_contract(led, monkeypatch):
    # Section 4.2 decision: the cli token-free SET is test-pinned
    # (test_round10_audit_regressions.py::test_cli_backend_does_not_require_provider_save);
    # the gate extends to local only. The UI setBe toggle always sends the token.
    seed(led, [QNIGHT, QGEN])
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("CLI must not save API provider"))
    result = routes.handle_qnight_backend({"backend": "cli", "model_id": "test"})
    assert result["ok"]


def test_local_set_without_stored_model_probes_local_server(led, monkeypatch):
    seed(led, [QNIGHT, QGEN], {"backend": "local", "model": "", "updated_at": ""})
    monkeypatch.setattr(routes, "_probe_local_model", lambda: "probe-model")
    result = routes.handle_qnight_backend({"target": "qnight", "backend": "local"}, control_token=token())
    assert result["ok"] and result["model_id"] == "probe-model"
    assert result["model_source"] == "local_probe"
    for name in (QNIGHT, QGEN):
        data = json.loads((led / name).read_text(encoding="utf-8"))
        assert data["model"] == "probe-model"
        iso_ok(data["updated_at"])


def test_local_set_with_no_model_anywhere_refuses_and_keeps_markers(led, monkeypatch):
    seed(led, [QNIGHT, QGEN], {"backend": "local", "model": "", "updated_at": ""})
    before = fingerprint(led, [QNIGHT, QGEN])
    monkeypatch.setattr(routes, "_probe_local_model", lambda: "")
    result = routes.handle_qnight_backend({"target": "qnight", "backend": "local"}, control_token=token())
    assert result["ok"] is False and result["error_name"] == "MODEL_ID_REQUIRED"
    assert fingerprint(led, [QNIGHT, QGEN]) == before


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_watchdog_never_propagates_blank_source_model(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "qsleep" / "bin"))
    mod = _load("check4_watchdog", "qsleep/bin/model_sync_watchdog.py")
    ledger = tmp_path / "qsleep" / "ledger"
    state = tmp_path / "q_agent" / "state"
    ledger.mkdir(parents=True)
    state.mkdir(parents=True)
    monkeypatch.setattr(mod, "HOME", tmp_path)
    monkeypatch.setattr(mod, "LED", ledger)
    monkeypatch.setattr(mod, "STATE_DIR", state)
    monkeypatch.setattr(mod, "LOG_FILE", ledger / "watchdog.log")
    monkeypatch.setattr(mod, "QNIGHT_BACKEND", ledger / QNIGHT)
    monkeypatch.setattr(mod, "QSLEEP_BACKEND", ledger / QSLEEP)
    monkeypatch.setattr(mod, "QGEN_BACKEND", ledger / QGEN)
    monkeypatch.setattr(mod, "CFG_QNIGHT", state / "config.qnight.json")
    monkeypatch.setattr(mod, "CFG_QSLEEP", state / "config.qsleep.json")
    monkeypatch.setattr(mod, "CFG_DEFAULT", state / "config.json")
    (ledger / QNIGHT).write_text(json.dumps({"backend": "local", "model": ""}), encoding="utf-8")
    (ledger / QSLEEP).write_text(json.dumps({"backend": "local", "model": "sleep-model"}), encoding="utf-8")
    (ledger / QGEN).write_text(json.dumps({"backend": "local", "model": "good", "updated_at": "2026-11-19T21:04:17+00:00"}), encoding="utf-8")
    qgen_before = (ledger / QGEN).read_bytes()
    assert mod.main() == 0
    assert (ledger / QGEN).read_bytes() == qgen_before, "blank must not be propagated or re-stamped"
    assert "skip-blank-model" in (ledger / "watchdog.log").read_text(encoding="utf-8")


def test_runner_never_persists_unresolved_local_sentinel(tmp_path, monkeypatch):
    runner = _load("check4_runner", "qsleep/bin/clm_qnight_runner.py")
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "LEDGER", ledger)
    marker = ledger / QNIGHT
    seed_vals = {"backend": "local", "model": "good-model", "updated_at": "2026-11-19T20:50:52.697545Z"}
    marker.write_text(json.dumps(seed_vals, indent=2) + "\n", encoding="utf-8")
    before = marker.read_bytes()
    monkeypatch.setattr(runner, "_resolve_local_model_provenance", lambda: {
        "model": "unresolved-local", "provider_id": "local-llamacpp",
        "endpoint": "http://127.0.0.1:8088/v1", "model_fingerprint": {"served_model": "unresolved-local"}})
    cfg = runner._read_pipeline_config("qnight", persist_migration=True)
    assert cfg["model"] == "unresolved-local"  # runtime view unchanged
    assert marker.read_bytes() == before, "sentinel must never be persisted while :8088 is down"
    # Heal path stays: a resolved probe still canonicalizes the marker.
    monkeypatch.setattr(runner, "_resolve_local_model_provenance", lambda: {
        "model": "live-model", "provider_id": "local-llamacpp",
        "endpoint": "http://127.0.0.1:8088/v1", "model_fingerprint": {"served_model": "live-model"}})
    cfg = runner._read_pipeline_config("qnight", persist_migration=True)
    assert cfg["model"] == "live-model"
    assert json.loads(marker.read_text(encoding="utf-8"))["model"] == "live-model"
