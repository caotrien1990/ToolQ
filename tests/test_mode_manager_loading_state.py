from __future__ import annotations

import email.message
import importlib.util
import io
import json
import pathlib
import urllib.error

ROOT = pathlib.Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "bin" / "mode_manager.py"


def load_module():
    spec = importlib.util.spec_from_file_location("mode_manager_p1a_test", MODULE_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def identity(pid: int = 123, *, started_at: str = "2026-08-24T04:00:00Z", model: str = "Qwen3.6-35B-A3B-MXFP4_MOE.gguf"):
    return {
        "pid": pid,
        "name": "llama-server.exe",
        "started_at": started_at,
        "command_line": f"llama-server.exe -m D:/models/{model} --port 8088",
    }


class Response:
    def __init__(self, status: int, payload: dict):
        self.status = status
        self._body = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self):
        return self._body


def raise_http(status: int, body: bytes):
    def _raise(*_args, **_kwargs):
        raise urllib.error.HTTPError("http://127.0.0.1:8088/v1/models", status, "probe", email.message.Message(), io.BytesIO(body))
    return _raise


def prepare(monkeypatch, module, *, ident=None):
    monkeypatch.setattr(module, "_llama_pid_on_port", lambda _port=8088: 123)
    monkeypatch.setattr(module, "_process_identity", lambda _pid: identity() if ident is None else ident)


def test_status_requires_exact_model_identity(monkeypatch):
    module = load_module()
    prepare(monkeypatch, module)
    monkeypatch.setattr(module.urllib.request, "urlopen", lambda *_a, **_k: Response(200, {"data": [{"id": module.EXPECTED_MODEL_ID}]}))
    status = module.llama_status()
    assert status["state"] == "ready"
    assert status["pid"] == 123
    assert status["generation"].startswith("123:")

    monkeypatch.setattr(module.urllib.request, "urlopen", lambda *_a, **_k: Response(200, {"data": [{"id": "foreign.gguf"}]}))
    status = module.llama_status()
    assert status["state"] == "foreign"
    assert status["reason"] == "MODEL_MISMATCH"


def test_only_body_confirmed_503_is_loading(monkeypatch):
    module = load_module()
    prepare(monkeypatch, module)
    monkeypatch.setattr(module.urllib.request, "urlopen", raise_http(503, b'{"error":"Loading model"}'))
    loading = module.llama_status()
    assert loading["state"] == "loading"
    assert loading["http_status"] == 503

    monkeypatch.setattr(module.urllib.request, "urlopen", raise_http(503, b'{"error":"overloaded"}'))
    not_loading = module.llama_status()
    assert not_loading["state"] == "down"
    assert not_loading["reason"] == "HTTP_503_NON_LOADING"


def test_unknown_and_foreign_owner_fail_closed(monkeypatch):
    module = load_module()
    monkeypatch.setattr(module, "_llama_pid_on_port", lambda _port=8088: 123)
    monkeypatch.setattr(module, "_process_identity", lambda _pid: None)
    assert module.llama_status()["state"] == "unknown"

    monkeypatch.setattr(module, "_process_identity", lambda _pid: {**identity(), "name": "python.exe"})
    foreign = module.llama_status()
    assert foreign["state"] == "foreign"
    assert foreign["reason"] == "FOREIGN_PROCESS"


def test_kill_refuses_loading_and_pid_generation_toctou(monkeypatch):
    module = load_module()
    calls = []
    monkeypatch.setattr(module.subprocess, "run", lambda *a, **k: calls.append((a, k)))

    monkeypatch.setattr(module, "llama_status", lambda: {"state": "loading", "pid": 123, "generation": "123:a", "process_name": "llama-server.exe"})
    refused = module.kill_llama_checked()
    assert not refused["ok"]
    assert refused["error_name"] == "MODEL_LOADING"
    assert calls == []

    states = iter([
        {"state": "ready", "pid": 123, "generation": "123:a", "process_name": "llama-server.exe"},
        {"state": "ready", "pid": 123, "generation": "123:b", "process_name": "llama-server.exe"},
    ])
    monkeypatch.setattr(module, "llama_status", lambda: next(states))
    refused = module.kill_llama_checked(expected_pid=123, expected_generation="123:a")
    assert not refused["ok"]
    assert refused["error_name"] == "PROCESS_GENERATION_CHANGED"
    assert calls == []


def test_kill_requires_verified_owner(monkeypatch):
    module = load_module()
    calls = []
    monkeypatch.setattr(module, "llama_status", lambda: {"state": "unknown", "pid": 123, "generation": "", "process_name": ""})
    monkeypatch.setattr(module.subprocess, "run", lambda *a, **k: calls.append((a, k)))
    refused = module.kill_llama_checked()
    assert not refused["ok"]
    assert refused["error_name"] == "OWNER_UNKNOWN"
    assert calls == []


def test_set_mode_loading_is_idempotent_and_never_relaunches(monkeypatch):
    module = load_module()
    monkeypatch.setattr(module, "job_running", lambda: False)
    monkeypatch.setattr(module, "_cloud_only", lambda: False)
    monkeypatch.setattr(module, "read_mode", lambda: {"mode": "low"})
    monkeypatch.setattr(module, "llama_status", lambda: {"state": "loading", "pid": 123, "generation": "123:a", "process_name": "llama-server.exe"})
    monkeypatch.setattr(module, "kill_llama_checked", lambda **_k: (_ for _ in ()).throw(AssertionError("must not kill loading model")))
    monkeypatch.setattr(module, "start_llama_mode", lambda _m: (_ for _ in ()).throw(AssertionError("must not relaunch loading model")))
    result = module.set_mode("low", wait_health=0)
    assert result["ok"] is True
    assert result["state"] == "loading"
    assert result["unchanged"] is True


def test_set_mode_refuses_ambiguous_owner(monkeypatch):
    module = load_module()
    monkeypatch.setattr(module, "job_running", lambda: False)
    monkeypatch.setattr(module, "_cloud_only", lambda: False)
    monkeypatch.setattr(module, "read_mode", lambda: {"mode": "low"})
    monkeypatch.setattr(module, "llama_status", lambda: {"state": "unknown", "pid": 123, "generation": "", "process_name": ""})
    result = module.set_mode("low", wait_health=0)
    assert result["ok"] is False
    assert result["error_name"] == "OWNER_UNKNOWN"


def test_kill_verified_generation_uses_one_targeted_taskkill(monkeypatch):
    module = load_module()
    service = {"state": "ready", "pid": 123, "generation": "123:a",
               "process_name": "llama-server.exe"}
    monkeypatch.setattr(module, "llama_status", lambda: dict(service))
    calls = []
    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        return type("Done", (), {"returncode": 0})()
    monkeypatch.setattr(module.subprocess, "run", run)
    monkeypatch.setattr(module, "_llama_proc_alive", lambda _pid: False)
    result = module.kill_llama_checked(expected_pid=123, expected_generation="123:a")
    assert result["ok"] is True
    assert result["stopped"] is True
    assert len(calls) == 1
    assert calls[0][0] == ["taskkill", "/F", "/T", "/PID", "123"]


def test_set_mode_down_launches_exactly_once(monkeypatch):
    module = load_module()
    monkeypatch.setattr(module, "job_running", lambda: False)
    monkeypatch.setattr(module, "_cloud_only", lambda: False)
    monkeypatch.setattr(module, "llama_status", lambda: {"state": "down", "pid": None,
                                                        "generation": "", "process_name": ""})
    writes = []
    starts = []
    monkeypatch.setattr(module, "write_mode", lambda mode, source: writes.append((mode, source)))
    monkeypatch.setattr(module, "start_llama_mode", lambda mode: starts.append(mode))
    result = module.set_mode("low", wait_health=0)
    assert result["ok"] is True
    assert result["state"] == "down"
    assert writes == [("low", "manual")]
    assert starts == ["low"]
