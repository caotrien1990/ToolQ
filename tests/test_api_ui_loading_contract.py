from __future__ import annotations

import email.message
import importlib.util
import io
import json
import pathlib
import subprocess
import sys
import urllib.error

ROOT = pathlib.Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
UI_ROOT = ROOT / "toolQ_UI"


def load_api():
    spec = importlib.util.spec_from_file_location("toolq_api_p1b_test", BIN / "clm_librarian_api.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(spec.name, None)
    return module


class Response:
    def __init__(self, status: int, body: bytes):
        self.status = status
        self._body = body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, _limit: int = -1):
        return self._body


def raise_http(status: int, body: bytes):
    def _raise(*_args, **_kwargs):
        raise urllib.error.HTTPError(
            "http://127.0.0.1:8088/v1/models",
            status,
            "probe",
            email.message.Message(),
            io.BytesIO(body),
        )

    return _raise


def test_probe_preserves_ready_status_model_and_state(monkeypatch):
    api = load_api()
    body = json.dumps({"data": [{"id": "expected.gguf"}]}).encode()
    monkeypatch.setattr(api.urlrequest, "urlopen", lambda *_a, **_k: Response(200, body))
    result = api.Handler._probe_local_service(8088, "/v1/models")
    assert result == {
        "ok": True,
        "status": 200,
        "model": "expected.gguf",
        "url": "http://127.0.0.1:8088/v1/models",
        "state": "ready",
        "loading": False,
        "reason": "READY",
        "body_preview": "",
    }


def test_only_body_confirmed_http_503_is_loading(monkeypatch):
    api = load_api()
    monkeypatch.setattr(
        api.urlrequest,
        "urlopen",
        raise_http(503, b'{"error":{"message":"Loading model"}}'),
    )
    loading = api.Handler._probe_local_service(8088, "/v1/models")
    assert loading["ok"] is False
    assert loading["status"] == 503
    assert loading["state"] == "loading"
    assert loading["loading"] is True
    assert loading["reason"] == "LOADING_MODEL"
    assert "Loading model" in loading["body_preview"]

    monkeypatch.setattr(api.urlrequest, "urlopen", raise_http(503, b'{"error":"overloaded"}'))
    overloaded = api.Handler._probe_local_service(8088, "/v1/models")
    assert overloaded["status"] == 503
    assert overloaded["state"] == "down"
    assert overloaded["loading"] is False
    assert overloaded["reason"] == "HTTP_503"
    assert "overloaded" in overloaded["body_preview"]


def test_network_error_and_invalid_success_are_not_loading(monkeypatch):
    api = load_api()

    def fail_network(*_args, **_kwargs):
        raise urllib.error.URLError("refused")

    monkeypatch.setattr(api.urlrequest, "urlopen", fail_network)
    network = api.Handler._probe_local_service(8088, "/v1/models")
    assert network["state"] == "down"
    assert network["loading"] is False
    assert network["reason"] == "CONNECTION_ERROR"
    assert network["status"] is None

    monkeypatch.setattr(api.urlrequest, "urlopen", lambda *_a, **_k: Response(200, b"not-json"))
    invalid = api.Handler._probe_local_service(8088, "/v1/models")
    assert invalid["ok"] is False
    assert invalid["state"] == "unknown"
    assert invalid["reason"] == "INVALID_JSON"


def test_service_health_loading_requires_verified_qwen_owner(monkeypatch):
    api = load_api()
    import mode_manager

    loading_probe = {
        "ok": False,
        "status": 503,
        "model": "",
        "url": "http://127.0.0.1:8088/v1/models",
        "state": "loading",
        "loading": True,
        "reason": "LOADING_MODEL",
        "body_preview": '{"error":"Loading model"}',
        "error": "Loading model",
    }

    class Fake:
        def _probe_local_service(self, port, _path):
            if port == 8088:
                return dict(loading_probe)
            return {"ok": True, "status": 200, "model": "aux", "state": "ready", "loading": False}

        def _probe_gateway_health(self, _port):
            return {"local_ok": True, "status": 200, "upstream_ok": True}

    monkeypatch.setattr(api, "handle_health", lambda: {"ok": True})
    monkeypatch.setattr(
        mode_manager,
        "llama_status",
        lambda: {
            "state": "loading",
            "pid": 123,
            "generation": "123:boot-a",
            "process_name": "llama-server.exe",
            "model_expected": "expected.gguf",
            "model_observed": "",
            "reason": "LOADING_MODEL",
        },
    )
    confirmed = api.Handler._service_health(Fake())["services"]["qwen"]
    assert confirmed["state"] == "loading"
    assert confirmed["pid"] == 123
    assert confirmed["generation"] == "123:boot-a"

    monkeypatch.setattr(
        mode_manager,
        "llama_status",
        lambda: {"state": "foreign", "pid": 999, "generation": "999:x", "reason": "FOREIGN_PROCESS"},
    )
    refused = api.Handler._service_health(Fake())["services"]["qwen"]
    assert refused["loading"] is False
    assert refused["state"] == "foreign"
    assert refused["reason"] == "FOREIGN_PROCESS"


def _live_ui() -> pathlib.Path:
    files = sorted(UI_ROOT.glob("Qwen_html_*.html"), key=lambda p: p.stat().st_mtime, reverse=True)
    assert files
    return files[0]


def _run_ui_api(status: int, body: str):
    html = _live_ui().read_text(encoding="utf-8")
    start = html.index("const TQ=")
    end = html.index("TQ.fx=", start)
    source = html[start:end] + "\nglobalThis.__toolqApi=TQ.api;"
    driver = r'''
const input=JSON.parse(require("fs").readFileSync(0,"utf8"));
globalThis.fetch=async()=>({ok:input.status>=200&&input.status<300,status:input.status,text:async()=>input.body});
eval(input.source);
globalThis.__toolqApi.get("/probe").then(
  value=>console.log(JSON.stringify({resolved:true,value})),
  error=>console.log(JSON.stringify({resolved:false,error}))
);
'''
    proc = subprocess.run(
        ["node", "-e", driver],
        input=json.dumps({"source": source, "status": status, "body": body}),
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=10,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def test_ui_api_preserves_loading_status_and_plain_body():
    result = _run_ui_api(503, "Loading model")
    assert result["resolved"] is False
    error = result["error"]
    assert error["http_status"] == 503
    assert error["state"] == "loading"
    assert error["loading"] is True
    assert error["reason"] == "LOADING_MODEL"
    assert error["body_preview"] == "Loading model"


def test_ui_renderer_has_explicit_loading_state():
    html = _live_ui().read_text(encoding="utf-8")
    assert "Đang nạp model" in html
    assert "s.state==='loading'" in html


HTML_502_BODY = (
    b"<html><head><title>502 Bad Gateway</title></head>"
    b"<body><center><h1>502 Bad Gateway</h1></center>"
    b"<hr><center>nginx</center></body></html>"
)


def test_probe_error_sanitizes_html_document_body(monkeypatch):
    api = load_api()
    monkeypatch.setattr(api.urlrequest, "urlopen", raise_http(502, HTML_502_BODY))
    result = api.Handler._probe_local_service(8088, "/v1/models")
    assert result["ok"] is False
    assert result["status"] == 502
    # Human-facing error becomes a short status label, never raw markup.
    assert result["error"] == "502 Bad Gateway"
    assert "<" not in result["error"]
    # body_preview stays the raw diagnostic preview by contract.
    assert "<html" in result["body_preview"]


def test_probe_error_strips_stray_tags_from_json_message(monkeypatch):
    api = load_api()
    body = b'{"error":{"message":"Connection failed: <b>gateway</b> unreachable"}}'
    monkeypatch.setattr(api.urlrequest, "urlopen", raise_http(502, body))
    result = api.Handler._probe_local_service(8088, "/v1/models")
    assert result["error"] == "Connection failed: gateway unreachable"


def test_probe_error_passes_plain_text_body_through(monkeypatch):
    api = load_api()
    monkeypatch.setattr(
        api.urlrequest, "urlopen", raise_http(502, b"upstream timeout after 30s")
    )
    result = api.Handler._probe_local_service(8088, "/v1/models")
    assert result["error"] == "upstream timeout after 30s"
