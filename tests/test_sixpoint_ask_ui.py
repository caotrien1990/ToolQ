"""Six-point regressions: frontend errors retain identity; P3 cannot override routing."""
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))


@pytest.fixture
def ask(monkeypatch, tmp_path):
    from clm_lib import routes_read as rr, ask_planner, backend_guard, admission, p3_ask_adapter
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setattr(rr, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(rr, "_active_api_module", lambda: SimpleNamespace(P3_ASK_ADAPTER=None))
    monkeypatch.setattr(rr, "clean_space", lambda s: str(s).strip(), raising=False)
    monkeypatch.setattr(rr, "clamp_int", lambda value, default, low, high: default, raising=False)
    monkeypatch.setattr(rr, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(rr, "log_event", lambda event: None, raising=False)
    monkeypatch.setattr(rr, "_ask_fields", lambda *args: {})
    planned = {"ok": True, "pre": {}, "hits": [{"id": 1}],
               "ctx_lines": ["[1] test evidence"], "sources": [{"id": 1}]}
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *args, **kwargs: planned)
    releases = []
    ticket = SimpleNamespace(remaining=lambda: 30, release=lambda: releases.append(True))
    monkeypatch.setattr(admission, "get_pool", lambda: SimpleNamespace(acquire=lambda _: ticket))
    calls = []

    def resolve(_purpose, **kwargs):
        calls.append(kwargs)
        return {"url": "http://test.invalid/v1/chat/completions", "headers": {}}
    monkeypatch.setattr(backend_guard, "resolve_backend", resolve)
    class Response:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self):
            return json.dumps({"model": "gateway-model", "choices": [
                {"message": {"content": "grounded answer"}, "finish_reason": "stop"}]}).encode()
    import urllib.request
    monkeypatch.setattr(urllib.request, "urlopen", lambda *args, **kwargs: Response())
    return rr, p3_ask_adapter, calls, releases


@pytest.mark.parametrize("backend,expected", [
    ("api", "api"), ("cli", "cli"), ("commandcode", "cli"), ("auto", "api"),
])
@pytest.mark.parametrize("target", ["qnight", "qsleep"])
def test_p3_does_not_override_backend_router(ask, backend, expected, target):
    rr, _, calls, releases = ask
    result = rr.handle_ask({"question": "evidence?", "backend": backend,
                            "model_target": target, "model_id": "configured-model"})
    assert result["result"] == "answer"
    assert result["backend"] == expected
    assert calls == [{"target": target, "backend_override": expected,
                      "model_override": "configured-model"}]
    assert releases == [True]


def test_explicit_local_p3_adapter_is_preserved(ask, monkeypatch):
    rr, p3, calls, releases = ask
    async def step(*args): pass
    adapter = p3.AskAdapter("http://127.0.0.1:8088/v1/chat/completions", (("llm", step),))
    monkeypatch.setattr(rr, "_active_api_module", lambda: SimpleNamespace(P3_ASK_ADAPTER=adapter))
    monkeypatch.setattr(p3, "run", lambda *args: {"ok": True, "result": "p3_background"})
    assert rr.handle_ask({"question": "evidence?", "backend": "local"})["result"] == "p3_background"
    assert not calls and not releases


def ui_error(status, payload, network=False):
    html = (ROOT / "toolQ_UI/Qwen_html_20260819_council.html").read_text(encoding="utf-8")
    start = html.index("const TQ=")
    source = html[start:html.index("TQ.fx=", start)] + "\nglobalThis.api=TQ.api;"
    driver = r'''
const input=JSON.parse(require("fs").readFileSync(0,"utf8"));
globalThis.fetch=async()=>{
  if(input.network)throw new TypeError("fetch failed");
  return {ok:input.status>=200&&input.status<300,status:input.status,text:async()=>JSON.stringify(input.payload)};
};
eval(input.source);
api.get("/probe").then(
  value=>console.log(JSON.stringify({resolved:true,value})),
  error=>console.log(JSON.stringify({resolved:false,error,rendered:api.err(error)}))
);
'''
    proc = subprocess.run(["node", "-e", driver], input=json.dumps({
        "source": source, "status": status, "payload": payload, "network": network,
    }), text=True, encoding="utf-8", capture_output=True, timeout=10)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


@pytest.mark.parametrize("payload,expected", [
    ({"ok": False, "error_name": "P3_BACKGROUND_LOCAL_ONLY"}, "P3_BACKGROUND_LOCAL_ONLY"),
    ({"ok": False, "reason": "writer_busy"}, "writer_busy"),
    ({"ok": False, "error": {"message": "nested failure"}, "error_name": "DOMAIN"}, "nested failure"),
    ({"ok": False}, "REQUEST_FAILED"),
])
def test_ui_200_application_error_is_not_network_or_object(payload, expected):
    out = ui_error(200, payload)
    assert not out["resolved"]
    assert out["error"]["http_status"] == 200
    assert out["error"]["error_name"] != "NETWORK"
    assert expected in out["rendered"] and "[object Object]" not in out["rendered"]
    assert isinstance(out["error"]["error"], str)


def test_ui_transport_error_stays_network():
    out = ui_error(200, {}, network=True)
    assert out["error"]["error_name"] == "NETWORK"
    assert out["rendered"] == "NETWORK: fetch failed"
