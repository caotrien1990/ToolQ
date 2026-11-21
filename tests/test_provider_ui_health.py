"""WHY: healthy local Qwen is not an upstream gateway with an unknown cloud probe."""
import ast
import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib import request as urlrequest

import pytest
import mode_manager

ROOT = Path(__file__).resolve().parents[1]


def methods():
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    nodes: list[ast.stmt] = []
    for node in cls.body:
        if isinstance(node, ast.FunctionDef) and node.name in ("_probe_gateway_health", "_service_health", "_serve_ui_v7"):
            node.decorator_list = []
            nodes.append(node)
    ns: dict[str, Any] = {"Any": Any, "json": json, "urlrequest": urlrequest,
        "Path": Path, "__file__": str(ROOT / "bin/clm_librarian_api.py"),
        "err_type_and_tail": lambda e,n: type(e).__name__, "_display_error_text": lambda *a: a[0],
        "handle_health": lambda: {"ok": True, "status": "healthy"}}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "<real health methods>", "exec"), ns)
    return ns


@pytest.mark.parametrize("payload,present", [({}, False), ({"upstream_ok": None}, True),
    ({"upstream_ok": False}, True), ({"upstream_ok": True}, True)])
@pytest.mark.parametrize("owner", ["ready", "unknown"])
def test_local_only_requires_verified_owner_and_absent_upstream_field(monkeypatch, payload, present, owner):
    ns = methods()
    class Response(io.BytesIO):
        status = 200
    monkeypatch.setattr(urlrequest, "urlopen", lambda *a, **k: Response(json.dumps(payload).encode()))
    gw = ns["_probe_gateway_health"](8088)
    assert gw["upstream_present"] is present
    monkeypatch.setattr(mode_manager, "llama_status", lambda: {"state": owner})
    fake = SimpleNamespace(_probe_local_service=lambda *a: {"ok": True, "state": "ready"},
                           _probe_gateway_health=lambda *a: gw)
    services = ns["_service_health"](fake)["services"]
    assert services["qwen"]["local_only"] is (owner == "ready" and not present)
    assert "local_only" not in services["qgen"]
    if payload.get("upstream_ok") is False:
        assert not services["qwen"]["ok"] and not services["qgen"]["ok"]


def test_ui_is_not_frameable_by_an_unrelated_site():
    ns = methods()
    sent = []
    obj = SimpleNamespace(_write_response=lambda *a: sent.append(a))
    ns["_serve_ui_v7"](obj)
    assert sent[0][0] == 200
    assert sent[0][3]["Content-Security-Policy"] == "frame-ancestors 'none'"


@pytest.mark.parametrize("local,owner,expected", [
    ({"ok": False, "state": "down"}, "down", "down"),
    ({"ok": False, "state": "loading", "loading": True}, "loading", "loading"),
    ({"ok": True, "state": "ready"}, "ready", "ready"),
])
@pytest.mark.parametrize("unavailable", ["io", "invalid_json"])
def test_qwen_probe_failure_preserves_the_local_tile(monkeypatch, local, owner, expected, unavailable):
    ns = methods()
    class Response(io.BytesIO):
        status = 200
    def reply(*args, **kwargs):
        if unavailable == "io":
            raise OSError("fixture legacy gateway")
        return Response(b"invalid")
    monkeypatch.setattr(urlrequest, "urlopen", reply)
    gw = ns["_probe_gateway_health"](8088)
    assert gw["local_ok"] is False and gw.get("upstream_present", "unfetched") == "unfetched"
    monkeypatch.setattr(mode_manager, "llama_status", lambda: {"state": owner})
    attempted = []
    def gateway(port):
        attempted.append(port)
        return gw
    peer = SimpleNamespace(_probe_local_service=lambda *a: local, _probe_gateway_health=gateway)
    tile = ns["_service_health"](peer)["services"]["qwen"]
    assert tile["state"] == expected and tile["ok"] is (expected == "ready")
    assert bool(tile.get("loading")) is (expected == "loading")
    assert "local_only" not in tile and "upstream_ok" not in tile
    assert (8088 in attempted) is local["ok"]
