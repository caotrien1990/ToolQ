"""Privileged qagent relays require a header capability, never a JSON claim."""
import ast
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from clm_lib import routes_write as routes

HANDLERS = ["handle_qagent_save", "handle_qagent_probe", "handle_qagent_mode"]

@pytest.mark.parametrize("handler", HANDLERS)
@pytest.mark.parametrize("setting,expected", [
    (" 0 ", "QAGENT_CONTROL_DISABLED"), (None, "QAGENT_CONTROL_UNAUTHORIZED"),
])
def test_control_refused_before_any_side_effect(monkeypatch, handler, setting, expected):
    if setting is None:
        monkeypatch.delenv("CLM_QAGENT_CONTROL_ENABLED", raising=False)
    else:
        monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", setting)
    def forbidden(*a, **k):
        pytest.fail("unauthorized request reached a side effect")
    monkeypatch.setattr(routes, "_qagent_forward", forbidden)
    monkeypatch.setattr(routes, "_bind_api_globals", forbidden)
    result = getattr(routes, handler)({"mode":"cloud","base_url":"https://untrusted.invalid",
                                      "key":"synthetic","authorized":True,"control_token":"forged"})
    assert result["error_name"] == expected

@pytest.mark.parametrize("handler", HANDLERS)
@pytest.mark.parametrize("supplied", ["", "wrong", "x" * 33, "\u2603", None, "x" * 4097])
def test_enabled_still_requires_real_token(monkeypatch, handler, supplied):
    monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", "1")
    monkeypatch.setenv("CLM_QAGENT_CONTROL_TOKEN", "x" * 32)
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: pytest.fail("relay"))
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: pytest.fail("bind"))
    result = getattr(routes, handler)({"mode":"cloud"}, control_token=supplied)
    assert result["error_name"] == "QAGENT_CONTROL_UNAUTHORIZED"

def test_weak_env_token_disables_only_env_branch(monkeypatch):
    monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", "1")
    monkeypatch.setenv("CLM_QAGENT_CONTROL_TOKEN", "short")
    refusal = routes._qagent_control_refusal("short")
    assert refusal and refusal["error_name"] == "QAGENT_CONTROL_UNAUTHORIZED"
    monkeypatch.setattr(routes, "_control_capability", None)
    routes.initialize_qagent_control()
    assert routes._qagent_control_refusal(routes.qagent_control_token()) is None

@pytest.mark.parametrize("use_minted", [False, True])
def test_explicit_enable_and_correct_token_preserve_control(monkeypatch, tmp_path, use_minted):
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "HOME", tmp_path, raising=False)
    monkeypatch.setattr(routes, "_control_capability", None)
    routes.initialize_qagent_control()
    monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", "1")
    monkeypatch.setenv("CLM_QAGENT_CONTROL_TOKEN", "x" * 32)
    calls = []
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a, **k: calls.append((a,k)) or {"ok":True})
    assert routes.handle_qagent_save({"model":"test"}, control_token=routes.qagent_control_token() if use_minted else "x"*32)["ok"]
    assert calls[0][0][0] == "PUT"

@pytest.mark.parametrize("prefix", ["", "/api"])
@pytest.mark.parametrize("name", ["save", "probe", "mode"])
def test_http_alias_uses_header_not_body_or_remote_address(monkeypatch, prefix, name):
    # Execute the actual route branch with an external peer; no live server/socket.
    path = prefix + "/qagent_" + name
    tree = ast.parse((Path(__file__).resolve().parents[1]/"bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    node = next(n for n in ast.walk(tree) if isinstance(n, ast.If)
                and isinstance(n.test, ast.Compare) and any(
                    isinstance(v, ast.Constant) and v.value == "/qagent_"+name for v in ast.walk(n.test)))
    fn = ast.parse("def dispatch(self, path, body): pass").body[0]
    assert isinstance(fn, ast.FunctionDef)
    fn.body = [node]
    module = ast.fix_missing_locations(ast.Module(body=[fn],type_ignores=[]))
    received = []
    ns: dict[str, Any] = {"handle_qagent_"+name: lambda body, **kw: received.append(kw) or {"ok":False}}
    exec(compile(module, "<production qagent branch>", "exec"), ns)
    peer = SimpleNamespace(headers={"X-ToolQ-Control-Token":"header-token"},
        client_address=("198.51.100.25",1234), _send=lambda *a: None)
    ns["dispatch"](peer,path,{"control_token":"body-forgery"})
    assert received == [{"control_token":"header-token"}]
