"""WHY: same-origin UI control must remain usable without granting cross-origin authority."""
import ast
import base64
import io
import json
import secrets
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest
from clm_lib import routes_write as routes

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def capability(monkeypatch, tmp_path):
    monkeypatch.delenv("CLM_QAGENT_CONTROL_ENABLED", raising=False)
    monkeypatch.delenv("CLM_QAGENT_CONTROL_TOKEN", raising=False)
    monkeypatch.setattr(routes, "_control_capability", None)
    monkeypatch.setattr(routes, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes, "HOME", tmp_path, raising=False)
    routes.initialize_qagent_control()
    return routes.qagent_control_token()


def http_methods():
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Handler")
    names = {"_control_origin_ok", "do_GET", "do_POST", "do_HEAD", "_send", "_write_response", "_serve_ui_v7"}
    selected: list[ast.stmt] = [n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name in names]
    selected += [n for n in tree.body if isinstance(n, ast.Assign)
                 and any(isinstance(t, ast.Name) and t.id == "_PROVIDER_CONTROL_POST" for t in n.targets)]
    # The exec'd methods are the REAL do_GET/do_POST bodies: their except paths
    # isinstance-check the module-level error classes and call backend_error_packet /
    # _record_handler_error. The namespace must carry every such module-level name or
    # a raised handler exception dies with NameError before the 409/500 mapping runs.
    # Route handlers (handle_*) stay OUT: each test injects the one its path reaches.
    from clm_lib import backend_guard as guard
    from clm_lib import handler_health

    class PayloadTooLargeError(ValueError):
        pass

    class UnsupportedMediaTypeError(ValueError):
        pass

    ns = {"json": json, "urlparse": urlparse, "Path": Path, "Any": object,
          "__file__": str(ROOT / "bin/clm_librarian_api.py"),
          "qagent_control_token": routes.qagent_control_token,
          "lock_qagent_control": routes.lock_qagent_control,
          "MAX_BODY_BYTES": 100, "MAX_ASK_BODY_BYTES": 100,
          "_log_event_with_timeout": lambda *a, **k: "persisted",
          "exception_event": lambda *a, **k: {}, "log_event": lambda *a, **k: None,
          "BackendConflictError": guard.BackendConflictError,
          "CloudNotAllowedForPipeline": guard.CloudNotAllowedForPipeline,
          "backend_error_packet": guard.backend_error_packet,
          "PayloadTooLargeError": PayloadTooLargeError,
          "UnsupportedMediaTypeError": UnsupportedMediaTypeError,
          "_record_handler_error": handler_health.record,
          "uuid": SimpleNamespace(uuid4=lambda: SimpleNamespace(hex="test"))}
    exec(compile(ast.Module(body=selected, type_ignores=[]), "<real HTTP methods>", "exec"), ns)
    return ns


def request(ns, headers, path="/qagent_control_token"):
    h = Message()
    for k, v in headers:
        h[k] = v
    sent = []
    obj = SimpleNamespace(headers=h, path=path, client_address=("127.0.0.1", 2000),
                          server=SimpleNamespace(server_address=("127.0.0.1", 18082)),
                          _HOST_ALLOWED={"localhost", "127.0.0.1", "::1"},
                          _host_ok=lambda: True, _read_json=lambda *a: {},
                          _send=lambda *a: sent.append(a),
                          _write_response=lambda *a: sent.append(a))
    obj._control_origin_ok = lambda: ns["_control_origin_ok"](obj)
    return obj, sent


@pytest.mark.parametrize("origin,site,allowed", [
    (None, None, False), (None, "same-origin", True), ("null", None, False),
    ("http://127.0.0.1:18082", None, True), ("HTTP://127.0.0.1:18082", "same-origin", True),
    ("http://127.0.0.1:18083", "same-origin", False), ("http://localhost:18082", None, False),
    ("http://evil.invalid:18082", "same-origin", False), ("http://127.0.0.1", None, False),
    ("http://127.0.0.1:bad", None, False), ("http://[::1", None, False),
    ("http://user@127.0.0.1:18082", None, False), ("http://127.0.0.1:18082/", None, False),
    ("http://127.0.0.1:18082?", None, False), ("http://127.0.0.1:18082#x", None, False),
    ("http://127.0.0.1:18082", "cross-site", False),
    (None, "same-site", False), (None, "none", False),
])
def test_issuance_requires_actual_same_origin(capability, origin, site, allowed):
    ns = http_methods()
    headers = [("Host", "127.0.0.1:18082")]
    if origin is not None:
        headers.append(("Origin", origin))
    if site is not None:
        headers.append(("Sec-Fetch-Site", site))
    obj, sent = request(ns, headers)
    ns["do_GET"](obj)
    assert sent[0][0] == (200 if allowed else 403)
    if allowed:
        assert json.loads(sent[0][1]) == {"ok": True, "control_token": capability}
        assert sent[0][3]["Cache-Control"] == "no-store"
    else:
        assert "control_token" not in sent[0][1]


@pytest.mark.parametrize("change", ["remote-bind", "remote-peer", "host-port", "duplicates"])
def test_issuance_fails_closed_independently_of_general_host_toggle(capability, change):
    ns = http_methods()
    obj, _ = request(ns, [("Host", "127.0.0.1:18082"), ("Sec-Fetch-Site", "same-origin")])
    if change == "remote-bind":
        obj.server.server_address = ("0.0.0.0", 18082)
    elif change == "remote-peer":
        obj.client_address = ("198.51.100.25", 80)
    elif change == "host-port":
        obj.headers.replace_header("Host", "127.0.0.1:18083")
    else:
        obj.headers["Origin"] = "http://127.0.0.1:18082"
        obj.headers["Origin"] = "http://evil.invalid:18082"
    assert not obj._control_origin_ok()


def test_rotation_and_kill_switch_are_independent(capability, monkeypatch):
    assert len(base64.urlsafe_b64decode(capability + "=")) >= 32
    assert routes.qagent_control_token() == capability
    assert routes.lock_qagent_control(capability) == {"ok": True}
    assert routes._qagent_control_refusal(capability)
    current = routes.qagent_control_token()
    assert current != capability and routes._qagent_control_refusal(current) is None
    monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", " 0 ")
    assert routes.qagent_control_token() == current
    assert routes.lock_qagent_control(current)["error_name"] == "QAGENT_CONTROL_DISABLED"


@pytest.mark.parametrize("setting", ["", "1", "00", "junk"])
def test_minted_branch_is_not_disabled_by_weak_legacy_config(capability, monkeypatch, setting):
    monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", setting)
    monkeypatch.setenv("CLM_QAGENT_CONTROL_TOKEN", "short")
    assert routes._qagent_control_refusal(capability) is None


def test_mint_failure_keeps_previous_capability_and_does_not_bind(capability, monkeypatch):
    def fail(*a):
        raise RuntimeError("entropy unavailable")
    monkeypatch.setattr(secrets, "token_urlsafe", fail)
    with pytest.raises(RuntimeError, match="entropy"):
        routes.initialize_qagent_control()
    assert routes.qagent_control_token() == capability
    monkeypatch.setattr(routes, "_control_capability", None)  # cold startup has no prior token
    tree = ast.parse((ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig"))
    main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    ns = {"initialize_qagent_control": routes.initialize_qagent_control,
          "_prepare_startup_database": lambda: "ready",
          "ToolQHTTPServer": lambda *a: pytest.fail("socket bound before capability")}
    from clm_lib import p3_ask_adapter
    monkeypatch.setattr(p3_ask_adapter, "install_trusted_p3_ask_adapter", lambda: None)
    exec(compile(ast.Module(body=[main], type_ignores=[]), "<real main>", "exec"), ns)
    with pytest.raises(RuntimeError, match="entropy"):
        ns["main"]()


@pytest.mark.parametrize("route", [prefix + path for prefix in ("", "/api") for path in
    ("/qagent_save", "/qagent_probe", "/qagent_mode", "/qnight_backend")] + ["/qagent_control_lock"])
def test_cross_site_control_does_not_reach_dispatch(capability, route):
    ns = http_methods()
    obj, sent = request(ns, [("Sec-Fetch-Site", "cross-site"), ("X-ToolQ-Control-Token", capability)], route)
    ns["do_POST"](obj)
    assert sent[0] == (403, {"ok": False, "error_name": "HOST_NOT_ALLOWED"})


def test_lock_route_rotates_using_header(capability):
    ns = http_methods()
    obj, sent = request(ns, [("X-ToolQ-Control-Token", capability)], "/qagent_control_lock")
    ns["do_POST"](obj)
    assert sent[0] == (200, {"ok": True})
    assert routes._qagent_control_refusal(capability)


@pytest.mark.parametrize("reply", [{"ok": False, "error_name": "QAGENT_DOWN"}, {"ok": True}, []])
def test_status_adds_control_even_when_gateway_is_down(capability, monkeypatch, reply):
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a: reply.copy())
    result = routes.handle_qagent_status({})
    if isinstance(reply, dict):
        assert result["control"] == {"kill_switch": False}
    else:
        assert result == []


@pytest.mark.parametrize("http_error", [False, True])
def test_relay_preserves_provider_error_class_and_suffixes(capability, monkeypatch, http_error):
    import urllib.error
    import urllib.request
    raw = json.dumps({"ok": False, "error": {"code": "PROVIDER_MODEL_MISSING",
        "details": {"suffix_matches": ["vendor/model"]}}, "request_id": "test"}).encode()
    def response(*a, **k):
        if http_error:
            raise urllib.error.HTTPError("http://test.invalid", 400, "bad", Message(), io.BytesIO(raw))
        return io.BytesIO(raw)
    monkeypatch.setattr(urllib.request, "urlopen", response)
    result = routes._qagent_forward("POST", "/probe", {})
    assert result["error_name"] == "PROVIDER_MODEL_MISSING"
    assert result["suffix_matches"] == ["vendor/model"]
    assert result["request_id"] == "test"


def test_explicit_error_fields_survive_relay():
    packet = {"ok": False, "error_name": "published", "suffix_matches": ["canonical"],
              "error": {"code": "nested", "details": {"suffix_matches": ["nested/model"]}}}
    assert routes._qagent_envelope(packet)["error_name"] == "published"
    assert packet["suffix_matches"] == ["canonical"]
    assert routes._qagent_envelope([])["error_name"] == "QAGENT_BAD_RESPONSE"


def test_two_startups_mint_and_two_gets_return_same_process_value(capability, monkeypatch):
    sizes = []
    real = secrets.token_urlsafe
    def mint(size):
        sizes.append(size)
        return real(size)
    monkeypatch.setattr(secrets, "token_urlsafe", mint)
    packets = []
    ns = http_methods()
    for _ in range(2):
        routes.initialize_qagent_control()
        pair = []
        for _ in range(2):
            obj, sent = request(ns, [("Host","LocalHost:18082"), ("Origin","HTTP://LOCALHOST:18082"),
                                     ("Sec-Fetch-Site","same-origin")])
            ns["do_GET"](obj)
            status, raw, _, headers = sent[0]
            packet = json.loads(raw)
            assert status == 200 and set(packet) == {"ok", "control_token"} and packet["ok"]
            assert headers["Cache-Control"] == "no-store"
            assert not any(key.lower().startswith("access-control-") for key in headers)
            pair.append(packet["control_token"])
        assert pair[0] == pair[1] and len(base64.urlsafe_b64decode(pair[0] + "=")) >= 32
        packets.append(pair[0])
    assert sizes == [32, 32] and packets[0] != packets[1]


@pytest.mark.parametrize("value,disabled", [(None, False), (" 0 ", True), ("00", False), ("1", False)])
def test_status_and_minted_admission_agree(capability, monkeypatch, value, disabled):
    if value is not None:
        monkeypatch.setenv("CLM_QAGENT_CONTROL_ENABLED", value)
    monkeypatch.setattr(routes, "_qagent_forward", lambda *a: {"ok": False, "error_name": "QAGENT_DOWN"})
    assert routes.handle_qagent_status({})["control"]["kill_switch"] is disabled
    refusal = routes._qagent_control_refusal(capability)
    assert (refusal["error_name"] if refusal else None) == ("QAGENT_CONTROL_DISABLED" if disabled else None)


@pytest.mark.parametrize("supplied", ["", "fixture", None])
def test_uninitialized_capability_cannot_authorize(monkeypatch, supplied):
    monkeypatch.delenv("CLM_QAGENT_CONTROL_ENABLED", raising=False)
    monkeypatch.delenv("CLM_QAGENT_CONTROL_TOKEN", raising=False)
    monkeypatch.setattr(routes, "_control_capability", None)
    assert routes._qagent_control_refusal(supplied)["error_name"] == "QAGENT_CONTROL_UNAUTHORIZED"


def test_body_alone_cannot_authorize_even_when_it_contains_current_token(capability):
    ns = http_methods()
    ns["handle_qagent_probe"] = routes.handle_qagent_probe
    obj, sent = request(ns, [], "/qagent_probe")
    obj._read_json = lambda *a: {"control_token": capability}
    ns["do_POST"](obj)
    assert len(sent) == 1 and sent[0][1]["error_name"] == "QAGENT_CONTROL_UNAUTHORIZED"


def test_ask_pref_is_ungated_and_accepts_only_model_preferences(capability, tmp_path):
    ns = http_methods()
    ns["handle_ask_pref"] = routes.handle_ask_pref
    obj, sent = request(ns, [], "/ask_pref")
    obj._read_json = lambda *a: {"api_model":"chosen", "api_key":"fixture", "base_url":"https://unused.invalid"}
    ns["do_POST"](obj)
    assert sent[0][0] == 200 and sent[0][1]["ok"]
    data = json.loads((tmp_path/"qsleep/ledger/ask_pref.json").read_bytes())
    assert data == {"api_model":"chosen", "cli_model":"", "last_backend":"auto"}


@pytest.mark.parametrize("verb,path,status", [("POST","/qagent_control_token",404),
    ("GET","/qagent_control_lock",404), ("HEAD","/qagent_control_token",200)] +
    [(verb,"/qagent_control_token",501) for verb in ("PUT","DELETE","PATCH","OPTIONS")])
def test_issuance_method_contract_in_memory(capability, verb, path, status):
    from http.server import BaseHTTPRequestHandler
    ns = http_methods()
    # Run CPython's actual method dispatch over in-memory streams, without a listener.
    members = {key: ns[key] for key in ("do_GET", "do_POST", "do_HEAD", "_send", "_write_response", "_control_origin_ok")}
    members.update(_host_ok=lambda self: True, _read_json=lambda self, *a: {},
                   _HOST_ALLOWED={"localhost", "127.0.0.1", "::1"},
                   log_request=lambda *a, **kw: None, log_error=lambda *a, **kw: None)
    Wire = type("Wire", (BaseHTTPRequestHandler,), members)
    h = object.__new__(Wire)
    h.rfile = io.BytesIO((f"{verb} {path} HTTP/1.1\r\nHost: localhost:18082\r\n"
                          "Sec-Fetch-Site: same-origin\r\nConnection: close\r\n\r\n").encode())
    h.wfile = io.BytesIO()
    from socketserver import BaseServer
    h.server = BaseServer(("127.0.0.1", 18082), Wire)
    h.client_address = ("127.0.0.1", 2100)
    h.handle_one_request()
    header, body = h.wfile.getvalue().split(b"\r\n\r\n", 1)
    assert int(header.split(b" ", 2)[1]) == status
    assert capability.encode() not in header + body
    if verb == "HEAD":
        assert body == b"" and b"Cache-Control: no-store" in header


def test_issuance_capability_flows_only_to_control_request_headers():
    """Review every use of the issuance envelope and its value-carrying aliases.

    A new assignment, helper, DOM/URL/log/storage write or header forwarding
    site must be reviewed, even when its sink has a previously unknown name.
    """
    import re

    html = (ROOT / "toolQ_UI/Qwen_html_20260819_council.html").read_text(encoding="utf-8")
    scripts = "\n".join(re.findall(r"<script\b[^>]*>(.*?)</script>", html, re.S | re.I))
    control = scripts.split("const providerControl = (() => {", 1)[1].split("})();\nlet providerReadVersion", 1)[0]
    operation = control.split("const operation=(async()=>{", 1)[1].split("})()", 1)[0]

    def assert_reviewed(source, names, allowed):
        # Check the *whole* statement-bearing line: a second expression on the
        # same line cannot introduce an unnoticed copy to a new sink.
        compact = lambda text: re.sub(r"\s+", "", text)
        referenced = [compact(line) for line in source.splitlines() if re.search(names, line)]
        assert sorted(referenced) == sorted(compact(line) for line in allowed)

    assert scripts.count("/qagent_control_token") == 1
    assert scripts.count("X-ToolQ-Control-Token") == 2
    assert_reviewed(operation, r"\br\b", [
        "const r = await TQ.api.get('/qagent_control_token',15000);",
        "if (typeof r.control_token!=='string' || !r.control_token) throw {error_name:'BAD_RESPONSE',error:'Thiếu quyền điều khiển.'};",
        "token=r.control_token; phase='open'; message=''; render(); return true;",
    ])
    assert_reviewed(control, r"\b(token|used)\b", [
        "let token = '', epoch = 0, handshake = null, manual = false;",
        "token = ''; epoch++; message = e.hint || TQ.api.err(e); render();",
        "if (!token) failure(e);",
        "if (r.control?.kill_switch) { epoch++; token=''; phase='off'; }",
        "else if (!token) phase = 'locked';", "if (token) return true;",
        "token=r.control_token; phase='open'; message=''; render(); return true;",
        "if (!token && !await unlock()) throw {error_name:'CONTROL_LOCKED',error:$('#provControlState').textContent};",
        "const used=token;",
        "try {return await TQ.api.post(path,body,timeout,undefined,{'X-ToolQ-Control-Token':used});}",
        "if (used===token) {token=''; epoch++;}", "if (!token || pending) return;",
        "await TQ.api.post('/qagent_control_lock',{},15000,undefined,{'X-ToolQ-Control-Token':token});",
        "epoch++; token=''; manual=true; phase='locked'; message='';",
    ])
    transport = scripts.split("TQ.api={", 1)[1].split("TQ.fx=", 1)[0]
    assert_reviewed(transport, r"\b(extraHeaders|opt)\b", [
        "async req(method,path,body,timeoutMs=30000,extSignal,extraHeaders){",
        "const opt={method,headers:{'Content-Type':'application/json',...extraHeaders},signal:ctl.signal};",
        "if(body!==undefined)opt.body=JSON.stringify(body);", "const r=await fetch(path,opt);",
        "post(path,body,timeoutMs,extSignal,extraHeaders){return TQ.api.req('POST',path,body,timeoutMs,extSignal,extraHeaders)},",
    ])
