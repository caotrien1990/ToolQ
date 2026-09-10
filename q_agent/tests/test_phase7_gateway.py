# -*- coding: utf-8 -*-
"""Gateway tests — drop-in OpenAI-compatible endpoint on the Qwen port.

WHY: pins Anh's contract — cloud mode must be indistinguishable from local
Qwen for every consumer: same URL shape, same payloads, prompt-in →
completion-out, Q routes internally. Errors surface as OpenAI-style bodies
callers already survive; the mode marker makes cloud sticky across restarts
and lets QSleep guards know who owns 8088.
"""
import json
import os
import sys
import tempfile
import unittest
import urllib.request
import urllib.error
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from q_agent.config import ConfigStore                                # noqa: E402
from q_agent.gateway import (build_gateway, read_mode,                # noqa: E402
                             serve_gateway_in_thread, write_mode)
from q_agent.provider import ProviderService                          # noqa: E402
from q_agent.secret_store import SecretStore                          # noqa: E402
from q_agent.service import QAgentService                             # noqa: E402
from q_agent.api_v2 import build_server, serve_forever_in_thread      # noqa: E402
from q_agent.tests.test_phase1_core import (FakeTransport,            # noqa: E402
                                            _fake_retrieval, chat_body, models_body)


def _post(url, body, timeout=10):
    req = urllib.request.Request(url, data=json.dumps(body).encode("utf-8"),
                                 headers={"Content-Type": "application/json"},
                                 method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def _get(url, timeout=10):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


@unittest.skipUnless(os.name == "nt", "provider service uses DPAPI secret store")
class GatewayCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_gw_")
        self.home = self._tmp.name
        self.tr = FakeTransport()
        self.tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        self.tr.set("POST", "/chat/completions", 200, chat_body("xin chào từ cloud"))
        self.provider = ProviderService(ConfigStore(self.home), SecretStore(self.home),
                                        transport=self.tr, sleep=lambda s: None)

    def tearDown(self):
        self._tmp.cleanup()

    def _configure(self):
        self.provider.save_config_transactional(
            base_url="https://api.example.com/v1", model="glm-5.2",
            submitted_key="sk-gw-test")
        self.tr.set("POST", "/chat/completions", 200, chat_body("xin chào từ cloud"))

    def _serve(self):
        server = build_gateway(self.provider, port=0)
        port = server.server_address[1]
        serve_gateway_in_thread(server)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{port}"

    def test_chat_completion_openai_shape(self):
        self._configure()
        base = self._serve()
        status, data = _post(base + "/v1/chat/completions", {
            "model": "qwen-local",           # callers may still say qwen-local
            "messages": [{"role": "user", "content": "chào"}],
            "max_tokens": 128, "temperature": 0.2,
            "chat_template_kwargs": {"enable_thinking": False},  # llama extra ignored
        })
        self.assertEqual(status, 200)
        self.assertEqual(data["choices"][0]["message"]["content"], "xin chào từ cloud")
        self.assertEqual(data["object"], "chat.completion")
        self.assertEqual(data["model"], "glm-5.2")

    def test_models_lists_configured_model(self):
        self._configure()
        base = self._serve()
        status, data = _get(base + "/v1/models")
        self.assertEqual(status, 200)
        self.assertEqual(data["data"][0]["id"], "glm-5.2")

    def test_unconfigured_returns_503_openai_error(self):
        base = self._serve()
        status, data = _post(base + "/v1/chat/completions", {
            "messages": [{"role": "user", "content": "chào"}]})
        self.assertEqual(status, 503)
        self.assertIn("error", data)
        # first blocker reported honestly: no base_url/model -> CONFIG_INVALID;
        # configured-but-keyless would surface SECRET_NOT_CONFIGURED instead
        self.assertIn(data["error"]["code"], ("CONFIG_INVALID", "SECRET_NOT_CONFIGURED"))

    def test_auth_failure_maps_to_401(self):
        self._configure()
        self.tr.set("POST", "/chat/completions", 401, {"error": "bad key"})
        base = self._serve()
        status, data = _post(base + "/v1/chat/completions", {
            "messages": [{"role": "user", "content": "chào"}]})
        self.assertEqual(status, 401)
        self.assertEqual(data["error"]["code"], "PROVIDER_AUTH_FAILED")

    def test_api_target_uses_its_own_model_and_secret(self):
        self.tr.set("GET", "/models", 200, models_body(["night-model", "sleep-model"]))
        self.provider.save_config_transactional(
            base_url="https://api.example.com/v1", model="night-model",
            submitted_key="sk-night", target="qnight")
        self.provider.save_config_transactional(
            base_url="https://api.example.com/v1", model="sleep-model",
            submitted_key="sk-sleep", target="qsleep")
        self.assertEqual(self.provider.status("qnight")["model"], "night-model")
        self.assertEqual(self.provider.status("qsleep")["model"], "sleep-model")

    def test_api_target_accepts_catalog_model_override(self):
        from q_agent.errors import QAgentError
        self.tr.set("GET", "/models", 200, models_body(["night-model", "sleep-model"]))
        self.provider.save_config_transactional(
            base_url="https://api.example.com/v1", model="night-model",
            submitted_key="sk-night", target="qnight")
        out = self.provider.generate([{"role": "user", "content": "hi"}],
                                     target="qnight", requested_model="sleep-model")
        self.assertEqual(out["model"], "sleep-model")
        with self.assertRaises(QAgentError) as caught:
            self.provider.generate([{"role": "user", "content": "hi"}],
                                   target="qnight", requested_model="missing-model")
        self.assertEqual(caught.exception.code, "PROVIDER_MODEL_MISSING")
    def test_gen_backend_marker_routes_to_cli(self):
        # allow_cli gateway with marker=cli must call commandcode, not LTNAI
        from q_agent import gateway as gw
        root = Path(self.home)
        (root / "qsleep" / "ledger").mkdir(parents=True)
        gw.write_gen_backend(root, "cli")
        self.assertEqual(gw.read_gen_backend(root), "cli")
        calls = {}
        orig = gw.commandcode_generate

        def _fake_cli(msgs, **kw):
            calls["hit"] = True
            return "cli-answer [x]"
        gw.commandcode_generate = _fake_cli
        try:
            self._configure()
            server = gw.build_gateway(self.provider, port=0, root=root, allow_cli=True)
            port = server.server_address[1]
            gw.serve_gateway_in_thread(server)
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            status, data = _post(f"http://127.0.0.1:{port}/v1/chat/completions",
                                 {"messages": [{"role": "user", "content": "hi"}]})
            self.assertEqual(status, 200)
            self.assertTrue(calls.get("hit"))
            self.assertEqual(data["choices"][0]["message"]["content"], "cli-answer [x]")
            self.assertTrue(data["model"].startswith("commandcode/"))
        finally:
            gw.commandcode_generate = orig

    def test_gen_backend_default_api_ignores_cli_when_not_allowed(self):
        from q_agent import gateway as gw
        self._configure()
        # allow_cli=False (like the 8088 drop-in default here): always LTNAI
        base = self._serve()
        status, data = _post(base + "/v1/chat/completions",
                             {"messages": [{"role": "user", "content": "hi"}]})
        self.assertEqual(status, 200)
        self.assertEqual(data["choices"][0]["message"]["content"], "xin chào từ cloud")

    def test_commandcode_fails_loud_without_paid_fallback(self):
        # The free primary must fail loud; never switch models or burn paid quota.
        from q_agent import gateway as gw
        calls = []

        def fake_run(messages, model, max_turns, timeout):
            calls.append(model)
            return "", "Error: quota exceeded", 1
        orig = gw._run_commandcode_once
        gw._run_commandcode_once = fake_run
        try:
            with self.assertRaises(gw.QAgentError) as caught:
                gw.commandcode_generate([{"role": "user", "content": "hi"}])
            self.assertEqual(caught.exception.code, "PROVIDER_UNAVAILABLE")
            self.assertEqual(calls, ["laguna-s-2.1-free"])
        finally:
            gw._run_commandcode_once = orig

    def test_commandcode_no_fallback_when_primary_ok(self):
        from q_agent import gateway as gw
        calls = []

        def fake_run(messages, model, max_turns, timeout):
            calls.append(model)
            return "0.8", "", 0
        orig = gw._run_commandcode_once
        gw._run_commandcode_once = fake_run
        try:
            out = gw.commandcode_generate([{"role": "user", "content": "hi"}])
            self.assertEqual(out, "0.8")
            self.assertEqual(calls, [gw.COMMANDCODE_MODEL])  # no fallback needed
        finally:
            gw._run_commandcode_once = orig

    def test_cli_model_override_from_marker(self):
        from q_agent import gateway as gw
        root = Path(self.home)
        (root / "qsleep" / "ledger").mkdir(parents=True)
        gw.gen_backend_path(root).write_text(
            json.dumps({"backend": "cli", "model": "laguna-s-2.1-free"}), encoding="utf-8")
        self.assertEqual(gw.read_gen_cli_model(root), "laguna-s-2.1-free")
    def test_write_gen_backend_persists_dynamic_model(self):
        from q_agent import gateway as gw
        root = Path(self.home)
        (root / "qsleep" / "ledger").mkdir(parents=True)
        data = gw.write_gen_backend(root, "api", "vendor/custom-model")
        self.assertEqual(data["model"], "vendor/custom-model")
        self.assertEqual(gw.read_gen_backend(root), "api")
        self.assertEqual(gw.read_gen_cli_model(root), "vendor/custom-model")
    def test_mode_marker_roundtrip(self):
        root = Path(self.home)
        (root / "qsleep" / "ledger").mkdir(parents=True)
        self.assertEqual(read_mode(root)["mode"], "local")   # default
        write_mode(root, "cloud", gateway_port=8088)
        m = read_mode(root)
        self.assertEqual(m["mode"], "cloud")
        self.assertEqual(m["gateway_port"], 8088)
        write_mode(root, "local")
        self.assertEqual(read_mode(root)["mode"], "local")


@unittest.skipUnless(os.name == "nt", "service stack uses DPAPI secret store")
class GatewayViaApiV2(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_gwapi_")
        root = Path(self._tmp.name)
        (root / "qsleep" / "ledger").mkdir(parents=True)
        self.root = root
        self.home = str(root / "q_agent")
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        tr.set("POST", "/chat/completions", 200, chat_body("pong"))
        provider = ProviderService(ConfigStore(self.home), SecretStore(self.home),
                                   transport=tr, sleep=lambda s: None)
        provider.save_config_transactional(base_url="https://api.example.com/v1",
                                           model="glm-5.2", submitted_key="sk-x")
        tr.set("POST", "/chat/completions", 200, chat_body("pong"))
        self.svc = QAgentService(self.home, provider_service=provider,
                                 retrieval=_fake_retrieval(),
                                 bge_probe=lambda: {"ready": True, "dimension": 1024,
                                                    "error": None})
        self.server = build_server(self.svc, port=0)
        self.port = self.server.server_address[1]
        serve_forever_in_thread(self.server)

    def tearDown(self):
        if self.svc.gateway_server is not None:
            self.svc.gateway_server.shutdown()
            self.svc.gateway_server.server_close()
        self.server.shutdown()
        self.server.server_close()
        self._tmp.cleanup()

    def test_start_marker_status_stop(self):
        api = f"http://127.0.0.1:{self.port}"
        status, data = _post(api + "/api/v2/gateway/start", {"port": 0})
        self.assertEqual(status, 200)
        gport = data["gateway"]["port"]
        self.assertTrue(data["gateway"]["running"])
        self.assertEqual(read_mode(self.root)["mode"], "cloud")
        status, st = _get(api + "/api/v2/status")
        self.assertTrue(st["gateway"]["running"])
        s2, chat = _post(f"http://127.0.0.1:{gport}/v1/chat/completions",
                         {"messages": [{"role": "user", "content": "hi"}]})
        self.assertEqual(s2, 200)
        self.assertEqual(chat["choices"][0]["message"]["content"], "pong")
        status, data = _post(api + "/api/v2/gateway/stop", {})
        self.assertEqual(status, 200)
        self.assertFalse(data["gateway"]["running"])
        self.assertEqual(read_mode(self.root)["mode"], "local")


if __name__ == "__main__":
    unittest.main()
