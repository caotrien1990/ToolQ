# -*- coding: utf-8 -*-
"""Ask thinking hop: gateway pipes reasoning; query/pre_search stay retrieval-only."""
from __future__ import annotations

import ast
import inspect
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.admission import DEFAULT_BUDGET_SEC, AdmissionPool  # noqa: E402
from clm_lib.backend_guard import resolve_backend  # noqa: E402
from clm_lib import routes_read  # noqa: E402


def _src(fn) -> str:
    return inspect.getsource(fn)


class TestAdmissionBudget(unittest.TestCase):
    def test_default_budget_is_600(self):
        self.assertGreaterEqual(DEFAULT_BUDGET_SEC, 600.0)
        pool = AdmissionPool()
        self.assertGreaterEqual(pool.budget_sec, 600.0)


class TestBackendGuardReasoningHeader(unittest.TestCase):
    def test_api_ask_sets_reasoning_header(self):
        ledger = Path(tempfile.mkdtemp(prefix="ask_hop_"))
        (ledger / "qgen_backend.json").write_text(
            json.dumps({"backend": "api", "model": "glm-5.3-flash"}), encoding="utf-8")
        d = resolve_backend("ask", target="qgen", env={}, ledger=ledger)
        self.assertEqual(d["headers"].get("X-QGen-Reasoning"), "1")

    def test_cli_ask_omits_reasoning_header(self):
        ledger = Path(tempfile.mkdtemp(prefix="ask_hop_"))
        (ledger / "qgen_backend.json").write_text(
            json.dumps({"backend": "cli", "model": "x"}), encoding="utf-8")
        d = resolve_backend("ask", target="qgen", env={}, ledger=ledger)
        self.assertNotIn("X-QGen-Reasoning", d["headers"])

    def test_local_ask_has_no_reasoning_header(self):
        ledger = Path(tempfile.mkdtemp(prefix="ask_hop_"))
        d = resolve_backend("ask", target="qgen", env={}, ledger=ledger)
        self.assertFalse(d["cloud"])
        self.assertNotIn("X-QGen-Reasoning", d["headers"])


class TestAskLocalThinkingIsolated(unittest.TestCase):
    def test_handle_ask_local_enables_thinking(self):
        # P3 seam step 2 (deliberate source-pin update): the local payload was
        # extracted BEHAVIOR-PRESERVING into clm_lib.ask_generation; the
        # thinking-on literal now lives in build_local_payload. Same WHY:
        # without enable_thinking the think block eats the token budget and
        # content comes back empty. The api/cli backstop and the token clamp
        # stay in handle_ask and keep their pins there.
        # P1c (2026-12-01, Anh approved; deliberate source-pin update): the
        # literal True became the env-gated _env_flag("CLM_ASK_ENABLE_THINKING",
        # True) so the measurement API process can turn thinking OFF at 128
        # max_tokens. Same WHY as above, stronger pin: the DEFAULT must stay
        # True (default-True semantics pinned against the real routes_read
        # _env_flag in tests/test_ask_generation_contract.py), and no literal
        # False may appear in the builder -- OFF is reachable only via env.
        import os
        from clm_lib import ask_generation
        os.environ.pop("CLM_ASK_ENABLE_THINKING", None)
        try:
            src = _src(ask_generation.build_local_payload)
            self.assertIn('_env_flag("CLM_ASK_ENABLE_THINKING", True)', src)
            self.assertNotIn('"enable_thinking": False', src)
            self.assertIs(
                ask_generation.build_local_payload("s", "u", 128)
                ["chat_template_kwargs"]["enable_thinking"], True)
        finally:
            os.environ.pop("CLM_ASK_ENABLE_THINKING", None)
        # R7-N01 (R8): handle_ask is now a thin entry-intent-lifecycle wrapper;
        # the local payload / timeout / token-clamp pins live in the body it
        # delegates to. Same WHY, pin follows the code (deliberate source-pin
        # update, not an oracle change).
        handle_src = _src(routes_read.handle_ask) + _src(routes_read._handle_ask_body)
        self.assertIn("build_local_payload", handle_src)
        self.assertIn("_timeout = 600", handle_src)
        self.assertIn("2048", handle_src)
        self.assertIn("8192", handle_src)


    def test_ops_log_translate_keeps_thinking_off(self):
        src = _src(routes_read.handle_ops_log_translate)
        self.assertIn('"enable_thinking": False', src)

    def test_query_and_pre_search_do_not_generate(self):
        for fn in (routes_read.handle_query, routes_read.handle_pre_search):
            src = _src(fn)
            tree = ast.parse(src)
            calls = [n.func.id for n in ast.walk(tree)
                     if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)]
            attrs = [".".join(
                [n.func.value.id, n.func.attr]
                if isinstance(n.func.value, ast.Name) else [n.func.attr]
            ) for n in ast.walk(tree)
              if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)]
            banned = {"urlopen", "Request", "chat", "generate"}
            self.assertFalse(banned.intersection(calls), calls)
            self.assertFalse(any(a.endswith(".urlopen") or a.endswith(".chat")
                                 or a.endswith(".generate") for a in attrs), attrs)
            # Comments document the contract; only executable payload is banned.
            code = ast.unparse(tree)
            self.assertNotIn("enable_thinking", code)
            self.assertNotIn("max_tokens", code)


@unittest.skipUnless(os.name == "nt", "provider service uses DPAPI secret store")
class TestGatewayPipesReasoning(unittest.TestCase):
    def test_length_finish_and_reasoning_survive(self):
        from q_agent.config import ConfigStore
        from q_agent.gateway import build_gateway, serve_gateway_in_thread
        from q_agent.provider import ProviderService
        from q_agent.secret_store import SecretStore
        from q_agent.tests.test_phase1_core import FakeTransport, models_body
        import urllib.request

        tmp = tempfile.TemporaryDirectory(prefix="qagent_askhop_")
        self.addCleanup(tmp.cleanup)
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["glm-5.3-flash"]))
        tr.set("POST", "/chat/completions", 200, {
            "choices": [{
                "message": {
                    "content": "Dua tren context, QNight gom 5 pha voi ten",
                    "reasoning_content": "P1 ingest P2 distill ...",
                },
                "finish_reason": "length",
            }],
            "usage": {"prompt_tokens": 10, "completion_tokens": 1024, "total_tokens": 1034},
        })
        provider = ProviderService(ConfigStore(tmp.name), SecretStore(tmp.name),
                                   transport=tr, sleep=lambda s: None)
        provider.save_config_transactional(
            base_url="https://api.example.com/v1", model="glm-5.3-flash",
            submitted_key="sk-ask-hop")
        tr.set("POST", "/chat/completions", 200, {
            "choices": [{
                "message": {
                    "content": "Dua tren context, QNight gom 5 pha voi ten",
                    "reasoning_content": "P1 ingest P2 distill ...",
                },
                "finish_reason": "length",
            }],
            "usage": {"prompt_tokens": 10, "completion_tokens": 1024, "total_tokens": 1034},
        })
        server = build_gateway(provider, port=0)
        port = server.server_address[1]
        serve_gateway_in_thread(server)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        req = urllib.request.Request(
            "http://127.0.0.1:%d/v1/chat/completions" % port,
            data=json.dumps({"messages": [{"role": "user", "content": "hi"}],
                             "max_tokens": 128}).encode("utf-8"),
            headers={"Content-Type": "application/json",
                     "X-QGen-Reasoning": "1"},
            method="POST")
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        msg = data["choices"][0]["message"]
        self.assertEqual(data["choices"][0]["finish_reason"], "length")
        self.assertIn("QNight", msg["content"])
        self.assertEqual(msg.get("reasoning_content"), "P1 ingest P2 distill ...")
        self.assertEqual(data["usage"]["completion_tokens"], 1024)

    def test_no_header_still_generates_without_dropping_content(self):
        from q_agent.config import ConfigStore
        from q_agent.gateway import build_gateway, serve_gateway_in_thread
        from q_agent.provider import ProviderService
        from q_agent.secret_store import SecretStore
        from q_agent.tests.test_phase1_core import FakeTransport, chat_body, models_body
        import urllib.request

        tmp = tempfile.TemporaryDirectory(prefix="qagent_askhop2_")
        self.addCleanup(tmp.cleanup)
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["glm-5.3-flash"]))
        tr.set("POST", "/chat/completions", 200, chat_body("ok-qnight"))
        provider = ProviderService(ConfigStore(tmp.name), SecretStore(tmp.name),
                                   transport=tr, sleep=lambda s: None)
        provider.save_config_transactional(
            base_url="https://api.example.com/v1", model="glm-5.3-flash",
            submitted_key="sk-ask-hop2")
        tr.set("POST", "/chat/completions", 200, chat_body("ok-qnight"))
        server = build_gateway(provider, port=0)
        port = server.server_address[1]
        serve_gateway_in_thread(server)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        req = urllib.request.Request(
            "http://127.0.0.1:%d/v1/chat/completions" % port,
            data=json.dumps({"messages": [{"role": "user", "content": "hi"}]}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST")
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        self.assertEqual(data["choices"][0]["message"]["content"], "ok-qnight")
        self.assertEqual(data["choices"][0]["finish_reason"], "stop")
        self.assertNotIn("reasoning_content", data["choices"][0]["message"])


if __name__ == "__main__":
    unittest.main()
