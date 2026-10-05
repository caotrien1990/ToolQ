# -*- coding: utf-8 -*-
"""Candidate-probe regression tests (2026-08-26).

WHY: the UI Test button must validate FORM values (base_url/model/key) before
Save, without persisting anything and without moving the shared circuit
breaker. Regression shape comes from the ltnproxy incident: stored base_url
was wrong, Test kept probing the stale stored config, so bad values could
never be diagnosed from the panel.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from q_agent import circuit as cb                                   # noqa: E402
from q_agent.config import ConfigStore                              # noqa: E402
from q_agent.errors import QAgentError                              # noqa: E402
from q_agent.provider import ProviderService                        # noqa: E402
from q_agent.secret_store import SecretStore                        # noqa: E402


def models_body(ids):
    return {"data": [{"id": i} for i in ids]}


def chat_body(text="pong"):
    return {"choices": [{"message": {"content": text}}], "usage": {"total_tokens": 3}}


class FakeTransport:
    def __init__(self):
        self.routes = {}
        self.calls = []

    def set(self, method, suffix, status, body):
        self.routes[(method, suffix)] = (status, {}, body)

    def __call__(self, method, url, headers, body, timeout):
        self.calls.append((method, url))
        for (m, suffix), resp in self.routes.items():
            if m == method and url.endswith(suffix):
                status, _hdrs, payload = resp
                if isinstance(payload, (dict, list)):
                    import json
                    payload = json.dumps(payload).encode("utf-8")
                return status, _hdrs, payload
        return 404, {}, b'{"error":"no route"}'


@unittest.skipUnless(os.name == "nt", "provider service uses DPAPI secret store")
class TestCandidateProbe(unittest.TestCase):
    def setUp(self):
        import tempfile
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_candprobe_")
        self.home = self._tmp.name
        self.tr = FakeTransport()
        self.svc = ProviderService(ConfigStore(self.home), SecretStore(self.home),
                                   transport=self.tr, sleep=lambda s: None)

    def tearDown(self):
        self._tmp.cleanup()

    def test_candidate_probe_uses_form_values_and_persists_nothing(self):
        self.tr.set("GET", "/models", 200, models_body(["stealth/ox-alpha"]))
        self.tr.set("POST", "/chat/completions", 200, chat_body())
        out = self.svc.probe(base_url="https://api.example.com/v1",
                             model="stealth/ox-alpha", submitted_key="sk-form-123")
        self.assertTrue(out["probed"])
        self.assertTrue(out["candidate"])
        self.assertEqual(out["base_url"], "https://api.example.com/v1")
        # form values hit upstream, stored defaults did not
        self.assertTrue(all(u.startswith("https://api.example.com/v1")
                            for _m, u in self.tr.calls))
        self.assertEqual(self.svc.config_store.load()["model"], "")      # not persisted
        self.assertFalse(self.svc.secret_store.metadata()["configured"])  # key not stored
        self.assertEqual(self.svc.breaker.state, cb.CLOSED)              # breaker untouched

    def test_candidate_probe_model_missing_gives_suffix_hint(self):
        self.tr.set("GET", "/models", 200, models_body(["stealth/ox-alpha"]))
        with self.assertRaises(QAgentError) as ctx:
            self.svc.probe(base_url="https://api.example.com/v1",
                           model="ox-alpha", submitted_key="sk-form-123")
        self.assertEqual(ctx.exception.code, "PROVIDER_MODEL_MISSING")
        self.assertIn("stealth/ox-alpha",
                      (ctx.exception.details or {}).get("suffix_matches", []))
        self.assertEqual(self.svc.config_store.load()["model"], "")

    def test_candidate_probe_without_key_and_no_secret_refused(self):
        self.tr.set("GET", "/models", 200, models_body(["m1"]))
        with self.assertRaises(QAgentError) as ctx:
            self.svc.probe(base_url="https://api.example.com/v1", model="m1")
        self.assertEqual(ctx.exception.code, "SECRET_NOT_CONFIGURED")

    def test_candidate_probe_failure_leaves_breaker_closed(self):
        self.tr.set("GET", "/models", 500, {"error": "boom"})
        with self.assertRaises(QAgentError):
            self.svc.probe(base_url="https://api.example.com/v1",
                           model="m1", submitted_key="sk-form-123")
        self.assertEqual(self.svc.breaker.state, cb.CLOSED)

    def test_stored_config_probe_keeps_original_breaker_contract(self):
        self.tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        self.tr.set("POST", "/chat/completions", 200, chat_body())
        self.svc.save_config_transactional(base_url="https://api.example.com/v1",
                                           model="glm-5.2", submitted_key="sk-real-000111")
        out = self.svc.probe()
        self.assertTrue(out["probed"])
        self.assertNotIn("candidate", out)
        self.assertEqual(self.svc.breaker.state, cb.CLOSED)


if __name__ == "__main__":
    unittest.main()