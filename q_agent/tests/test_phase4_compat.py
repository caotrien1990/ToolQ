# -*- coding: utf-8 -*-
"""Phase 4 tests — compat proxy shell.

WHY: pins spec 14 — legacy routes must survive the cutover byte-compatible:
- non-/api/v2 paths forward verbatim (status, body, query string, method),
- /api/v2/* never proxies,
- upstream death degrades to a structured 502, not a hang or a fake 200,
- no compat configured -> legacy paths 404 through the normal envelope.
"""
import json
import os
import sys
import tempfile
import unittest
import urllib.request
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from q_agent.compat import CompatProxy                                # noqa: E402
from q_agent.config import ConfigStore                                # noqa: E402
from q_agent.provider import ProviderService                          # noqa: E402
from q_agent.secret_store import SecretStore                          # noqa: E402
from q_agent.service import QAgentService                             # noqa: E402
from q_agent.api_v2 import build_server, serve_forever_in_thread      # noqa: E402
from q_agent.tests.test_phase1_core import FakeTransport, _fake_retrieval  # noqa: E402


class ScriptedLegacy:
    """Raw transport doubling as the relocated legacy runtime."""

    def __init__(self):
        self.calls = []
        self.dead = False

    def __call__(self, method, url, headers, body, timeout):
        if self.dead:
            raise OSError("connection refused")
        self.calls.append((method, url, body))
        if url.endswith("/health"):
            return 200, {"content-type": "application/json"}, \
                b'{"ok": true, "service": "legacy", "port": 8095}'
        if "/query" in url:
            echo = json.loads(body.decode("utf-8")) if body else {}
            return 200, {"content-type": "application/json"}, \
                json.dumps({"ok": True, "echo": echo}).encode("utf-8")
        if url.endswith("/missing"):
            return 404, {"content-type": "application/json"}, b'{"ok": false}'
        return 200, {"content-type": "text/plain"}, b"legacy body"


@unittest.skipUnless(os.name == "nt", "service stack uses DPAPI secret store")
class CompatProxyCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_p4_")
        self.home = self._tmp.name
        self.legacy = ScriptedLegacy()
        provider = ProviderService(ConfigStore(self.home), SecretStore(self.home),
                                   transport=FakeTransport(), sleep=lambda s: None)
        self.svc = QAgentService(self.home, provider_service=provider,
                                 retrieval=_fake_retrieval(),
                                 bge_probe=lambda: {"ready": True, "dimension": 1024,
                                                    "error": None})
        self.svc.compat = CompatProxy("http://127.0.0.1:8095",
                                      transport=self.legacy)
        self.server = build_server(self.svc, port=0)
        self.port = self.server.server_address[1]
        serve_forever_in_thread(self.server)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self._tmp.cleanup()

    def _raw(self, method, path, body=None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}",
                                     data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def test_health_forwards_verbatim(self):
        status, body = self._raw("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["service"], "legacy")

    def test_post_body_and_query_string_forward(self):
        status, body = self._raw("POST", "/query?src=ui", {"q": "hello", "top_k": 3})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["echo"]["q"], "hello")
        method, url, raw = self.legacy.calls[-1]
        self.assertEqual(method, "POST")
        self.assertIn("/query?src=ui", url)                    # query string intact

    def test_downstream_status_passthrough(self):
        status, _body = self._raw("GET", "/missing")
        self.assertEqual(status, 404)

    def test_api_v2_never_proxied(self):
        status, body = self._raw("GET", "/api/v2/status")
        self.assertEqual(status, 200)
        data = json.loads(body)
        self.assertIn("api_version", data)                     # served by core
        self.assertFalse(any("/api/v2" in u for _m, u, _b in self.legacy.calls))

    def test_dead_upstream_becomes_structured_502(self):
        self.legacy.dead = True
        status, body = self._raw("GET", "/health")
        self.assertEqual(status, 502)
        data = json.loads(body)
        self.assertEqual(data["error"]["code"], "LEGACY_UPSTREAM_UNREACHABLE")

    def test_without_compat_legacy_paths_404_envelope(self):
        self.svc.compat = None
        status, body = self._raw("GET", "/health")
        self.assertEqual(status, 404)
        self.assertFalse(json.loads(body)["ok"])


if __name__ == "__main__":
    unittest.main()
