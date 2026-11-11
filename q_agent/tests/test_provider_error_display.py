"""qgen sanitize lane (Residual 3 of the dashboard Pha C closing): the
gateway's cached upstream_last_error must never carry a raw upstream
error body.

The background probe classifies a transient HTTP failure through
ProviderService._classify_upstream_error; its fallthrough used to return
redact(res.error) verbatim, so an upstream HTML error page (an nginx
502, say) landed in the gateway /health upstream_last_error for every
consumer. These tests pin the display sanitization at that source.
Self-contained on purpose: the phase8 test file carries another lane's
baseline edits, so this lane's tests live in their own file.
"""
from __future__ import annotations

import tempfile
import unittest

from q_agent.config import ConfigStore
from q_agent.provider import ProviderService
from q_agent.secret_store import SecretStore

HTML_502 = (
    b"<html><head><title>502 Bad Gateway</title></head>"
    b"<body><center><h1>502 Bad Gateway</h1></center>"
    b"<hr><center>nginx</center></body></html>"
)


def _write_provider_config(home: str) -> None:
    ConfigStore(home).save({
        "base_url": "http://ltnai.test", "model": "m1",
        "request_timeout_sec": 5, "probe_timeout_sec": 5, "max_retries": 0,
    })


def _make_service(home: str, transport) -> ProviderService:
    cfg_store = ConfigStore(home)
    secret_store = SecretStore(home)
    secret_store.protect("<redacted>")  # DPAPI round-trip on Windows
    return ProviderService(cfg_store, secret_store, transport=transport, sleep=lambda _: None)


class _StaticTransport:
    """Answers every request with one fixed (status, body)."""

    def __init__(self, status: int, body: bytes):
        self.status = status
        self.body = body

    def __call__(self, method, url, headers, body, timeout):
        return self.status, {}, self.body


class TestUpstreamLastErrorDisplay(unittest.TestCase):
    def setUp(self):
        self._home_ctx = tempfile.TemporaryDirectory()
        self.home = self._home_ctx.name
        _write_provider_config(self.home)

    def tearDown(self):
        self._home_ctx.cleanup()

    def test_html_502_body_becomes_status_label(self):
        svc = _make_service(self.home, _StaticTransport(502, HTML_502))
        svc._run_upstream_probe_once()
        snap = svc._upstream_snapshot()
        self.assertFalse(snap["upstream_ok"])
        self.assertEqual(snap["upstream_error_class"], "transient")
        self.assertEqual(snap["upstream_last_error"], "502 Bad Gateway")
        self.assertNotIn("<", snap["upstream_last_error"] or "")

    def test_plain_text_error_body_passes_through(self):
        svc = _make_service(self.home, _StaticTransport(500, b"upstream timeout after 30s"))
        svc._run_upstream_probe_once()
        snap = svc._upstream_snapshot()
        self.assertFalse(snap["upstream_ok"])
        self.assertEqual(snap["upstream_error_class"], "transient")
        self.assertEqual(snap["upstream_last_error"], "upstream timeout after 30s")


if __name__ == "__main__":
    unittest.main()
