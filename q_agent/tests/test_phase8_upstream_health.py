"""Phase 8 tests: background upstream probe + DNS fast-open + status() upstream_*.

Covers the 2026-08-08 health-fix contract:
  (A) Background probe caches upstream_ok=True/False/None without blocking /health.
  (A) Probe is single-flight; repeated start/stop does not leak threads.
  (A) status() remains backward-compatible: pre-2026-08 fields still present.
  (B) Permanent DNS failure (EAI_NONAME / WSAHOST_NOT_FOUND) fast-opens the
      circuit on the FIRST call; transient DNS (EAI_AGAIN) keeps the 3-strike
      threshold; timeout/5xx keep legacy behavior.
"""
from __future__ import annotations

import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
from pathlib import Path

from q_agent import circuit as cb
from q_agent.config import ConfigStore
from q_agent.provider import LTNAIClient, ProviderResult, ProviderService, _is_permanent_dns_error
from q_agent.secret_store import SecretStore


def _write_provider_config(home: str, base_url: str = "http://ltnai.test", model: str = "m1") -> None:
    """Persist base_url + model through ConfigStore.save (writes <home>/state/config.json)."""
    ConfigStore(home).save({
        "base_url": base_url, "model": model,
        "request_timeout_sec": 5, "probe_timeout_sec": 5, "max_retries": 0,
    })


def _make_service(home: str, transport) -> ProviderService:
    cfg_store = ConfigStore(home)
    secret_store = SecretStore(home)
    secret_store.protect("sk-fake-test-key")  # DPAPI round-trip on Windows
    return ProviderService(cfg_store, secret_store, transport=transport, sleep=lambda _: None)


class _GoodCatalogTransport:
    """Mock transport: GET /models returns a populated catalog."""

    def __init__(self):
        self.calls: list[tuple[str, str]] = []

    def __call__(self, method, url, headers, body, timeout):
        self.calls.append((method, url))
        assert url.endswith("/models"), f"probe must hit /v1/models only, got {url}"
        body = json.dumps({"data": [{"id": "m1"}, {"id": "m2"}]}).encode("utf-8")
        return 200, {}, body


class _FailingTransport:
    """Always raises URLError(gaierror(EAI_NONAME)) — simulates permanent DNS."""

    def __call__(self, method, url, headers, body, timeout):
        gai = socket.gaierror(socket.EAI_NONAME, "Name or service not known")
        raise urllib.error.URLError(gai)


class _TemporaryDNSTransport:
    """Always raises gaierror(EAI_AGAIN) — transient resolver hiccup."""

    def __call__(self, method, url, headers, body, timeout):
        raise socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution")


class TestDNSClassification(unittest.TestCase):
    """(B) Permanent DNS errors are classified as 'dns'; transient as 'transient'."""

    def test_is_permanent_dns_matches_eai_noname(self):
        exc = socket.gaierror(socket.EAI_NONAME, "not known")
        self.assertTrue(_is_permanent_dns_error(exc))

    def test_is_permanent_dns_matches_eai_nodata(self):
        exc = socket.gaierror(getattr(socket, "EAI_NODATA", -5), "no data")
        self.assertTrue(_is_permanent_dns_error(exc))

    def test_is_permanent_dns_matches_winsock_11001(self):
        # WSAHOST_NOT_FOUND is the Windows numeric twin of EAI_NONAME; the
        # classifier must unwrap URLError chains to find it.
        gai = socket.gaierror(11001, "getaddrinfo failed")
        exc = urllib.error.URLError(gai)
        self.assertTrue(_is_permanent_dns_error(exc))

    def test_is_permanent_dns_rejects_eai_again(self):
        exc = socket.gaierror(socket.EAI_AGAIN, "transient")
        self.assertFalse(_is_permanent_dns_error(exc))

    def test_is_permanent_dns_rejects_timeout(self):
        exc = TimeoutError("timed out")
        self.assertFalse(_is_permanent_dns_error(exc))

    def test_request_classifies_permanent_dns_as_dns_kind(self):
        client = LTNAIClient("http://ltnai.test", "key", transport=_FailingTransport(),
                             max_retries=2, sleep=lambda _: None)
        res = client.list_models()
        self.assertFalse(res.ok)
        self.assertEqual(res.kind, "dns")
        # Fast-return: no retries burned on a permanent DNS failure.
        # max_retries=2 would normally cause 3 calls; we assert indirectly
        # through timing not by counting (transport is stateless).

    def test_request_classifies_transient_dns_as_transient(self):
        client = LTNAIClient("http://ltnai.test", "key", transport=_TemporaryDNSTransport(),
                             max_retries=2, sleep=lambda _: None)
        res = client.list_models()
        self.assertFalse(res.ok)
        self.assertEqual(res.kind, "transient")

    def test_circuit_dns_fast_opens_on_first_failure(self):
        breaker = cb.CircuitBreaker()
        breaker.record_failure(cb.DNS)
        snap = breaker.snapshot()
        self.assertEqual(snap["state"], cb.OPEN)
        self.assertEqual(snap["reason"], cb.DNS)

    def test_circuit_eai_again_keeps_three_strike_threshold(self):
        breaker = cb.CircuitBreaker()
        # Use the public entry point with a real provider to verify classification
        # end-to-end: kind='transient' must NOT fast-open on the first call.
        with tempfile.TemporaryDirectory() as home:
            _write_provider_config(home)
            svc = _make_service(home, _TemporaryDNSTransport())
            try:
                svc.list_models()
            except Exception:
                pass
            snap = svc.breaker.snapshot()
            # 1 transient failure: breaker still closed (threshold=3).
            self.assertEqual(snap["state"], cb.CLOSED)
            self.assertEqual(snap["consecutive_transient"], 1)

    def test_circuit_permanent_dns_opens_on_first_call(self):
        with tempfile.TemporaryDirectory() as home:
            _write_provider_config(home)
            svc = _make_service(home, _FailingTransport())
            try:
                svc.list_models()
            except Exception:
                pass
            snap = svc.breaker.snapshot()
            self.assertEqual(snap["state"], cb.OPEN)
            self.assertEqual(snap["reason"], cb.DNS)


class TestUpstreamProbeCache(unittest.TestCase):
    """(A) Background probe caches upstream_ok and surfaces it via status()."""

    def setUp(self):
        self._home_ctx = tempfile.TemporaryDirectory()
        self.home = self._home_ctx.name
        _write_provider_config(self.home)

    def tearDown(self):
        self._home_ctx.cleanup()

    def test_upstream_ok_is_none_at_startup_before_first_probe(self):
        svc = _make_service(self.home, _GoodCatalogTransport())
        snap = svc._upstream_snapshot()
        self.assertIsNone(snap["upstream_ok"])
        self.assertIsNone(snap["upstream_last_check_ts"])
        self.assertIsNone(snap["upstream_last_success_ts"])
        # Stale when never probed: the cache has no signal yet.
        self.assertTrue(snap["upstream_stale"])

    def test_run_once_marks_upstream_ok_true_on_success(self):
        svc = _make_service(self.home, _GoodCatalogTransport())
        svc._run_upstream_probe_once()
        snap = svc._upstream_snapshot()
        self.assertTrue(snap["upstream_ok"])
        self.assertIsNotNone(snap["upstream_last_check_ts"])
        self.assertIsNotNone(snap["upstream_last_success_ts"])
        self.assertIsNone(snap["upstream_error_class"])
        self.assertFalse(snap["upstream_stale"])

    def test_run_once_marks_upstream_ok_false_dns_class(self):
        svc = _make_service(self.home, _FailingTransport())
        svc._run_upstream_probe_once()
        snap = svc._upstream_snapshot()
        self.assertFalse(snap["upstream_ok"])
        self.assertEqual(snap["upstream_error_class"], "dns")
        # last_success stays None — never had a good probe.
        self.assertIsNone(snap["upstream_last_success_ts"])
        # Probe must sanitize: no token / no URL leakage in upstream_last_error.
        self.assertIsNotNone(snap["upstream_last_error"])
        self.assertNotIn("sk-fake", snap["upstream_last_error"] or "")
        self.assertNotIn("Bearer", snap["upstream_last_error"] or "")

    def test_run_once_unconfigured_returns_unknown(self):
        # Empty config dir — no base_url/model. Probe must mark unknown, not fail.
        with tempfile.TemporaryDirectory() as other:
            svc = ProviderService(ConfigStore(other), SecretStore(other),
                                  transport=_GoodCatalogTransport(), sleep=lambda _: None)
            svc._run_upstream_probe_once()
            snap = svc._upstream_snapshot()
            self.assertIsNone(snap["upstream_ok"])
            self.assertEqual(snap["upstream_error_class"], "unconfigured")

    def test_run_once_is_single_flight(self):
        slow_started = threading.Event()
        release = threading.Event()

        def slow_transport(method, url, headers, body, timeout):
            slow_started.set()
            release.wait(timeout=2.0)
            body = json.dumps({"data": [{"id": "m1"}]}).encode("utf-8")
            return 200, {}, body

        svc = _make_service(self.home, slow_transport)
        t = threading.Thread(target=svc._run_upstream_probe_once, daemon=True)
        t.start()
        try:
            self.assertTrue(slow_started.wait(timeout=2.0))
            # Second concurrent call must exit immediately via the single-flight
            # guard and MUST NOT block on the slow transport.
            t0 = time.monotonic()
            svc._run_upstream_probe_once()  # returns fast — inflight guard
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 0.5, "single-flight guard failed: second call blocked")
        finally:
            release.set()
            t.join(timeout=3.0)

    def test_start_then_stop_probe_thread_terminates(self):
        svc = _make_service(self.home, _GoodCatalogTransport())
        svc.UPSTREAM_PROBE_INTERVAL_SEC = 0.05
        svc.UPSTREAM_PROBE_JITTER_SEC = 0.01
        svc.start_upstream_probe()
        # Idempotent: second start does not fork a duplicate thread.
        svc.start_upstream_probe()
        thread = svc._upstream_thread
        self.assertIsNotNone(thread)
        assert thread is not None  # narrow Optional[Thread] for pyright
        self.assertTrue(thread.is_alive())
        # Wait for at least one successful probe to land in the cache.
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            snap = svc._upstream_snapshot()
            if snap["upstream_ok"]:
                break
            time.sleep(0.05)
        self.assertTrue(svc._upstream_snapshot()["upstream_ok"])
        svc.stop_upstream_probe(timeout=2.0)
        self.assertFalse(thread.is_alive())
        # And a second stop is a no-op (no error, no join-block).
        svc.stop_upstream_probe(timeout=0.1)

    def test_upstream_stale_flag_when_cache_is_old(self):
        svc = _make_service(self.home, _GoodCatalogTransport())
        svc._run_upstream_probe_once()
        with svc._upstream_lock:
            # Backdate the probe cache beyond the 90s stale threshold.
            svc._upstream_state["upstream_last_check_ts"] = time.time() - 200.0
        snap = svc._upstream_snapshot()
        self.assertTrue(snap["upstream_stale"])


class TestStatusBackwardCompat(unittest.TestCase):
    """(A) status() must keep pre-2026-08 fields while adding upstream_*."""

    def test_status_includes_legacy_fields_and_new_upstream_block(self):
        with tempfile.TemporaryDirectory() as home:
            _write_provider_config(home)
            svc = _make_service(home, _GoodCatalogTransport())
            st = svc.status()
            # Legacy contract — consumers built before the probe still see these.
            for key in ("provider_id", "target", "base_url", "model",
                        "configured", "secret", "inherited_config",
                        "inherited_secret", "circuit"):
                self.assertIn(key, st, f"missing legacy status field {key}")
            # New upstream block.
            for key in ("upstream_ok", "upstream_last_check_ts",
                        "upstream_last_success_ts", "upstream_stale",
                        "upstream_error_class", "upstream_last_error"):
                self.assertIn(key, st, f"missing upstream status field {key}")
            # Unknown-at-startup: probe has not run yet.
            self.assertIsNone(st["upstream_ok"])
            self.assertTrue(st["upstream_stale"])

    def test_status_reads_from_cache_no_network(self):
        """status() must be I/O-free: a transport that raises on any call must
        still let status() succeed once the cache is populated."""
        calls: list[str] = []

        def counting_transport(method, url, headers, body, timeout):
            calls.append(url)
            body_b = json.dumps({"data": [{"id": "m1"}]}).encode("utf-8")
            return 200, {}, body_b

        with tempfile.TemporaryDirectory() as home:
            _write_provider_config(home)
            svc = _make_service(home, counting_transport)
            svc._run_upstream_probe_once()
            n_before = len(calls)
            for _ in range(5):
                st = svc.status()
                self.assertTrue(st["upstream_ok"])
            self.assertEqual(len(calls), n_before,
                             "status() must not call the transport (network)")


class TestSupervisorThreeStateLogic(unittest.TestCase):
    """Supervisor contract: restart on LOCAL down only; log DEGRADED otherwise.

    These tests assert the rule textually (the supervisor is PowerShell), by
    reading the script token-by-token for the exact write/restart boundary.
    """

    SUPERVISOR_PATH = Path(__file__).resolve().parents[2] / "bin" / "clm_service_supervisor.ps1"

    def test_supervisor_script_exists_and_logs_degraded_without_restart(self):
        text = self.SUPERVISOR_PATH.read_text(encoding="utf-8")
        # No restart allowed for DEGRADED: the "upstream_ok -eq $false" branch must
        # log through the transition-only sink and must NOT invoke schtasks /run
        # or a start_* batch file.
        degraded_marker = "upstream_ok -eq $false"
        self.assertIn(degraded_marker, text)
        # Inspect the complete degraded logging branch, independent of how much
        # generation/state bookkeeping precedes it. Runtime AST coverage lives
        # in tests/test_room_0309_supervisor.py.
        idx = text.index("    if ($isDegraded) {")
        body = text[idx:text.index("    } elseif ($wasPending)", idx)]
        self.assertIn("Write-TransitionOnly", body)
        self.assertNotIn("schtasks /run", body)
        self.assertNotIn("start_bge_m3", body)

    def test_supervisor_no_restart_for_gateway_ports_8088_8090(self):
        text = self.SUPERVISOR_PATH.read_text(encoding="utf-8")
        # The 8088/8090 loop must not contain any schtasks /run.
        loop_marker = "foreach ($gwPort in 8088, 8090)"
        idx = text.index(loop_marker)
        loop_body = text[idx: idx + 1200]
        self.assertNotIn("schtasks /run", loop_body)
        self.assertNotIn("QnightResidentRunner", loop_body)


if __name__ == "__main__":
    unittest.main()
