# -*- coding: utf-8 -*-
"""Phase 1 unit/contract tests — mocked transport, no live provider, no real key.

WHY these tests: they pin the safety contract of the spec —
- the key never round-trips out of the secret store API,
- probes must pass BEFORE a config becomes active (transactional save),
- auth failures open the circuit and stay open without an explicit probe,
- job transitions are server-validated and idempotency never duplicates jobs,
- guard tokens are single-use, plan-bound, and state-version-bound.
"""
import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.request
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from q_agent import circuit as cb                                   # noqa: E402
from q_agent.config import ConfigStore, validate_base_url           # noqa: E402
from q_agent.errors import QAgentError, redact                      # noqa: E402
from q_agent.guard import OperationGuard                            # noqa: E402
from q_agent.jobs import (COMMITTING, JobStore, QUEUED, RETRY_WAIT,  # noqa: E402
                          RUNNING, TRANSITIONS)
from q_agent.provider import LTNAIClient, ProviderService           # noqa: E402
from q_agent.retrieval import HTTPLegacyRetrieval                   # noqa: E402
from q_agent.secret_store import SecretStore                        # noqa: E402
from q_agent.service import QAgentService                           # noqa: E402
from q_agent.api_v2 import build_server, serve_forever_in_thread    # noqa: E402


def _fake_retrieval():
    """Contract tests must never touch the live 8082 service."""
    def transport(url, payload, timeout):
        return {"ok": True, "result": "hit", "hits": [
            {"id": 1, "raw_turn_id": 2, "subject": "s", "snippet": "text snippet",
             "source_ref": "f:1", "score": 0.9}]}
    return HTTPLegacyRetrieval("http://127.0.0.1:1", transport=transport)


class FakeTransport:
    """Scripted (status, headers, body) responses keyed by (method, path suffix)."""

    def __init__(self):
        self.routes: dict[tuple[str, str], tuple[int, dict[str, str], object]] = {}
        self.calls: list[tuple[str, str]] = []

    def set(self, method, suffix, status, body, headers=None):
        self.routes[(method, suffix)] = (status, headers or {}, body)

    def __call__(self, method: str, url: str, headers: dict[str, str],
                 body: bytes | None, timeout: float) -> tuple[int, dict[str, str], bytes]:
        self.calls.append((method, url))
        for (m, suffix), resp in self.routes.items():
            if m == method and url.endswith(suffix):
                status, hdrs, payload = resp
                if callable(payload):
                    payload = payload()
                if isinstance(payload, (dict, list)):
                    payload = json.dumps(payload).encode("utf-8")
                return status, hdrs, payload  # type: ignore[return-value]
        return 404, {}, b'{"error":"no route"}'


def models_body(ids):
    return {"data": [{"id": i} for i in ids]}


def chat_body(text="pong"):
    return {"choices": [{"message": {"content": text}}], "usage": {"total_tokens": 3}}


class TempHomeCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_test_")
        self.home = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()


class TestErrorsAndConfig(TempHomeCase):
    def test_redact_strips_credentials(self):
        s = redact("Authorization: Bearer sk-abcdef1234567890XYZ done")
        self.assertNotIn("sk-abcdef", s)
        self.assertNotIn("abcdef1234567890", s)

    def test_base_url_https_only(self):
        with self.assertRaises(QAgentError):
            validate_base_url("http://api.example.com/v1")
        with self.assertRaises(QAgentError):
            validate_base_url("https://127.0.0.1/v1")
        self.assertEqual(validate_base_url("https://api.example.com/v1/"),
                         "https://api.example.com/v1")

    def test_config_atomic_save_bumps_version(self):
        store = ConfigStore(self.home)
        v0 = store.state_version()
        cfg = store.save({"model": "glm-5.2"})
        self.assertEqual(cfg["state_version"], v0 + 1)
        self.assertEqual(store.load()["model"], "glm-5.2")
        with self.assertRaises(QAgentError):
            store.save({"nope": 1})


@unittest.skipUnless(os.name == "nt", "DPAPI is Windows-only")
class TestSecretStore(TempHomeCase):
    def test_roundtrip_metadata_and_no_plaintext_on_disk(self):
        ss = SecretStore(self.home)
        self.assertFalse(ss.metadata()["configured"])
        meta = ss.protect("sk-test-key-123456789")
        self.assertTrue(meta["configured"])
        self.assertTrue(meta["decryptable"])
        self.assertTrue(meta["fingerprint"].startswith("..."))
        # clear key never appears in files under state/
        blob = (ss.path).read_bytes()
        self.assertNotIn(b"sk-test-key-123456789", blob)
        meta_raw = ss.meta_path.read_text(encoding="utf-8")
        self.assertNotIn("sk-test-key", meta_raw)
        self.assertEqual(ss.unprotect(), "sk-test-key-123456789")
        self.assertTrue(ss.delete())
        self.assertFalse(ss.metadata()["configured"])

    def test_unprotect_without_secret_raises(self):
        ss = SecretStore(self.home)
        with self.assertRaises(QAgentError):
            ss.unprotect()


class TestCircuit(unittest.TestCase):
    def test_auth_opens_and_needs_probe(self):
        brk = cb.CircuitBreaker()
        brk.record_failure(cb.AUTH)
        self.assertEqual(brk.state, cb.OPEN)
        self.assertFalse(brk.allow_request())
        # within the auth cooldown the circuit stays open (no trial admitted yet)
        self.assertFalse(brk.allow_request())
        self.assertTrue(brk.try_begin_probe())
        brk.end_probe(True)
        self.assertEqual(brk.state, cb.CLOSED)

    def test_auth_cooldown_auto_recovers_then_hard_latches(self):
        t = [0.0]
        brk = cb.CircuitBreaker(auth_cooldown_sec=45, auth_hard_threshold=3,
                                clock=lambda: t[0])
        brk.record_failure(cb.AUTH)                  # 1st blip: open WITH a cooldown
        self.assertEqual(brk.state, cb.OPEN)
        self.assertFalse(brk.allow_request())        # still within cooldown
        t[0] = 46.0
        self.assertTrue(brk.allow_request())         # cooldown elapsed -> auto half-open trial
        brk.record_failure(cb.AUTH)                  # 2nd
        brk.record_failure(cb.AUTH)                  # 3rd -> reaches hard threshold
        self.assertEqual(brk.reason, cb.AUTH)
        self.assertIsNone(brk.open_until)            # sustained auth -> hard-latched
        brk.record_success()                         # any success resets the auth counter
        self.assertEqual(brk.consecutive_auth, 0)

    def test_snapshot_exposes_auth_streak_and_success_resets_after_cooldown(self):
        t = [0.0]
        brk = cb.CircuitBreaker(auth_cooldown_sec=20, auth_hard_threshold=3,
                                clock=lambda: t[0])
        brk.record_failure(cb.AUTH)
        self.assertEqual(brk.snapshot()["consecutive_auth"], 1)
        brk.record_failure(cb.RATE_LIMITED)
        self.assertEqual(brk.snapshot()["consecutive_auth"], 1)

        t[0] = 21.0
        self.assertTrue(brk.allow_request())
        brk.record_success()
        self.assertEqual(brk.snapshot()["consecutive_auth"], 0)

        brk.record_failure(cb.AUTH)
        previous = brk.reset()
        self.assertEqual(previous["consecutive_auth"], 1)
        self.assertEqual(brk.snapshot()["consecutive_auth"], 0)

    def test_transient_threshold_and_halfopen(self):
        t = [0.0]
        brk = cb.CircuitBreaker(transient_threshold=3, cooldown_sec=60, clock=lambda: t[0])
        for _ in range(3):
            brk.record_failure(cb.TRANSIENT)
        self.assertEqual(brk.state, cb.OPEN)
        self.assertFalse(brk.allow_request())
        t[0] = 61.0
        self.assertTrue(brk.allow_request())          # single half-open trial
        self.assertFalse(brk.allow_request())         # second trial refused
        brk.record_failure(cb.TRANSIENT)              # trial failed -> reopen
        self.assertEqual(brk.state, cb.OPEN)
        t[0] = 130.0
        self.assertTrue(brk.allow_request())
        brk.record_success()
        self.assertEqual(brk.state, cb.CLOSED)

    def test_rate_limit_and_bad_output_do_not_open(self):
        brk = cb.CircuitBreaker(transient_threshold=1)
        brk.record_failure(cb.RATE_LIMITED)
        brk.record_failure(cb.BAD_OUTPUT)
        self.assertEqual(brk.state, cb.CLOSED)


class TestLTNAIClient(unittest.TestCase):
    def _client(self, transport, retries=2):
        return LTNAIClient("https://api.example.com/v1", "sk-unit-test-key",
                           transport=transport, timeout=5, max_retries=retries,
                           sleep=lambda s: None)

    def test_models_and_chat_ok(self):
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["glm-5.2", "other"]))
        tr.set("POST", "/chat/completions", 200, chat_body("hello"))
        cli = self._client(tr)
        res = cli.list_models()
        self.assertTrue(res.ok)
        self.assertIn("glm-5.2", res.data)
        chat = cli.chat("glm-5.2", [{"role": "user", "content": "hi"}])
        self.assertTrue(chat.ok)
        self.assertEqual(chat.data["content"], "hello")


    def test_deepseek_chat_disables_reasoning_for_stable_json(self):
        captured = {}

        def transport(method, url, headers, body, timeout):
            captured["payload"] = json.loads(body.decode("utf-8"))
            return 200, {}, json.dumps(chat_body("ok")).encode("utf-8")

        cli = self._client(transport, retries=0)
        result = cli.chat(
            "deepseek-v4-flash", [{"role": "user", "content": "hi"}],
            max_tokens=777, temperature=0.0,
        )

        self.assertTrue(result.ok)
        self.assertEqual(captured["payload"]["reasoning_effort"], "none")
        self.assertEqual(captured["payload"]["model"], "deepseek-v4-flash")
        self.assertEqual(captured["payload"]["max_tokens"], 777)
        self.assertEqual(captured["payload"]["temperature"], 0.0)

    def test_chat_omits_reasoning_effort_when_none(self):
        captured = {}

        def transport(method, url, headers, body, timeout):
            captured["payload"] = json.loads(body.decode("utf-8"))
            return 200, {}, json.dumps(chat_body("ok")).encode("utf-8")

        cli = self._client(transport, retries=0)
        result = cli.chat("grok-4.6-build", [{"role": "user", "content": "hi"}],
                          reasoning_effort=None)
        self.assertTrue(result.ok)
        self.assertNotIn("reasoning_effort", captured["payload"])
    def test_auth_retries_then_fails(self):
        # Load-induced 401/403 from the shared proxy are retried (a single blip must not
        # hard-open the circuit); a persistently-bad credential still fails every attempt
        # and then surfaces as an auth failure that trips the breaker.
        tr = FakeTransport()
        tr.set("GET", "/models", 401, {"error": "bad key sk-leaky-abcdef123456"})
        cli = self._client(tr)                       # retries=2 -> 3 attempts
        res = cli.list_models()
        self.assertFalse(res.ok)
        self.assertEqual(res.kind, "auth")
        self.assertEqual(len(tr.calls), 3)          # 401 now retried (was: no retry)
        self.assertNotIn("sk-leaky", res.error)     # redacted

    def test_auth_body_ratelimit_reclassified(self):
        # A 401/403 whose body reads like a throttle is a rate limit disguised by the
        # shared proxy, not an auth failure: classify as rate_limited so it never opens
        # the circuit (proxy overload must not hard-fail the whole pipeline).
        tr = FakeTransport()
        tr.set("GET", "/models", 403, {"error": "rate limit exceeded, please try again"})
        cli = self._client(tr)
        res = cli.list_models()
        self.assertFalse(res.ok)
        self.assertEqual(res.kind, "rate_limited")

    def test_markerless_or_generic_401_is_rate_limited_without_auth_streak(self):
        # Shared proxies can emit markerless/generic 401 responses under load. Their
        # status alone must not poison the auth circuit or increment its hard-latch streak.
        for body in (b"", {"error": "upstream request failed"}):
            with self.subTest(body=body):
                tr = FakeTransport()
                tr.set("GET", "/models", 401, body)
                res = self._client(tr, retries=0).list_models()
                self.assertFalse(res.ok)
                self.assertEqual(res.kind, "rate_limited")

                brk = cb.CircuitBreaker()
                brk.record_failure(res.kind)
                self.assertTrue(brk.allow_request())
                self.assertEqual(brk.consecutive_auth, 0)

    def test_5xx_bounded_retries(self):
        tr = FakeTransport()
        tr.set("POST", "/chat/completions", 503, {"error": "busy"})
        cli = self._client(tr, retries=2)
        res = cli.chat("glm-5.2", [{"role": "user", "content": "hi"}])
        self.assertFalse(res.ok)
        self.assertEqual(res.kind, "transient")
        self.assertEqual(len(tr.calls), 3)          # 1 + 2 bounded retries

    def test_429_retry_after_honored(self):
        sleeps = []
        tr = FakeTransport()
        tr.set("GET", "/models", 429, {"error": "slow down"}, headers={"retry-after": "2"})
        cli = LTNAIClient("https://api.example.com/v1", "k", transport=tr,
                          max_retries=1, sleep=sleeps.append)
        res = cli.list_models()
        self.assertFalse(res.ok)
        self.assertEqual(res.kind, "rate_limited")
        self.assertIn(2.0, sleeps)

    def test_malformed_json_is_bad_output_not_outage(self):
        tr = FakeTransport()
        tr.set("POST", "/chat/completions", 200, b"this is not json {")
        cli = self._client(tr)
        res = cli.chat("glm-5.2", [{"role": "user", "content": "hi"}])
        self.assertFalse(res.ok)
        self.assertEqual(res.kind, "bad_output")


@unittest.skipUnless(os.name == "nt", "provider service uses DPAPI secret store")
class TestProviderServiceTransactional(TempHomeCase):
    def _svc(self, tr):
        return ProviderService(ConfigStore(self.home), SecretStore(self.home),
                               transport=tr, sleep=lambda s: None)

    def test_save_config_all_probes_pass(self):
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        tr.set("POST", "/chat/completions", 200, chat_body())
        svc = self._svc(tr)
        out = svc.save_config_transactional(base_url="https://api.example.com/v1",
                                            model="glm-5.2", submitted_key="sk-real-000111")
        self.assertTrue(out["saved"])
        self.assertTrue(out["secret"]["configured"])
        self.assertEqual(svc.config_store.load()["model"], "glm-5.2")

    def test_target_configs_and_keys_are_isolated(self):
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["night-model", "sleep-model"]))
        tr.set("POST", "/chat/completions", 200, chat_body())
        svc = self._svc(tr)
        night = svc.save_config_transactional(base_url='https://api.example.com/v1',
                                              model='night-model', submitted_key='sk-night',
                                              target='qnight')
        sleep = svc.save_config_transactional(base_url='https://api.example.com/v1',
                                              model='sleep-model', submitted_key='sk-sleep',
                                              target='qsleep')
        self.assertTrue(night['synced_default'])
        self.assertFalse(sleep['synced_default'])
        self.assertEqual(svc.status('qnight')['model'], 'night-model')
        self.assertEqual(svc.status('qsleep')['model'], 'sleep-model')
        self.assertEqual(svc.config_store.load()['model'], 'night-model')

    def test_save_config_model_missing_keeps_old_config_and_secret(self):
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["another-model"]))
        svc = self._svc(tr)
        with self.assertRaises(QAgentError) as ctx:
            svc.save_config_transactional(base_url="https://api.example.com/v1",
                                          model="glm-5.2", submitted_key="sk-real-000111")
        self.assertEqual(ctx.exception.code, "PROVIDER_MODEL_MISSING")
        self.assertEqual(svc.config_store.load()["model"], "")           # unchanged
        self.assertFalse(svc.secret_store.metadata()["configured"])      # key not stored

    def test_auth_failure_opens_circuit_and_generate_refused(self):
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        tr.set("POST", "/chat/completions", 200, chat_body())
        svc = self._svc(tr)
        svc.save_config_transactional(base_url="https://api.example.com/v1",
                                      model="glm-5.2", submitted_key="sk-real-000111")
        tr.set("POST", "/chat/completions", 401, {"error": "expired"})
        with self.assertRaises(QAgentError) as ctx:
            svc.generate([{"role": "user", "content": "hi"}])
        self.assertEqual(ctx.exception.code, "PROVIDER_AUTH_FAILED")
        self.assertEqual(svc.breaker.state, cb.OPEN)
        with self.assertRaises(QAgentError) as ctx2:
            svc.generate([{"role": "user", "content": "hi"}])
        self.assertEqual(ctx2.exception.code, "CIRCUIT_OPEN")   # no upstream storm
        tr.set("POST", "/chat/completions", 200, chat_body())
        probe = svc.probe()                                     # explicit probe closes
        self.assertTrue(probe["probed"])
        self.assertEqual(svc.breaker.state, cb.CLOSED)

    def test_save_target_syncs_default_scope(self):
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["night-model"]))
        tr.set("POST", "/chat/completions", 200, chat_body())
        svc = self._svc(tr)
        out = svc.save_config_transactional(base_url="https://api.example.com/v1",
                                            model="night-model", submitted_key="sk-night",
                                            target="qnight")
        self.assertTrue(out["synced_default"])
        # default scope mirrors the panel save: same model, usable key, closed breaker
        self.assertEqual(svc.config_store.load()["model"], "night-model")
        self.assertTrue(svc.secret_store.metadata()["configured"])
        self.assertEqual(svc.breaker.state, cb.CLOSED)

    def test_save_default_scope_does_not_mark_sync(self):
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        tr.set("POST", "/chat/completions", 200, chat_body())
        svc = self._svc(tr)
        out = svc.save_config_transactional(base_url="https://api.example.com/v1",
                                            model="glm-5.2", submitted_key="sk-real-000111")
        self.assertFalse(out["synced_default"])


class TestJobs(TempHomeCase):
    def test_idempotent_submit(self):
        js = JobStore(self.home)
        a = js.submit(kind="distill", idempotency_key="k1", input_ids=[1, 2],
                      input_hash="h1")
        b = js.submit(kind="distill", idempotency_key="k1", input_ids=[9, 9],
                      input_hash="h9")
        self.assertEqual(a["id"], b["id"])
        self.assertTrue(b["idempotent_replay"])
        self.assertEqual(b["input_hash"], "h1")     # original snapshot preserved

    def test_transitions_validated_and_versioned(self):
        js = JobStore(self.home)
        job = js.submit(kind="distill", idempotency_key="k2", input_ids=[1],
                        input_hash="h")
        with self.assertRaises(QAgentError):
            js.transition(job["id"], "completed")   # queued -> completed illegal
        run = js.transition(job["id"], RUNNING)
        self.assertEqual(run["status"], RUNNING)
        with self.assertRaises(QAgentError) as ctx:
            js.transition(job["id"], "validating",
                          expected_state_version=run["state_version"] - 1)
        self.assertEqual(ctx.exception.code, "STATE_CONFLICT")
        self.assertEqual(js.get(job["id"])["status"], RUNNING)  # no mutation

    def test_lease_takeover_only_when_expired(self):
        js = JobStore(self.home)
        job = js.submit(kind="distill", idempotency_key="k3", input_ids=[1],
                        input_hash="h")
        js.acquire_lease(job["id"], "worker-a", ttl_sec=300)
        with self.assertRaises(QAgentError):
            js.acquire_lease(job["id"], "worker-b", ttl_sec=300)
        js.acquire_lease(job["id"], "worker-a", ttl_sec=-1)     # force expiry
        got = js.acquire_lease(job["id"], "worker-b", ttl_sec=300)
        self.assertEqual(got["lease_owner"], "worker-b")

    def test_expired_lease_recovery_returns_to_retry_wait(self):
        js = JobStore(self.home)
        job = js.submit(kind="distill", idempotency_key="k4", input_ids=[1],
                        input_hash="h")
        js.transition(job["id"], RUNNING)
        js.acquire_lease(job["id"], "worker-a", ttl_sec=-1)
        recovered = js.recover_expired_leases()
        self.assertIn(job["id"], recovered)
        self.assertEqual(js.get(job["id"])["status"], RETRY_WAIT)

    def test_recover_crash_after_update_already_retry_wait(self):
        """Crash after the atomic UPDATE commit, before the note pass.

        Status MUST already be retry_wait with empty lease. The next startup
        query requires lease_owner != '' so a leftover running+empty-lease
        row would be stuck forever.
        """
        import sqlite3

        js = JobStore(self.home)
        job = js.submit(kind="distill", idempotency_key="k-crash", input_ids=[1],
                        input_hash="h")
        js.transition(job["id"], RUNNING)
        js.acquire_lease(job["id"], "worker-a", ttl_sec=-1)

        original_get = js.get

        def _skip_note_pass(job_id):
            # Simulate process death after UPDATE commit: second-pass note
            # never runs. recover_expired_leases swallows this and returns.
            raise RuntimeError("injected crash after atomic lease+status UPDATE")

        js.get = _skip_note_pass  # type: ignore[method-assign]
        recovered = js.recover_expired_leases()
        js.get = original_get  # type: ignore[method-assign]
        self.assertIn(job["id"], recovered)

        # Read the committed row WITHOUT going through JobStore.get, matching
        # a crash that dies before any second-pass write.
        conn = sqlite3.connect(str(js.db_path))
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT status, lease_owner, lease_expires_utc "
                           "FROM jobs WHERE id=?", (job["id"],)).fetchone()
        conn.close()
        self.assertEqual(row["status"], RETRY_WAIT)
        self.assertEqual(row["lease_owner"], "")
        self.assertEqual(row["lease_expires_utc"], "")

        # Next startup cannot see this row as an expired lease (owner empty),
        # but the job is already retry_wait — not stuck running.
        recovered2 = js.recover_expired_leases()
        self.assertEqual(js.get(job["id"])["status"], RETRY_WAIT)
        self.assertNotIn(job["id"], recovered2)

    def test_committing_recovery_path_is_legal(self):
        self.assertIn(RETRY_WAIT, TRANSITIONS[COMMITTING])

class TestGuard(unittest.TestCase):
    def test_token_binding_single_use_and_stale_version(self):
        guard = OperationGuard(ttl_sec=300)
        dr = guard.dry_run("purge", {"table": "x"}, expected_state_version=7,
                           impact={"rows": 10})
        ok = guard.validate_and_consume(token=dr["confirmation_token"], action="purge",
                                        plan=dr["plan"], current_state_version=7)
        self.assertTrue(ok["validated"])
        with self.assertRaises(QAgentError):        # single use
            guard.validate_and_consume(token=dr["confirmation_token"], action="purge",
                                       plan=dr["plan"], current_state_version=7)
        dr2 = guard.dry_run("purge", {"table": "x"}, expected_state_version=7,
                            impact={"rows": 10})
        changed = dict(dr2["plan"], scope={"table": "y"})
        with self.assertRaises(QAgentError):        # changed plan invalidates
            guard.validate_and_consume(token=dr2["confirmation_token"], action="purge",
                                       plan=changed, current_state_version=7)
        dr3 = guard.dry_run("purge", {"table": "x"}, expected_state_version=7,
                            impact={"rows": 10})
        with self.assertRaises(QAgentError):        # state version moved
            guard.validate_and_consume(token=dr3["confirmation_token"], action="purge",
                                       plan=dr3["plan"], current_state_version=8)


@unittest.skipUnless(os.name == "nt", "service stack uses DPAPI secret store")
class TestApiV2Contract(TempHomeCase):
    def setUp(self):
        super().setUp()
        self.tr = FakeTransport()
        self.tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        self.tr.set("POST", "/chat/completions", 200, chat_body())
        provider = ProviderService(ConfigStore(self.home), SecretStore(self.home),
                                   transport=self.tr, sleep=lambda s: None)
        self.svc = QAgentService(self.home, provider_service=provider,
                                 retrieval=_fake_retrieval(),
                                 bge_probe=lambda: {"ready": True, "dimension": 1024,
                                                    "error": None})
        self.svc.preflight()
        self.server = build_server(self.svc, port=0)
        self.port = self.server.server_address[1]
        serve_forever_in_thread(self.server)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        super().tearDown()

    def _req(self, method, path, body=None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}",
                                     data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_status_snapshot_shape(self):
        status, data = self._req("GET", "/api/v2/status")
        self.assertEqual(status, 200)
        for key in ("api_version", "readiness", "state_version", "provider",
                    "pipeline", "bge", "fallback", "allowed_actions", "request_id"):
            self.assertIn(key, data)
        self.assertFalse(data["provider"]["configured"])
        self.assertNotIn("key", json.dumps(data))  # no secret material anywhere

    def test_provider_config_put_then_status_configured(self):
        status, data = self._req("PUT", "/api/v2/provider/config", {
            "base_url": "https://api.example.com/v1", "model": "glm-5.2",
            "key": "sk-contract-test-1234"})
        self.assertEqual(status, 200)
        self.assertTrue(data["provider"]["saved"])
        self.assertNotIn("sk-contract-test-1234", json.dumps(data))
        status, data = self._req("GET", "/api/v2/provider/config")
        self.assertTrue(data["provider"]["configured"])
        self.assertEqual(data["provider"]["secret"]["fingerprint"][:3], "...")

    def test_error_envelope_shape_and_query_degraded(self):
        # provider unconfigured -> evidence + generation_unavailable (spec 8.1 row 2)
        status, data = self._req("POST", "/api/v2/query", {"question": "hi"})
        self.assertEqual(status, 200)
        self.assertEqual(data["result"], "generation_unavailable")
        self.assertTrue(data["evidence"])
        self.assertIsNone(data["answer"])
        # error envelope shape via a validation failure (empty question)
        status, err = self._req("POST", "/api/v2/query", {"question": ""})
        self.assertEqual(status, 422)
        self.assertFalse(err["ok"])
        self.assertEqual(err["error"]["code"], "VALIDATION_FAILED")
        for key in ("code", "message", "retryable", "details"):
            self.assertIn(key, err["error"])

    def test_guarded_noop_dry_run_execute_cycle(self):
        status, dr = self._req("POST", "/api/v2/actions/dry-run", {"action": "noop"})
        self.assertEqual(status, 200)
        status, ex = self._req("POST", "/api/v2/actions/execute", {
            "action": "noop", "plan": dr["plan"],
            "confirmation_token": dr["confirmation_token"]})
        self.assertEqual(status, 200)
        self.assertEqual(ex["executed"], "noop")
        status, ex2 = self._req("POST", "/api/v2/actions/execute", {
            "action": "noop", "plan": dr["plan"],
            "confirmation_token": dr["confirmation_token"]})
        self.assertEqual(status, 409)               # single-use token

    def test_jobs_endpoints(self):
        job = self.svc.jobs.submit(kind="distill", idempotency_key="api-k1",
                                   input_ids=[1], input_hash="h")
        status, data = self._req("GET", "/api/v2/jobs")
        self.assertEqual(status, 200)
        self.assertTrue(any(j["id"] == job["id"] for j in data["jobs"]))
        status, one = self._req("GET", f"/api/v2/jobs/{job['id']}")
        self.assertEqual(one["job"]["status"], "queued")
        status, cancel = self._req("POST", f"/api/v2/jobs/{job['id']}/cancel", {
            "idempotency_key": "cancel-1",
            "expected_state_version": one["job"]["state_version"]})
        self.assertEqual(status, 200)
        self.assertEqual(cancel["job"]["status"], "cancelled")


if __name__ == "__main__":
    unittest.main()
