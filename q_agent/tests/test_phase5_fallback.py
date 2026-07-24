# -*- coding: utf-8 -*-
"""Phase 5 tests — manual Qwen fallback controller.

WHY: pins spec 12 —
- enable NEVER happens without explicit confirmation,
- a listening port is not readiness: a real generation probe gates `ready`,
- failed enable returns to off (no half-owned Qwen),
- disable drains active local requests before stopping,
- local answers carry provider=local-fallback and STILL pass citation
  validation; cloud-down + fallback-off keeps the honest degraded response.
"""
import json
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from q_agent.answer import AnswerService                              # noqa: E402
from q_agent.errors import QAgentError                                # noqa: E402
from q_agent.fallback import (FallbackController, STATE_OFF,          # noqa: E402
                              STATE_READY)
from q_agent.provider import ProviderService                          # noqa: E402
from q_agent.config import ConfigStore                                # noqa: E402
from q_agent.secret_store import SecretStore                          # noqa: E402
from q_agent.retrieval import HTTPLegacyRetrieval                     # noqa: E402
from q_agent.tests.test_phase1_core import (FakeTransport,            # noqa: E402
                                            chat_body, models_body)
from q_agent.tests.test_phase2_query import FakeRetrievalTransport    # noqa: E402


class QwenTransport:
    """Scripted local-Qwen endpoint: healthy or dead."""

    def __init__(self, alive=True, text="pong [1]"):
        self.alive = alive
        self.text = text
        self.calls = 0

    def __call__(self, method, url, headers, body, timeout):
        self.calls += 1
        if not self.alive:
            raise OSError("connection refused")
        return 200, {}, json.dumps(
            {"choices": [{"message": {"content": self.text}}]}).encode("utf-8")


def make_controller(root, qwen_transport, start_calls=None, stop_calls=None):
    start_calls = start_calls if start_calls is not None else []
    stop_calls = stop_calls if stop_calls is not None else []
    ctl = FallbackController(
        root,
        start_fn=lambda: start_calls.append(1),
        stop_fn=lambda: stop_calls.append(1),
        probe_transport=qwen_transport,
        sleep=lambda s: None,
        probe_attempts=2)
    return ctl, start_calls, stop_calls


class FallbackCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_p5_")
        self.root = Path(self._tmp.name)
        (self.root / "qsleep" / "ledger").mkdir(parents=True)

    def tearDown(self):
        self._tmp.cleanup()

    def test_enable_requires_confirmation(self):
        ctl, starts, _stops = make_controller(self.root, QwenTransport())
        with self.assertRaises(QAgentError):
            ctl.enable(confirm=False)
        self.assertEqual(starts, [])
        self.assertEqual(ctl.status()["state"], STATE_OFF)

    def test_enable_probe_gated_and_state_persisted(self):
        ctl, starts, _stops = make_controller(self.root, QwenTransport(alive=True))
        state = ctl.enable(confirm=True)
        self.assertEqual(state["state"], STATE_READY)
        self.assertEqual(len(starts), 1)
        on_disk = json.loads((self.root / "qsleep" / "ledger" /
                              "fallback_state.json").read_text(encoding="utf-8"))
        self.assertEqual(on_disk["state"], STATE_READY)      # QNight can see it
        self.assertIn("resident distill", on_disk["note"])   # query-only default

    def test_enable_fails_back_to_off_when_probe_fails(self):
        ctl, starts, _stops = make_controller(self.root, QwenTransport(alive=False))
        with self.assertRaises(QAgentError):
            ctl.enable(confirm=True)
        self.assertEqual(len(starts), 1)
        self.assertEqual(ctl.status()["state"], STATE_OFF)   # no half-owned Qwen

    def test_disable_drains_active_requests_then_stops(self):
        qwen = QwenTransport(text="pong [1]")
        ctl, _starts, stops = make_controller(self.root, qwen)
        ctl.enable(confirm=True)
        ctl._active_local = 1          # simulate one in-flight local generation
        drained = []
        orig_sleep = ctl._sleep

        def draining_sleep(sec):
            drained.append(sec)
            ctl._active_local = 0      # request completes during drain window
            orig_sleep(sec)

        ctl._sleep = draining_sleep
        state = ctl.disable(drain_timeout_sec=10)
        self.assertEqual(state["state"], STATE_OFF)
        self.assertEqual(len(stops), 1)
        self.assertTrue(drained)                              # waited at least once

    def test_local_generate_requires_ready(self):
        ctl, _s, _t = make_controller(self.root, QwenTransport())
        with self.assertRaises(QAgentError):
            ctl.local_generate([{"role": "user", "content": "hi"}])


@unittest.skipUnless(os.name == "nt", "provider service uses DPAPI secret store")
class FallbackAnswerIntegration(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_p5i_")
        self.root = Path(self._tmp.name)
        (self.root / "qsleep" / "ledger").mkdir(parents=True)
        self.home = str(self.root / "q_agent")
        tr = FakeTransport()
        tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        tr.set("POST", "/chat/completions", 200, chat_body("cloud [1]"))
        self.provider = ProviderService(ConfigStore(self.home), SecretStore(self.home),
                                        transport=tr, sleep=lambda s: None)
        self.provider.save_config_transactional(
            base_url="https://api.example.com/v1", model="glm-5.2",
            submitted_key="sk-p5-key")
        tr.set("POST", "/chat/completions", 503, {"error": "cloud down"})  # kill cloud
        self.retrieval = HTTPLegacyRetrieval("http://127.0.0.1:1",
                                             transport=FakeRetrievalTransport())

    def tearDown(self):
        self._tmp.cleanup()

    def test_cloud_down_fallback_ready_serves_local_labeled_answer(self):
        ctl, _s, _t = make_controller(self.root, QwenTransport(text="Trả lời local [1]."))
        ctl.enable(confirm=True)
        ans = AnswerService(self.provider, self.retrieval, fallback=ctl)
        out = ans.answer("câu hỏi test")
        self.assertEqual(out["result"], "answer")
        self.assertEqual(out["provider"], "local-fallback")   # labeled (spec 12)
        self.assertEqual(out["model"], "qwen-local")
        self.assertTrue(out["citations"])                     # validation still on

    def test_cloud_down_fallback_local_uncited_still_rejected(self):
        ctl, _s, _t = make_controller(
            self.root, QwenTransport(text="Trả lời local rất tự tin không nguồn."))
        ctl.enable(confirm=True)
        ans = AnswerService(self.provider, self.retrieval, fallback=ctl)
        with self.assertRaises(QAgentError) as ctx:
            ans.answer("câu hỏi test")
        self.assertEqual(ctx.exception.code, "VALIDATION_FAILED")

    def test_cloud_down_fallback_off_keeps_degraded_response(self):
        ctl, _s, _t = make_controller(self.root, QwenTransport())
        ans = AnswerService(self.provider, self.retrieval, fallback=ctl)
        out = ans.answer("câu hỏi test")
        self.assertEqual(out["result"], "generation_unavailable")
        self.assertTrue(out["fallback"]["available"])
        self.assertEqual(out["fallback"]["state"], "off")     # offer, never auto-start


if __name__ == "__main__":
    unittest.main()
