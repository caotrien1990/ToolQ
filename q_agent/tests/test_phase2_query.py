# -*- coding: utf-8 -*-
"""Phase 2 tests — query path: evidence, citations, degraded modes, BGE queue.

WHY: pins the anti-fabrication contract of spec 8 —
- citations resolve ONLY into the retrieved evidence packet,
- invented markers reject the answer instead of inventing evidence,
- provider outage returns evidence + generation_unavailable (8.1 row 2),
- interactive embeddings outrank batch (7.4),
- wrong BGE dimension is refused (11).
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

from q_agent.answer import AnswerService                             # noqa: E402
from q_agent.config import ConfigStore                               # noqa: E402
from q_agent.embedding import BGEClient, PriorityEmbeddingQueue      # noqa: E402
from q_agent.errors import QAgentError                               # noqa: E402
from q_agent.provider import ProviderService                         # noqa: E402
from q_agent.retrieval import HTTPLegacyRetrieval, build_evidence    # noqa: E402
from q_agent.secret_store import SecretStore                         # noqa: E402
from q_agent.tests.test_phase1_core import (FakeTransport,           # noqa: E402
                                            chat_body, models_body)


def legacy_hits(n=3):
    return {"ok": True, "result": "hit", "hits": [
        {"id": 100 + i, "raw_turn_id": 900 + i, "subject": f"subj{i}",
         "snippet": f"evidence text number {i} " * 5, "source_ref": f"file{i}:1",
         "score": 0.9 - i * 0.1}
        for i in range(n)]}


class FakeRetrievalTransport:
    """(url, payload, timeout) -> scripted legacy /query response."""

    def __init__(self, response=None, exc=None):
        self.response = response if response is not None else legacy_hits()
        self.exc = exc
        self.calls = []

    def __call__(self, url, payload, timeout):
        self.calls.append((url, payload))
        if self.exc:
            raise self.exc
        return self.response


def make_provider(home, transport):
    return ProviderService(ConfigStore(home), SecretStore(home),
                           transport=transport, sleep=lambda s: None)


def configured_provider(home, answer_text="Dựa trên dữ liệu [1] và [2]."):
    tr = FakeTransport()
    tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
    tr.set("POST", "/chat/completions", 200, chat_body(answer_text))
    svc = make_provider(home, tr)
    svc.save_config_transactional(base_url="https://api.example.com/v1",
                                  model="glm-5.2", submitted_key="sk-p2-key-000")
    tr.set("POST", "/chat/completions", 200, chat_body(answer_text))
    return svc, tr


class TestEvidence(unittest.TestCase):
    def test_build_evidence_dedupe_budget_and_numbering(self):
        hits = [
            {"chunk_id": 1, "raw_turn_id": 11, "subject": "a", "snippet": "x" * 500,
             "source_ref": "f:1", "score": 0.9},
            {"chunk_id": 1, "raw_turn_id": 11, "subject": "a", "snippet": "dup",
             "source_ref": "f:1", "score": 0.8},
            {"chunk_id": 2, "raw_turn_id": 12, "subject": "b", "snippet": "y" * 500,
             "source_ref": "f:2", "score": 0.7},
            {"chunk_id": 3, "raw_turn_id": 13, "subject": "c", "snippet": "z" * 500,
             "source_ref": "f:3", "score": 0.6},
        ]
        packet = build_evidence(hits, max_items=8, budget_chars=1100)
        self.assertEqual([e["chunk_id"] for e in packet], [1, 2])   # dedupe + budget
        self.assertEqual([e["n"] for e in packet], [1, 2])          # 1-indexed


@unittest.skipUnless(os.name == "nt", "provider service uses DPAPI secret store")
class TestAnswerFlow(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_p2_")
        self.home = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()

    def _answer_service(self, provider, retr_transport=None):
        retrieval = HTTPLegacyRetrieval("http://127.0.0.1:1",  # never really used
                                        transport=retr_transport or FakeRetrievalTransport())
        return AnswerService(provider, retrieval)

    def test_valid_citations_resolve_to_evidence(self):
        provider, _tr = configured_provider(self.home)
        ans = self._answer_service(provider)
        out = ans.answer("câu hỏi test")
        self.assertEqual(out["result"], "answer")
        self.assertEqual(len(out["citations"]), 2)
        self.assertEqual(out["citations"][0]["chunk_id"], 100)      # best score = [1]
        self.assertEqual(out["citations"][0]["source_id"], 900)
        self.assertEqual(out["provider"], "ltnai")
        self.assertIn("retrieval", out)

    def test_invented_marker_rejected(self):
        provider, _tr = configured_provider(self.home, "Chắc chắn là vậy [9].")
        ans = self._answer_service(provider)
        with self.assertRaises(QAgentError) as ctx:
            ans.answer("câu hỏi test")
        self.assertEqual(ctx.exception.code, "VALIDATION_FAILED")

    def test_uncited_confident_answer_rejected(self):
        provider, _tr = configured_provider(self.home, "Câu trả lời rất tự tin không nguồn.")
        ans = self._answer_service(provider)
        with self.assertRaises(QAgentError) as ctx:
            ans.answer("câu hỏi test")
        self.assertEqual(ctx.exception.code, "VALIDATION_FAILED")

    def test_declared_no_answer_passes_without_citations(self):
        provider, _tr = configured_provider(
            self.home, "Context không đủ để trả lời câu hỏi này.")
        ans = self._answer_service(provider)
        out = ans.answer("câu hỏi test")
        self.assertEqual(out["result"], "no_answer_in_context")
        self.assertEqual(out["citations"], [])

    def test_provider_down_returns_evidence_plus_generation_unavailable(self):
        provider, tr = configured_provider(self.home)
        tr.set("POST", "/chat/completions", 503, {"error": "upstream down"})
        ans = self._answer_service(provider)
        out = ans.answer("câu hỏi test")
        self.assertEqual(out["result"], "generation_unavailable")
        self.assertTrue(len(out["evidence"]) >= 1)                  # spec 8.1 row 2
        self.assertIn("fallback", out)
        self.assertIsNone(out["answer"])                            # no fabrication

    def test_unconfigured_provider_still_serves_evidence(self):
        provider = make_provider(self.home, FakeTransport())        # no key saved
        ans = self._answer_service(provider)
        out = ans.answer("câu hỏi test")
        self.assertEqual(out["result"], "generation_unavailable")
        self.assertTrue(out["evidence"])

    def test_no_evidence_refuses_to_answer(self):
        provider, _tr = configured_provider(self.home)
        ans = self._answer_service(
            provider, FakeRetrievalTransport(response={"ok": True, "hits": []}))
        out = ans.answer("câu hỏi test")
        self.assertEqual(out["result"], "no_evidence")
        self.assertIsNone(out["answer"])

    def test_retrieval_down_is_structured_failure(self):
        provider, _tr = configured_provider(self.home)
        ans = self._answer_service(
            provider, FakeRetrievalTransport(exc=OSError("connection refused")))
        with self.assertRaises(QAgentError) as ctx:
            ans.answer("câu hỏi test")
        self.assertEqual(ctx.exception.http_status, 503)


class TestBGE(unittest.TestCase):
    def test_wrong_dimension_refused(self):
        client = BGEClient(transport=lambda url, p, t: {"embedding": [0.1] * 512})
        with self.assertRaises(QAgentError) as ctx:
            client.embed_one("x")
        self.assertEqual(ctx.exception.code, "BGE_UNAVAILABLE")
        probe = client.probe()
        self.assertFalse(probe["ready"])
        self.assertEqual(probe["dimension"], 512)

    def test_pooled_shape_accepted(self):
        client = BGEClient(transport=lambda url, p, t: [{"embedding": [[0.5] * 1024]}])
        self.assertEqual(len(client.embed_one("x")), 1024)

    def test_interactive_outranks_batch(self):
        release = threading.Event()
        order = []

        def transport(url, payload, timeout):
            text = payload["input"]
            if text == "blocker":
                release.wait(timeout=10)
            order.append(text)
            return {"embedding": [0.0] * 1024}

        q = PriorityEmbeddingQueue(BGEClient(transport=transport))
        f_block = q.submit("blocker", interactive=False)   # occupies the worker
        import time as _t
        _t.sleep(0.1)                                      # ensure blocker dequeued
        f_batch = q.submit("batch-2", interactive=False)
        f_query = q.submit("query-1", interactive=True)
        release.set()
        f_block.result(10); f_query.result(10); f_batch.result(10)
        self.assertEqual(order, ["blocker", "query-1", "batch-2"])
        q.stop()


if __name__ == "__main__":
    unittest.main()
