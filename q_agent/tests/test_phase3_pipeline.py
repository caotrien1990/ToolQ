# -*- coding: utf-8 -*-
"""Phase 3 tests — distill pipeline against a miniature clone DB.

WHY: pins the canonical-safety contract of spec 7/9 —
- provider output cannot reach canonical tables without validation+staging,
- retries and reruns never create duplicate points/chunks/orphans,
- ungrounded or malformed model output quarantines instead of committing,
- vector unavailability degrades to partial/index_pending, never data loss,
- the live librarian.db is refused without explicit approval.
"""
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from q_agent.config import ConfigStore                                # noqa: E402
from q_agent.errors import QAgentError                                # noqa: E402
from q_agent.jobs import JobStore                                     # noqa: E402
from q_agent.pipeline import DistillPipeline, LivePathGuard, StagingStore  # noqa: E402
from q_agent.provider import ProviderService                          # noqa: E402
from q_agent.secret_store import SecretStore                          # noqa: E402
from q_agent.tests.test_phase1_core import (FakeTransport,            # noqa: E402
                                            chat_body, models_body)

MINI_SCHEMA = """
CREATE TABLE raw_turns (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    writer TEXT NOT NULL, session_id TEXT NOT NULL, project TEXT,
    source_path TEXT NOT NULL, source_line_start INTEGER NOT NULL,
    source_line_end INTEGER NOT NULL, user_prompt TEXT NOT NULL,
    assistant_response TEXT NOT NULL, content_hash TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'captured', created_at TEXT NOT NULL,
    zone TEXT DEFAULT 'Z3');
CREATE TABLE distilled_points (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    raw_turn_id INTEGER NOT NULL, subject TEXT NOT NULL, subtopic TEXT,
    point TEXT NOT NULL, point_type TEXT NOT NULL DEFAULT 'candidate',
    confidence REAL NOT NULL DEFAULT 0.5, evidence_snippet TEXT,
    verify_status TEXT NOT NULL DEFAULT 'pending',
    rag_indexed INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
    tags TEXT NOT NULL DEFAULT '[]', deleted_at TEXT,
    FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id));
CREATE UNIQUE INDEX idx_distilled_points_unique ON distilled_points(raw_turn_id, point);
CREATE TABLE rag_chunks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    point_id INTEGER NOT NULL UNIQUE, raw_turn_id INTEGER NOT NULL,
    writer TEXT NOT NULL, session_id TEXT NOT NULL, project TEXT,
    subject TEXT NOT NULL, subtopic TEXT, chunk_text TEXT NOT NULL,
    tags_json TEXT NOT NULL, source_path TEXT NOT NULL,
    source_line_start INTEGER NOT NULL, source_line_end INTEGER NOT NULL,
    token_estimate INTEGER NOT NULL, created_at TEXT NOT NULL, deleted_at TEXT,
    FOREIGN KEY(point_id) REFERENCES distilled_points(id));
CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text, subject, subtopic, tags);
"""

TURNS = [
    ("claude", "s1", "projA", "log1.jsonl", 1, 10,
     "làm sao restart orchestrator an toàn",
     "Muốn restart orchestrator an toàn thì dùng start_orchestrator.bat và verify PID mới."),
    ("codex", "s2", "projB", "log2.jsonl", 5, 20,
     "cấu hình BGE thế nào",
     "BGE-M3 chạy port 8089 với embedding dimension 1024, kiểm tra bằng probe thật."),
]


def distill_json_for(turns):
    points = []
    for t in turns:
        snippet = t["assistant_response"][:80]
        points.append({"raw_turn_id": t["id"], "subject": "kien-truc",
                       "subtopic": "van-hanh", "point": f"Ghi nhớ: {snippet[:60]}",
                       "evidence_snippet": snippet, "confidence": 0.8,
                       "tags": ["auto"]})
    return json.dumps({"points": points}, ensure_ascii=False)


@unittest.skipUnless(os.name == "nt", "provider service uses DPAPI secret store")
class PipelineCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="qagent_p3_")
        self.home = self._tmp.name
        self.db_path = Path(self.home) / "clone" / "librarian_clone.db"
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.db_path)
        conn.executescript(MINI_SCHEMA)
        for w, s, pj, sp, l1, l2, up, ar in TURNS:
            conn.execute(
                "INSERT INTO raw_turns (writer, session_id, project, source_path,"
                " source_line_start, source_line_end, user_prompt, assistant_response,"
                " content_hash, created_at) VALUES (?,?,?,?,?,?,?,?,?,datetime('now'))",
                (w, s, pj, sp, l1, l2, up, ar, f"hash-{s}"))
        conn.commit()
        conn.close()
        self.tr = FakeTransport()
        self.tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
        self.tr.set("POST", "/chat/completions", 200, chat_body("bootstrap"))
        self.provider = ProviderService(ConfigStore(self.home), SecretStore(self.home),
                                        transport=self.tr, sleep=lambda s: None)
        self.provider.save_config_transactional(
            base_url="https://api.example.com/v1", model="glm-5.2",
            submitted_key="sk-p3-key")
        self.jobs = JobStore(self.home)

    def tearDown(self):
        self._tmp.cleanup()

    def _pipeline(self, **kw):
        return DistillPipeline(db_path=self.db_path, provider=self.provider,
                               job_store=self.jobs, **kw)

    def _set_distill_response(self, text=None):
        if text is None:
            pipe = self._pipeline()
            turns = pipe.select_eligible(5)
            text = distill_json_for(turns)
        self.tr.set("POST", "/chat/completions", 200, chat_body(text))
        return text

    def _counts(self):
        conn = sqlite3.connect(self.db_path)
        try:
            points = conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
            chunks = conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0]
            fts = conn.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
            return points, chunks, fts
        finally:
            conn.close()

    # ------------------------------------------------------------------
    def test_live_path_guard(self):
        live = Path(self.home) / "librarian.db"
        sqlite3.connect(live).close()
        with self.assertRaises(LivePathGuard):
            DistillPipeline(db_path=live, provider=self.provider, job_store=self.jobs)
        DistillPipeline(db_path=live, provider=self.provider, job_store=self.jobs,
                        allow_live=True)  # explicit approval constructs fine

    def test_full_batch_completes_with_vectors(self):
        self._set_distill_response()
        pipe = self._pipeline(vector_indexer=lambda conn, n: {"indexed": n})
        out = pipe.run_batch(batch_size=5)
        self.assertEqual(out["result"], "completed", out)
        self.assertTrue(out["lineage"]["ok"])
        points, chunks, fts = self._counts()
        self.assertEqual(points, 2)
        self.assertEqual(chunks, 2)
        self.assertEqual(fts, 2)
        job = self.jobs.get(out["job_id"])
        self.assertEqual(job["status"], "completed")
        self.assertTrue(job["canonical_ids"])
        # second run: nothing eligible anymore
        out2 = pipe.run_batch(batch_size=5)
        self.assertEqual(out2["result"], "idle")

    def test_commit_rerun_creates_no_duplicates(self):
        self._set_distill_response()
        pipe = self._pipeline(vector_indexer=lambda conn, n: {"indexed": n})
        turns = pipe.select_eligible(5)
        verdict = pipe.validate_output(distill_json_for(turns), turns)
        commit1 = pipe.commit_staged("job-x", verdict["points"], turns)
        commit2 = pipe.commit_staged("job-x", verdict["points"], turns)  # retry replay
        self.assertEqual(len(commit1["point_ids"]), 2)
        self.assertEqual(len(commit2["point_ids"]), 0)   # INSERT OR IGNORE dedupe
        lineage = pipe.verify_lineage(turns, commit2)
        self.assertTrue(lineage["ok"])
        self.assertEqual(lineage["duplicate_points"], 0)
        self.assertEqual(self._counts()[0], 2)

    def test_invalid_json_quarantined(self):
        self._set_distill_response("not json at all {")
        pipe = self._pipeline()
        out = pipe.run_batch(batch_size=5)
        self.assertEqual(out["result"], "quarantined")
        self.assertEqual(self.jobs.get(out["job_id"])["status"], "quarantined")
        self.assertEqual(self._counts()[0], 0)           # nothing committed

    def test_ungrounded_turn_id_quarantined(self):
        self._set_distill_response(json.dumps({"points": [{
            "raw_turn_id": 999, "subject": "s", "point": "một điểm dài hợp lệ",
            "evidence_snippet": "", "confidence": 0.5, "tags": []}]}))
        out = self._pipeline().run_batch(batch_size=5)
        self.assertEqual(out["result"], "quarantined")
        self.assertIn("ungrounded", out["reason"])

    def test_fabricated_evidence_quarantined(self):
        pipe = self._pipeline()
        turns = pipe.select_eligible(5)
        self._set_distill_response(json.dumps({"points": [{
            "raw_turn_id": turns[0]["id"], "subject": "s",
            "point": "một điểm dài hợp lệ nữa",
            "evidence_snippet": "câu này không hề có trong raw turn",
            "confidence": 0.5, "tags": []}]}, ensure_ascii=False))
        out = pipe.run_batch(batch_size=5)
        self.assertEqual(out["result"], "quarantined")
        self.assertIn("evidence_snippet", out["reason"])

    def test_provider_outage_retry_wait_then_failed(self):
        self.tr.set("POST", "/chat/completions", 503, {"error": "down"})
        pipe = self._pipeline()
        results = [pipe.run_batch(batch_size=5) for _ in range(3)]
        self.assertEqual(results[0]["result"], "provider_error")
        self.assertEqual(results[0]["job_status"], "retry_wait")
        self.assertEqual(results[-1]["job_status"], "failed")
        self.assertEqual(self._counts()[0], 0)

    def test_no_vector_indexer_goes_index_pending(self):
        self._set_distill_response()
        out = self._pipeline(vector_indexer=None).run_batch(batch_size=5)
        self.assertEqual(out["result"], "partial/index_pending")
        job = self.jobs.get(out["job_id"])
        self.assertEqual(job["status"], "partial/index_pending")
        self.assertEqual(self._counts()[0], 2)           # commit stands (spec 7.3)


if __name__ == "__main__":
    unittest.main()
