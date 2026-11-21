"""S24: q_agent byte check (D2-10) — NUL/C0 batches rejected whole-batch.

Plan v8 Sprint 24. Finding: ``q_agent/pipeline.py`` INSERT OR IGNORE +
whitespace-only ``_norm`` is a byte-blind writer path; the pipeline
validates shape, not bytes. Fix: a byte check in ``validate_output`` with
the SHARED constant (``CONTROL_CHARS`` from ``bin/clm_text_integrity.py``),
over the PARSED point fields (subject/point/``evidence_snippet``/subtopic/
tags) — NOT ``raw_text``: a ``raw_text`` check misses ``\\u0000`` escapes
(the X6 trap in miniature; ``json.loads`` decodes the escape into a real
NUL, so only the parsed-field check catches it). Whole-batch reject on
failure, in the existing quarantine-reason shape. Reason format (decided):
``<code>:<field>`` with the pinned keys (``nul_byte_present:subject``,
``control_char_present:tags``, ``nul_byte_present:evidence_snippet``).
The reject path writes nothing; clean batches commit via ``commit_staged``.

GATES (settled before landing, evidence in the sprint record):
- U-D2-9/Q12 (import path): a PLAIN ``from clm_text_integrity import ...``
  FAILS standalone (``find_spec`` is None with cwd=repo-root, bin/ off
  sys.path — probed); the guarded import (``__file__``-derived bin dir,
  idempotent insert, following the fallback.py/watcher/purge guard
  pattern family) resolves in both contexts. No cycle is possible:
  ``clm_text_integrity`` is a stdlib-only leaf (imports read). The DEC-A11
  recorded-duplicate fallback is NOT needed; the single definition stands
  and the S1 tripwire passes unchanged (no assignment line added).
- U-D2-10/Q11 (stage order): ``validate_output`` :406 -> ``commit_staged``
  :419 in ``run_batch``, single caller each (grep-proven);
  ``LivePathGuard`` is construction-time (:83-88, check :122-125), not a
  pipeline stage. Untouched.
- U-C1/DEC-C44 (reason consumers): SOLE caller ``run_batch`` carries the
  reason opaquely (job ``attempt_note`` JSON, [:150], + the returned
  ``reason`` key); ``terminal_reason`` is the CONSTANT
  ``"invalid_model_output"``; ZERO production readers parse reason content
  (reason-literal sweep: only writers). The new ``<code>:<field>`` format
  breaks none.

DECISIONS (D-S24-1..D-S24-5, in the sprint record): D-S24-1 guarded
module-level import (above); D-S24-2 check placed immediately after the
field-extraction try/except, before grounding/length checks, so a byte
failure surfaces the byte reason (a NUL snippet would otherwise fail
grounding with a misleading reason); D-S24-3 field order = plan order,
NUL distinguished from other controls per field (mirroring
``validate_text_integrity`` :113-116), tags checked per element with token
``tags``; D-S24-4 one helper ``_byte_reason`` holding both predicates;
D-S24-5 reason = BARE ``<code>:<field>`` exactly as decided (no
``points[i]`` prefix, although siblings carry one).

Scope notes: the model transport is stubbed via the phase-3 harness
(``FakeTransport`` + ``ProviderService``); everything else in the
full-pipeline test is real (``run_batch``, ``validate_output``,
``commit_staged``, ``JobStore``, ``StagingStore``) on a scratch clone DB.
``test_qagent_no_partial_write`` IS the plan's real-test line (full
pipeline run, NUL batch -> quarantine reason + zero rows).
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "bin"):
    sys.path.insert(0, str(_path))

from q_agent.pipeline import DistillPipeline  # noqa: E402

TURN_TEXT = "Use start_orchestrator.bat and verify the new PID after restart."
TURNS = [{"id": 1, "user_prompt": "how to restart safely",
          "assistant_response": TURN_TEXT}]
SNIPPET = "verify the new PID"


def _payload(point: dict[str, Any]) -> str:
    return json.dumps({"points": [point]}, ensure_ascii=False)


def _point(**overrides: Any) -> dict[str, Any]:
    point = {"raw_turn_id": 1, "subject": "restart", "subtopic": "ops",
             "point": "Restart via the sanctioned batch file.",
             "evidence_snippet": SNIPPET, "confidence": 0.8, "tags": ["auto"]}
    point.update(overrides)
    return point


def _verdict(raw_text: str) -> dict[str, Any]:
    return DistillPipeline.validate_output(raw_text, TURNS)


def test_qagent_rejects_nul_batch_whole() -> None:
    # (a) The escape trap: json.dumps emits \u0000 (6 chars, no literal NUL
    # in raw_text); only the parsed-field check catches it.
    raw = _payload(_point(subject="bad\x00subject"))
    assert "\\u0000" in raw
    assert "\x00" not in raw
    verdict = _verdict(raw)
    assert verdict == {"ok": False, "reason": "nul_byte_present:subject"}

    # One field at a time, both codes, all five pinned keys.
    cases = [
        (_point(point="bad\x00point"), "nul_byte_present:point"),
        (_point(evidence_snippet="bad\x00snippet"), "nul_byte_present:evidence_snippet"),
        (_point(subtopic="bad\x00sub"), "nul_byte_present:subtopic"),
        (_point(tags=["auto", "bad\x00tag"]), "nul_byte_present:tags"),
        (_point(point="bad\x1bpoint"), "control_char_present:point"),
        (_point(tags=["bad\x07tag"]), "control_char_present:tags"),
        (_point(subject="bad\x7fsubject"), "control_char_present:subject"),
        (_point(evidence_snippet="bad\x1bsnippet"), "control_char_present:evidence_snippet"),
        (_point(subtopic="bad\x0bsub"), "control_char_present:subtopic"),
    ]
    for point, reason in cases:
        assert _verdict(_payload(point)) == {"ok": False, "reason": reason}

    # Whole batch: one clean point + one NUL point -> NO points returned.
    mixed = json.dumps({"points": [_point(), _point(subject="bad\x00x")]},
                       ensure_ascii=False)
    verdict = _verdict(mixed)
    assert verdict == {"ok": False, "reason": "nul_byte_present:subject"}
    assert "points" not in verdict

    # First failing FIELD wins (plan order), whatever the code mix.
    both = _point(subject="bad\x1bsubject", point="bad\x00point")
    assert _verdict(_payload(both))["reason"] == "control_char_present:subject"
    # Within one field, NUL wins over other controls.
    same = _point(point="bad\x1b\x00point")
    assert _verdict(_payload(same))["reason"] == "nul_byte_present:point"
    # Placement (D-S24-2): a NUL subject AND an ungrounded snippet -> the
    # BYTE reason wins, not the misleading grounding reason.
    ungrounded = _point(subject="bad\x00subject",
                        evidence_snippet="words nowhere in the turn")
    assert _verdict(_payload(ungrounded))["reason"] == "nul_byte_present:subject"


def test_qagent_accepts_clean_batch() -> None:
    clean = json.dumps({"points": [
        _point(),
        _point(subject="verify", point="Verify the new PID after restart.",
               evidence_snippet=SNIPPET, tags=["check", "pid"]),
    ]}, ensure_ascii=False)
    verdict = _verdict(clean)
    assert verdict["ok"] is True
    points = verdict["points"]
    assert len(points) == 2
    assert points[0]["subject"] == "restart"
    assert points[0]["evidence_snippet"] == SNIPPET
    assert points[1]["tags"] == ["check", "pid"]

    # Tab / LF / CR are NOT in CONTROL_CHARS: accepted, in every field.
    tabs = _point(subject="a\tb", point="line1\nline2 ok",
                  subtopic="a\rb", evidence_snippet=SNIPPET)
    assert _verdict(_payload(tabs))["ok"] is True
    # A snippet with a newline still grounds (_norm collapses whitespace).
    nl_snippet = _point(evidence_snippet="verify the\nnew PID")
    assert _verdict(_payload(nl_snippet))["ok"] is True
    # Empty snippet skips grounding (pre-existing) and carries no bytes.
    assert _verdict(_payload(_point(evidence_snippet="")))["ok"] is True


# --- Full-pipeline harness (phase-3 shape, pytest style) -------------------
# MINI_SCHEMA + turn fixtures copied verbatim from
# q_agent/tests/test_phase3_pipeline.py (the proven harness for run_batch).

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

TURNS_P3 = [
    ("claude", "s1", "projA", "log1.jsonl", 1, 10,
     "làm sao restart orchestrator an toàn",
     "Muốn restart orchestrator an toàn thì dùng start_orchestrator.bat và verify PID mới."),
    ("codex", "s2", "projB", "log2.jsonl", 5, 20,
     "cấu hình BGE thế nào",
     "BGE-M3 chạy port 8089 với embedding dimension 1024, kiểm tra bằng probe thật."),
]


def _counts(db_path: Path) -> tuple[int, int, int]:
    conn = sqlite3.connect(db_path)
    try:
        points = conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0]
        chunks = conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0]
        fts = conn.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
        return int(points), int(chunks), int(fts)
    finally:
        conn.close()


@pytest.mark.skipif(os.name != "nt", reason="provider service uses DPAPI secret store")
def test_qagent_no_partial_write(tmp_path: Path) -> None:
    """Full run_batch on a scratch clone DB: NUL batch -> quarantine, 0 rows.

    This IS the plan's real-test line. The batch mixes one clean point
    (grounding, committable on its own) with one NUL-subject point: the
    whole batch quarantines and NOTHING lands anywhere (points, chunks,
    FTS, staging).
    """
    from q_agent.config import ConfigStore  # noqa: E402
    from q_agent.jobs import QUARANTINED, JobStore  # noqa: E402
    from q_agent.provider import ProviderService  # noqa: E402
    from q_agent.secret_store import SecretStore  # noqa: E402
    from q_agent.tests.test_phase1_core import (  # noqa: E402
        FakeTransport, chat_body, models_body)

    home = str(tmp_path)
    db_path = tmp_path / "clone" / "librarian_clone.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.executescript(MINI_SCHEMA)
    for w, s, pj, sp, l1, l2, up, ar in TURNS_P3:
        conn.execute(
            "INSERT INTO raw_turns (writer, session_id, project, source_path,"
            " source_line_start, source_line_end, user_prompt, assistant_response,"
            " content_hash, created_at) VALUES (?,?,?,?,?,?,?,?,?,datetime('now'))",
            (w, s, pj, sp, l1, l2, up, ar, "hash-%s" % s))
    conn.commit()
    conn.close()
    tr: Any = FakeTransport()
    tr.set("GET", "/models", 200, models_body(["glm-5.2"]))
    tr.set("POST", "/chat/completions", 200, chat_body("bootstrap"))
    provider: Any = ProviderService(ConfigStore(home), SecretStore(home),
                                    transport=tr, sleep=lambda s: None)
    provider.save_config_transactional(
        base_url="https://api.example.com/v1", model="glm-5.2",
        submitted_key="sk-p3-key")
    jobs: Any = JobStore(home)

    pipe = DistillPipeline(db_path=db_path, provider=provider, job_store=jobs)
    turns = pipe.select_eligible(5)
    assert len(turns) == 2
    clean_snippet = turns[0]["assistant_response"][:80]
    batch = {"points": [
        {"raw_turn_id": turns[0]["id"], "subject": "kien-truc",
         "subtopic": "van-hanh", "point": "Ghi nhớ: %s" % clean_snippet[:60],
         "evidence_snippet": clean_snippet, "confidence": 0.8, "tags": ["auto"]},
        {"raw_turn_id": turns[1]["id"], "subject": "bad\x00subject",
         "subtopic": "van-hanh", "point": "A clean point for turn two here.",
         "evidence_snippet": turns[1]["assistant_response"][:80],
         "confidence": 0.8, "tags": ["auto"]},
    ]}
    tr.set("POST", "/chat/completions", 200,
           chat_body(json.dumps(batch, ensure_ascii=False)))
    out = pipe.run_batch(batch_size=5)

    assert out["result"] == "quarantined"
    assert out["reason"] == "nul_byte_present:subject"
    assert jobs.get(out["job_id"])["status"] == QUARANTINED
    assert _counts(db_path) == (0, 0, 0)
    assert pipe.staging.staged_for(out["job_id"]) == []


def test_pipeline_imports_shared_constant() -> None:
    """The pipeline's CONTROL_CHARS IS the canonical object (U-D2-9/Q12).

    Guards the single definition: a future silent redefinition inside
    pipeline.py fails the identity assertion (and the S1 tripwire grep).
    """
    import re

    import clm_text_integrity as ti
    from q_agent import pipeline as pl

    assert pl.CONTROL_CHARS is ti.CONTROL_CHARS
    assert len(pl.CONTROL_CHARS) == 30
    assert "\x00" in pl.CONTROL_CHARS
    text = (ROOT / "q_agent" / "pipeline.py").read_text(encoding="utf-8")
    pattern = re.compile(r"^\s*CONTROL_CHARS\s*=")
    assert not [line for line in text.splitlines() if pattern.match(line)]


def test_benchmark_ten_batches() -> None:
    """10 batches (clean / NUL-bearing / mixed) via validate_output, <60s."""
    batches: list[tuple[str, bool]] = []
    for _ in range(4):
        batches.append((_payload(_point()), True))
    for _ in range(3):
        batches.append((_payload(_point(subject="bad\x00s")), False))
    for _ in range(3):
        batches.append((json.dumps(
            {"points": [_point(), _point(point="bad\x1bp")]},
            ensure_ascii=False), False))
    started = time.monotonic()
    for raw, expected_ok in batches:
        assert _verdict(raw)["ok"] is expected_ok
    elapsed = time.monotonic() - started
    assert elapsed < 60, "10-batch fixture took %.2fs" % elapsed
