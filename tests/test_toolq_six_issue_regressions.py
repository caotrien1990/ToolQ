from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for path in (ROOT / "bin", ROOT / "qsleep" / "bin", ROOT / "qsleep" / "controller"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import clm_librarian_distill as distill
import clm_qnight_resident as resident
import clm_qnight_runner as qnight
import kick_safety


def _distill_fixture():
    conn = sqlite3.connect(":memory:")
    distill.init_db(conn)
    cur = conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,user_prompt,"
        "assistant_response,content_hash,status,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
        ("codex", "s1", "p", "memory", "prompt", "answer", "hash-1", "captured", distill.utc_now()),
    )
    turn = distill.RawTurn(
        id=int(cur.lastrowid or 0), writer="codex", session_id="s1", project="p",
        source_path="memory", source_line_start=1, source_line_end=1,
        assistant_timestamp=distill.utc_now(), user_prompt="prompt",
        assistant_response="answer", source_type="capture",
    )
    point = distill.Point(
        subject="subject", subtopic="subtopic", point="atomic lifecycle point",
        confidence=1.0, evidence_snippet="answer", tags=["audit"], token_estimate=8,
    )
    args = argparse.Namespace(
        limit=10, include_distilled=False, dry_run=False, max_points_per_turn=5
    )
    return conn, turn, point, args


def test_distill_keeps_raw_captured_when_chunk_index_fails(monkeypatch):
    conn, turn, point, args = _distill_fixture()
    monkeypatch.setattr(distill, "load_raw_turns", lambda *_: [turn])
    monkeypatch.setattr(distill, "distill_turn", lambda *_: [point])
    monkeypatch.setattr(distill, "index_chunk", lambda *_: False)

    stats = distill.distill(conn, args)

    assert conn.execute("SELECT status FROM raw_turns WHERE id=?", (turn.id,)).fetchone()[0] == "captured"
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0] == 0
    assert stats["retryable_turns"] == 1
    assert stats["points_created"] == stats["chunks_indexed"] == 0
    conn.close()


def test_distill_commits_raw_point_chunk_as_one_turn(monkeypatch):
    conn, turn, point, args = _distill_fixture()
    insert = distill.insert_point
    def insert_verified(conn, turn, point):
        point_id = insert(conn, turn, point)
        conn.execute("UPDATE distilled_points SET verify_status='ok' WHERE id=?", (point_id,))
        return point_id
    monkeypatch.setattr(distill, "insert_point", insert_verified)
    monkeypatch.setattr(distill, "load_raw_turns", lambda *_: [turn])
    monkeypatch.setattr(distill, "distill_turn", lambda *_: [point])

    stats = distill.distill(conn, args)

    assert conn.execute("SELECT status FROM raw_turns WHERE id=?", (turn.id,)).fetchone()[0] == "distilled"
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0] == 1
    assert stats["points_created"] == stats["chunks_indexed"] == 1
    conn.close()


def test_child_output_is_bounded_and_detached_pipe_flag_is_absent():
    cmd = [
        sys.executable,
        "-c",
        "import sys;sys.stdout.write('O'*100000);sys.stderr.write('E'*50000)",
    ]
    rc, out, err, reason = qnight._run_capture_tree(cmd, timeout=30)
    assert (rc, reason) == (0, None)
    assert len(out.encode()) <= qnight._CAPTURE_STDOUT_LIMIT
    assert len(err.encode()) <= qnight._CAPTURE_STDERR_LIMIT
    if os.name == "nt":
        assert qnight._hidden_process_flags() & getattr(subprocess, "DETACHED_PROCESS", 0) == 0


def test_resident_propagates_runner_failure_and_skips_post_dedup(monkeypatch):
    # cycle() logs through the module-global _log, which appends to
    # HOME/qsleep/ledger/qnight_resident.log (the LIVE ledger). Neutralize it.
    monkeypatch.setattr(resident, "_log", lambda message: None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    # cycle() also pauses on mode_manager.job_running(); pin it False so this
    # test exercises the failure-propagation path, not a live job pause.
    if resident.mm is not None:
        monkeypatch.setattr(resident.mm, "job_running", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 1)
    monkeypatch.setattr(resident, "has_work", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "run_qnight_low", lambda **_: False)
    monkeypatch.setattr(
        resident, "_run_post_dedup",
        lambda: pytest.fail("post-dedup must not run after a failed pass"),
    )
    assert resident.cycle() == "failed"


def test_local_model_route_persists_exact_fingerprint_and_thinking(monkeypatch, tmp_path):
    model = "Qwen3.6-35B-A3B-MXFP4_MOE.gguf"
    provenance = {
        "model": model,
        "provider_id": "local-llamacpp",
        "endpoint": "http://127.0.0.1:8088/v1",
        "model_fingerprint": {
            "served_model": model,
            "n_params": 34660610688,
            "size_bytes": 21695154688,
            "sha256": "proof",
        },
    }
    monkeypatch.setattr(qnight, "LEDGER", tmp_path)
    monkeypatch.setattr(qnight, "_resolve_local_model_provenance", lambda: dict(provenance))
    (tmp_path / "qnight_backend.json").write_text('{"backend":"local","model":""}', encoding="utf-8")
    (tmp_path / "qsleep_backend.json").write_text('{"backend":"local","model":""}', encoding="utf-8")

    qn = qnight._read_pipeline_config("qnight", persist_migration=True)
    qs = qnight._read_pipeline_config("qsleep", persist_migration=True)
    env, backend, resolved = qnight._resolve_distill_env({})

    assert backend == "local"
    assert resolved == qn["model"] == qs["model"] == model
    assert qn["thinking"] == {"mode": "off", "distill": False, "audit": False}
    assert qs["thinking"] == {"mode": "audit_only", "distill": False, "audit": True}
    assert json.loads(env["QSLEEP_MODEL_PROVENANCE"])["qsleep"]["model_fingerprint"]["sha256"] == "proof"
    for name in ("qnight_backend.json", "qsleep_backend.json"):
        persisted = json.loads((tmp_path / name).read_text(encoding="utf-8"))
        assert persisted["model"] == model
        assert persisted["provider_id"] == "local-llamacpp"
        assert persisted["model_fingerprint"]["sha256"] == "proof"

    monkeypatch.setenv("QSLEEP_MODEL_PROVENANCE", env["QSLEEP_MODEL_PROVENANCE"])
    kick_safety.set_running(str(tmp_path), "run-1")
    assert json.loads((tmp_path / "qsleep_state.json").read_text())["model_provenance"]["qsleep"]["model"] == model
    kick_safety.clear_running(str(tmp_path), "run-1", "test")
    assert json.loads((tmp_path / "qsleep_state.json").read_text())["model_provenance"]["qnight"]["model"] == model
