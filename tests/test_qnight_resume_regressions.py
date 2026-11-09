"""Regression tests for resumable bounded QNight passes.

A phase backlog is intentionally processed in bounded sweeps. The resident must
schedule the next sweep from durable partial state even when no new raw or
metadata work arrives, and a resumed run must not inherit an old failure label.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
QSLEEP = ROOT / "qsleep"
BIN = QSLEEP / "bin"
sys.path.insert(0, str(BIN))
sys.path.insert(0, str(QSLEEP))


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


runner = _load("clm_qnight_runner", BIN / "clm_qnight_runner.py")
resident = _load("test_qnight_resume_resident", BIN / "clm_qnight_resident.py")


@pytest.fixture(autouse=True)
def isolate_resident_accounting(monkeypatch, tmp_path):
    monkeypatch.setattr(resident, "HOME", tmp_path)
    monkeypatch.setattr(resident, "LED", tmp_path / "qsleep/ledger")
    monkeypatch.setattr(resident, "STATE", resident.LED / "qnight_state.json")
    monkeypatch.setattr(resident, "SESSION_PAUSE", resident.LED / "session_pause.json")


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ({"status": "partial", "incomplete": True, "stopped_before": "p4_purge"}, True),
        ({"status": "partial", "incomplete": False}, False),
        ({"status": "partial", "incomplete": True, "paused": True}, False),
        ({"status": "failed", "incomplete": True, "failed": True}, False),
        ({"status": "running", "incomplete": True}, False),
    ],
)
def test_resume_pending_requires_unpaused_partial_backlog(monkeypatch, tmp_path, state, expected):
    state_path = tmp_path / "qnight_state.json"
    state_path.write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(resident, "STATE", state_path)

    assert resident.resume_pending() is expected


def test_cycle_resumes_partial_without_new_ingest(monkeypatch):
    calls = []
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 0)
    monkeypatch.setattr(resident, "has_work", lambda: False)
    monkeypatch.setattr(resident, "resume_pending", lambda: True)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "_log", lambda message: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: True)
    monkeypatch.setattr(
        resident,
        "run_qnight_low",
        lambda with_qsleep=False, p5_only=False: calls.append((with_qsleep, p5_only)) or True,
    )

    assert resident.cycle() == "ran"
    assert calls == [(True, False)]


def test_new_run_clears_stale_failure_telemetry(monkeypatch, tmp_path):
    state_path = tmp_path / "qnight_state.json"
    state_path.write_text(
        json.dumps({
            "run_id": "qnight-old",
            "status": "partial",
            "last_failed": "p3_rerank",
            "failed_phases": ["p3_rerank"],
            "phase_error": "old failure",
            "partial": True,
            "incomplete": True,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(runner, "STATE", state_path)
    monkeypatch.setattr(runner, "_RUN_ID", None)
    monkeypatch.setattr(runner, "_read_pipeline_config", lambda *args, **kwargs: {}, raising=False)

    runner._state({"running": True, "current": "start", "done": [], "results": {}})
    state = json.loads(state_path.read_text(encoding="utf-8"))

    assert state["status"] == "running"
    assert state["phase"] == "start"
    assert "last_failed" not in state
    assert "failed_phases" not in state
    assert "phase_error" not in state
    assert "partial" not in state
def test_cycle_polls_p5_when_coverage_gap(monkeypatch):
    calls = []
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 0)
    monkeypatch.setattr(resident, "has_work", lambda: False)
    monkeypatch.setattr(resident, "resume_pending", lambda: False)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: True)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "_log", lambda message: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: True)
    monkeypatch.setattr(
        resident,
        "run_qnight_low",
        lambda with_qsleep=False, p5_only=False: calls.append((with_qsleep, p5_only)) or True,
    )

    assert resident.cycle() == "ran_p5"
    assert calls == [(False, True)]


def test_cycle_does_not_second_write_when_embed_busy(monkeypatch):
    calls = []
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 0)
    monkeypatch.setattr(resident, "has_work", lambda: False)
    monkeypatch.setattr(resident, "resume_pending", lambda: False)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: True)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: True)
    monkeypatch.setattr(resident, "_log", lambda message: None)
    monkeypatch.setattr(resident, "run_qnight_low", lambda **_k: calls.append(1) or True)

    assert resident.cycle() == "paused(embed)"
    assert calls == []


def test_cycle_idle_when_coverage_met(monkeypatch):
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 0)
    monkeypatch.setattr(resident, "has_work", lambda: False)
    monkeypatch.setattr(resident, "resume_pending", lambda: False)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: False)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: False)
    monkeypatch.setattr(resident, "_log", lambda message: None)

    assert resident.cycle() == "idle"


def test_cycle_prefers_p5_over_has_work(monkeypatch):
    calls = []
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 0)
    monkeypatch.setattr(resident, "has_work", lambda: True)
    monkeypatch.setattr(resident, "resume_pending", lambda: False)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: True)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: False)
    monkeypatch.setattr(resident, "_log", lambda message: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: True)
    monkeypatch.setattr(
        resident,
        "run_qnight_low",
        lambda with_qsleep=False, p5_only=False: calls.append((with_qsleep, p5_only)) or True,
    )

    assert resident.cycle() == "ran_p5"
    assert calls == [(False, True)]


def test_cycle_distill_beats_p5(monkeypatch):
    calls = []
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: 3)
    monkeypatch.setattr(resident, "has_work", lambda: True)
    monkeypatch.setattr(resident, "resume_pending", lambda: False)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: True)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "_log", lambda message: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: True)
    monkeypatch.setattr(
        resident,
        "run_qnight_low",
        lambda with_qsleep=False, p5_only=False: calls.append((with_qsleep, p5_only)) or True,
    )

    assert resident.cycle() == "ran"
    assert calls == [(True, False)]


def _cycle_with_failing_post_dedup(monkeypatch, *, distill, resume):
    """cycle() with a successful low pass but a FAILING post-dedup.

    _run_post_dedup returning False is the only way the gate is observable: with a
    mock that always succeeds, deleting the gate entirely still answers "ran".
    Two mutants (one per call site) survived the suite until these two tests
    existed, so the gate they pin was in fact untested.
    """
    monkeypatch.setattr(resident, "mm", None)
    monkeypatch.setattr(resident, "qsleep_active", lambda: False)
    monkeypatch.setattr(resident, "distill_pending", lambda: distill)
    monkeypatch.setattr(resident, "has_work", lambda: True)
    monkeypatch.setattr(resident, "resume_pending", lambda: resume)
    monkeypatch.setattr(resident, "p5_coverage_pending", lambda: False)
    monkeypatch.setattr(resident, "embed_slot_busy", lambda: False)
    monkeypatch.setattr(resident, "_recover_gen_circuit", lambda: None)
    monkeypatch.setattr(resident, "_log", lambda message: None)
    monkeypatch.setattr(resident, "_run_post_dedup", lambda: False)
    monkeypatch.setattr(
        resident,
        "run_qnight_low",
        lambda with_qsleep=False, p5_only=False: True,
    )
    return resident.cycle()


def test_cycle_reports_failed_when_post_dedup_fails_after_distill(monkeypatch):
    # distill branch: the low pass succeeded, post-dedup did not.
    assert _cycle_with_failing_post_dedup(monkeypatch, distill=3, resume=False) == "failed"


def test_cycle_reports_failed_when_post_dedup_fails_on_resume(monkeypatch):
    # enrich/resume branch (distill_raw=0): same gate, second call site.
    assert _cycle_with_failing_post_dedup(monkeypatch, distill=0, resume=True) == "failed"

def test_run_qnight_low_passes_p5_only_flag(monkeypatch):
    seen = []
    monkeypatch.setattr(resident, "require_local", lambda *_a, **_k: None)
    monkeypatch.setattr(resident, "_log", lambda *_a, **_k: None)

    def fake_run(cmd, **_kw):
        seen.append(list(cmd))
        return 0, json.dumps({"ok": True, "done": ["p5_embed"]}), "", None

    monkeypatch.setattr(resident, "_run_capture_tree", fake_run)
    assert resident.run_qnight_low(with_qsleep=False, p5_only=True) is True
    assert "--p5-only" in seen[0]
    assert "--skip-qsleep" in seen[0]


def test_p5_coverage_pending_live_ruler_ignores_tombstones(monkeypatch, tmp_path):
    import sqlite3

    db = tmp_path / "librarian.db"
    c = sqlite3.connect(str(db))
    c.executescript(
        "CREATE TABLE rag_chunks (id INTEGER, deleted_at TEXT);"
        "CREATE TABLE vector_chunks_semantic "
        "(chunk_id INTEGER, deleted_at TEXT, deleted_reason TEXT);"
    )
    # 100 live rag. 95 total vec (old COUNT(*) = 95% done) but only 55 live
    # and 40 near-dup tombstones. New denom = 100-40 = 60; 55/60 < 0.95.
    c.executemany("INSERT INTO rag_chunks VALUES (?, '')", [(i,) for i in range(100)])
    c.executemany(
        "INSERT INTO vector_chunks_semantic VALUES (?, NULL, NULL)",
        [(i,) for i in range(55)],
    )
    c.executemany(
        "INSERT INTO vector_chunks_semantic VALUES (?, 't', 'near_duplicate_of:0')",
        [(i,) for i in range(55, 95)],
    )
    c.commit()
    c.close()
    monkeypatch.setattr(resident, "DB", str(db))
    assert resident.p5_coverage_pending() is True


def test_p5_coverage_pending_false_when_live_hits_target(monkeypatch, tmp_path):
    import sqlite3

    db = tmp_path / "librarian.db"
    c = sqlite3.connect(str(db))
    c.executescript(
        "CREATE TABLE rag_chunks (id INTEGER, deleted_at TEXT);"
        "CREATE TABLE vector_chunks_semantic "
        "(chunk_id INTEGER, deleted_at TEXT, deleted_reason TEXT);"
    )
    c.executemany("INSERT INTO rag_chunks VALUES (?, '')", [(i,) for i in range(100)])
    c.executemany(
        "INSERT INTO vector_chunks_semantic VALUES (?, NULL, NULL)",
        [(i,) for i in range(95)],
    )
    c.commit()
    c.close()
    monkeypatch.setattr(resident, "DB", str(db))
    assert resident.p5_coverage_pending() is False


def test_embed_slot_busy_malformed_json_fails_closed(monkeypatch, tmp_path):
    led = tmp_path / "ledger"
    led.mkdir()
    (led / "embed.running").write_text("{not-json", encoding="utf-8")
    monkeypatch.setattr(resident, "LED", led)
    assert resident.embed_slot_busy() is True
