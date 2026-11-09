"""WHY: loader failures must remain diagnosable after the API process exits."""
import json
import os
from pathlib import Path

from clm_lib import semantic_snapshot as ss
from test_exact_snapshot_lifecycle import corpus, _wait  # noqa: F401

MODEL = "bge-m3-q8"


def events(path):
    log = Path(path).parent / "logs" / "semantic_snapshot" / (str(os.getpid()) + ".jsonl")
    return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]


def test_build_emits_persistent_start_and_ready_without_probe_spam(corpus):
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    manager = ss.SnapshotManager()
    try:
        manager.offer(path, MODEL).close()
        _wait(manager)
        records = events(path)
        assert [r["event"] for r in records] == ["bg_refresh_armed", "build_started", "ready"]
        assert records[-1]["rows"] == 1 and records[-1]["elapsed_ms"] >= 0
        manager.retry_after = 0
        manager.offer(path, MODEL).close()
        _wait(manager)
        assert events(path) == records, "unchanged epoch probes must not flood disk"
    finally:
        manager.close()


def test_failed_load_records_reason_and_retry_outside_owner_lock(corpus, monkeypatch):
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    manager = ss.SnapshotManager()
    def failed(_):
        raise OSError("fixture-storage-unavailable")
    monkeypatch.setattr(manager, "_connect", failed)
    try:
        manager.offer(path, MODEL).close()
        _wait(manager)
        record = events(path)[-1]
        assert record["event"] == "build_failed"
        assert "fixture-storage-unavailable" in record["error"]
        assert record["failures"] == 1 and record["retry_after_s"] > 0
        assert manager.ready is None
    finally:
        manager.close()
