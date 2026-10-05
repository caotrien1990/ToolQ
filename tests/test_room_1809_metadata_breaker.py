"""P5f: failed backends stop a phase without confusing budget stops with outages."""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import types
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"
_MODULE_NAME = "test_room_1809_metadata_breaker_module"
_MISSING = object()


@pytest.fixture
def metadata(monkeypatch):
    previous = sys.modules.get(_MODULE_NAME, _MISSING)
    spec = importlib.util.spec_from_file_location(_MODULE_NAME, METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_MODULE_NAME] = module
    try:
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "require_local", lambda *args, **kwargs: None)
        monkeypatch.setattr(module, "qpause_requested", lambda signal: False)
        yield module
    finally:
        if isinstance(previous, types.ModuleType):
            sys.modules[_MODULE_NAME] = previous
        else:
            sys.modules.pop(_MODULE_NAME, None)


def _process_db(n):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT, point TEXT,
            evidence_snippet TEXT, tags TEXT, deleted_at TEXT
        );
        CREATE TABLE review_queue (
            queue_id TEXT PRIMARY KEY, cluster_id TEXT, candidate_type TEXT,
            payload_json TEXT, source_refs_json TEXT, status TEXT, ingested_at TEXT
        );
    """)
    conn.executemany(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags) "
        "VALUES(?,?,?,?,?,?)",
        [(i, 10 + i, "general", f"point {i}", f"evidence {i}", "[]")
         for i in range(1, n + 1)],
    )
    conn.commit()
    return conn


class _Job:
    pause_signal = Path("unused.pause")

    def __init__(self):
        self.logs = []

    def log(self, message):
        self.logs.append(message)

    def heartbeat(self, **kwargs):
        pass

    def cap_reached(self):
        return False


def _enriched():
    return {
        "subjects": ["clau-mem/librarian", "general-session-memory"],
        "tags": ["metadata"], "aliases": [], "confidence": 0.8,
    }


def _answers(monkeypatch, metadata, results):
    calls = []
    answers = iter(results)

    def enrich(*args, **kwargs):
        calls.append(args)
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(metadata, "enrich_one", enrich)
    return calls


def test_breaker_stops_phase_after_limit(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [TimeoutError("x") for _ in range(5)])
    job = _Job()
    process = metadata.make_process_fn("http://unused", {"a": list(range(1, 6))}, job)
    with closing(_process_db(5)) as conn:
        with pytest.raises(metadata.ModelBackendDown) as caught:
            process(conn, "a")
        assert len(calls) == metadata.MODEL_CONSECUTIVE_FAILURE_LIMIT == 3
        assert all(s in str(caught.value) for s in
                   ("MODEL_BACKEND_DOWN", "consecutive=3", "TimeoutError"))
        assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 0
    assert any("MODEL_BACKEND_DOWN" in line for line in job.logs)


def test_breaker_streak_spans_clusters(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [TimeoutError("x") for _ in range(4)])
    process = metadata.make_process_fn("http://unused", {"a": [1, 2], "b": [3, 4]}, _Job())
    with closing(_process_db(4)) as conn:
        _, stats = process(conn, "a")
        assert stats["cluster_failed"]
        with pytest.raises(metadata.ModelBackendDown):
            process(conn, "b")
    assert len(calls) == 3


def test_valid_answer_resets_streak(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [
        TimeoutError("x"), TimeoutError("x"), _enriched(),
        TimeoutError("x"), TimeoutError("x"), _enriched(),
    ])
    process = metadata.make_process_fn("http://unused", {"a": list(range(1, 7))}, _Job())
    with closing(_process_db(6)) as conn:
        candidates, _ = process(conn, "a")
        assert len(candidates) == 2
    assert len(calls) == 6


def test_invalid_answer_resets_streak(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [
        TimeoutError("x"), TimeoutError("x"), None, TimeoutError("x"), TimeoutError("x"),
    ])
    process = metadata.make_process_fn("http://unused", {"a": list(range(1, 6))}, _Job())
    with closing(_process_db(5)) as conn:
        process(conn, "a")
    assert len(calls) == 5


def test_cap_stop_is_not_counted(monkeypatch, metadata):
    class _CapTimeout(TimeoutError):
        pass

    monkeypatch.setattr(metadata, "stopped_by_cap",
                        lambda job, exc, from_cap: isinstance(exc, _CapTimeout))
    calls = _answers(monkeypatch, metadata, [TimeoutError("x"), TimeoutError("x"),
                                             _CapTimeout("budget"), TimeoutError("x")])
    process = metadata.make_process_fn("http://unused", {"a": [1, 2, 3, 4], "b": [5]}, _Job())
    with closing(_process_db(5)) as conn:
        _, stats = process(conn, "a")
        assert stats["stopped_by_cap"] is True
        assert len(calls) == 3
        # The cap stop neither counts nor resets: the streak is still 2, so the next
        # failure is the 3rd. Counted, it would be the 4th; reset, it would not trip.
        with pytest.raises(metadata.ModelBackendDown) as caught:
            process(conn, "b")
    assert "consecutive=3" in str(caught.value)
    assert len(calls) == 4


def test_main_reports_model_backend_down(monkeypatch, capsys, tmp_path, metadata):
    from clm_lib import disk_pressure

    monkeypatch.setattr(disk_pressure, "writer_admission_decision",
                        lambda *args, **kwargs: {"defer": False})
    monkeypatch.setattr(metadata.argparse.ArgumentParser, "parse_args", lambda self:
                        SimpleNamespace(limit=500, db=str(tmp_path / "unused.sqlite"),
                                        model_url="http://unused", release_after=False))
    monkeypatch.setattr(metadata, "other_job_running", lambda name: None)
    monkeypatch.setattr(metadata, "_model_ready", lambda url: (True, ""))
    monkeypatch.setattr(metadata, "build_clusters", lambda db, limit: {"meta-b0": [1]})
    cleanups = []

    class FakeJob:
        def __init__(self, name, db):
            pass

        def run_clusters(self, cluster_ids, process_fn, track_processed=False):
            raise metadata.ModelBackendDown(
                "MODEL_BACKEND_DOWN consecutive=3 last=TimeoutError: x")

        def cleanup(self, release_after=False):
            cleanups.append(release_after)

    monkeypatch.setattr(metadata, "QNightJob", FakeJob)
    assert metadata.main() == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert payload["error_name"] == "MODEL_BACKEND_DOWN"
    assert "consecutive=3" in payload["message"]
    assert payload["drained"] is False
    assert payload["incomplete"] is True
    assert cleanups == [False]
