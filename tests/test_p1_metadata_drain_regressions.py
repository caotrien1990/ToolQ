"""P1 metadata drain-state and in-cluster cancellation regressions.

The P1 phase is complete only when every live metadata candidate either has an
active/terminal queue disposition or no longer qualifies. Rejected candidates
remain retryable backlog. Pause and model failures must stop work without
claiming a drained phase.
"""
from __future__ import annotations

import importlib.util
import io
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"


def _load_metadata():
    spec = importlib.util.spec_from_file_location("test_p1_metadata_drain_module", METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


metadata = _load_metadata()


def _create_count_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            confidence REAL,
            tags TEXT,
            subject TEXT,
            deleted_at TEXT
        );
        CREATE TABLE review_queue (
            candidate_type TEXT,
            status TEXT,
            payload_json TEXT
        );
        """
    )
    for point_id in range(1, 6):
        conn.execute(
            "INSERT INTO distilled_points(id,confidence,tags,subject,deleted_at) "
            "VALUES(?,0.4,'[]','general',NULL)",
            (point_id,),
        )
    for point_id, status in ((1, "pending"), (2, "applying"), (3, "applied"), (4, "rejected")):
        conn.execute(
            "INSERT INTO review_queue(candidate_type,status,payload_json) VALUES(?,?,?)",
            ("metadata_enrich", status, json.dumps({"target_id": point_id})),
        )
    conn.commit()
    conn.close()


def test_count_metadata_remaining_excludes_active_and_applied_but_retries_rejected(tmp_path):
    """Rejected is not success: it and an unqueued point remain in the drain count."""
    db_path = tmp_path / "metadata-count.sqlite"
    _create_count_db(db_path)

    remaining = metadata.count_metadata_remaining(str(db_path))

    assert remaining == 2


def _main_args(db_path: str) -> SimpleNamespace:
    return SimpleNamespace(
        limit=500,
        db=db_path,
        model_url="http://unused",
        release_after=False,
    )


def test_main_reports_no_work_as_drained(monkeypatch, capsys, tmp_path):
    """An empty selection is the only zero-work path that may claim immediate drain."""
    monkeypatch.setattr(metadata.argparse.ArgumentParser, "parse_args", lambda self: _main_args(str(tmp_path / "none.sqlite")))
    monkeypatch.setattr(metadata, "other_job_running", lambda name: None)
    monkeypatch.setattr(metadata, "build_clusters", lambda db, limit: {})
    monkeypatch.setattr(
        metadata,
        "count_metadata_remaining",
        lambda db: (_ for _ in ()).throw(AssertionError("no-work path must not recount")),
    )

    result = metadata.main()
    payload = json.loads(capsys.readouterr().out)

    assert result is None
    assert payload["ok"] is True
    assert payload["remaining"] == 0
    assert payload["drained"] is True
    assert payload["incomplete"] is False
    assert payload["note"] == "no work"


def test_main_reports_backlog_as_incomplete(monkeypatch, capsys, tmp_path):
    """A successful bounded batch remains partial while qualifying points still exist."""
    cleanup_calls = []

    class FakeJob:
        def __init__(self, name, db):
            self.name = name
            self.db = db
            self.pause_signal = tmp_path / "pause.signal"

        def run_clusters(self, cluster_ids, process_fn, track_processed=False):
            assert cluster_ids == ["meta-b1"]
            assert track_processed is False
            return {"ok": True, "candidates": 1, "processed": 1}

        def cleanup(self, release_after=False):
            cleanup_calls.append(release_after)

    monkeypatch.setattr(metadata.argparse.ArgumentParser, "parse_args", lambda self: _main_args(str(tmp_path / "backlog.sqlite")))
    monkeypatch.setattr(metadata, "other_job_running", lambda name: None)
    monkeypatch.setattr(metadata, "build_clusters", lambda db, limit: {"meta-b1": [101]})
    monkeypatch.setattr(metadata, "QNightJob", FakeJob)
    monkeypatch.setattr(metadata, "count_metadata_remaining", lambda db: 7)

    metadata.main()
    payload = json.loads(capsys.readouterr().out)

    assert payload["ok"] is True
    assert payload["remaining"] == 7
    assert payload["drained"] is False
    assert payload["incomplete"] is True
    assert cleanup_calls == [False]


def _process_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            point TEXT,
            evidence_snippet TEXT,
            tags TEXT
        );
        CREATE TABLE review_queue (
            queue_id TEXT PRIMARY KEY,
            cluster_id TEXT,
            candidate_type TEXT,
            payload_json TEXT,
            source_refs_json TEXT,
            status TEXT,
            ingested_at TEXT
        );
        """
    )
    conn.executemany(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags) "
        "VALUES(?,?,?,?,?,?)",
        [
            (1, 11, "general", "first point", "first evidence", "[]"),
            (2, 12, "general", "second point", "second evidence", "[]"),
        ],
    )
    conn.commit()
    return conn


class _Job:
    pause_signal = Path("unused.pause")

    def __init__(self):
        self.logs = []

    def log(self, message):
        self.logs.append(message)


def _enriched():
    return {
        "subjects": ["clau-mem/librarian", "general-session-memory"],
        "tags": ["metadata"],
        "aliases": [],
        "confidence": 0.8,
    }


def test_make_process_fn_honors_pause_between_records(monkeypatch):
    """A pause raised inside a large cluster must stop before the next model request."""
    conn = _process_db()
    job = _Job()
    decisions = iter((False, True))
    model_calls = []
    monkeypatch.setattr(metadata, "qpause_requested", lambda signal: next(decisions))
    monkeypatch.setattr(
        metadata,
        "enrich_one",
        lambda *args, **kwargs: model_calls.append(args) or _enriched(),
    )
    process = metadata.make_process_fn("http://unused", {"meta-b0": [1, 2]}, job)

    candidates, stats = process(conn, "meta-b0")

    assert stats == {"candidates": 1, "attempted": 1, "errors": 0, "paused": True}
    assert len(candidates) == 1
    assert len(model_calls) == 1
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    assert any("QPause" in line for line in job.logs)


def test_make_process_fn_model_errors_fail_loud(monkeypatch):
    """A failed model call must make the cluster retryable, not a successful empty batch."""
    conn = _process_db()
    job = _Job()
    monkeypatch.setattr(metadata, "qpause_requested", lambda signal: False)

    def fail_request(*args, **kwargs):
        raise TimeoutError("model timed out")

    monkeypatch.setattr(metadata, "enrich_one", fail_request)
    process = metadata.make_process_fn("http://unused", {"meta-b0": [1]}, job)

    with pytest.raises(RuntimeError, match="MODEL_REQUEST_FAILURES attempted=1 errors=1"):
        process(conn, "meta-b0")

    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 0
    assert any("TimeoutError" in line for line in job.logs)


# --- Bounded retry tests for 401/429/5xx ---

def _make_success_response():
    """Create a fake successful response for enrich_one."""
    payload = {
        "choices": [{
            "message": {
                "content": json.dumps({
                    "subjects": ["clau-mem/librarian", "general-session-memory"],
                    "tags": ["test"],
                    "aliases": [],
                    "confidence": 0.8
                })
            }
        }]
    }
    return io.BytesIO(json.dumps(payload).encode("utf-8"))


@pytest.mark.parametrize("status", [401, 429, 500, 503])
def test_enrich_one_retries_transient_http_then_succeeds(monkeypatch, status):
    """Transient 401/429/5xx should retry and succeed when later attempt works."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise urllib.error.HTTPError(
                url="http://test",
                code=status,
                msg="transient",
                hdrs={},
                fp=None
            )
        return _make_success_response()

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", lambda x: None)

    result = metadata.enrich_one(
        url="http://test",
        subject="test-subject",
        point="test-point",
        ev="test-evidence",
        tags=[]
    )

    assert result is not None
    assert len(calls) == 3
    assert result["subjects"] == ["clau-mem/librarian", "general-session-memory"]


@pytest.mark.parametrize("status", [400, 403])
def test_enrich_one_does_not_retry_client_errors(monkeypatch, status):
    """4xx client errors (except 401/429) should fail immediately without retry."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        raise urllib.error.HTTPError(
            url="http://test",
            code=status,
            msg="client error",
            hdrs={},
            fp=None
        )

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)

    with pytest.raises(urllib.error.HTTPError) as exc_info:
        metadata.enrich_one(
            url="http://test",
            subject="test-subject",
            point="test-point",
            ev="test-evidence",
            tags=[]
        )

    assert exc_info.value.code == status
    assert len(calls) == 1


def test_enrich_one_persistent_401_eventually_raises(monkeypatch):
    """Persistent 401 should retry up to 5 times then raise."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        raise urllib.error.HTTPError(
            url="http://test",
            code=401,
            msg="unauthorized",
            hdrs={},
            fp=None
        )

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", lambda x: None)

    with pytest.raises(urllib.error.HTTPError) as exc_info:
        metadata.enrich_one(
            url="http://test",
            subject="test-subject",
            point="test-point",
            ev="test-evidence",
            tags=[]
        )

    assert exc_info.value.code == 401
    assert len(calls) == 5


def test_enrich_one_respects_retry_after_header(monkeypatch):
    """Retry-After header should be respected (clamped to 0-60 seconds)."""
    calls = []
    sleeps = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 2:
            raise urllib.error.HTTPError(
                url="http://test",
                code=429,
                msg="rate limited",
                hdrs={"Retry-After": "7"},
                fp=None
            )
        return _make_success_response()

    def mock_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", mock_sleep)

    result = metadata.enrich_one(
        url="http://test",
        subject="test-subject",
        point="test-point",
        ev="test-evidence",
        tags=[]
    )

    assert result is not None
    assert len(calls) == 2
    assert len(sleeps) == 1
    assert sleeps[0] == 7.0