"""P1 metadata drain-state and in-cluster cancellation regressions.

The P1 phase is complete only when every live metadata candidate either has an
active/terminal queue disposition or no longer qualifies. Rejected candidates
remain retryable backlog. Pause and model failures must stop work without
claiming a drained phase.
"""
from __future__ import annotations

import email.message
import importlib.util
import io
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pytest

ROOT = Path(__file__).resolve().parents[1]
METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"


_METADATA_MODULE_NAME = "test_p1_metadata_drain_module"
_MISSING = object()


@pytest.fixture
def metadata(monkeypatch, tmp_path):
    """Isolate admission/data state while retaining the real local-only guard."""
    previous = sys.modules.get(_METADATA_MODULE_NAME, _MISSING)
    path_before = list(sys.path)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    # main imports admission per call. Drain/retry tests control this dependency,
    # so a clean clone needs neither the untracked provider nor real disk writes.
    admission = ModuleType("clm_lib.disk_pressure")
    setattr(admission, "writer_admission_decision",
            lambda *a, **k: {"defer": False, "reason": "DISK_PRESSURE_CLEAR"})
    monkeypatch.setitem(sys.modules, "clm_lib.disk_pressure", admission)
    spec = importlib.util.spec_from_file_location(_METADATA_MODULE_NAME, METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_METADATA_MODULE_NAME] = module
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        sys.path[:] = path_before
        if previous is _MISSING:
            sys.modules.pop(_METADATA_MODULE_NAME, None)
        else:
            sys.modules[_METADATA_MODULE_NAME] = cast(ModuleType, previous)


def _create_count_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            confidence REAL,
            tags TEXT,
            subject TEXT,
            deleted_at TEXT,
            verify_status TEXT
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


def test_count_metadata_remaining_excludes_active_and_applied_but_retries_rejected(tmp_path, metadata):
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


def test_main_reports_no_work_as_drained(monkeypatch, capsys, tmp_path, metadata):
    """An empty selection is the only zero-work path that may claim immediate drain."""
    monkeypatch.setattr(metadata.argparse.ArgumentParser, "parse_args", lambda self: _main_args(str(tmp_path / "none.sqlite")))
    monkeypatch.setattr(metadata, "other_job_running", lambda name: None)
    # Fix-D 2026-08-20 them cong _model_ready() TRUOC build_clusters. Khong stub
    # thi main() re sang nhanh 'model_not_ready' (payload khong co khoa remaining).
    monkeypatch.setattr(metadata, "_model_ready", lambda url, timeout=8: (True, ""))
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


def test_main_reports_backlog_as_incomplete(monkeypatch, capsys, tmp_path, metadata):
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
    # Fix-D 2026-08-20 them cong _model_ready() TRUOC build_clusters. Khong stub
    # thi main() re sang nhanh 'model_not_ready' (payload khong co khoa remaining).
    monkeypatch.setattr(metadata, "_model_ready", lambda url, timeout=8: (True, ""))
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
    # Fix-B 2026-08-20: make_process_fn doc lai row voi COALESCE(deleted_at,'')=''
    # nen fixture PHAI co cot deleted_at (bang that co). Thieu cot -> sqlite3
    # OperationalError 'no such column: deleted_at'.
    conn.executescript(
        """
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            point TEXT,
            evidence_snippet TEXT,
            tags TEXT,
            deleted_at TEXT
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

    def cap_reached(self):
        """Fix-AAM 2026-08-23: stub thieu hang nay nen 2 test do AttributeError.

        Fix-AAB (commit f1347e5) them phase time cap: clm_qtask_metadata.py:280
        goi job.cap_reached() sau moi DIEM trong cluster. QNightJob that
        (clm_qnight_common.py:536) tra False khi khong co QNIGHT_PHASE_MAX_SEC,
        va 2 test nay khong dat env do -> False la hanh vi dung cua ban that,
        khong phai gia lap de test xanh.
        """
        return False


def _enriched():
    return ({"subjects": ["clau-mem/librarian", "general-session-memory"],
             "tags": ["metadata"],
             "aliases": [],
             "confidence": 0.8},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": 0, "error_excerpt": ""})


def test_make_process_fn_honors_pause_between_records(monkeypatch, metadata):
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

    # Fix-B 2026-08-20 them 2 khoa vao stats (skipped_dead, cluster_failed) nen
    # so sanh dict tuyet doi khong con dung. Kiem tra tung khoa co y nghia.
    assert stats["candidates"] == 1
    assert stats["attempted"] == 1
    assert stats["errors"] == 0
    assert stats["paused"] is True
    assert stats["skipped_dead"] == 0
    assert stats["cluster_failed"] is None
    assert len(candidates) == 1
    assert len(model_calls) == 1
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    assert any("QPause" in line for line in job.logs)


def test_make_process_fn_model_errors_fail_loud(monkeypatch, metadata):
    """A failed model call must make the cluster retryable, not a successful empty batch."""
    conn = _process_db()
    job = _Job()
    monkeypatch.setattr(metadata, "qpause_requested", lambda signal: False)

    def fail_request(*args, **kwargs):
        raise TimeoutError("model timed out")

    monkeypatch.setattr(metadata, "enrich_one", fail_request)
    process = metadata.make_process_fn("http://unused", {"meta-b0": [1]}, job)

    # Fix-B 2026-08-20 doi hop dong: process_fn KHONG con raise khi ca cluster loi
    # model. Mot diem chet lam raise -> run_clusters bat exception -> thoat CA job,
    # nen 1 cluster xau sap toan phase. Nay tra ve stats['cluster_failed'] va
    # run_clusters gom vao failed_clusters roi DI TIEP; cluster loi khong duoc
    # mark_processed nen lan sau van thu lai. Van fail loud, chi la loud o tang
    # run_clusters (ok=False + error_name=CLUSTER_FAILURES) thay vi vo vong lap.
    # Doi ve phia sau nam o tests/test_qnight_common_cluster_failed.py.
    candidates, stats = process(conn, "meta-b0")

    assert candidates == []
    assert stats["attempted"] == 1
    assert stats["errors"] == 1
    assert stats["paused"] is False
    assert "MODEL_REQUEST_FAILURES attempted=1 errors=1" in stats["cluster_failed"]
    assert "TimeoutError" in stats["cluster_failed"]
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 0
    assert any("TimeoutError" in line for line in job.logs)


# --- Bounded retry tests for 401/429/5xx ---

def _hdrs(pairs: dict[str, str] | None = None) -> email.message.Message:
    """HTTPError.hdrs phai la email.message.Message, KHONG phai dict.

    Ban cu truyen dict nen pyright bao 4 loi reportArgumentType. Loi nay CO SAN
    tu truoc Fix-AAM: da xac nhan bang cach chay pyright tren dung ban HEAD
    3c4d7b4 cua file (cung 4 loi, chi lech so dong). Runtime van chay duoc vi
    HTTPError chi luu .hdrs roi tra qua .headers, va dict cung co .get() -
    nhung hop dong kieu thi sai, va hook pre-commit chay pyright tren file
    staged nen no chan commit.

    Message la thu that urllib tra ve, va .get("Retry-After") hoat dong y nhu
    dict, nen clm_qtask_metadata.py:157 (_e.headers.get("Retry-After")) khong doi.
    """
    msg = email.message.Message()
    for key, value in (pairs or {}).items():
        msg[key] = value
    return msg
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


@pytest.mark.parametrize("status", [429, 500, 503])
def test_enrich_one_retries_transient_http_then_succeeds(monkeypatch, status, metadata):
    """Transient 429/5xx should retry and succeed when later attempt works."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise urllib.error.HTTPError(
                url="http://127.0.0.1:8088",
                code=status,
                msg="transient",
                hdrs=_hdrs(),
                fp=None
            )
        return _make_success_response()

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", lambda x: None)

    result, _diagnostics = metadata.enrich_one(
        url="http://127.0.0.1:8088",
        subject="test-subject",
        point="test-point",
        ev="test-evidence",
        tags=[]
    )

    assert result is not None
    assert len(calls) == 3
    assert result["subjects"] == ["clau-mem/librarian", "general-session-memory"]


@pytest.mark.parametrize("status", [400, 401, 403])
def test_enrich_one_does_not_retry_client_errors(monkeypatch, status, metadata):
    """4xx client errors (except 429) should fail immediately without retry."""
    calls = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        raise urllib.error.HTTPError(
            url="http://127.0.0.1:8088",
            code=status,
            msg="client error",
            hdrs=_hdrs(),
            fp=None
        )

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)

    with pytest.raises(urllib.error.HTTPError) as exc_info:
        metadata.enrich_one(
            url="http://127.0.0.1:8088",
            subject="test-subject",
            point="test-point",
            ev="test-evidence",
            tags=[]
        )

    assert exc_info.value.code == status
    assert len(calls) == 1


def test_enrich_one_401_stops_without_backoff_or_repair(monkeypatch, metadata):
    """WHY: unchanged auth cannot recover through retry or model repair."""
    calls, sleeps = [], []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        raise urllib.error.HTTPError(
            url="http://127.0.0.1:8088",
            code=401,
            msg="unauthorized",
            hdrs=_hdrs(),
            fp=None
        )

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", sleeps.append)

    with pytest.raises(urllib.error.HTTPError) as exc_info:
        metadata.enrich_one(
            url="http://127.0.0.1:8088",
            subject="test-subject",
            point="test-point",
            ev="test-evidence",
            tags=[]
        )

    assert exc_info.value.code == 401
    assert len(calls) == 1
    assert sleeps == []


def test_enrich_one_respects_retry_after_header(monkeypatch, metadata):
    """Retry-After header should be respected (clamped to 0-60 seconds)."""
    calls = []
    sleeps = []

    def mock_urlopen(*args, **kwargs):
        calls.append(1)
        if len(calls) < 2:
            raise urllib.error.HTTPError(
                url="http://127.0.0.1:8088",
                code=429,
                msg="rate limited",
                hdrs=_hdrs({"Retry-After": "7"}),
                fp=None
            )
        return _make_success_response()

    def mock_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)
    monkeypatch.setattr(time, "sleep", mock_sleep)

    result, _diagnostics = metadata.enrich_one(
        url="http://127.0.0.1:8088",
        subject="test-subject",
        point="test-point",
        ev="test-evidence",
        tags=[]
    )

    assert result is not None
    assert len(calls) == 2
    assert len(sleeps) == 1
    assert sleeps[0] == 7.0

@pytest.mark.parametrize("url", ["http://test", "http://127.0.0.1:8090"])
def test_b20_metadata_guard_rejects_cloud_before_http(monkeypatch, metadata, url):
    """A retry fixture must not turn off pipeline local-only admission."""
    calls = []
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: calls.append(a))
    with pytest.raises(RuntimeError, match="CLOUD_NOT_ALLOWED_FOR_PIPELINE"):
        metadata.enrich_one(url=url, subject="s", point="p", ev="e", tags=[])
    assert calls == []


@pytest.mark.parametrize("fail_body", [False, True])
def test_b20_metadata_fixture_restores_import_state(monkeypatch, tmp_path, fail_body):
    """Module identities and import search paths survive normal/error teardown."""
    sentinel = ModuleType(_METADATA_MODULE_NAME)
    pressure = ModuleType("clm_lib.disk_pressure")
    monkeypatch.setitem(sys.modules, _METADATA_MODULE_NAME, sentinel)
    monkeypatch.setitem(sys.modules, "clm_lib.disk_pressure", pressure)
    before = list(sys.path)
    with monkeypatch.context() as scoped:
        generator = cast(Any, metadata).__wrapped__(scoped, tmp_path)
        loaded = next(generator)
        assert sys.modules[_METADATA_MODULE_NAME] is loaded
        assert loaded is not sentinel
        if fail_body:
            with pytest.raises(RuntimeError, match="fixture consumer failed"):
                generator.throw(RuntimeError("fixture consumer failed"))
        else:
            generator.close()
    assert sys.modules[_METADATA_MODULE_NAME] is sentinel
    assert sys.modules["clm_lib.disk_pressure"] is pressure
    assert sys.path == before
