"""p1fix S16: cap-suppressed errors become visible (C9, D1-5).

Plan v8 Sprint 16. A cluster stopped by the time cap used to drop its error
record: the cap path had no error-carriage key, so the errors accumulated
before the stop vanished from the result. The fix is two additive COUNT keys:

* the WORKER writes ``suppressed_errors`` (int, ``len(errors)`` at stats
  assembly) into the cluster stats UNCONDITIONALLY on the cap-stop path
  (DEC-B58/DEC-C21) -- whenever ``cap_stop`` is True, even 0; absence of the
  key means no cap-stop;
* ``run_clusters`` reads the count on its cap branch ONLY (precedence
  deferred > paused > cap, already encoded in the elif order) and carries
  ``cap_suppressed_errors`` (sum over cap-stopped clusters) on the result,
  CAP-HIT-ONLY: the key appears only when the cap hit.

``ok``/``finished`` semantics are unchanged; no DB writes; consumers use
``.get``. The loop breaks on the first cap-stopped cluster, so the sum
degenerates to that cluster's count in practice; the accumulator still
implements the sum.

Plan-named tests: ``test_cap_stop_reports_suppressed_errors``,
``test_ok_finished_semantics_unchanged``. Documented extras: the precedence
pins (deferred/paused/clean/failed clusters never set the key) and the
``run_clusters`` consumer tests (aggregation, legacy producer, stale-key
precedence). The benchmark replays the REAL cap path: a real QNightJob with
a 1-second cap budget, the real worker, and a scratch DB.
"""

from __future__ import annotations

import importlib.util
import sqlite3
import sys
import time
import types
import urllib.error as ue
from contextlib import closing
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
QBIN = ROOT / "qsleep" / "bin"
METADATA_PATH = QBIN / "clm_qtask_metadata.py"
_MODULE_NAME = "test_p1fix_s16_cap_errors_module"
_COMMON_NAME = "_qnight_common_s16"
_MISSING = object()
URL = "http://unused"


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
        monkeypatch.setenv("QNIGHT_METADATA_BREAKER_CLASSIFY", "1")
        yield module
    finally:
        if isinstance(previous, types.ModuleType):
            sys.modules[_MODULE_NAME] = previous
        else:
            sys.modules.pop(_MODULE_NAME, None)


def _load_common() -> Any:
    if str(QBIN) not in sys.path:
        sys.path.insert(0, str(QBIN))
    spec = importlib.util.spec_from_file_location(
        _COMMON_NAME, QBIN / "clm_qnight_common.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[_COMMON_NAME] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(_COMMON_NAME, None)
    return module


@pytest.fixture
def job(tmp_path):
    """QNightJob with tmp ledger/queue (the cluster_failed harness)."""
    qc = _load_common()
    ledger = tmp_path / "qsleep" / "ledger"
    queue = tmp_path / "qsleep" / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    j = qc.QNightJob("metadata", db=":memory:", ledger=ledger, queue=queue)
    try:
        yield qc, j
    finally:
        try:
            j.cleanup(release_after=False)
        except Exception:
            pass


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
        [(i, 10 + i, "general", "point %d" % i, "evidence %d" % i, "[]")
         for i in range(1, n + 1)],
    )
    conn.commit()
    return conn


class _Job:
    pause_signal = Path("unused.pause")

    def __init__(self):
        self.logs = []
        self.cap_hook: Any = None

    def log(self, message):
        self.logs.append(message)

    def heartbeat(self, **kwargs):
        pass

    def cap_reached(self):
        if self.cap_hook is not None:
            return bool(self.cap_hook())
        return False


def _ok_answer():
    return ({"subjects": ["clau-mem/librarian", "general-session-memory"],
             "tags": ["metadata"], "aliases": [], "confidence": 0.8},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": 0, "error_excerpt": ""})


def _http500():
    # HTTPError 500 -> http_5xx_other: the worker's never-counts branch
    # (no streak, no phase raise), so errors accumulate as plain points.
    return ue.HTTPError(URL, 500, "boom", Message(), None)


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


def _run_cluster(metadata, monkeypatch, answers, cap_after=None, pause_after=None):
    """Drive the real worker process() over 6 points; return (stats, calls)."""
    job = _Job()
    calls = _answers(monkeypatch, metadata, answers)
    monkeypatch.setattr(metadata, "_slots_gate", lambda url: None)
    if cap_after is not None:
        job.cap_hook = lambda: len(calls) >= cap_after
    if pause_after is not None:
        monkeypatch.setattr(metadata, "qpause_requested",
                            lambda signal: len(calls) >= pause_after)
    else:
        # Always reset: a previous scenario's predicate would otherwise
        # persist (monkeypatch stacking) and pause every later scenario.
        monkeypatch.setattr(metadata, "qpause_requested", lambda signal: False)
    process = metadata.make_process_fn(URL, {"c1": [1, 2, 3, 4, 5, 6]}, job)
    with closing(_process_db(6)) as conn:
        _cands, stats = process(conn, "c1")
    return stats, calls


def test_cap_stop_reports_suppressed_errors(monkeypatch, metadata):
    """Cap mid-cluster: key present with len(errors); the 0 case too (DEC-C21)."""
    stats, _calls = _run_cluster(
        metadata, monkeypatch, [_http500(), _http500(), _ok_answer(),
                                _ok_answer(), _ok_answer(), _ok_answer()],
        cap_after=2)
    assert stats["stopped_by_cap"] is True
    assert stats["attempted"] == 2
    assert stats["errors"] == 2
    assert stats["cluster_failed"] is None
    assert stats["suppressed_errors"] == 2

    stats0, _calls0 = _run_cluster(
        metadata, monkeypatch, [_ok_answer()] * 6, cap_after=2)
    assert stats0["stopped_by_cap"] is True
    assert stats0["attempted"] == 2
    assert stats0["errors"] == 0
    assert stats0["cluster_failed"] is None
    # Unconditional on the cap-stop path: the key is written even when 0.
    assert stats0["suppressed_errors"] == 0


def test_cap_stop_precedence_deferred_paused_clean_failed_do_not_set_key(
        monkeypatch, metadata):
    """Precedence (DEC-C21): only a cap-stopped cluster sets the key."""
    # Deferred: 6 timeout_deadline errors trip the slow streak (limit 6);
    # the cluster defers, never caps.
    stats_d, _ = _run_cluster(
        metadata, monkeypatch, [TimeoutError("slow")] * 6)
    assert stats_d.get("deferred") is True
    assert stats_d["stopped_by_cap"] is False
    assert "suppressed_errors" not in stats_d
    assert "timeout_deadline" in stats_d["reason"]

    # Paused: QPause after 2 errors; the cluster pauses, never caps.
    stats_p, _ = _run_cluster(
        metadata, monkeypatch, [_http500(), _http500(), _ok_answer(),
                                _ok_answer(), _ok_answer(), _ok_answer()],
        pause_after=2)
    assert stats_p["paused"] is True
    assert stats_p["stopped_by_cap"] is False
    assert stats_p["errors"] == 2
    assert "suppressed_errors" not in stats_p

    # Clean: no errors, no stop.
    stats_c, _ = _run_cluster(metadata, monkeypatch, [_ok_answer()] * 6)
    assert stats_c["stopped_by_cap"] is False
    assert stats_c["errors"] == 0
    assert "suppressed_errors" not in stats_c

    # Failed: errors without a stop -> cluster_failed, still no key.
    stats_f, _ = _run_cluster(
        metadata, monkeypatch, [_http500(), _ok_answer(), _ok_answer(),
                                _ok_answer(), _ok_answer(), _ok_answer()])
    assert stats_f["cluster_failed"] is not None
    assert stats_f["stopped_by_cap"] is False
    assert "suppressed_errors" not in stats_f


def _fn(outcomes, seen):
    def process(conn, cid):
        seen.append(cid)
        return [], dict(outcomes[cid])
    return process


def test_run_clusters_carries_cap_suppressed_errors(job):
    """Consumer: cap branch reads the count; legacy producers contribute 0;
    deferred/paused branches win over a stale key."""
    _qc, j = job

    seen = []
    fn = _fn({"c1": {"candidates": 0, "attempted": 2, "errors": 3,
                     "stopped_by_cap": True, "suppressed_errors": 3,
                     "cluster_failed": None},
              "c2": {"candidates": 0, "attempted": 1, "errors": 0,
                     "cluster_failed": None}}, seen)
    res = j.run_clusters(["c1", "c2"], fn, track_processed=False)
    assert seen == ["c1"], seen
    assert res["stopped_by_cap"] is True
    assert res["cap_suppressed_errors"] == 3

    # Legacy producer: cap-stopped stats without the key -> 0, key present.
    seen2 = []
    fn2 = _fn({"c1": {"candidates": 0, "attempted": 2, "errors": 1,
                      "stopped_by_cap": True, "cluster_failed": None}}, seen2)
    res2 = j.run_clusters(["c1"], fn2, track_processed=False)
    assert res2["cap_suppressed_errors"] == 0

    # Deferred wins: a stale key on deferred stats is never read.
    seen3 = []
    fn3 = _fn({"c1": {"candidates": 0, "attempted": 1, "errors": 1,
                      "deferred": True, "error_name": "WRITER_BUSY",
                      "reason": "busy", "stopped_by_cap": True,
                      "suppressed_errors": 5, "cluster_failed": None}}, seen3)
    res3 = j.run_clusters(["c1"], fn3, track_processed=False)
    assert res3["deferred"] is True
    assert "cap_suppressed_errors" not in res3

    # Paused wins: a stale key on paused stats is never read.
    seen4 = []
    fn4 = _fn({"c1": {"candidates": 0, "attempted": 1, "errors": 1,
                      "paused": True, "stopped_by_cap": True,
                      "suppressed_errors": 5, "cluster_failed": None}}, seen4)
    res4 = j.run_clusters(["c1"], fn4, track_processed=False)
    assert res4["paused"] is True
    assert "cap_suppressed_errors" not in res4


def test_ok_finished_semantics_unchanged(job):
    """ok/finished/incomplete on cap, clean, failed, and deferred runs are
    exactly the pre-S16 semantics; the new key is cap-hit-only."""
    _qc, j = job

    cap = _fn({"c1": {"candidates": 0, "attempted": 2, "errors": 2,
                      "stopped_by_cap": True, "suppressed_errors": 2,
                      "cluster_failed": None}}, [])
    res_cap = j.run_clusters(["c1"], cap, track_processed=False)
    assert res_cap["ok"] is True
    assert res_cap["finished"] is False
    assert res_cap["incomplete"] is True
    assert res_cap["stopped_by_cap"] is True
    assert res_cap["cap_suppressed_errors"] == 2

    clean = _fn({"a": {"candidates": 0, "attempted": 1, "errors": 0,
                       "cluster_failed": None},
                 "b": {"candidates": 0, "attempted": 1, "errors": 0,
                       "cluster_failed": None}}, [])
    res_clean = j.run_clusters(["a", "b"], clean, track_processed=False)
    assert res_clean["ok"] is True
    assert res_clean["finished"] is True
    assert res_clean["incomplete"] is False
    assert "cap_suppressed_errors" not in res_clean
    assert "failed_clusters" not in res_clean
    assert "error_name" not in res_clean

    failed = _fn({"c1": {"candidates": 0, "attempted": 1, "errors": 1,
                         "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1"}},
                 [])
    res_failed = j.run_clusters(["c1"], failed, track_processed=False)
    assert res_failed["ok"] is False
    assert res_failed["finished"] is False
    assert res_failed["error_name"] == "CLUSTER_FAILURES"
    assert "cap_suppressed_errors" not in res_failed

    deferred = _fn({"c1": {"candidates": 0, "attempted": 1, "errors": 0,
                           "deferred": True, "error_name": "WRITER_BUSY",
                           "reason": "busy", "cluster_failed": None}}, [])
    res_deferred = j.run_clusters(["c1"], deferred, track_processed=False)
    assert res_deferred["ok"] is False
    assert res_deferred["deferred"] is True
    assert "cap_suppressed_errors" not in res_deferred


def test_benchmark_cap_replay(monkeypatch, tmp_path):
    """Benchmark: real QNightJob + real worker + 1s cap budget + scratch DB.
    The cap fires through the real clock path (not a stubbed verdict); the
    result carries the suppressed count with intact semantics. Fixture run <60s.

    WATCHDOG-FIX 2026-11-21 (claim S4.2): the 1s cap is below
    _POINT_TAIL_WORST_SEC (338s), so the pre-gate admission check at
    clm_qtask_metadata.py:905 stops the cluster BEFORE the first point starts
    the unbounded tail. The old pins -- len(calls) >= 1 ("cap fired before any
    point ran") and len(calls) < 8 -- asserted that a point had run, which that
    check forbids by design. The S16 contract this benchmark exists for is
    unchanged and is now reached with a zero count: the cap path writes
    suppressed_errors unconditionally (even 0) and run_clusters carries
    cap_suppressed_errors cap-hit-only. The mid-cluster shape, with points
    actually running, is pinned by test_benchmark_cap_replay_midcluster below.
    """
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "1")
    monkeypatch.setenv("QNIGHT_METADATA_BREAKER_CLASSIFY", "1")
    qc = _load_common()
    previous = sys.modules.get(_MODULE_NAME, _MISSING)
    spec = importlib.util.spec_from_file_location(_MODULE_NAME, METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_MODULE_NAME] = module
    try:
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "require_local", lambda *args, **kwargs: None)
        db_path = tmp_path / "bench.db"
        _bench_schema(db_path)
        calls = []

        def enrich(*args, **kwargs):
            calls.append(args)
            time.sleep(0.6)
            raise _http500()

        monkeypatch.setattr(module, "enrich_one", enrich)
        ledger = tmp_path / "qsleep" / "ledger"
        queue = tmp_path / "qsleep" / "queue"
        ledger.mkdir(parents=True)
        queue.mkdir(parents=True)
        j = qc.QNightJob("metadata", db=str(db_path), ledger=ledger, queue=queue)
        try:
            process = module.make_process_fn(URL, {"c1": [1, 2, 3, 4, 5, 6, 7, 8]}, j)
            started = time.monotonic()
            res = j.run_clusters(["c1"], process, track_processed=False)
            elapsed = time.monotonic() - started
        finally:
            try:
                j.cleanup(release_after=False)
            except Exception:
                pass
    finally:
        if isinstance(previous, types.ModuleType):
            sys.modules[_MODULE_NAME] = previous
        else:
            sys.modules.pop(_MODULE_NAME, None)

    assert elapsed < 60, elapsed
    assert calls == [], "the pre-gate check let a point start the unbounded tail"
    assert res["stopped_by_cap"] is True
    assert res["cap_suppressed_errors"] == len(calls)
    assert res["ok"] is True
    assert res["finished"] is False
    assert res["incomplete"] is True


def test_benchmark_cap_replay_midcluster(monkeypatch, tmp_path):
    """The same real-clock benchmark on the OTHER side of the admission check.

    A 1000s cap admits points (1000 >= 338), and the budget clock is advanced
    250s per point so the fourth point sees 250s remaining and the pre-gate
    check stops the cluster mid-way -- three points really ran and really
    failed, so suppressed_errors is non-zero and the S16 aggregation is
    exercised for real. Advancing _qnight_budget's clock (not the verdict) is
    the same idiom the budget-contract tests use; job.cap_reached() still reads
    the untouched wall clock in clm_qnight_common, so the stop comes from the
    guard and not from a top-of-loop cap hit. The gate is stubbed because the
    real one sleeps 4 x 30s against http://unused, which is what made every
    worker-running s16 test hang at the 60s timeout before this change.
    """
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "1000")
    monkeypatch.setenv("QNIGHT_METADATA_BREAKER_CLASSIFY", "1")
    qc = _load_common()
    previous = sys.modules.get(_MODULE_NAME, _MISSING)
    spec = importlib.util.spec_from_file_location(_MODULE_NAME, METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_MODULE_NAME] = module
    try:
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "require_local", lambda *args, **kwargs: None)
        monkeypatch.setattr(module, "_slots_gate", lambda url: None)
        budget_mod = importlib.import_module("_qnight_budget")
        clock = [0.0]
        real_mono = time.monotonic
        monkeypatch.setattr(budget_mod, "time", types.SimpleNamespace(
            monotonic=lambda: real_mono() + clock[0]))
        db_path = tmp_path / "bench.db"
        _bench_schema(db_path)
        calls = []

        def enrich(*args, **kwargs):
            calls.append(kwargs.get("timeout"))
            clock[0] += 250.0
            raise _http500()

        monkeypatch.setattr(module, "enrich_one", enrich)
        ledger = tmp_path / "qsleep" / "ledger"
        queue = tmp_path / "qsleep" / "queue"
        ledger.mkdir(parents=True)
        queue.mkdir(parents=True)
        j = qc.QNightJob("metadata", db=str(db_path), ledger=ledger, queue=queue)
        try:
            process = module.make_process_fn(URL, {"c1": [1, 2, 3, 4, 5, 6, 7, 8]}, j)
            started = time.monotonic()
            res = j.run_clusters(["c1"], process, track_processed=False)
            elapsed = time.monotonic() - started
        finally:
            try:
                j.cleanup(release_after=False)
            except Exception:
                pass
    finally:
        if isinstance(previous, types.ModuleType):
            sys.modules[_MODULE_NAME] = previous
        else:
            sys.modules.pop(_MODULE_NAME, None)

    assert elapsed < 60, elapsed
    # 1000 / 750 / 500 remaining admit points 1-3; 250 < 338 stops point 4.
    assert len(calls) == 3, calls
    assert calls == [120.0, 120.0, 120.0]
    assert res["stopped_by_cap"] is True
    assert res["cap_suppressed_errors"] == 3
    assert res["ok"] is True
    assert res["finished"] is False
    assert res["incomplete"] is True


def _bench_schema(db_path):
    """Scratch DB for the two cap-replay benchmarks: 8 points, nothing queued yet."""
    conn = sqlite3.connect(str(db_path))
    conn.executescript("""
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT,
            point TEXT, evidence_snippet TEXT, tags TEXT, deleted_at TEXT
        );
        CREATE TABLE review_queue (
            queue_id TEXT PRIMARY KEY, cluster_id TEXT, candidate_type TEXT,
            payload_json TEXT, source_refs_json TEXT, status TEXT,
            ingested_at TEXT
        );
    """)
    conn.executemany(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags) "
        "VALUES(?,?,?,?,?,?)",
        [(i, 10 + i, "general", "point %d" % i, "evidence %d" % i, "[]")
         for i in range(1, 9)],
    )
    conn.commit()
    conn.close()
