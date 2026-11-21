"""p1fix S19: verdict/observability seam (C10, D3-7) + marker v2.

Plan v8 Sprint 19. The verdict/observability layer ONLY: no veto change,
no predicate change, no landing change.

* ``run_clusters`` result gains ``committed_queue_items`` (S13 ``queued``
  summed across clusters INCLUDING failed ones -- present ONLY when the
  job landed queue items, DEC-B34) + ``failed_cluster_committed`` (the
  subset from failed clusters) + ``metadata_parked_count`` /
  ``metadata_parked_points`` (S12 carriers, already landed) +
  ``subjects_dropped`` (DEC-D6: present whenever any cluster reports the
  key, else absent). Accumulation is UNCONDITIONAL at the DEC-D12 site
  (immediately after ``stats = stats or {}``), so cap/deferred/paused
  clusters count too. The failed subset follows the elif-chain
  precedence: a deferred/paused/cap cluster is not a failed cluster.
* ``error_cause``: failure-only passthrough of ``error_name``, pinned
  immediately before ``return result`` (DEC-B60(b)). NOT sourced from
  ``_classify_error``; NOT written to the accounting book.
* Marker v2, EXCEPTION-PATH-ONLY (DEC-A5): ``write_failed_final`` gains
  ``counts`` + ``exception_excluded_clusters``; soft failures reach
  ``write_final`` with NO marker. The exclusion count is computed from
  ``current_cid`` vs ``last_accumulated_cid`` (DEC-C25/DEC-F5/DEC-G3).

Scope notes (honest boundaries, not gaps in disguise):

* The runner main loop is NOT driven: it needs a live :8082 for apply.
  The benchmark drives the real phase entry points (real worker + real
  ``run_clusters`` + real ``handle_qjobs_apply_all``) plus the real
  runner retry/normalize/predicate chain with a stubbed worker binary.
  The main loop's continue-before-apply is pre-existing, unchanged by
  S19, and its gate expression was pinned by S18.
* Pass mappings are hand-built (the S13 pattern); ``build_clusters``
  itself is unchanged worker code covered by S12. Pass-2 selection
  uses the REAL pending clause (``_METADATA_PENDING``), so parked
  points are excluded exactly as production excludes them.
* The veto test pins the veto's INPUT (phase failure), the stranded
  state, and the recovery -- not the runner's ``continue`` itself.

Harness notes: the 6-error mix that fails a cluster is the PROVEN S17
shape (HTTP 500/429, TimeoutError, refused URLError, envelope error,
HTTP 400 -- all six attempted, ``cluster_failed`` set, no break). The
breaker-classify env is set (S17 precedent) so classification runs.
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import time
import types
import urllib.error as ue
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "bin", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(_path))

from clm_lib.qnight_accounting import account, load_book  # noqa: E402
from clm_lib.schema import ensure_schema  # noqa: E402

QBIN = ROOT / "qsleep" / "bin"
METADATA_PATH = QBIN / "clm_qtask_metadata.py"
RUNNER_PATH = QBIN / "clm_qnight_runner.py"
_MODULE_NAME = "test_p1fix_s19_verdict_module"
_COMMON_NAME = "_qnight_common_s19"
_RUNNER_NAME = "s19_verdict_runner"
_MISSING = object()
URL = "http://unused"
NOW = "2026-11-18T00:00:00+00:00"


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


def _load_runner() -> Any:
    spec = importlib.util.spec_from_file_location(_RUNNER_NAME, RUNNER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_RUNNER_NAME] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(_RUNNER_NAME, None)
    return module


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
        yield qc, j, queue
    finally:
        try:
            j.cleanup(release_after=False)
        except Exception:
            pass


@pytest.fixture
def job_factory():
    """Build fresh QNightJobs (one per pass) with isolated ledgers."""
    jobs = []

    def make(qc, db, tmp_path, tag):
        ledger = tmp_path / tag / "ledger"
        queue = tmp_path / tag / "queue"
        ledger.mkdir(parents=True)
        queue.mkdir(parents=True)
        j = qc.QNightJob("metadata", db=db, ledger=ledger, queue=queue)
        jobs.append(j)
        return j, ledger, queue

    yield make
    for j in jobs:
        try:
            j.cleanup(release_after=False)
        except Exception:
            pass


@pytest.fixture
def runner(monkeypatch, tmp_path):
    mod = _load_runner()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    monkeypatch.setattr(mod, "LEDGER", ledger)
    monkeypatch.setattr(mod, "qpause_requested", lambda: False)
    yield mod


class _BusyLease:
    """A lease manager that never grants: every cluster is lease-busy."""

    def acquire(self, *args, **kwargs):
        return False

    def release(self, *args, **kwargs):
        return None

    def renew(self, *args, **kwargs):
        return None


class _FlakyConn:
    """Wraps a real connection; the FIRST commit() raises (DEC-F5)."""

    def __init__(self, real):
        object.__setattr__(self, "_real", real)
        object.__setattr__(self, "_failed", False)

    def commit(self):
        if not self._failed:
            object.__setattr__(self, "_failed", True)
            raise sqlite3.OperationalError("fault: commit")
        return self._real.commit()

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_real"), name)

    def __setattr__(self, name, value):
        if name in ("_real", "_failed"):
            object.__setattr__(self, name, value)
        else:
            setattr(object.__getattribute__(self, "_real"), name, value)


def _http_error(code, msg):
    return ue.HTTPError(URL, code, msg, Message(), None)


def _envelope_error():
    # Mimics _post_chat: the envelope failure is RAISED with error_class
    # set on the exception, never produced by _classify_error (DEC-B31).
    exc = ValueError("garbage envelope: not json")
    setattr(exc, "error_class", "envelope_error")
    return exc


def _parse_failure(metadata, excerpt="not json"):
    return metadata.ParseFailure({"parse_attempts": 2, "last_error": "parse_failure",
                                  "subjects_dropped": 0, "error_excerpt": excerpt})


def _six_mix(pids):
    """The proven S17 6-error mix, keyed by pid in attempt order."""
    assert len(pids) == 6
    return {
        pids[0]: _http_error(500, "boom one"),
        pids[1]: _http_error(429, "slow down"),
        pids[2]: TimeoutError("slow"),
        pids[3]: ue.URLError(ConnectionRefusedError("refused")),
        pids[4]: _envelope_error(),
        pids[5]: _http_error(400, "bad"),
    }


def _pid_from_args(args):
    return int(str(args[2]).rsplit(" ", 1)[1])


def _pid_stub(answers):
    """Pid-keyed enrich_one stub: listed pids raise, the rest succeed
    with a distinct subject per pid (so apply assertions can check
    subject updates)."""

    def enrich(*args, **kwargs):
        pid = _pid_from_args(args)
        answer = answers.get(pid)
        if isinstance(answer, Exception):
            raise answer
        return ({"subjects": ["enriched-%d" % pid], "tags": ["t%d" % pid],
                 "aliases": [], "confidence": 0.8},
                {"parse_attempts": 1, "last_error": "",
                 "subjects_dropped": 0, "error_excerpt": ""})

    return enrich


def _make_db(path, n):
    """ensure_schema file DB + raw_turn + n points with distinct texts."""
    conn = sqlite3.connect(path)
    ensure_schema(conn)
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,user_prompt,"
        "assistant_response,content_hash,created_at) VALUES('codex','s','p','x','u','a',?,?)",
        ("h1", NOW),
    )
    conn.executemany(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,subtopic,point,"
        "point_type,evidence_snippet,tags,deleted_at,confidence,verify_status,"
        "created_at) VALUES(?,?,?,?,?,?,?,?,NULL,?,?,?)",
        [(i, 1, "general", "", "point %d" % i, "extractive",
          "evidence %d" % i, "[]", 0.5, "ok", NOW)
         for i in range(1, n + 1)],
    )
    conn.commit()
    conn.close()
    return path


def _queue_state(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return {r[0]: (r[1], r[2]) for r in conn.execute(
            "SELECT queue_id, status, applied_point_id FROM review_queue")}
    finally:
        conn.close()


def _point_state(db_path, pid):
    conn = sqlite3.connect(db_path)
    try:
        row = conn.execute(
            "SELECT subject, verify_status FROM distilled_points WHERE id=?",
            (pid,)).fetchone()
        assert row is not None
        return (row[0], row[1])
    finally:
        conn.close()


def _pending_pids(metadata, db_path):
    """The REAL pending clause: what production would offer next."""
    conn = sqlite3.connect(db_path)
    try:
        return [r[0] for r in conn.execute(
            "SELECT dp.id FROM distilled_points dp WHERE "
            + metadata._METADATA_PENDING + " ORDER BY dp.id",
            metadata._METADATA_PENDING_PARAMS)]
    finally:
        conn.close()


def _load_routes(db_path, log):
    """Load routes_write.py under a unique name, wired to a scratch DB."""
    from datetime import datetime, timezone

    spec = importlib.util.spec_from_file_location(
        "rw_s19_test", ROOT / "bin" / "clm_lib" / "routes_write.py"
    )
    assert spec is not None and spec.loader is not None
    mod: Any = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod._bind_api_globals = lambda: None
    mod._ensure_review_table = lambda c: None
    mod.json = json
    mod.datetime = datetime
    mod.timezone = timezone
    mod._table_columns = lambda c, t: {
        str(row[1]) for row in c.execute(f"PRAGMA table_info({t})")
    }
    mod.connect = lambda: sqlite3.connect(db_path)
    mod._apply_log = lambda line: log.append(line)
    return mod


def _wire_apply_all(mod, home):
    mod.HOME = str(home)
    mod._qpause_requested = lambda: False
    mod.SERVER_GENERATION = "live-gen-1"


def _apply_all(mod):
    return mod.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})


def _final_files(queue_dir):
    return sorted(Path(queue_dir).glob("*-final-*.jsonl"))


def _final_lines(path):
    return Path(path).read_text(encoding="utf-8").splitlines()


def _markers(lines):
    return [json.loads(line) for line in lines
            if "_qnight_final_marker" in line]


def test_veto_recovery_next_clean_pass(monkeypatch, metadata, job_factory, tmp_path):
    """A failed phase strands its successes in the queue (the veto holds:
    nothing applied); the next clean pass's apply_all applies them all.
    Pass 1 shape mirrors pass 24236: one failed cluster, 11 successes."""
    db = tmp_path / "veto.db"
    _make_db(db, 17)
    qc = _load_common()
    answers = _six_mix([12, 13, 14, 15, 16, 17])
    monkeypatch.setattr(metadata, "enrich_one", _pid_stub(answers))
    j1, _ledger1, queue1 = job_factory(qc, str(db), tmp_path, "pass1")
    process1 = metadata.make_process_fn(URL, {"meta-b0": list(range(1, 18))}, j1)
    res1 = j1.run_clusters(["meta-b0"], process1, track_processed=False)
    assert res1["ok"] is False
    assert res1["error_name"] == "CLUSTER_FAILURES"
    assert res1["error_cause"] == "CLUSTER_FAILURES"
    assert res1["committed_queue_items"] == 11
    assert res1["failed_cluster_committed"] == 11
    assert res1["metadata_parked_count"] == 0
    assert res1["metadata_parked_points"] == []
    assert res1["subjects_dropped"] == 0
    assert res1["candidates"] == 0  # finals dropped the stranded successes
    assert len(res1["failed_clusters"]) == 1
    # Soft path: one final file, empty, with NO marker line.
    finals1 = _final_files(queue1)
    assert len(finals1) == 1
    assert _final_lines(finals1[0]) == []
    # Veto holds: the 11 rows sit pending, points untouched.
    state1 = _queue_state(db)
    assert len(state1) == 11
    assert set(state1) == {"metadata_enrich__dp_%d" % i for i in range(1, 12)}
    assert all(v == ("pending", None) for v in state1.values())
    assert _point_state(db, 1) == ("general", "ok")
    # Pass 2: the pending clause offers the failed points; a clean run
    # lands them, then apply_all applies ALL orphans.
    pending = _pending_pids(metadata, db)
    assert set(pending) >= {12, 13, 14, 15, 16, 17}
    monkeypatch.setattr(metadata, "enrich_one", _pid_stub({}))
    j2, _ledger2, _queue2 = job_factory(qc, str(db), tmp_path, "pass2")
    process2 = metadata.make_process_fn(URL, {"meta-b0": pending}, j2)
    res2 = j2.run_clusters(["meta-b0"], process2, track_processed=False)
    assert res2["ok"] is True
    assert "error_cause" not in res2
    assert res2["committed_queue_items"] == 6
    assert res2["failed_cluster_committed"] == 0
    log: list[str] = []
    mod = _load_routes(db, log)
    _wire_apply_all(mod, tmp_path)
    res_all = _apply_all(mod)
    assert res_all["applied"] == 17
    state2 = _queue_state(db)
    assert len(state2) == 17
    for pid in range(1, 18):
        assert state2["metadata_enrich__dp_%d" % pid] == ("applied", pid)
        subject, verify = _point_state(db, pid)
        assert subject == "enriched-%d" % pid
        assert verify == "metadata_reviewed"


def test_poison_break_restores_apply(monkeypatch, metadata, job_factory, tmp_path):
    """A parked point breaks the poison loop: the phase stays ok, and
    apply runs in the SAME pass. The park row itself is untouched."""
    db = tmp_path / "poison.db"
    _make_db(db, 6)
    qc = _load_common()
    answers = {3: _parse_failure(metadata, "poison json")}
    monkeypatch.setattr(metadata, "enrich_one", _pid_stub(answers))
    j, _ledger, _queue = job_factory(qc, str(db), tmp_path, "pass1")
    process = metadata.make_process_fn(
        URL, {"meta-b0": [1, 2, 3, 4, 5, 6]}, j)
    res = j.run_clusters(["meta-b0"], process, track_processed=False)
    assert res["ok"] is True
    assert "error_cause" not in res
    assert "failed_clusters" not in res
    assert res["committed_queue_items"] == 5
    assert res["failed_cluster_committed"] == 0
    assert res["metadata_parked_count"] == 1
    assert res["metadata_parked_points"] == [3]
    assert res["subjects_dropped"] == 0
    assert res["candidates"] == 5
    state = _queue_state(db)
    park_qids = [qid for qid in state if qid.startswith("metadata_park__")]
    assert len(park_qids) == 1
    assert state[park_qids[0]][0] == "parked"
    log: list[str] = []
    mod = _load_routes(db, log)
    _wire_apply_all(mod, tmp_path)
    res_all = _apply_all(mod)
    assert res_all["applied"] == 5
    state2 = _queue_state(db)
    assert state2[park_qids[0]][0] == "parked"
    for pid in (1, 2, 4, 5, 6):
        assert state2["metadata_enrich__dp_%d" % pid] == ("applied", pid)
        assert _point_state(db, pid)[1] == "metadata_reviewed"
    assert _point_state(db, 3) == ("general", "ok")


def test_verdict_carries_cause_without_book_change(metadata, job_factory, tmp_path):
    """error_cause is the failure-only passthrough of error_name on every
    failure shape, never the classified kind; the accounting book keeps
    cause null; _failure_payload carries neither committed key (SC-4)."""
    qc = _load_common()
    # (a) Failed cluster: the verdict name, NOT the classified kind.
    j1, _, _ = job_factory(qc, ":memory:", tmp_path, "failed")
    res = j1.run_clusters(["c1"], lambda conn, cid: ([], {
        "candidates": 0, "attempted": 2, "errors": 2,
        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=2 errors=2",
        "error_entries": [{"error_class": "http_5xx_other", "excerpt": "boom", "point_ref": 1},
                          {"error_class": "http_5xx_other", "excerpt": "boom2", "point_ref": 2}],
        "error_kinds": ["http_5xx_other"],
        "queued": 4, "metadata_parked_count": 0,
        "metadata_parked_points": [], "subjects_dropped": 1}),
        track_processed=False)
    assert res["ok"] is False
    assert res["error_name"] == "CLUSTER_FAILURES"
    assert res["error_cause"] == "CLUSTER_FAILURES"
    assert res["error_cause"] != "http_5xx_other"
    assert res["committed_queue_items"] == 4
    assert res["failed_cluster_committed"] == 4
    # (b) Deferred cluster carrying a failure signal: the deferred arm
    # wins -- its queued items count, but not in the failed subset.
    j2, _, _ = job_factory(qc, ":memory:", tmp_path, "deferred")
    res_d = j2.run_clusters(["c1"], lambda conn, cid: ([], {
        "candidates": 0, "deferred": True,
        "error_name": "MODEL_UNAVAILABLE", "reason": "model down",
        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1",
        "error_entries": [{"error_class": "http_5xx_other", "excerpt": "x", "point_ref": 9}],
        "error_kinds": ["http_5xx_other"],
        "queued": 2, "metadata_parked_count": 0,
        "metadata_parked_points": []}),
        track_processed=False)
    assert res_d["ok"] is False
    assert res_d["deferred"] is True
    assert res_d["error_name"] == "MODEL_UNAVAILABLE"
    assert res_d["error_cause"] == "MODEL_UNAVAILABLE"
    assert res_d["committed_queue_items"] == 2
    assert res_d["failed_cluster_committed"] == 0
    assert "failed_clusters" not in res_d
    assert "error_histogram" not in res_d
    # (c) Failed then deferred: the deferred error_name wins the pin.
    j3, _, _ = job_factory(qc, ":memory:", tmp_path, "combo")

    def combo_process(conn, cid):
        if cid == "c1":
            return [], {"candidates": 0,
                        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1",
                        "error_entries": [], "error_kinds": [], "queued": 1,
                        "metadata_parked_count": 0, "metadata_parked_points": []}
        return [], {"candidates": 0, "deferred": True,
                    "error_name": "MODEL_UNAVAILABLE", "reason": "model down",
                    "queued": 0, "metadata_parked_count": 0,
                    "metadata_parked_points": []}

    res_c = j3.run_clusters(["c1", "c2"], combo_process, track_processed=False)
    assert res_c["ok"] is False
    assert res_c["error_name"] == "MODEL_UNAVAILABLE"
    assert res_c["error_cause"] == "MODEL_UNAVAILABLE"
    assert len(res_c["failed_clusters"]) == 1
    assert res_c["committed_queue_items"] == 1
    assert res_c["failed_cluster_committed"] == 1
    # (d) Lease-busy: no cluster runs; LEASE_BUSY carries; no B34 keys.
    j4, _, _ = job_factory(qc, ":memory:", tmp_path, "leasebusy")
    j4.lease = _BusyLease()
    calls = []

    def counting_process(conn, cid):
        calls.append(cid)
        return [], {}

    res_l = j4.run_clusters(["c1", "c2"], counting_process, track_processed=False)
    assert calls == []
    assert res_l["ok"] is False
    assert res_l["error_name"] == "LEASE_BUSY"
    assert res_l["error_cause"] == "LEASE_BUSY"
    assert res_l["lease_busy"] == 2
    assert "committed_queue_items" not in res_l
    assert "failed_cluster_committed" not in res_l
    # (e) Clean run: no error_cause key at all.
    j5, _, _ = job_factory(qc, ":memory:", tmp_path, "clean")
    res_ok = j5.run_clusters(["c1"], lambda conn, cid: (
        [{"dp": 1}], {"candidates": 1, "queued": 1,
                     "metadata_parked_count": 0, "metadata_parked_points": []}),
        track_processed=False)
    assert res_ok["ok"] is True
    assert "error_cause" not in res_ok
    assert "error_name" not in res_ok
    assert res_ok["candidates"] == 1
    assert res_ok["committed_queue_items"] == 1
    assert res_ok["failed_cluster_committed"] == 0
    # (f) Cap-only run: ok stays True, no error_cause.
    j6, _, _ = job_factory(qc, ":memory:", tmp_path, "caponly")
    res_cap = j6.run_clusters(["c1"], lambda conn, cid: ([], {
        "candidates": 0, "stopped_by_cap": True, "suppressed_errors": 3,
        "queued": 2, "metadata_parked_count": 0, "metadata_parked_points": []}),
        track_processed=False)
    assert res_cap["ok"] is True
    assert "error_cause" not in res_cap
    assert res_cap["stopped_by_cap"] is True
    assert res_cap["cap_suppressed_errors"] == 3
    assert res_cap["committed_queue_items"] == 2
    assert res_cap["failed_cluster_committed"] == 0
    # (g) Paused + cluster_failed: the paused arm wins; ok stays True.
    j7, _, _ = job_factory(qc, ":memory:", tmp_path, "paused")
    res_p = j7.run_clusters(["c1"], lambda conn, cid: ([], {
        "candidates": 0, "paused": True,
        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1",
        "queued": 2, "metadata_parked_count": 0, "metadata_parked_points": []}),
        track_processed=False)
    assert res_p["paused"] is True
    assert res_p["ok"] is True
    assert "error_cause" not in res_p
    assert "failed_clusters" not in res_p
    assert res_p["committed_queue_items"] == 2
    assert res_p["failed_cluster_committed"] == 0
    # (h) The accounting book is not a cause store: the failed result
    # above, embedded in a pass record, leaves cause null and writes
    # no error_cause key (F-C14 semantics, accounting :80-91).
    ledger = tmp_path / "book"
    book = load_book(ledger)
    record = {"final": True,
              "summary": {"ok": False, "failed_phases": ["p1_metadata"],
                          "results": {"p1_metadata": res}},
              "timestamp": "2026-11-18T00:00:00+00:00", "run_id": "s19verdict"}
    item = account(ledger, book, "ab" * 16, record, 1, False, time.time(),
                   source="stdout")
    assert item["cause"] is None
    assert "error_cause" not in item
    saved = load_book(ledger)["applied"]["ab" * 16]
    assert saved["cause"] is None
    assert "error_cause" not in saved
    # (i) _failure_payload carries neither committed key (SC-4).
    stub_job = SimpleNamespace(final_items=[{"x": 1}])
    payload = metadata._failure_payload(
        "METADATA_PHASE_ABORT", "boom", stub_job, ":memory:")
    assert set(payload) == {"ok", "error_name", "error", "drained",
                            "incomplete", "candidates", "remaining"}
    assert payload["candidates"] == 1
    assert payload["remaining"] is None


def test_failed_final_marker_v2(job):
    """Marker v2 by direct call: counts -> version 2 + counts + excluded;
    no counts -> the old marker shape exactly; partial dicts default."""
    _qc, j, queue = job
    j.final_items = [{"dp": 1}, {"dp": 2}]
    # (a) Counts provided: exact v2 shape, marker line last.
    before = set(_final_files(queue))
    j.write_failed_final(RuntimeError("boom"), 1,
                         counts={"committed_queue_items": 11,
                                 "failed_cluster_committed": 7,
                                 "metadata_parked_count": 3},
                         exception_excluded_clusters=1)
    fresh = [f for f in _final_files(queue) if f not in before]
    assert len(fresh) == 1
    lines = _final_lines(fresh[0])
    assert len(lines) == 3
    assert json.loads(lines[0]) == {"dp": 1}
    assert json.loads(lines[1]) == {"dp": 2}
    marker = json.loads(lines[2])
    assert marker == {"_qnight_final_marker": "failed", "job": "metadata",
                      "error": "RuntimeError: boom", "candidates": 2,
                      "clusters_completed": 1, "marker_version": 2,
                      "committed_queue_items": 11, "failed_cluster_committed": 7,
                      "metadata_parked_count": 3,
                      "exception_excluded_clusters": 1}
    # (b) No counts: the old marker shape, exactly (direct callers kept).
    before = set(_final_files(queue))
    j.write_failed_final(ValueError("old"), 0)
    fresh = [f for f in _final_files(queue) if f not in before]
    assert len(fresh) == 1
    marker_old = json.loads(_final_lines(fresh[0])[-1])
    assert marker_old == {"_qnight_final_marker": "failed", "job": "metadata",
                          "error": "ValueError: old", "candidates": 2,
                          "clusters_completed": 0}
    # (c) Counts + default excluded: excluded 0 is present.
    before = set(_final_files(queue))
    j.write_failed_final(RuntimeError("c"), 0, counts={
        "committed_queue_items": 0, "failed_cluster_committed": 0,
        "metadata_parked_count": 0})
    fresh = [f for f in _final_files(queue) if f not in before]
    marker_c = json.loads(_final_lines(fresh[0])[-1])
    assert marker_c["marker_version"] == 2
    assert marker_c["exception_excluded_clusters"] == 0
    # (d) Partial counts dict: missing keys default to 0.
    before = set(_final_files(queue))
    j.write_failed_final(RuntimeError("d"), 0,
                         counts={"committed_queue_items": 5})
    fresh = [f for f in _final_files(queue) if f not in before]
    marker_d = json.loads(_final_lines(fresh[0])[-1])
    assert marker_d["committed_queue_items"] == 5
    assert marker_d["failed_cluster_committed"] == 0
    assert marker_d["metadata_parked_count"] == 0


def test_phase_failed_predicate_unchanged(runner):
    """_phase_failed is UNCHANGED: any non-None error fails even if ok is
    True; that is what makes S12's no-error-key success shape work."""
    pf = runner._phase_failed
    assert pf({"ok": True, "error": "boom"}) is True
    assert pf({"ok": True, "error": ""}) is True
    assert pf({"ok": True, "error": None}) is False
    assert pf({"ok": True}) is False
    assert pf({"ok": False}) is True
    assert pf({"ok": False, "error": None}) is True
    assert pf("err: exit=1 tail") is True
    # S12's parked-only success shape: no error key -> not failed.
    assert pf({"ok": True, "candidates": 3, "metadata_parked_count": 1,
               "metadata_parked_points": [7], "committed_queue_items": 3,
               "failed_cluster_committed": 0}) is False


def test_no_processed_markers_from_metadata(monkeypatch, metadata, tmp_path, capsys):
    """The REAL worker main path (main -> track_processed=False) writes
    zero processed_clusters.jsonl markers -- the calibration contract.
    The S19 keys ride the printed payload verbatim."""
    from clm_lib import disk_pressure

    db = tmp_path / "main.db"
    _make_db(db, 3)
    qc = _load_common()
    assert Path(qc.PROCESSED).name == "processed_clusters.jsonl"
    ledger = tmp_path / "qsleep" / "ledger"
    queue = tmp_path / "qsleep" / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    monkeypatch.setattr(disk_pressure, "writer_admission_decision",
                        lambda *args, **kwargs: {"defer": False})
    monkeypatch.setattr(metadata.argparse.ArgumentParser, "parse_args",
                        lambda self: SimpleNamespace(
                            limit=500, db=str(db), model_url="http://unused",
                            release_after=False))
    monkeypatch.setattr(metadata, "other_job_running", lambda name: None)
    monkeypatch.setattr(metadata, "_model_ready", lambda url: (True, ""))
    monkeypatch.setattr(metadata, "enrich_one", _pid_stub({}))
    real_job_cls = metadata.QNightJob

    def _factory(name, db):
        return real_job_cls(name, db=db, ledger=ledger, queue=queue)

    monkeypatch.setattr(metadata, "QNightJob", _factory)
    rc = metadata.main()
    assert rc in (None, 0)
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["candidates"] == 3
    assert payload["committed_queue_items"] == 3
    assert list(tmp_path.rglob("processed_clusters.jsonl")) == []
    finals = _final_files(queue)
    assert len(finals) == 1
    assert len(_final_lines(finals[0])) == 3


def test_marker_exception_path_only(job_factory, tmp_path):
    """Soft failure -> NO marker line, counts in the result JSON only.
    Exception path -> the marker carries the counts."""
    qc = _load_common()
    # (a) Soft failure.
    j1, _, queue1 = job_factory(qc, ":memory:", tmp_path, "soft")
    res = j1.run_clusters(["c1"], lambda conn, cid: ([], {
        "candidates": 0,
        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1",
        "error_entries": [], "error_kinds": [], "queued": 4,
        "metadata_parked_count": 1, "metadata_parked_points": [9]}),
        track_processed=False)
    assert res["ok"] is False
    assert res["committed_queue_items"] == 4
    assert res["metadata_parked_count"] == 1
    finals = _final_files(queue1)
    assert len(finals) == 1
    assert _markers(_final_lines(finals[0])) == []
    # (b) Exception path.
    j2, _, queue2 = job_factory(qc, ":memory:", tmp_path, "exc")

    def raising(conn, cid):
        if cid == "c1":
            return [{"dp": 1}], {"candidates": 1, "queued": 2,
                                 "metadata_parked_count": 0,
                                 "metadata_parked_points": []}
        raise RuntimeError("mid-run boom")

    with pytest.raises(RuntimeError, match="mid-run boom"):
        j2.run_clusters(["c1", "c2"], raising, track_processed=False)
    finals2 = _final_files(queue2)
    assert len(finals2) == 1
    markers = _markers(_final_lines(finals2[0]))
    assert len(markers) == 1
    assert markers[0]["_qnight_final_marker"] == "failed"
    assert markers[0]["marker_version"] == 2
    assert markers[0]["committed_queue_items"] == 2
    assert markers[0]["exception_excluded_clusters"] == 1


def test_exception_path_counts_excluded(monkeypatch, job_factory, tmp_path):
    """DEC-C25/DEC-F5/DEC-G3: a mid-cluster exception excludes the current
    cluster (noted in the marker); a post-accumulation exception includes
    the counts (excluded 0); a first-cluster exception notes excluded 1
    and propagates the original unchanged. No partial-stats recovery."""
    qc = _load_common()
    # (a) Mid-cluster: c1's counts are in the marker; c2 excluded.
    j1, _, queue1 = job_factory(qc, ":memory:", tmp_path, "mid")

    def mid_process(conn, cid):
        if cid == "c1":
            return [{"dp": 1}, {"dp": 2}], {
                "candidates": 2, "queued": 5, "metadata_parked_count": 1,
                "metadata_parked_points": [7], "subjects_dropped": 2}
        raise RuntimeError("c2 dies")

    with pytest.raises(RuntimeError, match="c2 dies"):
        j1.run_clusters(["c1", "c2"], mid_process, track_processed=False)
    marker = _markers(_final_lines(_final_files(queue1)[0]))[0]
    assert marker["committed_queue_items"] == 5
    assert marker["failed_cluster_committed"] == 0
    assert marker["metadata_parked_count"] == 1
    assert marker["exception_excluded_clusters"] == 1
    assert marker["candidates"] == 2
    assert marker["clusters_completed"] == 1
    assert marker["marker_version"] == 2
    # (b) Post-accumulation commit failure: counts INCLUDED, excluded 0.
    import clm_lib.writer_admission as wad

    real_connect = wad.connect_writer

    def flaky_connect(*args, **kwargs):
        return _FlakyConn(real_connect(*args, **kwargs))

    with monkeypatch.context() as mp:
        mp.setattr(wad, "connect_writer", flaky_connect)
        j2, _, queue2 = job_factory(qc, ":memory:", tmp_path, "commitfail")
        with pytest.raises(sqlite3.OperationalError, match="fault: commit"):
            j2.run_clusters(["c1"], lambda conn, cid: ([{"dp": 1}], {
                "candidates": 1, "queued": 3, "metadata_parked_count": 0,
                "metadata_parked_points": []}), track_processed=False)
    marker2 = _markers(_final_lines(_final_files(queue2)[0]))[0]
    assert marker2["committed_queue_items"] == 3
    assert marker2["exception_excluded_clusters"] == 0
    assert marker2["marker_version"] == 2
    # (c) First-cluster exception: excluded 1, counts zero, original
    # propagates unchanged (type AND message).
    j3, _, queue3 = job_factory(qc, ":memory:", tmp_path, "first")

    def first_process(conn, cid):
        raise KeyError("first cluster dies")

    with pytest.raises(KeyError) as caught:
        j3.run_clusters(["c1", "c2"], first_process, track_processed=False)
    assert str(caught.value) == "'first cluster dies'"
    marker3 = _markers(_final_lines(_final_files(queue3)[0]))[0]
    assert marker3["committed_queue_items"] == 0
    assert marker3["failed_cluster_committed"] == 0
    assert marker3["metadata_parked_count"] == 0
    assert marker3["exception_excluded_clusters"] == 1
    assert marker3["candidates"] == 0
    assert marker3["clusters_completed"] == 0
    # (d) Post-accumulation mark_processed failure: counts INCLUDED.
    def _raising_mark(*args, **kwargs):
        raise OSError("mark failed")

    monkeypatch.setattr(qc, "mark_processed", _raising_mark)
    j4, _, queue4 = job_factory(qc, ":memory:", tmp_path, "markfail")
    with pytest.raises(OSError, match="mark failed"):
        j4.run_clusters(["c1"], lambda conn, cid: ([{"dp": 1}], {
            "candidates": 1, "queued": 4, "metadata_parked_count": 0,
            "metadata_parked_points": []}), track_processed=True)
    marker4 = _markers(_final_lines(_final_files(queue4)[0]))[0]
    assert marker4["committed_queue_items"] == 4
    assert marker4["exception_excluded_clusters"] == 0


def test_subjects_dropped_phase_sum(job_factory, tmp_path):
    """DEC-D6: the phase total is the sum over clusters that report the
    key (failed clusters included); absent everywhere -> absent."""
    qc = _load_common()
    j, _, _ = job_factory(qc, ":memory:", tmp_path, "sum")

    def process(conn, cid):
        stats = {"c1": {"subjects_dropped": 3},
                 "c2": {"subjects_dropped": 0},
                 "c3": {},
                 "c4": {"subjects_dropped": 2,
                        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1",
                        "error_entries": [], "error_kinds": []}}[cid]
        base = {"candidates": 0, "queued": 0, "metadata_parked_count": 0,
                "metadata_parked_points": []}
        base.update(stats)
        return [], base

    res = j.run_clusters(["c1", "c2", "c3", "c4"], process,
                         track_processed=False)
    assert res["subjects_dropped"] == 5
    assert "committed_queue_items" not in res  # zero total -> B34 omits
    # Control: no cluster reports the key -> absent.
    j2, _, _ = job_factory(qc, ":memory:", tmp_path, "absent")
    res2 = j2.run_clusters(["c1"], lambda conn, cid: ([], {
        "candidates": 0, "queued": 0, "metadata_parked_count": 0,
        "metadata_parked_points": []}), track_processed=False)
    assert "subjects_dropped" not in res2
    # None value: reported, contributes 0.
    j3, _, _ = job_factory(qc, ":memory:", tmp_path, "none")
    res3 = j3.run_clusters(["c1"], lambda conn, cid: ([], {
        "candidates": 0, "queued": 0, "metadata_parked_count": 0,
        "metadata_parked_points": [], "subjects_dropped": None}),
        track_processed=False)
    assert res3["subjects_dropped"] == 0


def test_mixed_fixture_pins_carrier_and_histogram_scope(job_factory, tmp_path):
    """DEC-D12: one failed cluster + one cap-stopped cluster carrying a
    failure signal. Histogram scope is failed-only; carrier totals cover
    BOTH clusters; the failed subset follows elif precedence (the cap
    arm wins, so the cap cluster's queued items are NOT in it)."""
    qc = _load_common()
    j, _, _ = job_factory(qc, ":memory:", tmp_path, "mixed")

    def process(conn, cid):
        if cid == "c1":
            return [], {"candidates": 0, "queued": 2,
                        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=2 errors=2",
                        "error_entries": [{"error_class": "http_429", "excerpt": "slow", "point_ref": 1},
                                          {"error_class": "timeout_deadline", "excerpt": "slow", "point_ref": 2}],
                        "error_kinds": ["http_429", "timeout_deadline"],
                        "metadata_parked_count": 1, "metadata_parked_points": [11],
                        "subjects_dropped": 1}
        return [], {"candidates": 0, "queued": 3, "stopped_by_cap": True,
                    "suppressed_errors": 4,
                    "cluster_failed": "MODEL_REQUEST_FAILURES attempted=3 errors=3",
                    "error_entries": [{"error_class": "http_5xx_other", "excerpt": "boom", "point_ref": 21},
                                      {"error_class": "http_5xx_other", "excerpt": "boom", "point_ref": 22},
                                      {"error_class": "http_4xx", "excerpt": "bad", "point_ref": 23}],
                    "error_kinds": ["http_4xx", "http_5xx_other"],
                    "metadata_parked_count": 2, "metadata_parked_points": [21, 22],
                    "subjects_dropped": 2}

    res = j.run_clusters(["c1", "c2"], process, track_processed=False)
    # Histogram scope: FAILED clusters only.
    assert res["error_histogram"] == {"http_429": 1, "timeout_deadline": 1}
    assert res["failed_error_total"] == 2
    assert [e["cluster"] for e in res["failed_clusters"]] == ["c1"]
    assert res["cap_suppressed_errors"] == 4
    assert res["stopped_by_cap"] is True
    # Carrier totals: BOTH clusters, in cluster order.
    assert res["committed_queue_items"] == 5
    assert res["failed_cluster_committed"] == 2
    assert res["metadata_parked_count"] == 3
    assert res["metadata_parked_points"] == [11, 21, 22]
    assert res["subjects_dropped"] == 3
    assert res["error_cause"] == "CLUSTER_FAILURES"


def test_benchmark_two_pass_runner_replay(monkeypatch, metadata, runner,
                                          job_factory, tmp_path):
    """Two-pass replay on a scratch DB (~30 points, 3 clusters). Pass 1
    poisoned: veto holds, counts in JSON, no marker on the soft path,
    queue holds orphans, park lands. Exception-path variant: the marker
    records counts. Pass 2 clean: apply_all applies the orphans,
    asserted via DB state. Runner leg: the real pass-1 JSON through
    the real retry/normalize/predicate chain. No timing bound."""
    db = tmp_path / "bench.db"
    _make_db(db, 30)
    qc = _load_common()
    # Pass 1: A parks one point; B fails with 4 successes; C clean.
    answers = {5: _parse_failure(metadata, "bench poison")}
    answers.update(_six_mix([15, 16, 17, 18, 19, 20]))
    monkeypatch.setattr(metadata, "enrich_one", _pid_stub(answers))
    mapping = {"meta-b0": list(range(1, 11)),
               "meta-b1": list(range(11, 21)),
               "meta-b2": list(range(21, 31))}
    j1, _, queue1 = job_factory(qc, str(db), tmp_path, "pass1")
    process1 = metadata.make_process_fn(URL, mapping, j1)
    res1 = j1.run_clusters(["meta-b0", "meta-b1", "meta-b2"], process1,
                           track_processed=False)
    assert res1["ok"] is False
    assert res1["error_cause"] == "CLUSTER_FAILURES"
    assert res1["committed_queue_items"] == 23
    assert res1["failed_cluster_committed"] == 4
    assert res1["metadata_parked_count"] == 1
    assert res1["metadata_parked_points"] == [5]
    assert res1["subjects_dropped"] == 0
    assert res1["candidates"] == 19
    assert [e["cluster"] for e in res1["failed_clusters"]] == ["meta-b1"]
    finals1 = _final_files(queue1)
    assert len(finals1) == 1
    assert len(_final_lines(finals1[0])) == 19
    assert _markers(_final_lines(finals1[0])) == []
    # Queue holds orphans; the veto holds (nothing applied).
    state1 = _queue_state(db)
    assert sum(1 for v in state1.values() if v[0] == "pending") == 23
    assert sum(1 for v in state1.values() if v[0] == "parked") == 1
    assert _point_state(db, 11) == ("general", "ok")
    # Park lands: pid 5 is excluded from the pending set; the failed
    # points are offered again.
    pending = _pending_pids(metadata, db)
    assert 5 not in pending
    assert set(pending) >= {15, 16, 17, 18, 19, 20}
    # Exception-path variant on a fresh DB: real landings, then a fault.
    db2 = tmp_path / "bench-variant.db"
    _make_db(db2, 30)
    monkeypatch.setattr(metadata, "enrich_one", _pid_stub({}))
    jv, _, queuev = job_factory(qc, str(db2), tmp_path, "variant")
    real_process = metadata.make_process_fn(URL, mapping, jv)

    def faulting(conn, cid):
        if cid == "meta-b1":
            raise RuntimeError("variant fault")
        return real_process(conn, cid)

    with pytest.raises(RuntimeError, match="variant fault"):
        jv.run_clusters(["meta-b0", "meta-b1", "meta-b2"], faulting,
                        track_processed=False)
    marker_v = _markers(_final_lines(_final_files(queuev)[0]))[0]
    assert marker_v["marker_version"] == 2
    assert marker_v["committed_queue_items"] == 10
    assert marker_v["failed_cluster_committed"] == 0
    assert marker_v["metadata_parked_count"] == 0
    assert marker_v["exception_excluded_clusters"] == 1
    assert marker_v["candidates"] == 10
    assert marker_v["clusters_completed"] == 1
    # Pass 2: clean; apply_all applies the orphans + the retried points.
    monkeypatch.setattr(metadata, "enrich_one", _pid_stub({}))
    j2, _, _ = job_factory(qc, str(db), tmp_path, "pass2")
    process2 = metadata.make_process_fn(URL, {"meta-b0": pending}, j2)
    res2 = j2.run_clusters(["meta-b0"], process2, track_processed=False)
    assert res2["ok"] is True
    assert "error_cause" not in res2
    assert res2["committed_queue_items"] == 6
    assert res2["failed_cluster_committed"] == 0
    log: list[str] = []
    mod = _load_routes(db, log)
    _wire_apply_all(mod, tmp_path)
    res_all = _apply_all(mod)
    assert res_all["applied"] == 29
    state2 = _queue_state(db)
    for pid in list(range(1, 5)) + list(range(6, 31)):
        assert state2["metadata_enrich__dp_%d" % pid] == ("applied", pid)
        assert _point_state(db, pid)[1] == "metadata_reviewed"
    park_qids = [qid for qid in state2 if qid.startswith("metadata_park__")]
    assert len(park_qids) == 1 and state2[park_qids[0]][0] == "parked"
    assert _point_state(db, 5) == ("general", "ok")
    # Runner leg: the real pass-1 JSON through the real
    # retry/normalize/predicate chain with a stubbed worker binary.
    canned = json.dumps(res1, ensure_ascii=False)
    monkeypatch.setattr(runner, "_run_with_watchdog", lambda *a, **k: canned)
    result, retries, attempts = runner._run_phase_with_retry(
        ["unused"], "metadata", "p1_metadata", lambda _s: None)
    assert retries == 0
    assert attempts == [canned]
    norm = runner._normalize_phase_result(result)
    assert norm["committed_queue_items"] == 23
    assert norm["failed_cluster_committed"] == 4
    assert norm["error_cause"] == "CLUSTER_FAILURES"
    assert runner._phase_failed(result) is True
    canned_clean = json.dumps(res2, ensure_ascii=False)
    monkeypatch.setattr(runner, "_run_with_watchdog",
                        lambda *a, **k: canned_clean)
    result2, _, _ = runner._run_phase_with_retry(
        ["unused"], "metadata", "p1_metadata", lambda _s: None)
    assert runner._phase_failed(result2) is False
