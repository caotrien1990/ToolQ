"""S21: diagnosability contract + end-to-end reconstruction (X1, D1-12).

Plan v8 Sprint 21. ZERO new production code: this file writes the
contract down (this docstring) and proves it with ONE end-to-end
reconstruction test plus two hardening pins for branches earlier G3b
audits flagged as probe-only/untested (S16-N1, S17-N4).

THE DIAGNOSABILITY CONTRACT
===========================
After a failed cluster, an operator must reconstruct every point's
fate from durable records alone -- never from memory, never from the
model transcript. The four durable record sources, and what each one
proves, are:

1. LOG (``<ledger>/metadata.log``, ``QNightJob.log``): one line per
   attempted point. ``enrich dp=<pid> -> ...`` proves the point
   enriched AND its row landed (the log call sits on the landed branch
   only). ``enrich err id=<pid> <failure>`` proves the point was
   attempted and failed, with the failure string carrying the class
   (``parse_failure: ...`` or ``<error_class>: ...``).
   ``cluster <cid> FAILED ...`` names failed clusters.
2. JSON (the ``run_clusters`` result / pass record): aggregates that
   must reconcile with the per-point records -- ``committed_queue_items``
   (S13 ``queued`` summed over ALL clusters, S19), ``failed_cluster_committed``
   (the failed-cluster subset, S19), ``metadata_parked_count`` /
   ``metadata_parked_points`` (S12 carriers, S19), ``subjects_dropped``
   (S19), ``error_histogram`` / ``failed_error_total`` (S17, over the
   FULL failed-cluster entry lists), ``cap_suppressed_errors`` (S16,
   CAP-HIT-ONLY -- absent when no cap fired), ``error_cause`` (S19,
   failure-only passthrough), and the per-cluster ``failed_clusters``
   records carrying the full ``error_entries`` (S17: ``error_class`` /
   ``excerpt`` / ``point_ref``) + ``error_kinds``.
3. PARK ROWS (``review_queue`` rows with ``status='parked'``, S12):
   durable park receipts. DEC-D4: ``metadata_parked_points`` (the
   carrier) agrees with the park rows with EXACT counts -- no de-dup
   is needed under the exactly-once rule, so the parked-list count ==
   the park-row count and the pid multisets are identical.
4. FINALS (``*-final-*.jsonl`` in the queue dir): the landed items of
   SUCCESSFUL clusters ONLY. Failed/deferred clusters' candidates
   NEVER reach ``final_items`` (``run_clusters`` rolls back and skips
   the extend); their landings are proven by queue rows + the
   ``failed_cluster_committed`` count + the per-point log lines, NOT
   by finals. A finals line therefore proves BOTH landing AND a
   successful cluster; absence of a finals line proves nothing by
   itself.

FATE RULES (each point lands in exactly one bucket):
- LANDED: a ``review_queue`` row (``pending`` before apply, ``applied``
  after) + an ``enrich dp=`` log line; PLUS a finals line iff its
  cluster succeeded.
- PARKED: a park row + membership in ``metadata_parked_points`` + an
  ``enrich err`` log line with a ``parse_failure:`` failure.
- ERRORED (transient): NO row of any kind + NO finals line + an
  ``enrich err`` log line with a non-parse class + an ``error_entries``
  record with ``point_ref`` == the pid.
- No fourth bucket exists in this fixture: no cap, no pause, no
  defer, no dead points, no streak break (the fixture interleaves
  poison with success so the parse streak never exceeds 1, and the
  transient error is HTTP 500, which never counts toward any streak).

COMPOSITION MAP (which sprint owns each record):
S10 per-point log + diagnostics; S16 suppressed errors; S17 error
kinds/entries; S12 park receipts; S13 landing proof (rowcount +
``queued``); S19 verdict carriage (the JSON keys above). If any
composed record goes missing, the reconstruction test FAILS.

Scope notes (honest boundaries, not gaps in disguise):
* The model transport is stubbed (``enrich_one`` with per-pid scripted
  outcomes: valid 2-tuple / raised ``ParseFailure`` / raised HTTP 500).
  The real parse path is owned by S10/S11; S21 composes OUTCOMES.
  Nothing else is stubbed: real worker ``process()``, real
  ``run_clusters``, real ``handle_qjobs_apply_all``, real runner
  normalize/predicate -- all on a scratch DB.
* Pass mappings are hand-built (the S13/S19 pattern); ``build_clusters``
  itself is unchanged worker code covered by S12.
* The runner main loop is NOT driven: it needs a live :8082 for
  apply. The runner leg drives the real ``_normalize_phase_result`` +
  ``_phase_failed`` on the real result (dict AND JSON-string shapes).
  The main loop's gate expression was pinned by S18.
"""

from __future__ import annotations

import importlib.util
import json
import re
import sqlite3
import sys
import time
import types
import urllib.error as ue
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "bin", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(_path))

from clm_lib.schema import ensure_schema  # noqa: E402

QBIN = ROOT / "qsleep" / "bin"
METADATA_PATH = QBIN / "clm_qtask_metadata.py"
RUNNER_PATH = QBIN / "clm_qnight_runner.py"
_MODULE_NAME = "test_p1fix_invariants_module"
_COMMON_NAME = "_qnight_common_s21"
_RUNNER_NAME = "s21_invariants_runner"
_MISSING = object()
URL = "http://unused"
NOW = "2026-11-18T00:00:00+00:00"

_PARK_QID = re.compile(r"^metadata_park__dp_(\d+)__[0-9a-f]{8}$")
_LOG_OK = re.compile(r"^enrich dp=(\d+) -> ")
_LOG_PARSE = re.compile(r"^enrich err id=(\d+) parse_failure: ")
_LOG_TRANSIENT = re.compile(r"^enrich err id=(\d+) http_5xx_other: ")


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


def _http_error(code, msg):
    return ue.HTTPError(URL, code, msg, Message(), None)


def _parse_failure(metadata, excerpt="not json"):
    return metadata.ParseFailure({"parse_attempts": 2, "last_error": "parse_failure",
                                  "subjects_dropped": 0, "error_excerpt": excerpt})


def _pid_from_args(args):
    return int(str(args[2]).rsplit(" ", 1)[1])


def _script_stub(answers, dropped):
    """Pid-keyed enrich_one stub: listed pids raise, the rest succeed.

    ``answers`` maps pid -> Exception to raise. ``dropped`` maps pid ->
    subjects_dropped for successes (0 default). Successes return a
    distinct subject per pid so apply assertions can check updates.
    """

    def enrich(*args, **kwargs):
        pid = _pid_from_args(args)
        answer = answers.get(pid)
        if isinstance(answer, Exception):
            raise answer
        return ({"subjects": ["enriched-%d" % pid], "tags": ["t%d" % pid],
                 "aliases": [], "confidence": 0.8},
                {"parse_attempts": 1, "last_error": "",
                 "subjects_dropped": dropped.get(pid, 0), "error_excerpt": ""})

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


def _park_rows(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return [(r[0], r[1]) for r in conn.execute(
            "SELECT queue_id, payload_json FROM review_queue WHERE status='parked'")]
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


def _load_routes(db_path, log):
    """Load routes_write.py under a unique name, wired to a scratch DB."""
    from datetime import datetime, timezone

    spec = importlib.util.spec_from_file_location(
        "rw_s21_test", ROOT / "bin" / "clm_lib" / "routes_write.py"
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


def _log_messages(logf):
    lines = Path(logf).read_text(encoding="utf-8").splitlines()
    return [line.split("] ", 1)[1] if "] " in line else line for line in lines]


def test_failure_reconstructable_end_to_end(monkeypatch, metadata, runner,
                                            job_factory, tmp_path):
    """2 clusters x 20 points; reconstruct all 40 fates from durable
    records alone (log + JSON + park rows + finals + queue rows).

    Cluster meta-b0 [H,P,H,T]x5 FAILS (5 transient HTTP-500 errors);
    cluster meta-b1 [H,H,H,P]x5 succeeds. The reconstruction below
    reads ONLY the durable records -- the stub script is setup, never
    consulted during reconstruction -- and the derived buckets must
    equal the fixture design exactly.
    """
    db = tmp_path / "invariants.db"
    _make_db(db, 40)
    qc = _load_common()
    # Fixture design (setup): positions, not outcomes.
    c0 = list(range(1, 21))
    c1 = list(range(21, 41))
    poison0 = {c0[i] for i in (1, 5, 9, 13, 17)}
    transient0 = {c0[i] for i in (3, 7, 11, 15, 19)}
    poison1 = {c1[i] for i in (3, 7, 11, 15, 19)}
    healthy0 = set(c0) - poison0 - transient0
    healthy1 = set(c1) - poison1
    answers = {}
    for pid in poison0 | poison1:
        answers[pid] = _parse_failure(metadata)
    for pid in transient0:
        answers[pid] = _http_error(500, "boom")
    dropped = {1: 1, 21: 1, 22: 1}
    monkeypatch.setattr(metadata, "enrich_one", _script_stub(answers, dropped))
    j, _ledger, queue = job_factory(qc, str(db), tmp_path, "pass1")
    process = metadata.make_process_fn(URL, {"meta-b0": c0, "meta-b1": c1}, j)

    started = time.monotonic()
    res = j.run_clusters(["meta-b0", "meta-b1"], process, track_processed=False)

    # ---- Reconstruction, phase 1: read the durable records only. ----
    log_msgs = _log_messages(j.logf)
    log_landed = {int(m.group(1)) for m in (_LOG_OK.match(x) for x in log_msgs) if m}
    log_parse = {int(m.group(1)) for m in (_LOG_PARSE.match(x) for x in log_msgs) if m}
    log_transient = {int(m.group(1)) for m in (_LOG_TRANSIENT.match(x) for x in log_msgs) if m}
    state = _queue_state(db)
    landed_pids = {int(qid.rsplit("__dp_", 1)[1])
                   for qid, (status, _applied) in state.items()
                   if qid.startswith("metadata_enrich__dp_")}
    park_pairs = _park_rows(db)
    park_pids = []
    for qid, payload_json in park_pairs:
        m = _PARK_QID.match(qid)
        assert m, qid
        park_pids.append(int(m.group(1)))
        payload = json.loads(payload_json)
        assert payload["park_version"] == 1, payload
    finals = _final_files(queue)
    assert len(finals) == 1, finals
    final_items = [json.loads(line) for line in
                   Path(finals[0]).read_text(encoding="utf-8").splitlines()]
    assert not [it for it in final_items if "_qnight_final_marker" in it]
    final_pids = {it["target_id"] for it in final_items}
    failed_records = res["failed_clusters"]
    assert len(failed_records) == 1, failed_records
    error_pids = {e["point_ref"] for e in failed_records[0]["errors"]}
    error_classes = {e["error_class"] for e in failed_records[0]["errors"]}

    # ---- Reconstruction, phase 2: the buckets must partition 40/40. ----
    assert landed_pids == healthy0 | healthy1, landed_pids
    assert set(park_pids) == poison0 | poison1, park_pids
    assert error_pids == transient0, error_pids
    assert error_classes == {"http_5xx_other"}, error_classes
    assert landed_pids.isdisjoint(park_pids)
    assert landed_pids.isdisjoint(error_pids)
    assert set(park_pids).isdisjoint(error_pids)
    assert landed_pids | set(park_pids) | error_pids == set(range(1, 41))
    # Log agrees with the buckets, per point.
    assert log_landed == landed_pids, log_landed
    assert log_parse == set(park_pids), log_parse
    assert log_transient == error_pids, log_transient
    # Finals carry ONLY the successful cluster's landings (the finals
    # rule); the failed cluster's 10 landings have no finals lines.
    assert final_pids == healthy1, final_pids
    assert len(final_items) == 15
    assert res["candidates"] == 15
    assert all(it["queue_id"] == "metadata_enrich__dp_%d" % it["target_id"]
               for it in final_items)
    # Cluster verdicts in the log.
    assert any(x.startswith("cluster meta-b0 FAILED") for x in log_msgs)
    assert not any(x.startswith("cluster meta-b1 FAILED") for x in log_msgs)
    assert any("DONE:" in x and "candidates=15" in x for x in log_msgs)

    # ---- Aggregates (JSON) must reconcile with the per-point records. ----
    assert res["ok"] is False
    assert res["error_name"] == "CLUSTER_FAILURES"
    assert res["error_cause"] == "CLUSTER_FAILURES"
    assert res["committed_queue_items"] == 25
    assert res["failed_cluster_committed"] == 10
    assert res["committed_queue_items"] - res["failed_cluster_committed"] == 15
    assert res["metadata_parked_count"] == 10
    # DEC-D4: exact agreement, no de-dup under exactly-once.
    carrier = res["metadata_parked_points"]
    assert len(carrier) == 10
    assert len(set(carrier)) == 10
    assert sorted(carrier) == sorted(park_pids)
    assert res["subjects_dropped"] == 3
    assert res["error_histogram"] == {"http_5xx_other": 5}
    assert res["failed_error_total"] == 5
    assert failed_records[0]["error_kinds"] == ["http_5xx_other"]
    assert failed_records[0]["errors_truncated"] == 0
    assert res["clusters"] == 2
    assert res["completed"] == 1
    assert res["finished"] is False
    assert res["incomplete"] is True
    # S16 CAP-HIT-ONLY: no cap fired, so the key is absent.
    assert "cap_suppressed_errors" not in res
    assert "deferred" not in res or res["deferred"] is False
    # Queue rows: 25 pending candidate rows + 10 park rows, nothing else.
    assert len(state) == 35, state
    assert all(v == ("pending", None) for qid, v in state.items()
               if qid.startswith("metadata_enrich__dp_"))
    assert all(v[0] == "parked" for qid, v in state.items()
               if qid.startswith("metadata_park__"))

    # ---- Runner leg: the verdict + keys survive the runner boundary. ----
    norm_dict = runner._normalize_phase_result(dict(res))
    norm_str = runner._normalize_phase_result(json.dumps(res))
    for norm in (norm_dict, norm_str):
        assert runner._phase_failed(norm) is True
        for key in ("committed_queue_items", "failed_cluster_committed",
                    "metadata_parked_count", "metadata_parked_points",
                    "subjects_dropped", "error_histogram", "failed_error_total",
                    "error_cause"):
            assert norm[key] == res[key], key

    # ---- Apply leg: the real apply path consumes the 25 landings. ----
    log: list[str] = []
    mod = _load_routes(db, log)
    _wire_apply_all(mod, tmp_path)
    res_all = _apply_all(mod)
    assert res_all["applied"] == 25, res_all
    state2 = _queue_state(db)
    for pid in landed_pids:
        assert state2["metadata_enrich__dp_%d" % pid] == ("applied", pid)
        subject, verify = _point_state(db, pid)
        assert subject == "enriched-%d" % pid
        assert verify == "metadata_reviewed"
    # Park rows untouched by apply; errored + parked points untouched.
    assert len(_park_rows(db)) == 10
    for pid in set(park_pids) | error_pids:
        assert _point_state(db, pid) == ("general", "ok")

    elapsed = time.monotonic() - started
    assert elapsed < 120, elapsed


def test_loop_head_cap_emits_zero_suppressed_errors(monkeypatch, tmp_path):
    """S16-N1 hardening pin: when the cap fires at the loop head before
    any cluster runs, the result still carries cap_suppressed_errors
    (0 -- the sum over zero cap-stopped clusters). Pinned by probe
    only in S16; this test pins it. Real mechanism: env-driven spawn
    clock, no patched predicate."""
    qc = _load_common()
    ledger = tmp_path / "qsleep" / "ledger"
    queue = tmp_path / "qsleep" / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "1")
    monkeypatch.setenv("QNIGHT_PHASE_SPAWNED_AT", repr(time.time() - 60))
    j = qc.QNightJob("metadata", db=":memory:", ledger=ledger, queue=queue)
    try:
        calls = []

        def process(conn, cid):
            calls.append(cid)
            return [], {}

        res = j.run_clusters(["c1", "c2"], process, track_processed=False)
    finally:
        try:
            j.cleanup(release_after=False)
        except Exception:
            pass
    assert calls == [], calls
    assert res["stopped_by_cap"] is True
    assert res["cap_suppressed_errors"] == 0
    assert res["cap_sec"] == 1
    assert res["clusters_left"] == 2
    assert res["ok"] is True
    assert res["finished"] is False
    assert res["candidates"] == 0
    finals = _final_files(queue)
    assert len(finals) == 1
    assert Path(finals[0]).read_text(encoding="utf-8") == ""


def test_error_kinds_fallback_derives_from_entries(job_factory, tmp_path):
    """S17-N4 hardening pin: a failed cluster whose stats carry
    error_entries but NO error_kinds key (a legacy producer shape --
    the worker always writes both) falls back to kinds derived from
    the entries. The fallback branch was untested in S17."""
    qc = _load_common()
    j, _ledger, _queue = job_factory(qc, ":memory:", tmp_path, "fallback")
    entries = [
        {"error_class": "http_5xx_other", "excerpt": "boom", "point_ref": 3},
        {"error_class": "http_429", "excerpt": "slow", "point_ref": 5},
    ]
    stats = {"candidates": 0, "attempted": 2, "errors": 2, "paused": False,
             "stopped_by_cap": False, "skipped_dead": 0,
             "cluster_failed": "MODEL_REQUEST_FAILURES attempted=2 errors=2 first=x",
             "parse_stopped": False, "subjects_dropped": 0,
             "metadata_parked_points": [], "metadata_parked_count": 0,
             "queued": 0, "already_queued": 0, "insert_conflict_terminal": 0,
             "qid_conflict_anomaly": 0, "error_entries": entries}

    def process(conn, cid):
        return [], dict(stats)

    res = j.run_clusters(["c1"], process, track_processed=False)
    assert len(res["failed_clusters"]) == 1
    record = res["failed_clusters"][0]
    assert record["error_kinds"] == ["http_429", "http_5xx_other"], record
    assert record["errors"] == entries, record
    assert record["errors_truncated"] == 0
    assert res["error_histogram"] == {"http_429": 1, "http_5xx_other": 1}
    assert res["failed_error_total"] == 2
    assert "committed_queue_items" not in res
    assert res["subjects_dropped"] == 0
