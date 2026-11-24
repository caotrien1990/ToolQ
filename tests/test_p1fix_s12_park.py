"""p1fix S12: durable point park (U-7/C3, HIGH).

Plan v8 Sprint 12. A point that fails parsing for content reasons is
excluded durably, countably, and with expiry: park_point writes a
review_queue row (status 'parked', versioned payload, digest-gated row
identity) with an immediate commit, and the _METADATA_PENDING clause arm
excludes parked rows only while their stored versions equal the current
constants (a version bump releases ALL parks, including permanent ones).
Parking is per-failure (the streak gates the BREAK only); parked points
never enter errors, so a parked-only cluster is success-shaped and the
phase stays ok. Park rows are invisible to apply_all (status filter).

Naming (DEC-B62, binding): park_point, ParkVerdict, metadata_park__,
metadata_parked_*; the concept is metadata_point_park.

Notes: v1 = post-S11 parser baseline (no parks existed before S12, so
S11's parser change needed no version bump; the S10 comment's bump rule
governs the parks era). Tests use time.time()/monotonic freely: the p26
clock inventory scans production paths only (tests/ excluded).
"""
from __future__ import annotations

import importlib.util
import json
import math
import sqlite3
import sys
import time
import types
import urllib.error as ue
from contextlib import closing
from datetime import datetime, timezone
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "bin", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(_path))

from clm_lib.schema import ensure_schema  # noqa: E402

METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"
_MODULE_NAME = "test_p1fix_s12_park_module"
_MISSING = object()
URL = "http://unused"
NOW = datetime.now(timezone.utc).isoformat()
PAST = 946684800  # 2000-01-01: an expired retry_at for fixture manipulation.


def _module(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


c: Any = _module("_s12_common", "qsleep/bin/clm_qnight_common.py")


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


_SCHEMA = """
    CREATE TABLE distilled_points (
        id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT, point TEXT,
        evidence_snippet TEXT, tags TEXT, deleted_at TEXT, confidence REAL,
        verify_status TEXT
    );
    CREATE TABLE review_queue (
        queue_id TEXT PRIMARY KEY, cluster_id TEXT, candidate_type TEXT,
        payload_json TEXT, source_refs_json TEXT, status TEXT, ingested_at TEXT,
        decided_at TEXT, decided_by TEXT, applied_point_id INTEGER
    );
"""


def _park_db(n):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(_SCHEMA)
    conn.executemany(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags,deleted_at,confidence) "
        "VALUES(?,?,?,?,?,?,NULL,0.5)",
        [(i, 10 + i, "general", f"point {i}", f"evidence {i}", "[]")
         for i in range(1, n + 1)],
    )
    conn.commit()
    return conn


def _file_db(tmp_path, name, n):
    path = tmp_path / name
    conn = sqlite3.connect(path)
    conn.executescript(_SCHEMA)
    conn.executemany(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags,deleted_at,confidence) "
        "VALUES(?,?,?,?,?,?,NULL,0.5)",
        [(i, 10 + i, "general", f"point {i}", f"evidence {i}", "[]")
         for i in range(1, n + 1)],
    )
    conn.commit()
    conn.close()
    return path


def _pending(conn, m):
    return [r[0] for r in conn.execute(
        "SELECT dp.id FROM distilled_points dp WHERE " + m._METADATA_PENDING
        + " ORDER BY dp.id", m._METADATA_PENDING_PARAMS)]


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


def _process(m, pids, job=None):
    """make_process_fn(URL, clusters-mapping, job); the mapping drives
    which pids the cluster processes (production builds it via
    build_clusters)."""
    return m.make_process_fn(URL, {"meta-b0": list(pids)}, job or _Job())


def _verdict(m, kind="parse_failure", excerpt="poison", cid="meta-b0"):
    return m.ParkVerdict(
        kind=kind,
        digest_inputs={"parser_version": m.PARSER_VERSION,
                       "prompt_or_schema_version": m.PROMPT_OR_SCHEMA_VERSION,
                       "model_fingerprint": m._effective_model()},
        error_excerpt=excerpt, deciding_cluster=cid)


def _pop(answers):
    """Order-based enrich_one stub (S10 _answers shape): Exception
    answers are RAISED, tuples returned."""
    def _f(*a, **k):
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer
    return _f


def _ok_tuple(subjects, dropped=0):
    return ({"subjects": subjects, "tags": [], "aliases": [], "confidence": 0.8},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": dropped, "error_excerpt": ""})


def _parse_failure(m, excerpt="not json"):
    return m.ParseFailure({"parse_attempts": 2, "last_error": "parse_failure",
                           "subjects_dropped": 0, "error_excerpt": excerpt})


def _park_row(conn, qid=None):
    if qid is None:
        row = conn.execute("SELECT queue_id, payload_json FROM review_queue").fetchone()
    else:
        row = conn.execute(
            "SELECT queue_id, payload_json FROM review_queue WHERE queue_id=?",
            (qid,)).fetchone()
    assert row is not None
    return row[0], json.loads(row[1])


def test_park_receipt_round_trip(metadata, tmp_path):
    """Park -> exclude -> expire (direct retry_at manipulation) -> include
    -> re-park attempts=2 -> 3rd park permanent. DEC-B21: no fake clock;
    the SQL-side unixepoch() arm is unexecutable against one."""
    db = _file_db(tmp_path, "roundtrip.db", 1)
    assert metadata.count_metadata_remaining(str(db)) == 1
    assert metadata.build_clusters(str(db), 20) == {"meta-b0": [1]}
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    metadata.park_point(conn, 1, _verdict(metadata))
    qid, payload = _park_row(conn)
    assert qid.startswith("metadata_park__dp_1__")
    assert payload["attempts"] == 1
    first_parked_at = payload["first_parked_at"]
    assert payload["retry_at"] == first_parked_at + metadata.PARK_RETRY_SECONDS
    assert metadata.count_metadata_remaining(str(db)) == 0
    assert metadata.build_clusters(str(db), 20) == {}
    # Expire: direct retry_at manipulation in the fixture.
    conn.execute("UPDATE review_queue SET payload_json = json_set(payload_json, "
                 "'$.retry_at', ?) WHERE queue_id=?", (PAST, qid))
    conn.commit()
    assert metadata.count_metadata_remaining(str(db)) == 1
    assert metadata.build_clusters(str(db), 20) == {"meta-b0": [1]}
    # Re-park: attempts=2, first_parked_at preserved, excluded again.
    metadata.park_point(conn, 1, _verdict(metadata, excerpt="poison-2"))
    _qid2, payload2 = _park_row(conn)
    assert _qid2 == qid
    assert payload2["attempts"] == 2
    assert payload2["first_parked_at"] == first_parked_at
    assert payload2["error_excerpt"] == "poison-2"
    assert metadata.count_metadata_remaining(str(db)) == 0
    # 3rd park: permanent (now + 10 years), attempts stays 3.
    metadata.park_point(conn, 1, _verdict(metadata, excerpt="poison-3"))
    _qid3, payload3 = _park_row(conn)
    assert payload3["attempts"] == 3
    assert payload3["first_parked_at"] == first_parked_at
    span = payload3["retry_at"] - first_parked_at
    assert metadata.PARK_PERMANENT_SECONDS - 120 <= span <= metadata.PARK_PERMANENT_SECONDS + 120
    assert metadata.count_metadata_remaining(str(db)) == 0
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    conn.close()


def test_park_version_change_releases(metadata, tmp_path):
    """A park with old versions does NOT exclude after a version bump;
    a same-version park still excludes. Each of the 3 version fields
    gates independently."""
    db = _file_db(tmp_path, "versions.db", 2)
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    metadata.park_point(conn, 1, _verdict(metadata))
    # Craft a same-shape park row with OLD versions for point 2.
    old_payload = {"park_version": 1, "target_table": "distilled_points",
                   "target_id": 2, "digest": "ab" * 32,
                   "parser_version": 0, "prompt_or_schema_version": 0,
                   "model_fingerprint": "old-model", "attempts": 1,
                   "first_parked_at": PAST, "retry_at": 4102444800,
                   "cause": "parse_failure", "error_excerpt": "old",
                   "actor": "metadata_worker", "deciding_cluster": "meta-b0"}
    conn.execute(
        "INSERT INTO review_queue(queue_id,cluster_id,candidate_type,payload_json,"
        "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,'parked',?)",
        ("metadata_park__dp_2__abababab", "metadata_enrich", "metadata_enrich",
         json.dumps(old_payload), "{}", NOW))
    conn.commit()
    assert _pending(conn, metadata) == [2]
    # Flip each version field to current, one at a time: still released
    # until ALL THREE match.
    for field, current in (("parser_version", metadata.PARSER_VERSION),
                           ("prompt_or_schema_version", metadata.PROMPT_OR_SCHEMA_VERSION)):
        conn.execute("UPDATE review_queue SET payload_json = json_set(payload_json, ?, ?) "
                     "WHERE queue_id=?", ("$." + field, current,
                                          "metadata_park__dp_2__abababab"))
        conn.commit()
        assert _pending(conn, metadata) == [2]
    conn.execute("UPDATE review_queue SET payload_json = json_set(payload_json, "
                 "'$.model_fingerprint', ?) WHERE queue_id=?",
                 (metadata._effective_model(), "metadata_park__dp_2__abababab"))
    conn.commit()
    assert _pending(conn, metadata) == []
    conn.close()


def test_park_fail_closed_payload(metadata):
    """DEC-C13: the predicate accepts exactly the decided shape. Every
    field's type/range is probed, including bool-vs-int traps."""
    valid = {"park_version": 1, "target_table": "distilled_points",
             "target_id": 7, "digest": "cd" * 32,
             "parser_version": 1, "prompt_or_schema_version": 1,
             "model_fingerprint": "q", "attempts": 2,
             "first_parked_at": 1700000000, "retry_at": 1700000000 + 21600,
             "cause": "parse_failure", "error_excerpt": "e",
             "actor": "metadata_worker", "deciding_cluster": "meta-b0"}
    assert metadata._is_valid_park_payload(valid, 7) is True
    assert metadata._is_valid_park_payload(valid, 8) is False
    mutations = [
        None, "not-a-dict", [],
        {**valid, "park_version": 2}, {**valid, "park_version": "1"},
        {**valid, "target_table": "rag_chunks"},
        {**valid, "target_id": "7"}, {**valid, "target_id": 7.0},
        {**valid, "target_id": True},
        {**valid, "digest": "cd" * 31 + "c"}, {**valid, "digest": "cd" * 32 + "cd"},
        {**valid, "digest": "CD" * 32}, {**valid, "digest": "zz" * 32},
        {**valid, "digest": None},
        {**valid, "parser_version": "1"}, {**valid, "parser_version": True},
        {**valid, "parser_version": 1.5}, {**valid, "prompt_or_schema_version": True},
        {**valid, "model_fingerprint": 123}, {**valid, "model_fingerprint": None},
        {**valid, "attempts": 0}, {**valid, "attempts": 4},
        {**valid, "attempts": "1"}, {**valid, "attempts": True},
        {**valid, "retry_at": -1}, {**valid, "retry_at": math.inf},
        {**valid, "retry_at": "soon"}, {**valid, "retry_at": True},
        {**valid, "first_parked_at": -1}, {**valid, "first_parked_at": math.nan},
        {**valid, "cause": 5}, {**valid, "cause": None},
        {**valid, "error_excerpt": None},
        {**valid, "actor": "someone-else"},
        {**valid, "deciding_cluster": 7}, {**valid, "deciding_cluster": None},
        {k: v for k, v in valid.items() if k != "digest"},
    ]
    for mutated in mutations:
        assert metadata._is_valid_park_payload(mutated, 7) is False


def _run_clusters(monkeypatch, tmp_path, db_path, process_fn, cluster_ids):
    monkeypatch.setattr(c, "other_job_running", lambda *a, **kw: None)
    monkeypatch.setattr(c, "wait_interactive_hold", lambda *a, **kw: 0)
    monkeypatch.setattr(c, "interactive_gate_active", lambda *a, **kw: False)
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "600")
    monkeypatch.delenv("QNIGHT_PHASE_SPAWNED_AT", raising=False)
    job = c.QNightJob("metadata", db=str(db_path),
                      ledger=tmp_path / "qsleep" / "ledger",
                      queue=tmp_path / "qsleep" / "queue")
    try:
        return job.run_clusters(cluster_ids, process_fn, track_processed=False)
    finally:
        job.cleanup()


def test_parked_cluster_is_success_shaped(metadata, monkeypatch, tmp_path):
    """Parked points never enter errors: sub-limit and limit cases are
    success-shaped, and run_clusters carries the carriers with ok=True."""
    job = _Job()
    # Sub-limit: 2 parse failures + 1 success.
    conn = _park_db(3)
    answers = [_parse_failure(metadata), _ok_tuple(["general"]),
               _parse_failure(metadata, "bad 2")]
    monkeypatch.setattr(metadata, "enrich_one", _pop(answers))
    _cands, stats = _process(metadata, [1, 2, 3], job)(conn, "meta-b0")
    assert stats["errors"] == 0
    assert stats["cluster_failed"] is None
    assert stats["metadata_parked_points"] == [1, 3]
    assert stats["metadata_parked_count"] == 2
    assert stats["attempted"] == 3
    conn.close()
    # Limit: 3 parse failures, 2 more points unattempted.
    conn = _park_db(5)
    monkeypatch.setattr(metadata, "enrich_one",
                        lambda *a, **k: (_ for _ in ()).throw(
                            _parse_failure(metadata)))
    _cands, stats = _process(metadata, [1, 2, 3, 4, 5], job)(conn, "meta-b0")
    assert stats["errors"] == 0
    assert stats["cluster_failed"] is None
    assert stats["parse_stopped"] is True
    assert stats["metadata_parked_points"] == [1, 2, 3]
    assert stats["metadata_parked_count"] == 3
    assert stats["attempted"] == 3
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 3
    conn.close()
    # Phase level: stub process_fn returning parked carriers only.
    db = _file_db(tmp_path, "phase.db", 1)

    def _stub(conn_, cid):
        parked = {"meta-b0": [11, 12], "meta-b1": [21]}[cid]
        return [], {"candidates": 0, "attempted": len(parked), "errors": 0,
                    "paused": False, "stopped_by_cap": False, "skipped_dead": 0,
                    "deferred": set(), "cluster_failed": None,
                    "metadata_parked_points": parked,
                    "metadata_parked_count": len(parked)}

    result = _run_clusters(monkeypatch, tmp_path, db, _stub, ["meta-b0", "meta-b1"])
    assert result["ok"] is True
    assert result["metadata_parked_points"] == [11, 12, 21]
    assert result["metadata_parked_count"] == 3
    # Phase level, real worker: 2 poisoned points park through run_clusters.
    db2 = _file_db(tmp_path, "phase_real.db", 2)
    monkeypatch.setattr(metadata, "enrich_one",
                        lambda *a, **k: (_ for _ in ()).throw(
                            _parse_failure(metadata)))
    real = _process(metadata, [1, 2])
    result = _run_clusters(monkeypatch, tmp_path, db2, real, ["meta-b0"])
    assert result["ok"] is True
    assert result["metadata_parked_points"] == [1, 2]
    assert result["metadata_parked_count"] == 2
    with closing(sqlite3.connect(db2)) as check:
        assert check.execute("SELECT COUNT(*) FROM review_queue "
                             "WHERE status='parked'").fetchone()[0] == 2


def test_has_work_agrees_with_clause(metadata, monkeypatch, tmp_path):
    """Resident has_work uses the SAME predicate + params as the worker:
    it agrees with count_metadata_remaining in every park state, and
    keeps its swallow-False behaviour on a genuine error."""
    resident = _module("_s12_resident", "qsleep/bin/clm_qnight_resident.py")
    lines = []
    monkeypatch.setattr(resident, "_log", lines.append)
    db = _file_db(tmp_path, "haswork.db", 1)
    monkeypatch.setattr(resident, "DB", str(db))
    assert resident.has_work() is True
    assert metadata.count_metadata_remaining(str(db)) == 1
    conn = sqlite3.connect(db)
    metadata.park_point(conn, 1, _verdict(metadata))
    conn.close()
    assert resident.has_work() is False
    assert metadata.count_metadata_remaining(str(db)) == 0
    # Expired park: work again.
    with closing(sqlite3.connect(db)) as conn2:
        conn2.execute("UPDATE review_queue SET payload_json = json_set(payload_json, "
                      "'$.retry_at', ?)", (PAST,))
        conn2.commit()
    assert resident.has_work() is True
    assert metadata.count_metadata_remaining(str(db)) == 1
    # Version-mismatched park with a FUTURE retry_at: work again.
    with closing(sqlite3.connect(db)) as conn3:
        conn3.execute("UPDATE review_queue SET payload_json = json_set(payload_json, "
                      "'$.retry_at', ?, '$.parser_version', 0)",
                      (4102444800,))
        conn3.commit()
    assert resident.has_work() is True
    assert metadata.count_metadata_remaining(str(db)) == 1
    # Genuine error (no tables): swallow False, unchanged behaviour.
    empty = tmp_path / "empty.db"
    sqlite3.connect(empty).close()
    monkeypatch.setattr(resident, "DB", str(empty))
    assert resident.has_work() is False
    assert len(lines) == 1 and "has_work error" in lines[0] and "pid=" in lines[0] and "db=" in lines[0]
    # Fix 2 (mode=ro): an absent DB must NOT be created by the read-only open,
    # and the swallow stays False -- with the enriched trace tying Fix 1a to Fix 2.
    lines2 = []
    monkeypatch.setattr(resident, "_log", lines2.append)
    absent = tmp_path / "absent-haswork.db"
    monkeypatch.setattr(resident, "DB", str(absent))
    assert resident.has_work() is False
    assert not absent.exists()
    assert len(lines2) == 1 and "has_work error" in lines2[0]
    assert "unable to open database file" in lines2[0]


def _load_routes(db_path, log):
    """Load routes_write.py under a unique name, wired to a scratch DB
    (S8 narrow-harness pattern: _bind_api_globals neutralized, connect
    bound to the scratch DB, _apply_log captured)."""
    spec = importlib.util.spec_from_file_location(
        "rw_s12_test", ROOT / "bin" / "clm_lib" / "routes_write.py")
    assert spec is not None and spec.loader is not None
    mod: Any = importlib.util.module_from_spec(spec)
    sys.modules["rw_s12_test"] = mod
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


def test_apply_all_ignores_parked(metadata, tmp_path):
    """apply_all selects status='pending': a parked row is invisible and
    untouched (byte-identical payload/status, no decision fields)."""
    db = tmp_path / "apply.db"
    with closing(sqlite3.connect(db)) as conn:
        ensure_schema(conn)
        conn.execute("INSERT INTO distilled_points(raw_turn_id,subject,point,created_at) "
                     "VALUES(1,'general','point 1',?)", (NOW,))
        conn.commit()
    with closing(sqlite3.connect(db)) as conn:
        metadata.park_point(conn, 1, _verdict(metadata))
    with closing(sqlite3.connect(db)) as conn:
        before = conn.execute("SELECT status, payload_json, decided_at, decided_by, "
                              "applied_point_id FROM review_queue").fetchone()
    assert before[0] == "parked"
    log = []
    mod = _load_routes(db, log)
    mod.HOME = str(tmp_path)
    mod._qpause_requested = lambda: False
    mod.SERVER_GENERATION = "live-gen-1"
    result = mod.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})
    assert result["ok"] is True
    assert result["applied"] == 0
    assert result["rejected"] == 0
    assert result["failed"] == 0
    with closing(sqlite3.connect(db)) as conn:
        after = conn.execute("SELECT status, payload_json, decided_at, decided_by, "
                             "applied_point_id FROM review_queue").fetchone()
        assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    assert after == before
    assert after[2] is None and after[3] is None and after[4] is None


def test_park_never_on_transport_verdict(metadata, monkeypatch):
    """Transport/defer-shaped failures (timeout, refused, 429, 5xx, and
    the 6-slow defer) record errors / defer — they never park."""
    job = _Job()
    conn = _park_db(4)
    failures = [TimeoutError("slow"), ConnectionError("refused"),
                ue.HTTPError(URL, 429, "x", Message(), None),
                ue.HTTPError(URL, 503, "x", Message(), None)]

    def _raise_next(*a, **k):
        raise failures.pop(0)

    monkeypatch.setattr(metadata, "enrich_one", _raise_next)
    _cands, stats = _process(metadata, [1, 2, 3, 4], job)(conn, "meta-b0")
    assert stats["errors"] == 4
    assert stats["metadata_parked_points"] == []
    assert stats["metadata_parked_count"] == 0
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 0
    conn.close()
    # The 6-slow defer also parks nothing.
    conn = _park_db(6)
    monkeypatch.setattr(metadata, "enrich_one",
                        lambda *a, **k: (_ for _ in ()).throw(
                            TimeoutError("slow")))
    _cands, stats = _process(metadata, [1, 2, 3, 4, 5, 6], job)(conn, "meta-b0")
    assert stats["deferred"] is True
    # R2: the 6-slow defer is the timeout_deadline streak, not a busy slot; a
    # slot_busy defer would satisfy "deferred is True" alone.
    assert "timeout_deadline" in stats["reason"] and "streak=6" in stats["reason"]
    assert stats["metadata_parked_points"] == []
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 0
    conn.close()


def test_park_qid_namespace_isolation(metadata):
    """Park qids (metadata_park__dp_<pid>__<digest8>) never collide with
    candidate qids (metadata_enrich__dp_<pid>): both rows coexist, and
    parking never touches the candidate row."""
    conn = _park_db(1)
    job = _Job()
    monkeypatch_ok = _ok_tuple(["general"])
    # Candidate-then-park: process() writes the candidate, park_point the park.
    import unittest.mock as _mock
    with _mock.patch.object(metadata, "enrich_one",
                            lambda *a, **k: monkeypatch_ok):
        _cands, _stats = _process(metadata, [1], job)(conn, "meta-b0")
    candidate_before = conn.execute(
        "SELECT payload_json FROM review_queue WHERE candidate_type='metadata_enrich'"
    ).fetchone()[0]
    metadata.park_point(conn, 1, _verdict(metadata))
    rows = conn.execute("SELECT queue_id, status, payload_json FROM review_queue "
                        "ORDER BY queue_id").fetchall()
    assert len(rows) == 2
    qids = {r[0] for r in rows}
    assert "metadata_enrich__dp_1" in qids
    park_qid = next(q for q in qids if q.startswith("metadata_park__dp_1__"))
    park_payload = json.loads(next(r[2] for r in rows if r[0] == park_qid))
    assert park_qid == "metadata_park__dp_1__" + park_payload["digest"][:8]
    assert {r[1] for r in rows} == {"parked", "pending"}
    assert conn.execute(
        "SELECT payload_json FROM review_queue WHERE queue_id='metadata_enrich__dp_1'"
    ).fetchone()[0] == candidate_before
    conn.close()
    # Park-then-candidate (manual candidate insert): same coexistence.
    conn = _park_db(1)
    metadata.park_point(conn, 1, _verdict(metadata))
    conn.execute(
        "INSERT INTO review_queue(queue_id,cluster_id,candidate_type,payload_json,"
        "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,'pending',?)",
        ("metadata_enrich__dp_1", "metadata_enrich", "metadata_enrich", "{}", "{}", NOW))
    conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 2
    assert conn.execute("SELECT COUNT(DISTINCT queue_id) FROM review_queue"
                        ).fetchone()[0] == 2
    conn.close()


def test_clause_plan_shape_preserved(metadata, tmp_path):
    """The clause keeps the G-SOAK shape: 2 once-evaluated LIST SUBQUERY
    arms (pending candidates + parks), zero CORRELATED arms."""
    db = tmp_path / "plan.db"
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript("""
            CREATE TABLE distilled_points(id INTEGER, confidence REAL, tags TEXT, subject TEXT, deleted_at TEXT, verify_status TEXT);
            CREATE TABLE review_queue(candidate_type TEXT, status TEXT, payload_json TEXT);
            INSERT INTO distilled_points VALUES(1, 0.5, '[]', 'general', NULL, NULL);
        """)
        payload = {"park_version": 1, "target_table": "distilled_points",
                   "target_id": 1, "digest": "ef" * 32,
                   "parser_version": metadata.PARSER_VERSION,
                   "prompt_or_schema_version": metadata.PROMPT_OR_SCHEMA_VERSION,
                   "model_fingerprint": metadata._effective_model(), "attempts": 1,
                   "first_parked_at": 1700000000, "retry_at": 1900000000,
                   "cause": "parse_failure", "error_excerpt": "e",
                   "actor": "metadata_worker", "deciding_cluster": "meta-b0"}
        conn.execute("INSERT INTO review_queue VALUES('metadata_enrich','parked',?)",
                     (json.dumps(payload),))
        conn.commit()
        rows = conn.execute(
            "EXPLAIN QUERY PLAN SELECT dp.id FROM distilled_points dp WHERE "
            + metadata._METADATA_PENDING,
            metadata._METADATA_PENDING_PARAMS).fetchall()
    plan_text = "\n".join(r[3] for r in rows)
    assert plan_text.count("LIST SUBQUERY") == 2
    assert "CORRELATED" not in plan_text


def test_park_repark_updates_attempts(metadata):
    """Re-parks refresh attempts/cause/excerpt/retry_at but never
    first_parked_at; a kind-changing re-park is recorded; attempts cap
    at 3 with a permanent retry_at recomputed from each park's own now
    (plan ladder: now + 10 years)."""
    conn = _park_db(1)
    metadata.park_point(conn, 1, _verdict(metadata, excerpt="e1"))
    _qid, p1 = _park_row(conn)
    first = p1["first_parked_at"]
    assert p1["attempts"] == 1 and p1["cause"] == "parse_failure"
    assert p1["retry_at"] == first + metadata.PARK_RETRY_SECONDS
    metadata.park_point(conn, 1, _verdict(metadata, kind="same_digest", excerpt="e2"))
    _qid, p2 = _park_row(conn)
    assert p2["attempts"] == 2 and p2["cause"] == "same_digest"
    assert p2["error_excerpt"] == "e2"
    assert p2["first_parked_at"] == first
    assert p2["retry_at"] >= p1["retry_at"]
    t3_before = int(time.time())
    metadata.park_point(conn, 1, _verdict(metadata, excerpt="e3"))
    t3_after = int(time.time())
    _qid, p3 = _park_row(conn)
    assert p3["attempts"] == 3 and p3["cause"] == "parse_failure"
    assert p3["first_parked_at"] == first
    assert t3_before + metadata.PARK_PERMANENT_SECONDS <= p3["retry_at"] \
        <= t3_after + metadata.PARK_PERMANENT_SECONDS
    t4_before = int(time.time())
    metadata.park_point(conn, 1, _verdict(metadata, kind="same_digest", excerpt="e4"))
    t4_after = int(time.time())
    _qid, p4 = _park_row(conn)
    assert p4["attempts"] == 3 and p4["cause"] == "same_digest"
    assert p4["error_excerpt"] == "e4"
    assert p4["first_parked_at"] == first
    assert t4_before + metadata.PARK_PERMANENT_SECONDS <= p4["retry_at"] \
        <= t4_after + metadata.PARK_PERMANENT_SECONDS
    assert p4["retry_at"] >= p3["retry_at"]
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    conn.close()


def test_park_malformed_payload_replaced(metadata, capsys):
    """A stored payload failing DEC-C13 is replaced wholesale (attempts=1,
    fresh first_parked_at) with a loud stderr log — never trusted."""
    cases = [
        "not json{",
        json.dumps({"park_version": 99}),
    ]
    conn = _park_db(1)
    for corrupt in cases:
        conn.execute("DELETE FROM review_queue")
        metadata.park_point(conn, 1, _verdict(metadata))
        qid, original = _park_row(conn)
        conn.execute("UPDATE review_queue SET payload_json=? WHERE queue_id=?",
                     (corrupt, qid))
        conn.commit()
        capsys.readouterr()
        metadata.park_point(conn, 1, _verdict(metadata, excerpt="fresh"))
        _qid2, replaced = _park_row(conn)
        assert _qid2 == qid
        assert replaced["attempts"] == 1
        assert replaced["first_parked_at"] >= original["first_parked_at"]
        assert replaced["retry_at"] == (replaced["first_parked_at"]
                                        + metadata.PARK_RETRY_SECONDS)
        assert metadata._is_valid_park_payload(replaced, 1) is True
        assert "malformed" in capsys.readouterr().err
    # Field-level malformations, each replaced the same way.
    mutations = [
        {"park_version": 2}, {"target_id": "1"}, {"digest": "ab" * 31 + "a"},
        {"attempts": 9}, {"retry_at": "soon"},
    ]
    for mutation in mutations:
        conn.execute("DELETE FROM review_queue")
        metadata.park_point(conn, 1, _verdict(metadata))
        qid, original = _park_row(conn)
        broken = {**original, **mutation}
        conn.execute("UPDATE review_queue SET payload_json=? WHERE queue_id=?",
                     (json.dumps(broken), qid))
        conn.commit()
        metadata.park_point(conn, 1, _verdict(metadata))
        _qid2, replaced = _park_row(conn)
        assert replaced["attempts"] == 1
        assert metadata._is_valid_park_payload(replaced, 1) is True
    # A missing key is malformed too.
    conn.execute("DELETE FROM review_queue")
    metadata.park_point(conn, 1, _verdict(metadata))
    qid, original = _park_row(conn)
    broken = {k: v for k, v in original.items() if k != "cause"}
    conn.execute("UPDATE review_queue SET payload_json=? WHERE queue_id=?",
                 (json.dumps(broken), qid))
    conn.commit()
    metadata.park_point(conn, 1, _verdict(metadata))
    _qid2, replaced = _park_row(conn)
    assert replaced["attempts"] == 1
    assert metadata._is_valid_park_payload(replaced, 1) is True
    conn.close()


def test_park_qid_digest_mismatch_loud(metadata, capsys):
    """A valid-shaped stored payload whose digest differs from the
    computed digest is a collision: RuntimeError naming both digests,
    loud stderr log, row untouched (never overwritten)."""
    conn = _park_db(1)
    metadata.park_point(conn, 1, _verdict(metadata))
    qid, original = _park_row(conn)
    stored_digest = "00" * 32
    assert stored_digest != original["digest"]
    conn.execute("UPDATE review_queue SET payload_json=? WHERE queue_id=?",
                 (json.dumps({**original, "digest": stored_digest}), qid))
    conn.commit()
    before = conn.execute("SELECT status, payload_json FROM review_queue "
                          "WHERE queue_id=?", (qid,)).fetchone()
    capsys.readouterr()
    with pytest.raises(RuntimeError) as excinfo:
        metadata.park_point(conn, 1, _verdict(metadata))
    message = str(excinfo.value)
    assert stored_digest in message
    assert original["digest"] in message
    assert "collision" in capsys.readouterr().err
    after = conn.execute("SELECT status, payload_json FROM review_queue "
                         "WHERE queue_id=?", (qid,)).fetchone()
    assert tuple(after) == tuple(before)
    conn.close()


def test_parse_streak_parks_before_break(metadata, monkeypatch):
    """Every parse failure parks BEFORE the streak break: 5 poisoned
    points yield exactly 3 parks (the attempted ones), no errors."""
    conn = _park_db(5)
    monkeypatch.setattr(metadata, "enrich_one",
                        lambda *a, **k: (_ for _ in ()).throw(
                            _parse_failure(metadata)))
    _cands, stats = _process(metadata, [1, 2, 3, 4, 5])(conn, "meta-b0")
    assert stats["attempted"] == 3
    assert stats["parse_stopped"] is True
    assert stats["metadata_parked_points"] == [1, 2, 3]
    assert stats["errors"] == 0
    assert stats["cluster_failed"] is None
    rows = conn.execute("SELECT payload_json FROM review_queue").fetchall()
    assert len(rows) == 3
    assert {json.loads(r[0])["target_id"] for r in rows} == {1, 2, 3}
    conn.close()


def test_parse_failure_parks_below_limit(metadata, monkeypatch):
    """A single failure parks without any streak, and mixed
    fail/success clusters park exactly the failed points."""
    conn = _park_db(1)
    monkeypatch.setattr(metadata, "enrich_one",
                        lambda *a, **k: (_ for _ in ()).throw(
                            _parse_failure(metadata)))
    _cands, stats = _process(metadata, [1])(conn, "meta-b0")
    assert stats["attempted"] == 1
    assert stats["parse_stopped"] is False
    assert stats["metadata_parked_points"] == [1]
    assert stats["errors"] == 0
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    conn.close()
    conn = _park_db(4)
    answers = [_parse_failure(metadata), _ok_tuple(["general"]),
               _parse_failure(metadata, "bad 3"), _ok_tuple(["general"])]
    monkeypatch.setattr(metadata, "enrich_one", _pop(answers))
    cands, stats = _process(metadata, [1, 2, 3, 4])(conn, "meta-b0")
    assert stats["attempted"] == 4
    assert stats["parse_stopped"] is False
    assert stats["metadata_parked_points"] == [1, 3]
    assert stats["metadata_parked_count"] == 2
    assert stats["errors"] == 0
    assert stats["cluster_failed"] is None
    assert len(cands) == 2
    assert conn.execute("SELECT COUNT(*) FROM review_queue "
                        "WHERE status='parked'").fetchone()[0] == 2
    conn.close()


def test_benchmark_park_and_clause(metadata, monkeypatch, tmp_path):
    """4-pass replay (poisoned points climb the ladder, transients
    recover, permanent parks exclude forever) + clause/park budgets."""
    db = _file_db(tmp_path, "replay.db", 10)
    calls = {}

    def _stub(*args, **kwargs):
        # enrich_one(URL, session, point, evidence, session_ids, timeout=...):
        # the pid is derived from the point text, as in S10's stubs.
        pid = int(args[2].split()[1])
        calls[pid] = calls.get(pid, 0) + 1
        if pid <= 3:
            raise _parse_failure(metadata)
        if pid in (4, 5) and calls[pid] == 1:
            raise TimeoutError("slow")
        return _ok_tuple(["general"])

    monkeypatch.setattr(metadata, "enrich_one", _stub)
    job = _Job()

    def _pass():
        # Production shape: build_clusters computes the mapping, the
        # cluster processes exactly the pids it names.
        clusters = metadata.build_clusters(str(db), 20)
        assert "meta-b0" in clusters
        conn = sqlite3.connect(db)
        conn.row_factory = sqlite3.Row  # process() indexes row["..."]
        with closing(conn):
            return _process(metadata, clusters["meta-b0"], job)(conn, "meta-b0")

    # build_clusters orders newest-first (DESC).
    assert metadata.build_clusters(str(db), 20) == {"meta-b0": list(range(10, 0, -1))}
    _cands, s1 = _pass()
    assert s1["metadata_parked_points"] == [3, 2, 1]
    assert s1["errors"] == 2
    assert s1["attempted"] == 10
    # Pass 2: expired parks re-park at attempts=2; transients recover.
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("UPDATE review_queue SET payload_json = json_set(payload_json, "
                     "'$.retry_at', ?)", (PAST,))
        conn.commit()
    assert metadata.build_clusters(str(db), 20) == {"meta-b0": [5, 4, 3, 2, 1]}
    cands2, s2 = _pass()
    assert s2["metadata_parked_points"] == [3, 2, 1]
    assert s2["errors"] == 0 and len(cands2) == 2
    with closing(sqlite3.connect(db)) as conn:
        attempts = {json.loads(r[0])["target_id"]: json.loads(r[0])["attempts"]
                    for r in conn.execute("SELECT payload_json FROM review_queue "
                                          "WHERE status='parked'")}
    assert attempts == {1: 2, 2: 2, 3: 2}
    # Pass 3: expired parks go permanent at attempts=3.
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("UPDATE review_queue SET payload_json = json_set(payload_json, "
                     "'$.retry_at', ?)", (PAST,))
        conn.commit()
    assert metadata.build_clusters(str(db), 20) == {"meta-b0": [3, 2, 1]}
    t3_before = int(time.time())
    _cands, s3 = _pass()
    t3_after = int(time.time())
    assert s3["metadata_parked_points"] == [3, 2, 1]
    with closing(sqlite3.connect(db)) as conn:
        rows = {json.loads(r[0])["target_id"]: json.loads(r[0])
                for r in conn.execute("SELECT payload_json FROM review_queue "
                                      "WHERE status='parked'")}
    assert {pid: row["attempts"] for pid, row in rows.items()} == {1: 3, 2: 3, 3: 3}
    for row in rows.values():
        # Plan ladder is now-based: each 3rd park's retry_at is its own
        # park-time now + 10 years, bracketed by the pass-3 wall clock.
        assert t3_before + metadata.PARK_PERMANENT_SECONDS <= row["retry_at"] \
            <= t3_after + metadata.PARK_PERMANENT_SECONDS
    # Pass 4: no expiry — permanent parks + candidates exclude everything.
    assert metadata.build_clusters(str(db), 20) == {}
    assert metadata.count_metadata_remaining(str(db)) == 0
    # Clause budget: 2,785 pending + 1,000 parks, <1s warm.
    big = _file_db(tmp_path, "big.db", 2785)
    now = int(time.time())
    park_rows = []
    for i in range(1, 1001):
        digest = f"{i:064x}"
        payload = {"park_version": 1, "target_table": "distilled_points",
                   "target_id": i, "digest": digest,
                   "parser_version": metadata.PARSER_VERSION,
                   "prompt_or_schema_version": metadata.PROMPT_OR_SCHEMA_VERSION,
                   "model_fingerprint": metadata._effective_model(), "attempts": 1,
                   "first_parked_at": now, "retry_at": now + 21600,
                   "cause": "parse_failure", "error_excerpt": "e",
                   "actor": "metadata_worker", "deciding_cluster": "meta-b0"}
        park_rows.append((f"metadata_park__dp_{i}__{digest[:8]}", "metadata_enrich",
                          "metadata_enrich", json.dumps(payload), "{}", "parked", NOW))
    with closing(sqlite3.connect(big)) as conn:
        conn.executemany(
            "INSERT INTO review_queue(queue_id,cluster_id,candidate_type,payload_json,"
            "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,?,?)", park_rows)
        conn.commit()
    assert metadata.count_metadata_remaining(str(big)) == 1785
    timings = []
    for _ in range(4):
        start = time.monotonic()
        assert metadata.count_metadata_remaining(str(big)) == 1785
        timings.append(time.monotonic() - start)
    warm = sorted(timings[1:])[1]
    assert warm < 1.0
    # Park write budget: single park <100ms.
    conn = _park_db(5)
    for pid in range(1, 6):
        start = time.monotonic()
        metadata.park_point(conn, pid, _verdict(metadata))
        assert time.monotonic() - start < 0.1
    conn.close()
