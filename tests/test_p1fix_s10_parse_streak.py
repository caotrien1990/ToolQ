"""p1fix S10: typed parse failures, cluster-local parse streak, SC-2 verdict type.

Plan v8 Sprint 10 (C1+C2, ATOMIC). enrich_one returns (result, diagnostics)
and RAISES ParseFailure when parse retries are exhausted -- the silent None
return is gone. process() counts a cluster-local parse streak (limit 3);
the limit stops the CLUSTER, never the phase, and parse failures preserve
every other streak and bypass legacy counting. ParkVerdict + the version
constants + _effective_model() are DEFINED here (SC-2) and consumed by S12.

S12 update: the limit-hitting (3rd) parse failure parks like every parse
failure -- the arm appends it to metadata_parked_points before the break,
and parked points never enter errors. A cluster stopped at the limit
therefore reports errors == 0 with cluster_failed None (see the adapted
test_parse_streak_stops_cluster_continues_phase below).
"""
from __future__ import annotations

import importlib.util
import json
import os
import re
import sqlite3
import sys
import time
import types
import urllib.error as ue
from contextlib import closing
from dataclasses import FrozenInstanceError
from email.message import Message
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"
_MODULE_NAME = "test_p1fix_s10_parse_streak_module"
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


def _ok_answer():
    return ({"subjects": ["clau-mem/librarian", "general-session-memory"],
             "tags": ["metadata"], "aliases": [], "confidence": 0.8},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": 0, "error_excerpt": ""})


def _parse_failure(metadata, excerpt="not json"):
    return metadata.ParseFailure({"parse_attempts": 2, "last_error": "parse_failure",
                                  "subjects_dropped": 0, "error_excerpt": excerpt})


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


class _Resp:
    def __init__(self, payload):
        self._payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, size=-1):
        return self._payload


def test_parse_failure_is_typed_and_logged(monkeypatch, metadata):
    """The raise carries typed diagnostics; the log line carries the prefix."""
    fetches = []
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: fetches.append(1) or "garbage " * 200)
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)
    monkeypatch.setenv("QNIGHT_ENRICH_PARSE_RETRIES", "1")
    with pytest.raises(metadata.ParseFailure) as caught:
        metadata.enrich_one(URL, "s", "point", "ev", [])
    assert len(fetches) == 2
    diag = caught.value.diagnostics
    assert diag["parse_attempts"] == 2
    assert diag["last_error"] == "parse_failure"
    assert diag["subjects_dropped"] == 0
    assert diag["error_excerpt"] == ("garbage " * 200)[:400]
    assert len(diag["error_excerpt"]) == 400
    assert str(caught.value) == "parse_failure: " + ("garbage " * 200)[:400]
    assert metadata.ParseFailure.error_class == "parse_failure"
    assert getattr(caught.value, "error_class", None) == "parse_failure"
    # Non-str envelope content is coerced, never crashes the excerpt.
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: 12345)
    with pytest.raises(metadata.ParseFailure) as caught2:
        metadata.enrich_one(URL, "s", "point", "ev", [])
    assert caught2.value.diagnostics["error_excerpt"] == "12345"


def test_enrich_raises_after_double_parse_failure(monkeypatch, metadata):
    """No silent None: exhaustion raises, after exactly the bounded retries."""
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: "no json here")
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)
    monkeypatch.setenv("QNIGHT_ENRICH_PARSE_RETRIES", "1")
    with pytest.raises(metadata.ParseFailure):
        metadata.enrich_one(URL, "s", "point", "ev", [])
    # Zero retries configured: a single parse attempt, then the raise.
    monkeypatch.setenv("QNIGHT_ENRICH_PARSE_RETRIES", "0")
    calls = []
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: calls.append(1) or "no json here")
    with pytest.raises(metadata.ParseFailure) as caught:
        metadata.enrich_one(URL, "s", "point", "ev", [])
    assert len(calls) == 1
    assert caught.value.diagnostics["parse_attempts"] == 1


def test_success_returns_tuple_with_diagnostics(monkeypatch, metadata):
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: '{"subjects":["bugfix/debug"]}')
    result, diagnostics = metadata.enrich_one(URL, "s", "point", "ev", [])
    assert result["subjects"] == ["bugfix/debug", "general-session-memory"]
    assert diagnostics == {"parse_attempts": 1, "last_error": "",
                           "subjects_dropped": 0, "error_excerpt": ""}
    # A retry-then-success totals the attempts.
    replies = iter(["no json", '{"subjects":["bugfix/debug"]}'])
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: next(replies))
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)
    monkeypatch.setenv("QNIGHT_ENRICH_PARSE_RETRIES", "1")
    _, diagnostics = metadata.enrich_one(URL, "s", "point", "ev", [])
    assert diagnostics["parse_attempts"] == 2


def test_parse_streak_stops_cluster_continues_phase(monkeypatch, metadata):
    """3rd parse failure stops cluster a; cluster b runs; the poisoned
    points park (S12) and the cluster is not failed."""
    job = _Job()

    def enrich(*args, **kwargs):
        point = args[2]
        pid = int(point.split()[1])
        if pid <= 5:
            raise _parse_failure(metadata, excerpt="bad reply %d" % pid)
        return _ok_answer()

    monkeypatch.setattr(metadata, "enrich_one", enrich)
    process = metadata.make_process_fn(URL, {"a": [1, 2, 3, 4, 5],
                                             "b": [6, 7, 8, 9, 10]}, job)
    with closing(_process_db(10)) as conn:
        candidates_a, stats_a = process(conn, "a")
        candidates_b, stats_b = process(conn, "b")
    assert candidates_a == []
    assert stats_a["attempted"] == 3
    assert stats_a["parse_stopped"] is True
    # S12: parked points never enter errors; a parked-only cluster is not failed.
    assert stats_a["errors"] == 0
    assert stats_a["cluster_failed"] is None
    assert stats_a["metadata_parked_points"] == [1, 2, 3]
    assert stats_a["metadata_parked_count"] == 3
    assert not stats_a.get("deferred")
    assert len(candidates_b) == 5
    assert stats_b["attempted"] == 5
    assert stats_b["parse_stopped"] is False
    assert stats_b["cluster_failed"] is None
    assert sum(1 for line in job.logs
               if line.startswith("enrich err id=")
               and "parse_failure: bad reply" in line) == 3
    # S12: no cluster failure is logged for a parked-only cluster.
    assert not any("FAILED (di tiep)" in line for line in job.logs)


def test_no_phase_abort_on_parse_failure(monkeypatch, metadata):
    """Parse failures never surface as unclassified_error or abort the phase."""
    job = _Job()
    calls = _answers(monkeypatch, metadata,
                     [_parse_failure(metadata) for _ in range(5)])
    process = metadata.make_process_fn(URL, {"a": [1, 2, 3, 4, 5]}, job)
    with closing(_process_db(5)) as conn:
        candidates, stats = process(conn, "a")  # must not raise
    assert len(calls) == 3
    assert candidates == []
    assert stats["parse_stopped"] is True
    # S12: a parked-only cluster is not failed.
    assert stats["cluster_failed"] is None
    assert stats["metadata_parked_points"] == [1, 2, 3]
    assert stats["metadata_parked_count"] == 3
    assert "unclassified_error" not in json.dumps(stats)
    assert not any("unclassified_error" in line for line in job.logs)
    assert not any("MODEL_BACKEND_DOWN" in line for line in job.logs)


def test_t3c_envelope_reset_preserved(monkeypatch, metadata):
    """An envelope error (real _post_chat) still resets every streak."""
    monkeypatch.setattr(metadata._u, "urlopen",
                        lambda req, timeout=None: _Resp(b"this is not json"))
    envelope_exc = None
    try:
        metadata._post_chat(URL, "body", 10)
    except Exception as exc:  # noqa: BLE001 - the test inspects the escapee
        envelope_exc = exc
    assert envelope_exc is not None
    assert getattr(envelope_exc, "error_class", None) == "envelope_error"
    calls = _answers(monkeypatch, metadata, [
        TimeoutError("x"), TimeoutError("x"), TimeoutError("x"),
        TimeoutError("x"), TimeoutError("x"), envelope_exc,
        TimeoutError("x"), TimeoutError("x"), TimeoutError("x"),
        TimeoutError("x"), TimeoutError("x"),
    ])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 12))}, _Job())
    with closing(_process_db(11)) as conn:
        _, stats = process(conn, "a")
    assert len(calls) == 11
    assert not stats.get("deferred")
    assert stats["parse_stopped"] is False


def test_invalid_model_response_literal_retired():
    """0 hits in production code (qsleep/bin + bin/, test files excluded)."""
    hits = []
    scanned = 0
    control_hits = 0
    for base in (ROOT / "qsleep" / "bin", ROOT / "bin"):
        for path in sorted(base.rglob("*.py")):
            if path.name.startswith("test_") or path.name.endswith("_test.py"):
                continue
            scanned += 1
            text = path.read_text(encoding="utf-8", errors="replace")
            if "invalid_model_response" in text:
                hits.append(str(path.relative_to(ROOT)))
            if "parse_failure" in text:
                control_hits += 1
    assert scanned > 0
    assert control_hits > 0  # the walk itself works: the worker mentions it
    assert hits == []


def test_parse_failure_bypasses_legacy_counting(monkeypatch, metadata):
    """Legacy mode: parse failures never increment consecutive_failures."""
    monkeypatch.setenv("QNIGHT_METADATA_BREAKER_CLASSIFY", "0")
    job = _Job()
    calls = _answers(monkeypatch, metadata, [
        TimeoutError("x"), TimeoutError("x"), _parse_failure(metadata),
        TimeoutError("x"),
    ])
    process = metadata.make_process_fn(URL, {"a": [1, 2, 3, 4]}, job)
    assert job.logs == ["metadata classify v1 active",
                        "metadata breaker mode=legacy"]
    with closing(_process_db(4)) as conn:
        with pytest.raises(metadata.ModelBackendDown):
            process(conn, "a")
    # The raise comes on the 4th call: the parse failure did not count.
    # Had it counted, consecutive_failures would have hit 3 AT the parse
    # failure and the 4th call would never have happened.
    assert len(calls) == 4
    # Pure parse failures in legacy mode stop the cluster, never raise.
    job2 = _Job()
    calls2 = _answers(monkeypatch, metadata,
                      [_parse_failure(metadata) for _ in range(5)])
    process2 = metadata.make_process_fn(URL, {"a": [1, 2, 3, 4, 5]}, job2)
    with closing(_process_db(5)) as conn:
        _, stats2 = process2(conn, "a")
    assert len(calls2) == 3
    assert stats2["parse_stopped"] is True
    # S12: a parked-only cluster is not failed (legacy mode parks too).
    assert stats2["cluster_failed"] is None
    assert stats2["metadata_parked_points"] == [1, 2, 3]
    assert stats2["metadata_parked_count"] == 3


def test_classify_error_typed_only(metadata):
    """parse_failure comes ONLY from the typed exception, never from text."""
    assert metadata._classify_error(_parse_failure(metadata)) == "parse_failure"
    assert metadata._classify_error(ValueError("parse_failure: bogus")) == "unclassified_error"
    assert metadata._classify_error(RuntimeError("parse_failure")) == "unclassified_error"
    # The pre-existing taxonomy is untouched.
    assert metadata._classify_error(ue.HTTPError(URL, 429, "x", Message(), None)) == "http_429"
    assert metadata._classify_error(TimeoutError("x")) == "timeout_deadline"


def test_park_verdict_contract(metadata):
    """SC-2: closed kind enum, required deciding_cluster, frozen."""
    verdict = metadata.ParkVerdict(kind="parse_failure", digest_inputs={},
                                   error_excerpt="e", deciding_cluster="meta-b0")
    assert verdict.kind == "parse_failure"
    assert verdict.deciding_cluster == "meta-b0"
    metadata.ParkVerdict(kind="same_digest", digest_inputs={}, error_excerpt="",
                         deciding_cluster="meta-b1")
    with pytest.raises(ValueError, match="unknown ParkVerdict kind"):
        metadata.ParkVerdict(kind="transport_other", digest_inputs={},
                             error_excerpt="", deciding_cluster="meta-b0")
    with pytest.raises(TypeError):
        metadata.ParkVerdict(kind="parse_failure", digest_inputs={},
                             error_excerpt="e")  # deciding_cluster missing
    with pytest.raises(FrozenInstanceError):
        verdict.kind = "same_digest"


def test_version_constants_and_model_helper(monkeypatch, metadata):
    assert metadata.PARSER_VERSION == 1
    assert metadata.PROMPT_OR_SCHEMA_VERSION == 1
    assert metadata.PARSE_STREAK_LIMIT == 3
    for value, expected in ((None, "q"), ("", "q"), ("   ", "q"),
                            ("custom", "custom"), ("  spaced  ", "spaced")):
        if value is None:
            monkeypatch.delenv("QNIGHT_MODEL", raising=False)
        else:
            monkeypatch.setenv("QNIGHT_MODEL", value)
        assert metadata._effective_model() == expected
        assert metadata._effective_model() == (
            os.environ.get("QNIGHT_MODEL", "").strip() or "q")
    # _post_chat sends the helper's value as the request model.
    captured = {}

    def fake_urlopen(req, timeout=None):
        captured["body"] = json.loads(req.data.decode("utf-8"))
        payload = json.dumps({"choices": [{"message": {"content": "ok"}}]})
        return _Resp(payload.encode("utf-8"))

    monkeypatch.setattr(metadata._u, "urlopen", fake_urlopen)
    monkeypatch.setenv("QNIGHT_MODEL", "probe-model")
    assert metadata._post_chat(URL, "body", 10) == "ok"
    assert captured["body"]["model"] == "probe-model"
    assert captured["body"]["model"] == metadata._effective_model()


def test_parse_enrich_json_stays_pure(metadata):
    """S10 does not touch the parser: None on failure, never raises."""
    assert metadata._parse_enrich_json("not json {{{") is None
    assert metadata._parse_enrich_json("") is None
    assert metadata._parse_enrich_json(None) is None
    assert metadata._parse_enrich_json(12345) is None
    parsed = metadata._parse_enrich_json('{"subjects":["bugfix/debug"]}')
    assert parsed is not None and parsed["subjects"] == ["bugfix/debug"]


def test_benchmark_three_clusters(monkeypatch, metadata):
    """3 clusters x 30 points (clean / poisoned-parse / transient) < 60s."""
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)

    def enrich(*args, **kwargs):
        pid = int(args[2].split()[1])
        if pid <= 30:
            return _ok_answer()
        if pid <= 60:
            raise _parse_failure(metadata)
        raise TimeoutError("slow")

    monkeypatch.setattr(metadata, "enrich_one", enrich)
    clusters = {"clean": list(range(1, 31)), "poison": list(range(31, 61)),
                "transient": list(range(61, 91))}
    process = metadata.make_process_fn(URL, clusters, _Job())
    started = time.monotonic()
    with closing(_process_db(90)) as conn:
        cands_clean, stats_clean = process(conn, "clean")
        _, stats_poison = process(conn, "poison")
        _, stats_transient = process(conn, "transient")
    assert time.monotonic() - started < 60
    assert len(cands_clean) == 30
    assert stats_clean["cluster_failed"] is None
    assert stats_poison["attempted"] == 3
    assert stats_poison["parse_stopped"] is True
    assert stats_transient["deferred"] is True
    assert stats_transient["error_name"] == "MODEL_UNAVAILABLE"
    # R2: the transient cluster yields on the slow streak of its TimeoutErrors;
    # error_name alone also holds for a slot_busy defer.
    assert "timeout_deadline" in stats_transient["reason"] and "streak=6" in stats_transient["reason"]


def test_real_worker_run_parse_poisoned_cluster(monkeypatch, metadata, tmp_path):
    """Real enrich_one + real process: unparseable replies stop one cluster
    at 3, the other cluster runs, the poisoned points park (S12) and the
    phase stays ok."""
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)
    monkeypatch.setenv("QNIGHT_ENRICH_PARSE_RETRIES", "1")
    fetches = []

    def fetch(url, content, timeout, attempts, deadline=None):
        fetches.append(content)
        match = re.search(r"Point: point (\d+)", content)
        pid = int(match.group(1)) if match else -1
        if pid <= 6:
            return "this reply has no json at all"
        return '{"subjects":["bugfix/debug"]}'

    monkeypatch.setattr(metadata, "_fetch_with_transient_retry", fetch)
    job = _Job()
    process = metadata.make_process_fn(
        URL, {"poison": [1, 2, 3, 4, 5, 6], "clean": [7, 8, 9, 10, 11]}, job)
    db_path = tmp_path / "real.db"
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        conn.executescript("""
            CREATE TABLE distilled_points (
                id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT,
                point TEXT, evidence_snippet TEXT, tags TEXT, deleted_at TEXT);
            CREATE TABLE review_queue (
                queue_id TEXT PRIMARY KEY, cluster_id TEXT, candidate_type TEXT,
                payload_json TEXT, source_refs_json TEXT, status TEXT,
                ingested_at TEXT);
        """)
        conn.executemany(
            "INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags)"
            " VALUES(?,?,?,?,?,?)",
            [(i, 10 + i, "general", f"point {i}", f"evidence {i}", "[]")
             for i in range(1, 12)])
        conn.commit()
        cands_poison, stats_poison = process(conn, "poison")
        cands_clean, stats_clean = process(conn, "clean")
        queued = conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0]
    assert stats_poison["attempted"] == 3
    # S12: parked points never enter errors; a parked-only cluster is not failed.
    assert stats_poison["errors"] == 0
    assert stats_poison["parse_stopped"] is True
    assert stats_poison["cluster_failed"] is None
    assert stats_poison["metadata_parked_points"] == [1, 2, 3]
    assert stats_poison["metadata_parked_count"] == 3
    assert cands_poison == []
    assert len(cands_clean) == 5
    assert stats_clean["cluster_failed"] is None
    # S12: 5 candidate rows + 3 park rows.
    assert queued == 8
    assert len(fetches) == 11  # 3 poisoned x 2 fetches + 5 clean x 1
    assert any("parse_failure: this reply" in line for line in job.logs)
