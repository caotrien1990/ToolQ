"""P5f/Sprint 2: the metadata breaker counts classified streaks, not silence.

New mode (default): SILENCE/SLOW/UNAVAIL streaks yield a defer
(MODEL_UNAVAILABLE) at their limits; VISIBLE streaks raise
MetadataPhaseError; answers (valid, envelope) reset every streak.
Parse failures (typed ParseFailure, S10) preserve every streak and
accumulate their own cluster-local parse streak instead. Legacy mode
(QNIGHT_METADATA_BREAKER_CLASSIFY=0) keeps the pre-fix single counter
and the ModelBackendDown raise.

Level A tests stub enrich_one via _answers with BARE exceptions (the
fallback classifier routes them); T7 is Level B (urlopen seam, real
transport + enrich_one + process). T3c's envelope exception is produced
by the REAL _post_chat so it carries the genuine Sprint 1 attribute.
"""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import types
import urllib.error as ue
from contextlib import closing
from email.message import Message
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"
_MODULE_NAME = "test_room_1809_metadata_breaker_module"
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
        if isinstance(answer, dict):
            # S10: enrich_one returns (result, diagnostics); the stub wraps
            # dict answers in the success diagnostics shape.
            return answer, {"parse_attempts": 1, "last_error": "",
                            "subjects_dropped": 0, "error_excerpt": ""}
        return answer

    monkeypatch.setattr(metadata, "enrich_one", enrich)
    return calls


def _http(code):
    return ue.HTTPError(URL, code, "synthetic", Message(), None)


def _refused():
    return ConnectionError("connection refused")


class _Resp:
    def __init__(self, payload):
        self._payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, size=-1):
        return self._payload


# T1 (INVARIANT): a truly dead backend defers; it is never labelled down.
def test_dead_backend_defers_not_down(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [_refused() for _ in range(3)])
    job = _Job()
    process = metadata.make_process_fn(URL, {"a": list(range(1, 6))}, job)
    with closing(_process_db(5)) as conn:
        candidates, stats = process(conn, "a")
        assert candidates == []
        assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 0
    assert len(calls) == 3
    assert stats["deferred"] is True
    assert stats["error_name"] == "MODEL_UNAVAILABLE"
    assert "transport_other" in stats["reason"] and "streak=3" in stats["reason"]
    assert "MODEL_BACKEND_DOWN" not in json.dumps(stats)
    assert not any("MODEL_BACKEND_DOWN" in line for line in job.logs)


# T2a (INVARIANT): live-but-slow below the slow limit: no yield, the
# subsequent cluster IS processed.
def test_slow_below_limit_no_yield(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [
        TimeoutError("x"), TimeoutError("x"), TimeoutError("x"),
        TimeoutError("x"), TimeoutError("x"), _enriched(),
    ])
    process = metadata.make_process_fn(URL, {"a": [1, 2, 3], "b": [4, 5, 6]}, _Job())
    with closing(_process_db(6)) as conn:
        _, stats_a = process(conn, "a")
        candidates_b, stats_b = process(conn, "b")
    assert len(calls) == 6
    assert stats_a["cluster_failed"]
    assert not stats_a.get("deferred")
    assert not stats_b.get("deferred")
    assert len(candidates_b) == 1


# T2b (INVARIANT): at the slow limit the phase yields; it does not die.
def test_slow_at_limit_yields(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [TimeoutError("x") for _ in range(6)])
    process = metadata.make_process_fn(URL, {"a": [1, 2, 3, 4], "b": [5, 6, 7, 8]}, _Job())
    with closing(_process_db(8)) as conn:
        _, stats_a = process(conn, "a")
        _, stats_b = process(conn, "b")
    assert len(calls) == 6
    assert not stats_a.get("deferred")
    assert stats_b["deferred"] is True
    assert stats_b["error_name"] == "MODEL_UNAVAILABLE"
    assert "timeout_deadline" in stats_b["reason"] and "streak=6" in stats_b["reason"]
    assert "MODEL_BACKEND_DOWN" not in json.dumps(stats_b)


# T3: a valid answer resets the slow streak (discriminating at limit 6).
def test_valid_answer_resets_streak(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [
        TimeoutError("x"), TimeoutError("x"), TimeoutError("x"),
        TimeoutError("x"), TimeoutError("x"), _enriched(),
        TimeoutError("x"), TimeoutError("x"), TimeoutError("x"),
        TimeoutError("x"), TimeoutError("x"), _enriched(),
    ])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 13))}, _Job())
    with closing(_process_db(12)) as conn:
        candidates, stats = process(conn, "a")
        assert len(candidates) == 2
    assert len(calls) == 12
    assert not stats.get("deferred")


# T3b (rewritten S10): a parse failure preserves every streak -- it is a
# typed failure with its own cluster-local streak, not an answer. Five
# slow failures + one parse failure + one more slow failure MUST defer
# at SLOW = 6; had the parse failure reset the streak, no defer would fire.
def test_parse_failure_preserves_streaks(monkeypatch, metadata):
    def _parse_failure():
        return metadata.ParseFailure({"parse_attempts": 2, "last_error": "parse_failure",
                                      "subjects_dropped": 0, "error_excerpt": "not json"})

    job = _Job()
    calls = _answers(monkeypatch, metadata, [
        TimeoutError("x"), TimeoutError("x"), TimeoutError("x"),
        TimeoutError("x"), TimeoutError("x"), _parse_failure(),
        TimeoutError("x"),
    ])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 8))}, job)
    with closing(_process_db(7)) as conn:
        _, stats = process(conn, "a")
    assert len(calls) == 7
    assert stats["deferred"] is True
    assert stats["error_name"] == "MODEL_UNAVAILABLE"
    assert "timeout_deadline" in stats["reason"] and "streak=6" in stats["reason"]
    # S12: the parse failure parks; only the 6 slow failures enter errors.
    assert stats["errors"] == 6
    assert stats["metadata_parked_points"] == [6]
    assert stats["metadata_parked_count"] == 1
    assert stats["parse_stopped"] is False
    assert any("parse_failure: not json" in line for line in job.logs)


# T3c: an envelope error (a received-but-garbage response, produced by
# the REAL _post_chat so it carries the genuine Sprint 1 attribute)
# resets every streak -- here the SLOW streak T3's valid answer resets.
def test_envelope_answer_resets_streak(monkeypatch, metadata):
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


# T4: HTTP 503 x3 -> deferred MODEL_UNAVAILABLE (UNAVAIL streak).
def test_http_503_defers(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [_http(503) for _ in range(3)])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 5))}, _Job())
    with closing(_process_db(4)) as conn:
        _, stats = process(conn, "a")
    assert len(calls) == 3
    assert stats["deferred"] is True
    assert stats["error_name"] == "MODEL_UNAVAILABLE"
    assert "http_5xx_unavailable" in stats["reason"]


# T4b: HTTP 429 x3 -> same defer.
def test_http_429_defers(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [_http(429) for _ in range(3)])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 5))}, _Job())
    with closing(_process_db(4)) as conn:
        _, stats = process(conn, "a")
    assert len(calls) == 3
    assert stats["deferred"] is True
    assert stats["error_name"] == "MODEL_UNAVAILABLE"
    assert "http_429" in stats["reason"]


# T4c: a single 503 is a cluster error only -- the streak, not the
# first occurrence, defers.
def test_single_503_cluster_error_only(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [_http(503)])
    process = metadata.make_process_fn(URL, {"a": [1]}, _Job())
    with closing(_process_db(1)) as conn:
        _, stats = process(conn, "a")
    assert len(calls) == 1
    assert stats["cluster_failed"]
    assert not stats.get("deferred")


# http_5xx_other never counts toward any streak (dedup's 500 exclusion).
def test_http_500_never_counts(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [_http(500) for _ in range(4)])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 5))}, _Job())
    with closing(_process_db(4)) as conn:
        _, stats = process(conn, "a")
    assert len(calls) == 4
    assert stats["cluster_failed"]
    assert not stats.get("deferred")


# T5: HTTP 401 x3 -> visible failure MetadataPhaseError.
def test_http_401_visible_failure(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [_http(401) for _ in range(3)])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 5))}, _Job())
    with closing(_process_db(4)) as conn:
        with pytest.raises(metadata.MetadataPhaseError) as caught:
            process(conn, "a")
    assert len(calls) == 3
    assert caught.value.error_name == "METADATA_AUTH_CONFIG"


# T5b: cloud-guard refusals x3 -> same visible failure.
def test_cloud_refusal_visible_failure(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [
        metadata.CloudNotAllowedForPipeline("metadata", ["s"], URL)
        for _ in range(3)])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 5))}, _Job())
    with closing(_process_db(4)) as conn:
        with pytest.raises(metadata.MetadataPhaseError) as caught:
            process(conn, "a")
    assert len(calls) == 3
    assert caught.value.error_name == "METADATA_AUTH_CONFIG"


# Unclassified errors surface under their own visible name.
def test_unclassified_visible_failure(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [ValueError("?") for _ in range(3)])
    process = metadata.make_process_fn(URL, {"a": list(range(1, 5))}, _Job())
    with closing(_process_db(4)) as conn:
        with pytest.raises(metadata.MetadataPhaseError) as caught:
            process(conn, "a")
    assert len(calls) == 3
    assert caught.value.error_name == "METADATA_UNCLASSIFIED"


def _main_harness(monkeypatch, metadata, tmp_path, run_clusters_impl):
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
        final_items = []

        def __init__(self, name, db):
            self.logs = []

        def log(self, message):
            self.logs.append(message)

        def run_clusters(self, cluster_ids, process_fn, track_processed=False):
            return run_clusters_impl()

        def cleanup(self, release_after=False):
            cleanups.append(release_after)

    monkeypatch.setattr(metadata, "QNightJob", FakeJob)
    return cleanups


# T5 (main level): the visible failure is printed under its own name,
# rc 1, neither deferred nor labelled down.
def test_main_reports_metadata_auth_config(monkeypatch, capsys, tmp_path, metadata):
    def raising():
        raise metadata.MetadataPhaseError(
            "METADATA_AUTH_CONFIG", "http_4xx streak=3 last=HTTPError: 401")

    cleanups = _main_harness(monkeypatch, metadata, tmp_path, raising)
    monkeypatch.setattr(metadata, "count_metadata_remaining", lambda db: 7)
    assert metadata.main() == 1
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert payload["ok"] is False
    assert payload["error_name"] == "METADATA_AUTH_CONFIG"
    assert payload["candidates"] == 0
    assert payload["remaining"] == 7
    assert payload["drained"] is False
    assert payload["incomplete"] is True
    assert not payload.get("deferred")
    assert "MODEL_BACKEND_DOWN" not in out
    assert cleanups == [False]


# T6: the pinned stops-phase contract, rewritten on the refused class:
# the trip vehicle is now the deferred-stats yield at SILENCE = 3.
def test_breaker_stops_phase_after_limit(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [_refused() for _ in range(3)])
    job = _Job()
    process = metadata.make_process_fn(URL, {"a": list(range(1, 6))}, job)
    with closing(_process_db(5)) as conn:
        candidates, stats = process(conn, "a")
        assert candidates == []
        assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 0
    assert len(calls) == 3
    assert stats["deferred"] is True
    assert stats["error_name"] == "MODEL_UNAVAILABLE"
    # R2: pins the silence streak of refused inputs as the trip vehicle; the
    # error_name alone would also hold for a slot_busy defer.
    assert "transport_other" in stats["reason"] and "streak=3" in stats["reason"]
    assert "MODEL_BACKEND_DOWN" not in json.dumps(stats)
    assert not any("MODEL_BACKEND_DOWN" in line for line in job.logs)


# T6: the streak is phase-scoped -- it spans clusters.
def test_breaker_streak_spans_clusters(monkeypatch, metadata):
    calls = _answers(monkeypatch, metadata, [_refused() for _ in range(3)])
    process = metadata.make_process_fn(URL, {"a": [1, 2], "b": [3, 4]}, _Job())
    with closing(_process_db(4)) as conn:
        _, stats_a = process(conn, "a")
        _, stats_b = process(conn, "b")
    assert len(calls) == 3
    assert stats_a["cluster_failed"]
    assert not stats_a.get("deferred")
    assert stats_b["deferred"] is True
    assert stats_b["error_name"] == "MODEL_UNAVAILABLE"
    # R2: the streak that trips in cluster b is the refused-class silence streak,
    # carried across the cluster boundary -- a gate defer would say "slot_busy".
    assert "transport_other" in stats_b["reason"] and "streak=3" in stats_b["reason"]


# T6: test_main_reports_model_backend_down is replaced by this
# defer-report test: a deferred run_clusters result is printed with
# error_name MODEL_UNAVAILABLE, and remaining/drained/incomplete are
# asserted after main's overwrite of the run_clusters values.
# (The defer exit code itself is Sprint 3's contract, not asserted here.)
def test_main_reports_deferred(monkeypatch, capsys, tmp_path, metadata):
    deferred_result = {"ok": False, "deferred": True,
                       "error_name": "MODEL_UNAVAILABLE",
                       "reason": "transport_other streak=3",
                       "candidates": 0, "incomplete": True, "drained": False,
                       "failed_clusters": []}
    cleanups = _main_harness(monkeypatch, metadata, tmp_path,
                             lambda: dict(deferred_result))
    monkeypatch.setattr(metadata, "count_metadata_remaining", lambda db: 4)
    metadata.main()
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert payload["deferred"] is True
    assert payload["error_name"] == "MODEL_UNAVAILABLE"
    assert payload["remaining"] == 4
    assert payload["drained"] is False
    assert payload["incomplete"] is True
    assert cleanups == [False]


# T6: the cap-stop test, reworked. Counted inputs are refused-class;
# the cap input stays the _CapTimeout subclass (stopped_by_cap
# intercepts by provenance before counting, independent of class).
def test_cap_stop_is_not_counted(monkeypatch, metadata):
    class _CapTimeout(TimeoutError):
        pass

    monkeypatch.setattr(metadata, "stopped_by_cap",
                        lambda job, exc, from_cap: isinstance(exc, _CapTimeout))
    calls = _answers(monkeypatch, metadata, [_refused(), _refused(),
                                             _CapTimeout("budget"), _refused()])
    process = metadata.make_process_fn(URL, {"a": [1, 2, 3, 4], "b": [5]}, _Job())
    with closing(_process_db(5)) as conn:
        _, stats_a = process(conn, "a")
        # The cap stop neither counts nor resets: cluster a ends at
        # SILENCE = 2, so cluster b's first failure is the 3rd counted
        # failure and yields there. Counted, the cap input would be a
        # third counted event (classified via the fallback as
        # timeout_deadline it would feed SLOW, not SILENCE), cluster a
        # would consume the fourth input and yield inside cluster a;
        # reset, cluster a would end at 0 and cluster b's first call
        # would leave SILENCE at 1 and not yield.
        assert stats_a["stopped_by_cap"] is True
        assert not stats_a.get("deferred")
        assert len(calls) == 3
        _, stats_b = process(conn, "b")
    assert stats_b["deferred"] is True
    assert stats_b["error_name"] == "MODEL_UNAVAILABLE"
    # R2: cluster b yields on the third REFUSED input, not on a busy slot.
    assert "transport_other" in stats_b["reason"] and "streak=3" in stats_b["reason"]
    assert len(calls) == 4


# T7 (Level B, INVARIANT): urlopen raises URLError(ConnectionRefused)
# on every call; the real transport + enrich_one + process defer after
# 3 exhausted points -- the class travelled from the real transport.
def test_urlopen_refused_end_to_end_defers(monkeypatch, metadata):
    urlopen_calls = []

    def refusing_urlopen(req, timeout=None):
        urlopen_calls.append(req)
        raise ue.URLError(ConnectionRefusedError(111, "Connection refused"))

    monkeypatch.setattr(metadata._u, "urlopen", refusing_urlopen)
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)
    monkeypatch.setenv("QNIGHT_ENRICH_ATTEMPTS", "1")
    process = metadata.make_process_fn(URL, {"a": [1, 2, 3, 4]}, _Job())
    with closing(_process_db(4)) as conn:
        _, stats = process(conn, "a")
    assert len(urlopen_calls) == 3
    assert stats["deferred"] is True
    assert stats["error_name"] == "MODEL_UNAVAILABLE"
    assert "transport_refused" in stats["reason"]


# T8 (kill-switch): env=0 restores legacy counting + ModelBackendDown.
def test_kill_switch_legacy_mode(monkeypatch, metadata):
    monkeypatch.setenv("QNIGHT_METADATA_BREAKER_CLASSIFY", "0")
    calls = _answers(monkeypatch, metadata, [TimeoutError("x") for _ in range(5)])
    job = _Job()
    process = metadata.make_process_fn(URL, {"a": list(range(1, 6))}, job)
    assert job.logs == ["metadata classify v1 active",
                        "metadata breaker mode=legacy"]
    with closing(_process_db(5)) as conn:
        with pytest.raises(metadata.ModelBackendDown) as caught:
            process(conn, "a")
    assert len(calls) == 3
    assert "MODEL_BACKEND_DOWN" in str(caught.value)


# T8: with the switch unset, the same inputs follow T2a (new mode).
def test_kill_switch_unset_classify_mode(monkeypatch, metadata):
    monkeypatch.delenv("QNIGHT_METADATA_BREAKER_CLASSIFY", raising=False)
    calls = _answers(monkeypatch, metadata, [TimeoutError("x") for _ in range(5)])
    job = _Job()
    process = metadata.make_process_fn(URL, {"a": list(range(1, 6))}, job)
    assert job.logs == ["metadata classify v1 active",
                        "metadata breaker mode=classify"]
    with closing(_process_db(5)) as conn:
        _, stats = process(conn, "a")
    assert len(calls) == 5
    assert stats["cluster_failed"]
    assert not stats.get("deferred")
