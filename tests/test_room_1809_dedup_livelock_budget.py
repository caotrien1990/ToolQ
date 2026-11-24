# pyright: reportAttributeAccessIssue=false, reportOptionalMemberAccess=false, reportArgumentType=false, reportGeneralTypeIssues=false
"""Fix-DL / Fix-MQ2 2026-09-23: dedup livelock bounds and the shared pass-cap budget.

dedup: the scan window stuck at before_id=1210412 since 2026-08-31 held one cluster
with 320,906 model-band pairs, so every capped pass redid the same 38 clusters and
then died inside it, and the cursor never moved. These tests pin the two bounds that
close it (auto-only above DEDUP_LLM_PAIRS_MAX; resume-by-digest after a CLEAN
completion) and the rule that a failure, a stop, a pause or a stale group is never
recorded -- recording one of those would skip work that was never done.

metadata: its budget arithmetic now comes from _qnight_budget, the functions dedup
uses; these mirror test_room_0309_budget_contracts for the metadata caller.
"""
import importlib.util
import json
import sqlite3
import sys
import urllib.error as _ue
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO = Path(__file__).resolve().parents[1]
for _rel in ("bin", "qsleep/bin", "tests"):
    if str(REPO / _rel) not in sys.path:
        sys.path.insert(0, str(REPO / _rel))

from test_qnight_p2_p4_regressions import _create_db, _insert_point  # noqa: E402


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, REPO / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


d = _load("_fixdl_dedup", "qsleep/bin/clm_qtask_dedup.py")
m = _load("_fixdl_metadata", "qsleep/bin/clm_qtask_metadata.py")

# 1-2, 1-3, 2-3, 2-4, 3-4 are model-band pairs (jaccard 0.6); 1-4 is an auto pair (1.0).
BAND = {1: "alpha beta gamma delta", 2: "alpha beta gamma echo",
        3: "alpha beta gamma foxtrot", 4: "alpha beta gamma delta"}


class _Job:
    def __init__(self, ledger):
        self.ledger = ledger
        self.messages = []

    def log(self, message):
        self.messages.append(message)


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "dedup.db"
    _create_db(path)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    for pid, text in BAND.items():
        _insert_point(conn, pid, point=text)
    conn.commit()
    yield conn
    conn.close()


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "ledger"
    path.mkdir()
    return path


@pytest.fixture(autouse=True)
def _default_ceiling(monkeypatch):
    monkeypatch.delenv("DEDUP_LLM_PAIRS_MAX", raising=False)


def _model(monkeypatch, answer=False):
    calls = []

    def same(url, first, second, timeout):
        calls.append((first, second))
        return answer
    monkeypatch.setattr(d, "llm_same", same)
    return calls


def _no_model(monkeypatch):
    monkeypatch.setattr(d, "llm_same", lambda *a, **kw: pytest.fail("model called"))


def _run(job, clusters, conn, cid="c", no_llm=False):
    return d.make_process_fn("unused", clusters, no_llm, job)(conn, cid)


def _progress(ledger):
    return ledger / d._PROGRESS_FILE


def test_oversized_model_band_merges_auto_only_without_the_model(db, ledger, monkeypatch):
    monkeypatch.setenv("DEDUP_LLM_PAIRS_MAX", "1")
    _no_model(monkeypatch)
    job = _Job(ledger)
    candidates, stats = _run(job, {"c": [1, 2, 3, 4]}, db)
    assert stats["auto_only"] is True and stats["llm_pairs_over"] == 1
    assert "cluster_failed" not in stats
    # The auto pair still publishes: auto-only bounds the cost, it does not drop work.
    assert [(c["survivor_id"], c["duplicate_ids"]) for c in candidates] == [(4, [1])]
    assert db.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 1
    assert any("auto-only" in message for message in job.messages)


@pytest.mark.parametrize("ceiling,auto_only", [("4", True), ("5", False)])
def test_ceiling_boundary_is_strictly_greater_than(db, ledger, monkeypatch, ceiling, auto_only):
    # The cluster has exactly 5 model-band pairs: 5 may still ask the model, 4 may not.
    monkeypatch.setenv("DEDUP_LLM_PAIRS_MAX", ceiling)
    calls = _model(monkeypatch)
    _, stats = _run(_Job(ledger), {"c": [1, 2, 3, 4]}, db)
    assert bool(stats.get("auto_only")) is auto_only
    assert bool(calls) is not auto_only


@pytest.mark.parametrize("raw", ["", "  ", "abc", "-1", "1.5"])
def test_unusable_ceiling_falls_back_to_the_default(db, ledger, monkeypatch, raw):
    monkeypatch.setenv("DEDUP_LLM_PAIRS_MAX", raw)
    assert d._llm_pairs_max() == d._LLM_PAIRS_MAX_DEFAULT
    calls = _model(monkeypatch)
    _, stats = _run(_Job(ledger), {"c": [1, 2, 3, 4]}, db)
    assert calls and "auto_only" not in stats


def test_clean_cluster_is_skipped_by_the_next_pass(db, ledger, monkeypatch):
    calls = _model(monkeypatch)
    _, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert calls and "unchanged_since_last_pass" not in stats
    _no_model(monkeypatch)
    job = _Job(ledger)
    again, stats = _run(job, {"c": [1, 2]}, db)
    assert again == [] and stats == {"merges": 0, "unchanged_since_last_pass": True}
    assert any("unchanged since its last complete pass" in message for message in job.messages)


@pytest.mark.parametrize("change", [
    "UPDATE distilled_points SET point='alpha beta gamma golf' WHERE id=2",
    "UPDATE distilled_points SET observation_count=3 WHERE id=2",
    "UPDATE distilled_points SET confidence=0.9 WHERE id=1",
])
def test_changed_member_reruns_the_cluster(db, ledger, monkeypatch, change):
    _model(monkeypatch)
    _run(_Job(ledger), {"c": [1, 2]}, db)
    db.execute(change)
    db.commit()
    calls = _model(monkeypatch)
    _, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert calls and "unchanged_since_last_pass" not in stats


def test_a_no_llm_pass_does_not_vouch_for_a_model_pass(db, ledger, monkeypatch):
    _no_model(monkeypatch)
    _run(_Job(ledger), {"c": [1, 2]}, db, no_llm=True)
    calls = _model(monkeypatch)
    _, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert calls and "unchanged_since_last_pass" not in stats


def test_a_different_ceiling_does_not_vouch_for_the_cluster(db, ledger, monkeypatch):
    monkeypatch.setenv("DEDUP_LLM_PAIRS_MAX", "1")
    _no_model(monkeypatch)
    _run(_Job(ledger), {"c": [1, 2, 3, 4]}, db)
    monkeypatch.delenv("DEDUP_LLM_PAIRS_MAX")
    calls = _model(monkeypatch)
    _, stats = _run(_Job(ledger), {"c": [1, 2, 3, 4]}, db)
    assert calls and "unchanged_since_last_pass" not in stats


def test_failed_cluster_is_not_recorded(db, ledger, monkeypatch):
    def down(*a, **kw):
        raise ValueError("DEDUP_RESPONSE_INVALID: malformed model response")
    monkeypatch.setattr(d, "llm_same", down)
    _, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert stats["cluster_failed"].startswith("DEDUP_LLM_FAILURE")
    assert not _progress(ledger).exists()


def test_cap_stop_is_not_recorded(db, ledger, monkeypatch):
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 109.8))

    def expire(*a, **kw):
        raise TimeoutError("DEDUP_REQUEST_DEADLINE")
    monkeypatch.setattr(d, "llm_same", expire)
    job = _Job(ledger)
    job._max_sec, job._cap_started = 10, 100
    _, stats = _run(job, {"c": [1, 2]}, db)
    assert stats["stopped_by_cap"] is True and "cluster_failed" not in stats
    assert not _progress(ledger).exists()


def test_pause_is_not_recorded(db, ledger, monkeypatch):
    monkeypatch.setattr(d, "qpause_requested", lambda signal: True)
    _no_model(monkeypatch)
    job = _Job(ledger)
    job.pause_signal = ledger / "pause"
    _, stats = _run(job, {"c": [1, 2]}, db)
    assert stats["paused"] is True
    assert not _progress(ledger).exists()


def test_stale_group_is_not_recorded(db, ledger, monkeypatch):
    path = db.execute("PRAGMA database_list").fetchone()[2]

    def same_while_a_writer_edits(url, first, second, timeout):
        with sqlite3.connect(path) as other:
            other.execute("UPDATE distilled_points SET observation_count=5 WHERE id=1")
        return True
    monkeypatch.setattr(d, "llm_same", same_while_a_writer_edits)
    candidates, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    assert candidates == [] and stats["stale_groups"] == 1
    assert not _progress(ledger).exists()


@pytest.mark.parametrize("corrupt", ["intact", "garbage", "empty", "schema",
                                     "done-list", "digest-int", "top-list"])
def test_unreadable_progress_reruns_the_cluster(db, ledger, monkeypatch, corrupt):
    _model(monkeypatch)
    _run(_Job(ledger), {"c": [1, 2]}, db)
    path = _progress(ledger)
    body = json.loads(path.read_text(encoding="utf-8"))
    if corrupt == "garbage":
        path.write_text("{not json", encoding="utf-8")
    elif corrupt == "empty":
        path.write_text("", encoding="utf-8")
    elif corrupt == "schema":
        body["schema_version"] = 99
        path.write_text(json.dumps(body), encoding="utf-8")
    elif corrupt == "done-list":
        body["done"] = list(body["done"].values())
        path.write_text(json.dumps(body), encoding="utf-8")
    elif corrupt == "digest-int":
        body["done"]["c"] = 12345
        path.write_text(json.dumps(body), encoding="utf-8")
    elif corrupt == "top-list":
        path.write_text(json.dumps([body]), encoding="utf-8")
    calls = _model(monkeypatch)
    _, stats = _run(_Job(ledger), {"c": [1, 2]}, db)
    # "intact" is the positive control: the same file, untouched, must skip.
    skipped = bool(stats.get("unchanged_since_last_pass"))
    assert skipped is (corrupt == "intact")
    assert bool(calls) is (corrupt != "intact")


def test_progress_keeps_only_clusters_of_the_current_window(db, ledger, monkeypatch):
    _model(monkeypatch)
    _run(_Job(ledger), {"c": [1, 2]}, db)
    _run(_Job(ledger), {"d": [3, 2]}, db, cid="d")
    done = json.loads(_progress(ledger).read_text(encoding="utf-8"))["done"]
    assert set(done) == {"d"}
    assert not ledger.joinpath(d._PROGRESS_FILE + ".tmp").exists()


def test_unwritable_progress_is_logged_and_the_merge_still_publishes(db, tmp_path, monkeypatch):
    monkeypatch.setattr(d, "llm_same", lambda *a, **kw: True)
    job = _Job(tmp_path / "no" / "such" / "ledger")
    candidates, stats = _run(job, {"c": [1, 2]}, db)
    assert len(candidates) == 1 and stats["merges"] == 1
    assert any("progress not saved" in message for message in job.messages)


# ---- metadata: the same budget functions, the other caller -------------------------

_ENRICHED = {"subjects": ["bugfix/debug", "mcp-config"], "tags": ["qid"],
             "aliases": [], "confidence": 0.8}
_SUCCESS_DIAGNOSTICS = {"parse_attempts": 1, "last_error": "",
                        "subjects_dropped": 0, "error_excerpt": ""}


class _CapJob:
    pause_signal = Path("unused.pause")

    def __init__(self, max_sec=None, started=None):
        if max_sec is not None:
            self._max_sec, self._cap_started = max_sec, started
        self.messages = []

    def log(self, message):
        self.messages.append(message)

    def cap_reached(self):
        return False

    def heartbeat(self, **kwargs):
        return None


@pytest.fixture
def meta(monkeypatch):
    monkeypatch.setattr(m, "qpause_requested", lambda signal: False)
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE distilled_points (id INTEGER PRIMARY KEY, raw_turn_id INTEGER,
            subject TEXT, point TEXT, evidence_snippet TEXT, tags TEXT, deleted_at TEXT);
        CREATE TABLE review_queue (queue_id TEXT PRIMARY KEY, cluster_id TEXT,
            candidate_type TEXT, payload_json TEXT, source_refs_json TEXT,
            status TEXT, ingested_at TEXT);
        INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags)
        VALUES(7, 70, 'general', 'point', 'evidence', '[]');
    """)
    yield conn
    conn.close()


def _meta_run(conn, job):
    return m.make_process_fn("unused", {"meta-b0": [7]}, job)(conn, "meta-b0")


@pytest.mark.parametrize("left", [0.01, 0.4, 0.999, 1.25])
def test_metadata_fractional_cap_stops_before_the_tail(meta, monkeypatch, left):
    # WATCHDOG-FIX 2026-11-21 (claim S4.2). This test used to pin Fix-MQ2 for the
    # metadata caller: int(budget) turned 0.4 into 0, enrich_one read 0 as "no
    # timeout" and ran a full 120s past the cap, so it asserted enrich_one received
    # timeout=left verbatim. The pre-gate admission check at
    # qsleep/bin/clm_qtask_metadata.py:905 makes that branch UNREACHABLE BY DESIGN:
    # _POINT_TAIL_WORST_SEC (338s) is above the 120s per-call budget, so any
    # remainder small enough to be fractional is small enough to stop the point
    # before it starts the unbounded tail (slots gate + enrich + publication lock).
    # The exact-float contract therefore no longer has a metadata leg: it lives on
    # the dedup side (tests/test_room_0309_budget_contracts.py:60, whose caller has
    # no pre-gate guard) and inside _qnight_budget.call_budget itself.
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 110 - left))
    seen = []
    gate_calls = []

    def enrich(*a, timeout, **kw):
        seen.append(timeout)
        return _ENRICHED, _SUCCESS_DIAGNOSTICS
    monkeypatch.setattr(m, "enrich_one", enrich)
    monkeypatch.setattr(m, "_slots_gate", lambda url: gate_calls.append(url))
    job = _CapJob(10, 100)
    cands, stats = _meta_run(meta, job)
    assert seen == [] and gate_calls == [], "point started the unbounded tail"
    assert stats["stopped_by_cap"] is True and stats["attempted"] == 0
    assert stats["cluster_failed"] is None and cands == []
    assert any("before slots gate" in msg for msg in job.messages)


def test_metadata_guard_stops_at_the_per_call_budget_remaining(meta, monkeypatch):
    """Pins the relationship that made the fractional leg above dead.

    remaining is exactly 120.0s here, i.e. the per-call budget: without the guard
    call_budget(job, 120.0) returns (120.0, False) and the point runs a full
    120s; with it, 120 < _POINT_TAIL_WORST_SEC stops the point first. If anyone
    lowers the guard below the per-call budget the assertion fails and the
    exact-float pin must be restored on this caller too.
    """
    assert m._POINT_TAIL_WORST_SEC > 120.0
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 980.0))   # 1000 - 120
    seen = []
    gate_calls = []

    def enrich(*a, timeout, **kw):
        seen.append(timeout)
        return _ENRICHED, _SUCCESS_DIAGNOSTICS
    monkeypatch.setattr(m, "enrich_one", enrich)
    monkeypatch.setattr(m, "_slots_gate", lambda url: gate_calls.append(url))
    job = _CapJob(1000, 100)
    cands, stats = _meta_run(meta, job)
    assert seen == [] and gate_calls == []
    assert stats["stopped_by_cap"] is True and stats["attempted"] == 0


def test_metadata_uncapped_job_gets_the_full_per_call_budget(meta, monkeypatch):
    seen = []

    def enrich(*a, timeout, **kw):
        seen.append(timeout)
        return _ENRICHED, _SUCCESS_DIAGNOSTICS
    monkeypatch.setattr(m, "enrich_one", enrich)
    monkeypatch.setattr(m, "_slots_gate", lambda url: None)
    _meta_run(meta, _CapJob())
    assert seen == [120.0]


@pytest.mark.parametrize("elapsed", [10.0, 11.0])
def test_metadata_expired_cap_is_a_guard_stop_before_the_model(meta, monkeypatch, elapsed):
    # Guard-1 pin (follow-up 2026-11-24, R4-style re-scope of the old
    # test_metadata_expired_cap_never_calls_the_model). remaining = max_sec 10 -
    # elapsed (10/11) = 0/-1s, far under _POINT_TAIL_WORST_SEC (338s), so the guard
    # at qsleep/bin/clm_qtask_metadata.py:905 stops the point BEFORE the gate and
    # before enrich_one: the expired-cap mechanism inside the call path never runs.
    # The pytest.fail stub below is a regression TRIPWIRE, not an exercised path --
    # if the guard ever lets an expired-cap point through, the model call fails the
    # test loudly. attempted == 0 + stopped_by_cap pin the guard stop itself.
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 100 + elapsed))
    monkeypatch.setattr(m, "enrich_one", lambda *a, **kw: pytest.fail("cap bypass"))
    cands, stats = _meta_run(meta, _CapJob(10, 100))
    assert cands == [] and stats["stopped_by_cap"] is True and stats["attempted"] == 0
    assert stats["cluster_failed"] is None


@pytest.mark.parametrize("exc", [TimeoutError("metadata enrichment deadline exceeded"),
                                 _ue.URLError(TimeoutError("timed out"))])
def test_metadata_tiny_remaining_cap_stops_before_the_tail(meta, monkeypatch, exc):
    # Guard pin: remaining is 1s (max_sec 10 - elapsed 9), far under
    # _POINT_TAIL_WORST_SEC, so the guard at clm_qtask_metadata.py:905 stops the
    # point BEFORE the gate and before enrich_one. The enrich stub that used to
    # stand here is gone because it could never be reached (measured 2026-11-23:
    # attempted=0, enrich_invoked=0, stopped_by_cap decided from from_cap alone).
    # errors == 0 is what pins the guard path: a gate run would record one
    # slot_busy error.
    # NOTE: "exc" is inert now -- both items exercise the same guard stop. It stays
    # because dropping the parametrize would take this file from 40 collected tests
    # to 39, and V2 pins 40; the dead stub went, the surface count did not.
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 109.0))

    _, stats = _meta_run(meta, _CapJob(10, 100))
    assert stats["stopped_by_cap"] is True
    assert stats["cluster_failed"] is None and stats["errors"] == 0


def test_metadata_cap_crossed_during_a_full_per_call_budget_is_a_cap_stop(meta, monkeypatch):
    # The budget was the full 120s (from_cap False), but the pass cap ran out while the
    # call was in flight: cap_spent decides, not the budget source.
    clock = [100.0]
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: clock[0]))
    seen = []

    def expire(*a, **kw):
        seen.append(True)
        clock[0] = 601.0
        raise TimeoutError("metadata enrichment deadline exceeded")
    monkeypatch.setattr(m, "enrich_one", expire)
    # Stubbed here as well as by the conftest fixture, because this test's whole
    # claim is that the tail ran: the real gate on URL "unused" answers slot_busy
    # and stops the point before enrich, which is the shape D:402 pins, not this one.
    monkeypatch.setattr(m, "_slots_gate", lambda url: None)
    # remaining = 500 - (100 - 100) = 500 >= _POINT_TAIL_WORST_SEC (338), so both
    # guards let the point through; the jump makes elapsed 501 >= max_sec 500, so
    # the stop comes from cap_spent with from_cap False. Pre-fix this was
    # _CapJob(200, 100) with a 301.0 jump: remaining 100 < 338, so guard :905
    # stopped the point and neither the stub nor the clock ever ran (measured
    # 2026-11-23: attempted=0, enrich_invoked=0, GUARD2_STOPPED).
    _, stats = _meta_run(meta, _CapJob(500, 100))
    assert seen == [True], "the tail never ran, so cap_spent had nothing to decide"
    assert stats["stopped_by_cap"] is True and stats["cluster_failed"] is None


def test_metadata_per_call_timeout_below_cap_still_blames_the_cluster(meta, monkeypatch):
    # Mirror image: hours of cap left, so the model IS the cause.
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 100.0))

    def expire(*a, **kw):
        raise TimeoutError("metadata enrichment deadline exceeded")
    monkeypatch.setattr(m, "enrich_one", expire)
    monkeypatch.setattr(m, "_slots_gate", lambda url: None)
    _, stats = _meta_run(meta, _CapJob(100000, 100))
    assert stats["stopped_by_cap"] is False
    assert stats["cluster_failed"].startswith("MODEL_REQUEST_FAILURES")


def test_metadata_parse_retry_keeps_the_callers_timeout(monkeypatch):
    # The parse retry used to fall back to timeout=120 instead of the caller's value.
    seen = []
    replies = iter(["no json here", '{"subjects":["bugfix/debug"]}'])

    def fetch(url, content, timeout, attempts, deadline=None):
        seen.append(timeout)
        return next(replies)
    monkeypatch.setattr(m, "_fetch_with_transient_retry", fetch)
    monkeypatch.setattr(m.time, "sleep", lambda seconds: None)
    monkeypatch.setenv("QNIGHT_ENRICH_PARSE_RETRIES", "1")
    result, diagnostics = m.enrich_one("http://unused", "", "point", "", "", timeout=5.5)
    assert result is not None
    assert diagnostics["parse_attempts"] == 2
    assert seen == [5.5, 5.5]
