"""p1fix S17: error carriage beyond first-error-only (C11+X2, D1-7).

Plan v8 Sprint 17. The verdict shape carried one error per cluster (the
first failure's text) and truncated the failed-clusters list without
totals; per-cluster error data never left the worker closure. The fix:

* WORKER stats extension (DEC-A4): ``error_entries`` -- a PARALLEL LIST
  alongside the process ``errors`` list (same loop, same order; each entry
  ``{error_class, excerpt, point_ref}``; excerpts capped at 300 chars),
  built alongside, NEVER parsed from the ``errors`` strings; plus
  ``error_kinds`` -- a SORTED LIST of distinct classes (open vocabulary:
  ``_classify_error`` values PLUS ``envelope_error``, DEC-B31 -- raised,
  not classified, DEC-C24). The stats ``errors`` COUNT is unchanged.
* AGGREGATION (common): the ``[:20]`` list is kept; each entry gains
  ``errors`` (per-entry typed list, CAPPED at 10, truncation noted via
  ``errors_truncated: int``) + ``error_kinds``; the first-error ``error``
  field is KEPT. The result gains ``error_histogram`` (Counter over the
  FULL per-cluster lists) + ``failed_error_total`` -- FAILED-CLUSTERS-ONLY,
  accumulated in the ``_cf`` arm during the consumption loop (DEC-C23).
  The caps bound only the displayed entries, never the histogram/total.

Plan-named tests: ``test_error_kinds_histogram_mixed``,
``test_error_entries_parallel_to_errors``,
``test_failed_clusters_list_bound_kept``, ``test_first_error_still_present``.
Documented extras: the histogram-scope pins (cap/deferred/paused clusters
contribute nothing) and the benchmark (25 failed clusters x 12 entries).
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import time
import types
import urllib.error as ue
from collections import Counter
from contextlib import closing
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
QBIN = ROOT / "qsleep" / "bin"
METADATA_PATH = QBIN / "clm_qtask_metadata.py"
_MODULE_NAME = "test_p1fix_s17_error_carriage_module"
_COMMON_NAME = "_qnight_common_s17"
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


def _http_error(code, msg):
    return ue.HTTPError(URL, code, msg, Message(), None)


def _envelope_error():
    # Mimics _post_chat: the envelope failure is RAISED with error_class
    # set on the exception, never produced by _classify_error (DEC-B31).
    exc = ValueError("garbage envelope: not json")
    setattr(exc, "error_class", "envelope_error")
    return exc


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


def _run_cluster(monkeypatch, metadata, answers):
    """Drive the real worker process() over len(answers) points."""
    job = _Job()
    calls = _answers(monkeypatch, metadata, answers)
    monkeypatch.setattr(metadata, "qpause_requested", lambda signal: False)
    n = len(answers)
    process = metadata.make_process_fn(URL, {"c1": list(range(1, n + 1))}, job)
    with closing(_process_db(n)) as conn:
        _cands, stats = process(conn, "c1")
    return stats, calls


def _parse_failure(metadata, excerpt="not json"):
    return metadata.ParseFailure({"parse_attempts": 2, "last_error": "parse_failure",
                                  "subjects_dropped": 0, "error_excerpt": excerpt})


def test_error_kinds_histogram_mixed(monkeypatch, metadata, job):
    """Mixed kinds incl. envelope_error: kinds sorted + round-trip; the
    run_clusters histogram equals Counter(classes) over the FULL lists."""
    # Part 1 -- worker: one cluster, six distinct kinds, no streak trips.
    stats, _ = _run_cluster(monkeypatch, metadata, [
        _http_error(500, "boom one"), _http_error(429, "slow down"),
        TimeoutError("slow"),
        ue.URLError(ConnectionRefusedError("refused")),
        _envelope_error(), _http_error(400, "bad"),
        _ok_answer(), _ok_answer()])
    assert stats["errors"] == 6
    assert stats["cluster_failed"] is not None
    entries = stats["error_entries"]
    assert [e["point_ref"] for e in entries] == [1, 2, 3, 4, 5, 6]
    assert [e["error_class"] for e in entries] == [
        "http_5xx_other", "http_429", "timeout_deadline",
        "transport_refused", "envelope_error", "http_4xx"]
    assert stats["error_kinds"] == sorted({
        "http_5xx_other", "http_429", "timeout_deadline",
        "transport_refused", "envelope_error", "http_4xx"})
    assert isinstance(stats["error_kinds"], list)
    assert "boom one" in entries[0]["excerpt"]
    assert all(len(e["excerpt"]) <= 300 for e in entries)
    assert all(set(e) == {"error_class", "excerpt", "point_ref"} for e in entries)
    # DEC-C22: no set-typed values anywhere in the stats dict.
    assert json.loads(json.dumps(stats))["error_kinds"] == stats["error_kinds"]

    # Part 2 -- aggregation: stub stats with the same mix through real
    # run_clusters; histogram/total cover the FULL lists.
    _qc, j = job

    def entries_for(pid0, kinds):
        return [{"error_class": k, "excerpt": "ex %s" % k,
                 "point_ref": pid0 + i} for i, k in enumerate(kinds)]

    mix = {
        "c1": ["http_5xx_other", "http_5xx_other", "http_429"],
        "c2": ["envelope_error"] * 5 + ["timeout_deadline"] * 7,
        "c3": ["http_4xx"],
    }

    def process(conn, cid):
        kinds = mix[cid]
        ents = entries_for(100, kinds)
        return [], {"candidates": 0, "attempted": len(kinds),
                    "errors": len(kinds),
                    "cluster_failed": "MODEL_REQUEST_FAILURES attempted=%d errors=%d"
                                      % (len(kinds), len(kinds)),
                    "error_entries": ents,
                    "error_kinds": sorted(set(kinds))}

    res = j.run_clusters(["c1", "c2", "c3"], process, track_processed=False)
    all_kinds = mix["c1"] + mix["c2"] + mix["c3"]
    assert res["error_histogram"] == Counter(all_kinds)
    assert res["failed_error_total"] == len(all_kinds) == 16
    assert [e["cluster"] for e in res["failed_clusters"]] == ["c1", "c2", "c3"]
    c2 = res["failed_clusters"][1]
    assert len(c2["errors"]) == 10
    assert c2["errors_truncated"] == 2
    assert c2["error_kinds"] == ["envelope_error", "timeout_deadline"]
    assert res["failed_clusters"][0]["errors_truncated"] == 0
    assert json.loads(json.dumps(res))["error_histogram"] == res["error_histogram"]


def test_error_entries_parallel_to_errors(monkeypatch, metadata):
    """Parallel-list invariant: equal length/order vs the process errors
    list; entries are built alongside, never parsed from the strings."""
    # A tail carrying a fake "class: " prefix must NOT reclassify the entry.
    stats, _ = _run_cluster(monkeypatch, metadata, [
        _http_error(500, "timeout_deadline: fake"),
        _ok_answer(),
        _http_error(500, "boom three"),
        _parse_failure(metadata, "bad json here"),
        _http_error(500, "boom five"),
        _ok_answer()])
    assert stats["errors"] == 3
    entries = stats["error_entries"]
    assert len(entries) == stats["errors"]
    assert [e["point_ref"] for e in entries] == [1, 3, 5]
    assert [e["error_class"] for e in entries] == ["http_5xx_other"] * 3
    assert "timeout_deadline: fake" in entries[0]["excerpt"]
    assert entries[0]["error_class"] == "http_5xx_other"
    # The parked parse failure enters NEITHER list.
    assert 4 in stats["metadata_parked_points"]
    assert 4 not in [e["point_ref"] for e in entries]
    assert stats["error_kinds"] == ["http_5xx_other"]

    # Invariant holds at zero: all-OK cluster.
    stats0, _ = _run_cluster(monkeypatch, metadata, [_ok_answer()] * 3)
    assert stats0["errors"] == 0
    assert stats0["error_entries"] == []
    assert stats0["error_kinds"] == []

    # Invariant holds when every failure parks.
    stats_p, _ = _run_cluster(monkeypatch, metadata, [
        _parse_failure(metadata, "bad one"),
        _parse_failure(metadata, "bad two"),
        _ok_answer()])
    assert stats_p["errors"] == 0
    assert stats_p["error_entries"] == []
    assert stats_p["error_kinds"] == []
    assert stats_p["metadata_parked_count"] == 2


def test_failed_clusters_list_bound_kept(job):
    """The [:20] list bound + the per-entry 10-cap hold; the histogram and
    total still cover the FULL lists (DEC-C23)."""
    _qc, j = job

    def process(conn, cid):
        n = int(cid[1:])
        kinds = ["http_5xx_other"] * 3
        if n == 1:
            kinds = ["http_429"] * 12
        if n == 25:
            kinds = ["rare_kind_25"] * 3
        ents = [{"error_class": k, "excerpt": "ex", "point_ref": 100 + i}
                for i, k in enumerate(kinds)]
        return [], {"candidates": 0, "attempted": len(kinds),
                    "errors": len(kinds),
                    "cluster_failed": "MODEL_REQUEST_FAILURES attempted=%d errors=%d"
                                      % (len(kinds), len(kinds)),
                    "error_entries": ents,
                    "error_kinds": sorted(set(kinds))}

    cids = ["c%d" % i for i in range(1, 26)]
    res = j.run_clusters(cids, process, track_processed=False)
    assert len(res["failed_clusters"]) == 20
    first = res["failed_clusters"][0]
    assert first["cluster"] == "c1"
    assert len(first["errors"]) == 10
    assert first["errors_truncated"] == 2
    assert first["error_kinds"] == ["http_429"]
    # Clusters 21-25 are NOT displayed, but their entries ARE counted.
    assert "c25" not in [e["cluster"] for e in res["failed_clusters"]]
    assert res["error_histogram"]["rare_kind_25"] == 3
    assert res["error_histogram"] == Counter(
        ["http_429"] * 12 + ["http_5xx_other"] * 3 * 23 + ["rare_kind_25"] * 3)
    assert res["failed_error_total"] == 12 + 3 * 23 + 3 == 84


def test_first_error_still_present(job):
    """Backward compat: the first-error `error` field remains, with the
    existing [:300] shape, alongside the new keys."""
    _qc, j = job
    first = "MODEL_REQUEST_FAILURES attempted=2 errors=2 first=TimeoutError: model timed out"
    long_cf = "X" * 400

    def process(conn, cid):
        cf = first if cid == "c1" else long_cf
        ents = [{"error_class": "timeout_deadline", "excerpt": "slow",
                 "point_ref": 1}]
        return [], {"candidates": 0, "attempted": 2, "errors": 2,
                    "cluster_failed": cf, "error_entries": ents,
                    "error_kinds": ["timeout_deadline"]}

    res = j.run_clusters(["c1", "c2"], process, track_processed=False)
    assert res["failed_clusters"][0]["error"] == first
    assert res["failed_clusters"][1]["error"] == "X" * 300
    for entry in res["failed_clusters"]:
        assert entry["errors"] != []
        assert entry["error_kinds"] == ["timeout_deadline"]
        assert entry["errors_truncated"] == 0


def test_histogram_failed_clusters_only_scope(job):
    """Scope (DEC-C23/D12): cap/deferred/paused clusters contribute no
    histogram entries; a cap+failed stats dict takes the cap branch."""
    _qc, j = job
    ents = [{"error_class": "http_5xx_other", "excerpt": "ex", "point_ref": 1}]

    def cap_only(conn, cid):
        return [], {"candidates": 0, "attempted": 1, "errors": 1,
                    "stopped_by_cap": True, "suppressed_errors": 1,
                    "error_entries": ents, "error_kinds": ["http_5xx_other"],
                    "cluster_failed": None}

    res = j.run_clusters(["c1"], cap_only, track_processed=False)
    assert res["stopped_by_cap"] is True
    assert "failed_clusters" not in res
    assert "error_histogram" not in res
    assert "failed_error_total" not in res

    def deferred_only(conn, cid):
        return [], {"candidates": 0, "attempted": 1, "errors": 1,
                    "deferred": True, "error_name": "WRITER_BUSY",
                    "reason": "busy", "error_entries": ents,
                    "error_kinds": ["http_5xx_other"], "cluster_failed": None}

    res = j.run_clusters(["c1"], deferred_only, track_processed=False)
    assert res["deferred"] is True
    assert "error_histogram" not in res
    assert "failed_error_total" not in res

    def paused_only(conn, cid):
        return [], {"candidates": 0, "attempted": 1, "errors": 1,
                    "paused": True, "error_entries": ents,
                    "error_kinds": ["http_5xx_other"], "cluster_failed": None}

    res = j.run_clusters(["c1"], paused_only, track_processed=False)
    assert res["paused"] is True
    assert "error_histogram" not in res

    def cap_and_failed(conn, cid):
        return [], {"candidates": 0, "attempted": 1, "errors": 1,
                    "stopped_by_cap": True,
                    "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1",
                    "error_entries": ents, "error_kinds": ["http_5xx_other"]}

    res = j.run_clusters(["c1"], cap_and_failed, track_processed=False)
    assert res["stopped_by_cap"] is True
    assert "failed_clusters" not in res
    assert "error_histogram" not in res

    # Failed cluster first, cap cluster second (loop breaks at the cap):
    # the histogram counts the failed cluster only.
    def mixed(conn, cid):
        if cid == "c1":
            return [], {"candidates": 0, "attempted": 1, "errors": 1,
                        "cluster_failed": "MODEL_REQUEST_FAILURES attempted=1 errors=1",
                        "error_entries": ents, "error_kinds": ["http_5xx_other"]}
        cap_ents = [{"error_class": "cap_only_kind", "excerpt": "ex",
                     "point_ref": 2}]
        return [], {"candidates": 0, "attempted": 1, "errors": 1,
                    "stopped_by_cap": True, "error_entries": cap_ents,
                    "error_kinds": ["cap_only_kind"], "cluster_failed": None}

    res = j.run_clusters(["c1", "c2"], mixed, track_processed=False)
    assert res["error_histogram"] == {"http_5xx_other": 1}
    assert res["failed_error_total"] == 1


def test_benchmark_mixed_fixture(job):
    """Benchmark: 25 failed clusters x 12 mixed-kind entries through real
    run_clusters; list bound + histogram exactness over the FULL lists;
    fixture run <60s."""
    _qc, j = job
    kinds = ["http_5xx_other", "http_429", "timeout_deadline",
             "transport_refused", "envelope_error", "http_4xx"]

    def process(conn, cid):
        n = int(cid[1:])
        ks = [kinds[(n + i) % len(kinds)] for i in range(12)]
        ents = [{"error_class": k, "excerpt": "ex %d" % i, "point_ref": 100 + i}
                for i, k in enumerate(ks)]
        return [], {"candidates": 0, "attempted": 12, "errors": 12,
                    "cluster_failed": "MODEL_REQUEST_FAILURES attempted=12 errors=12",
                    "error_entries": ents, "error_kinds": sorted(set(ks))}

    cids = ["c%d" % i for i in range(1, 26)]
    started = time.monotonic()
    res = j.run_clusters(cids, process, track_processed=False)
    elapsed = time.monotonic() - started
    assert elapsed < 60, elapsed
    assert len(res["failed_clusters"]) == 20
    assert all(len(e["errors"]) == 10 for e in res["failed_clusters"])
    assert all(e["errors_truncated"] == 2 for e in res["failed_clusters"])
    expected = Counter()
    for n in range(1, 26):
        for i in range(12):
            expected[kinds[(n + i) % len(kinds)]] += 1
    assert res["error_histogram"] == expected
    assert res["failed_error_total"] == 300
    assert json.loads(json.dumps(res))["failed_error_total"] == 300
