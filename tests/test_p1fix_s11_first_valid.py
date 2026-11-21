"""p1fix S11: first-valid-wins parse + subjects_dropped diagnostic (C12).

Plan v8 Sprint 11. _parse_enrich_json takes the FIRST valid object instead
of the last; the [:2] collapse is UNCHANGED (pinned by test + prompt
contract). The cut is made visible: the parse-result dict gains
_pre_cut_count (valid-distinct subjects in the selected object, counted
BEFORE [:2]), enrich_one transfers it to diagnostics as
subjects_dropped = max(0, pre_cut_count - len(kept)), where kept is the
post-[:2] list BEFORE the 1-subject fallback append. Parse failure has no
parsed dict, so subjects_dropped is 0 there. process() accumulates the
per-point values into a cluster-local total carried in the cluster stats
under key subjects_dropped; the phase-wide sum is S19's site (DEC-C26),
not this sprint's.
"""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import time
import types
from contextlib import closing
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"
_MODULE_NAME = "test_p1fix_s11_first_valid_module"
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


def _obj(subjects, tag):
    return json.dumps({"subjects": subjects, "tags": [tag], "confidence": 0.8})


def _tuple_answer(subjects, dropped):
    return ({"subjects": subjects, "tags": [], "aliases": [], "confidence": 0.8},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": dropped, "error_excerpt": ""})


def test_first_valid_object_wins(metadata):
    """Multi-object reply: the FIRST valid object is the answer; later
    objects are trailing noise. An object with no valid subjects is
    skipped, so the first VALID object wins."""
    first = _obj(["bugfix/debug"], "first")
    second = _obj(["mcp-config"], "second")
    parsed = metadata._parse_enrich_json(
        "Reasoning.\n" + first + "\ntrailing noise\n" + second)
    assert parsed["subjects"] == ["bugfix/debug"]
    assert parsed["_obj"]["tags"] == ["first"]
    assert parsed["_pre_cut_count"] == 1
    # Same rule through enrich_one: the applied result is the first object.
    monkeypatch_fetch = first + "\n" + second
    import unittest.mock as mock
    with mock.patch.object(metadata, "_fetch_with_transient_retry",
                           return_value=monkeypatch_fetch):
        res, _diag = metadata.enrich_one(URL, "s", "point", "ev", [])
    assert res["subjects"][0] == "bugfix/debug"
    assert res["tags"] == ["first"]
    # First object has only invalid subjects: skipped, next valid wins.
    bad = _obj(["not-a-category"], "bad")
    parsed_skip = metadata._parse_enrich_json(bad + "\n" + second)
    assert parsed_skip["subjects"] == ["mcp-config"]
    assert parsed_skip["_obj"]["tags"] == ["second"]
    # Non-dict JSON value first: skipped, the object after it wins.
    parsed_list = metadata._parse_enrich_json('[1, 2, 3]\n' + first)
    assert parsed_list["subjects"] == ["bugfix/debug"]
    # Garbage only: still None (parser purity preserved).
    assert metadata._parse_enrich_json("no json at all") is None


def test_subjects_dropped_diagnostic(monkeypatch, metadata):
    """3-subject reply: 2 kept + dropped=1 in diagnostics, via the
    _pre_cut_count emission + formula. Parse failure: dropped=0."""
    three = _obj(["bugfix/debug", "mcp-config", "rawcut"], "t")
    parsed = metadata._parse_enrich_json(three)
    assert parsed["subjects"] == ["bugfix/debug", "mcp-config"]
    assert parsed["_pre_cut_count"] == 3
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: three)
    res, diag = metadata.enrich_one(URL, "s", "point", "ev", [])
    assert res["subjects"] == ["bugfix/debug", "mcp-config"]
    # dropped == 1 while len(kept) == 2: the v2 max(0, len-2) formula
    # (always 0) is NOT what produced this value.
    assert diag["subjects_dropped"] == 1
    assert diag["parse_attempts"] == 1
    # _pre_cut_count counts VALID-DISTINCT subjects only: duplicates,
    # invalid names, and whitespace-padded repeats do not inflate it.
    messy = _obj(["bugfix/debug", "bugfix/debug", "mcp-config",
                  "not-a-category", " rawcut ", " rawcut"], "m")
    parsed_messy = metadata._parse_enrich_json(messy)
    assert parsed_messy["_pre_cut_count"] == 3
    assert parsed_messy["subjects"] == ["bugfix/debug", "mcp-config"]
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: messy)
    _res2, diag2 = metadata.enrich_one(URL, "s", "point", "ev", [])
    assert diag2["subjects_dropped"] == 1
    # 1-subject reply: the fallback appends a second subject, but kept is
    # measured BEFORE the fallback, so dropped stays 0.
    one = _obj(["bugfix/debug"], "o")
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: one)
    res3, diag3 = metadata.enrich_one(URL, "s", "point", "ev", [])
    assert len(res3["subjects"]) == 2
    assert diag3["subjects_dropped"] == 0
    # Parse failure: no parsed dict exists, dropped is 0 (stated).
    monkeypatch.setattr(metadata, "_fetch_with_transient_retry",
                        lambda *a, **kw: "no json here")
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)
    monkeypatch.setenv("QNIGHT_ENRICH_PARSE_RETRIES", "1")
    with pytest.raises(metadata.ParseFailure) as caught:
        metadata.enrich_one(URL, "s", "point", "ev", [])
    assert caught.value.diagnostics["subjects_dropped"] == 0
    assert caught.value.diagnostics["parse_attempts"] == 2


def test_two_subject_collapse_unchanged(metadata):
    """The [:2] collapse is pinned: order preserved, exactly 2 kept,
    dropped counts the rest."""
    two = _obj(["bugfix/debug", "mcp-config"], "t")
    parsed = metadata._parse_enrich_json(two)
    assert parsed["subjects"] == ["bugfix/debug", "mcp-config"]
    assert parsed["_pre_cut_count"] == 2
    four = _obj(["bugfix/debug", "mcp-config", "rawcut",
                 "general-session-memory"], "f")
    parsed4 = metadata._parse_enrich_json(four)
    assert parsed4["subjects"] == ["bugfix/debug", "mcp-config"]
    assert parsed4["_pre_cut_count"] == 4
    monkeypatch_fetch = four
    import unittest.mock as mock
    with mock.patch.object(metadata, "_fetch_with_transient_retry",
                           return_value=monkeypatch_fetch):
        res, diag = metadata.enrich_one(URL, "s", "point", "ev", [])
    assert res["subjects"] == ["bugfix/debug", "mcp-config"]
    assert diag["subjects_dropped"] == 2


def test_cluster_accumulates_subjects_dropped(monkeypatch, metadata):
    """process() sums per-point dropped values into the cluster stats;
    the total is cluster-local, and a parse failure contributes 0."""
    answers = iter([
        _tuple_answer(["bugfix/debug", "mcp-config"], 1),
        _tuple_answer(["bugfix/debug", "mcp-config"], 0),
        _tuple_answer(["bugfix/debug", "mcp-config"], 2),
        metadata.ParseFailure({"parse_attempts": 2, "last_error": "parse_failure",
                               "subjects_dropped": 0, "error_excerpt": "x"}),
        _tuple_answer(["bugfix/debug", "mcp-config"], 1),
    ])

    def enrich(*args, **kwargs):
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(metadata, "enrich_one", enrich)
    job = _Job()
    process = metadata.make_process_fn(URL, {"c1": [1, 2, 3, 4, 5]}, job)
    with closing(_process_db(5)) as conn:
        _cands, stats = process(conn, "c1")
    assert stats["subjects_dropped"] == 4
    assert stats["attempted"] == 5
    # S12: the parse failure parks instead of entering errors.
    assert stats["errors"] == 0
    assert stats["metadata_parked_points"] == [4]
    assert stats["metadata_parked_count"] == 1
    # Cluster-locality: a fresh cluster starts from 0.
    answers2 = iter([_tuple_answer(["bugfix/debug", "mcp-config"], 0)])
    monkeypatch.setattr(metadata, "enrich_one",
                        lambda *a, **kw: next(answers2))
    process2 = metadata.make_process_fn(URL, {"c2": [1]}, job)
    with closing(_process_db(1)) as conn:
        _cands2, stats2 = process2(conn, "c2")
    assert stats2["subjects_dropped"] == 0


def test_benchmark_fifty_synthetic_replies(metadata):
    """50 synthetic replies (single/multi-object, trailing garbage,
    1/2/3 subjects): parser unit suite under 5s, every shape decided."""
    replies = []
    expected = []
    for i in range(50):
        shape = i % 5
        if shape == 0:
            replies.append(_obj(["bugfix/debug", "mcp-config"], f"s{i}"))
            expected.append((["bugfix/debug", "mcp-config"], 2, 0))
        elif shape == 1:
            replies.append(_obj(["bugfix/debug", "mcp-config", "rawcut"], f"s{i}"))
            expected.append((["bugfix/debug", "mcp-config"], 3, 1))
        elif shape == 2:
            replies.append(_obj(["bugfix/debug", "mcp-config"], f"s{i}")
                           + "\ngarbage\n" + _obj(["rawcut"], "trail"))
            expected.append((["bugfix/debug", "mcp-config"], 2, 0))
        elif shape == 3:
            replies.append(_obj(["bugfix/debug", "mcp-config", "rawcut"], f"s{i}")
                           + "\n" + _obj(["general-session-memory"], "trail"))
            expected.append((["bugfix/debug", "mcp-config"], 3, 1))
        else:
            replies.append(_obj(["bugfix/debug"], f"s{i}"))
            expected.append((["bugfix/debug"], 1, 0))
    started = time.monotonic()
    for reply, (subjects, pre_cut, _dropped) in zip(replies, expected):
        parsed = metadata._parse_enrich_json(reply)
        assert parsed["subjects"] == subjects
        assert parsed["_pre_cut_count"] == pre_cut
    assert time.monotonic() - started < 5


def test_real_worker_run_first_objects_applied(monkeypatch, metadata, tmp_path):
    """Real enrich_one + real process: multi-object stub replies apply
    the FIRST objects; queue rows + cluster stats agree on the cut."""
    import re
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)
    monkeypatch.setenv("QNIGHT_ENRICH_PARSE_RETRIES", "1")

    def fetch(url, content, timeout, attempts, deadline=None):
        match = re.search(r"Point: point (\d+)", content)
        pid = int(match.group(1)) if match else -1
        first = _obj(["bugfix/debug", "mcp-config", "rawcut"], f"first{pid}")
        second = _obj(["general-session-memory"], f"second{pid}")
        if pid % 2 == 0:
            first = _obj(["bugfix/debug", "mcp-config"], f"first{pid}")
        return "Reasoning.\n" + first + "\n" + second

    monkeypatch.setattr(metadata, "_fetch_with_transient_retry", fetch)
    job = _Job()
    process = metadata.make_process_fn(URL, {"c1": [1, 2, 3, 4, 5, 6]}, job)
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
             for i in range(1, 7)])
        conn.commit()
        cands, stats = process(conn, "c1")
        rows = conn.execute(
            "SELECT payload_json FROM review_queue ORDER BY queue_id").fetchall()
    assert len(cands) == 6
    assert stats["cluster_failed"] is None
    # Odd pids: 3-subject first object -> dropped 1 each; even: 0.
    assert stats["subjects_dropped"] == 3
    assert stats["errors"] == 0
    for row in rows:
        payload = json.loads(row["payload_json"])
        # First object's first-2 subjects; the trailing object never lands.
        assert payload["suggested_subjects"] == ["bugfix/debug", "mcp-config"]
