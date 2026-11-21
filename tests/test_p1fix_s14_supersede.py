"""p1fix S14: supersede-or-park + queue_id reuse decision (X4/F-C12).

Plan v8 Sprint 14. Triggered ONLY from the S13 terminal-conflict
branch: a re-enrichment after a terminal row either lands a real
supersede row (new digest) or parks (same digest), so the loop
terminates in permanent park and history is never rewritten. Queue IDs
are NEVER reused for different content (F-C12): first enrichment keeps
exactly one row per point, supersedes use __s<seq>, parks use
metadata_park__.

Digest (DEC-B26, ONE definition): sha256 over the canonical JSON of the
suggested fields + the 3 version inputs. Latest-digest lookup (DEC-F4):
highest __s<seq> suffix (base qid = seq 0), tiebreak latest
ingested_at. Precedence (DEC-C31): (1) no stored digest -> supersede
once + write the digest; (2) digests differ -> supersede + write the
digest; (3) digests equal -> park (kind "same_digest"). Seq = COUNT+1
over ALL rows for the target (payload-based, including supersedes and
park rows): the first supersede from a counted base row is __s2; a
malformed base row is excluded from COUNT by json_valid, so its first
supersede is __s1. Seq collisions retry the next seq, bounded 3
attempts, then loud SupersedeSeqExhausted with a stats fragment
(DEC-C29). Terminal rows are immutable history: no production UPDATE
targets a terminal row.
"""
from __future__ import annotations

import importlib.util
import json
import random
import sqlite3
import sys
import time
import types
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "bin", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(_path))

METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"
_MODULE_NAME = "test_p1fix_s14_supersede_module"
_MISSING = object()
URL = "http://unused"
NOW = datetime.now(timezone.utc).isoformat()


def _module(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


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


def _db(n):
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


def _queue_row(conn, qid, status, payload_json, ingested_at=None, candidate_type="metadata_enrich"):
    conn.execute(
        "INSERT INTO review_queue(queue_id,cluster_id,candidate_type,payload_json,"
        "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,?,?)",
        (qid, "metadata_enrich", candidate_type, payload_json, "[70]", status,
         ingested_at or NOW))
    conn.commit()


def _rows(conn):
    return {r[0]: (r[1], r[2]) for r in conn.execute(
        "SELECT queue_id, status, payload_json FROM review_queue")}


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


def _ok_tuple(subjects, tags=None, aliases=None, confidence=0.8, dropped=0):
    return ({"subjects": subjects, "tags": tags or [], "aliases": aliases or [],
             "confidence": confidence},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": dropped, "error_excerpt": ""})


def _digest_inputs(m):
    return {"parser_version": m.PARSER_VERSION,
            "prompt_or_schema_version": m.PROMPT_OR_SCHEMA_VERSION,
            "model_fingerprint": m._effective_model()}


def _digest_for(m, subjects, tags=None, aliases=None, confidence=0.8):
    """The enrichment digest the worker computes for a stub enrichment
    returning these suggested fields (same inputs, same function)."""
    return m._enrichment_digest(
        {"suggested_subjects": subjects, "suggested_tags": tags or [],
         "suggested_aliases": aliases or [], "suggested_confidence": confidence},
        _digest_inputs(m))


def _terminal_payload(pid, digest=None):
    payload = {"target_table": "distilled_points", "target_id": pid,
               "suggested_subjects": ["old"], "suggested_tags": [],
               "suggested_aliases": [], "suggested_confidence": 0.5,
               "old_subject": "general", "evidence": "evidence %d" % pid}
    if digest is not None:
        payload["enrichment_digest"] = digest
    return json.dumps(payload, ensure_ascii=False)


def test_queue_id_reuse_supersede(metadata, monkeypatch):
    """Supersede final carries EXACTLY the 5 keys with queue_id ==
    supersede_qid; no supersede_seq key (DEC-F11). The supersede row
    carries supersedes + enrichment_digest; the terminal row is
    untouched history."""
    conn = _db(1)
    base = _terminal_payload(1)
    _queue_row(conn, "metadata_enrich__dp_1", "rejected", base)
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1])(conn, "meta-b0")
    assert len(cands) == 1
    assert set(cands[0]) == {"queue_id", "target_id", "subjects", "tags", "confidence"}
    assert cands[0]["queue_id"] == "metadata_enrich__dp_1__s2"
    assert cands[0]["target_id"] == 1
    assert "supersede_seq" not in cands[0]
    assert stats["queued"] == 1
    assert stats["insert_conflict_terminal"] == 1
    rows = _rows(conn)
    assert rows["metadata_enrich__dp_1"] == ("rejected", base)
    status, payload_json = rows["metadata_enrich__dp_1__s2"]
    assert status == "pending"
    payload = json.loads(payload_json)
    assert payload["supersedes"] == "metadata_enrich__dp_1"
    assert payload["target_id"] == 1
    assert payload["enrichment_digest"] == _digest_for(metadata, ["general"])
    assert payload["suggested_subjects"] == ["general"]


def test_queue_id_reuse_same_digest_parks(metadata, monkeypatch):
    """Cycle 1 supersedes + writes the digest; cycle 2 with the SAME
    enrichment parks (rule 3) -- no new supersede row, no finals."""
    conn = _db(1)
    _queue_row(conn, "metadata_enrich__dp_1", "rejected", _terminal_payload(1))
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    process = _process(metadata, [1])
    cands1, stats1 = process(conn, "meta-b0")
    assert len(cands1) == 1
    assert stats1["queued"] == 1
    cands2, stats2 = process(conn, "meta-b0")
    assert cands2 == []
    assert stats2["queued"] == 0
    assert stats2["insert_conflict_terminal"] == 1
    assert stats2["metadata_parked_points"] == [1]
    rows = _rows(conn)
    assert len(rows) == 3
    assert [q for q in rows if "__s" in q] == ["metadata_enrich__dp_1__s2"]
    park_qids = [q for q in rows if q.startswith("metadata_park__dp_1__")]
    assert len(park_qids) == 1
    status, payload_json = rows[park_qids[0]]
    assert status == "parked"
    park_payload = json.loads(payload_json)
    assert park_payload["cause"] == "same_digest"
    assert park_payload["error_excerpt"] == ""


def test_supersede_seq_uniqueness(metadata, monkeypatch):
    """COUNT+1 seq assignment + collision retry. Pid 1: a foreign-type
    row squats __s2 (invisible to COUNT) -> the INSERT collides ->
    retry lands __s3. Pid 2: base + __s2 with a differing digest ->
    COUNT=2 -> __s3 directly. All qids unique."""
    conn = _db(2)
    _queue_row(conn, "metadata_enrich__dp_1", "rejected", _terminal_payload(1))
    _queue_row(conn, "metadata_enrich__dp_1__s2", "pending",
               json.dumps({"target_id": 1}, ensure_ascii=False),
               candidate_type="dedup_merge")
    _queue_row(conn, "metadata_enrich__dp_2", "rejected", _terminal_payload(2))
    _queue_row(conn, "metadata_enrich__dp_2__s2", "pending",
               _terminal_payload(2, digest="0" * 64))
    assert _digest_for(metadata, ["general"]) != "0" * 64
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1, 2])(conn, "meta-b0")
    assert [c["queue_id"] for c in cands] == ["metadata_enrich__dp_1__s3",
                                              "metadata_enrich__dp_2__s3"]
    assert stats["queued"] == 2
    assert stats["insert_conflict_terminal"] == 2
    rows = _rows(conn)
    assert len(rows) == 6
    assert len(set(rows)) == 6
    # The squatting foreign row is untouched.
    assert rows["metadata_enrich__dp_1__s2"][0] == "pending"
    assert json.loads(rows["metadata_enrich__dp_1__s2"][1]) == {"target_id": 1}
    for pid in (1, 2):
        status, payload_json = rows["metadata_enrich__dp_%d__s3" % pid]
        assert status == "pending"
        assert json.loads(payload_json)["supersedes"] == "metadata_enrich__dp_%d" % pid


def test_supersede_digest_always_computable(metadata):
    """DEC-C31: the digest computation is total over enrich_one's
    normalized outputs. Fuzz over normalization-shaped values: always a
    64-lowercase-hex digest, deterministic, sensitive to each input."""
    rng = random.Random(20261118)
    pool = ["", "general", "bugfix/debug", "tiếng Việt", "x" * 500,
            "a\x01b", "emoji 🎉", "quote\"back\\slash", "UPPER", "123"]
    models = ["q", "", "Qwen3.6-35B", "mô hình", "x" * 100]
    seen = set()
    for _ in range(200):
        subjects = [rng.choice(pool) for _ in range(rng.randint(0, 3))]
        tags = [rng.choice(pool) for _ in range(rng.randint(0, 4))]
        aliases = [rng.choice(pool) for _ in range(rng.randint(0, 2))]
        confidence = rng.choice([0.0, 0.5, 0.95, 1.0, 1e-9, 0.123456789])
        payload = {"suggested_subjects": subjects, "suggested_tags": tags,
                   "suggested_aliases": aliases, "suggested_confidence": confidence}
        versions = {"parser_version": rng.choice([0, 1, 2, 999]),
                    "prompt_or_schema_version": rng.choice([0, 1, 7]),
                    "model_fingerprint": rng.choice(models)}
        first = metadata._enrichment_digest(payload, versions)
        second = metadata._enrichment_digest(payload, versions)
        assert isinstance(first, str) and len(first) == 64
        assert all(ch in "0123456789abcdef" for ch in first)
        assert first == second
        seen.add(first)
    assert len(seen) > 150
    base = {"suggested_subjects": ["general"], "suggested_tags": [],
            "suggested_aliases": [], "suggested_confidence": 0.8}
    versions = {"parser_version": 1, "prompt_or_schema_version": 1,
                "model_fingerprint": "q"}
    digest = metadata._enrichment_digest(base, versions)
    assert metadata._enrichment_digest({**base, "suggested_subjects": ["other"]}, versions) != digest
    assert metadata._enrichment_digest({**base, "suggested_confidence": 0.81}, versions) != digest
    assert metadata._enrichment_digest(base, {**versions, "model_fingerprint": "r"}) != digest
    assert metadata._enrichment_digest(base, {**versions, "parser_version": 2}) != digest


def test_terminal_rows_immutable(metadata, monkeypatch):
    """Terminal rows are immutable history: byte-identical (all
    columns) after the run. Supersede/park add rows; nothing UPDATEs
    a terminal row."""
    conn = _db(3)
    new_digest = _digest_for(metadata, ["general"])
    fixtures = [
        ("metadata_enrich__dp_1", "rejected", _terminal_payload(1)),
        ("metadata_enrich__dp_2", "auto_rejected", _terminal_payload(2)),
        ("metadata_enrich__dp_3", "quarantined", _terminal_payload(3)),
    ]
    for qid, status, payload in fixtures:
        conn.execute(
            "INSERT INTO review_queue(queue_id,cluster_id,candidate_type,payload_json,"
            "source_refs_json,status,ingested_at,decided_at,decided_by,applied_point_id) "
            "VALUES(?,?,?,?,?,?,?, '2026-01-01', 'tester', NULL)",
            (qid, "metadata_enrich", "metadata_enrich", payload, "[70]", status, NOW))
    # Pid 2's stored digest equals the new enrichment -> park disposition.
    _queue_row(conn, "metadata_enrich__dp_2__s2", "pending",
               _terminal_payload(2, digest=new_digest))
    conn.commit()
    qids = [f[0] for f in fixtures]
    before = [tuple(r) for r in conn.execute(
        "SELECT * FROM review_queue WHERE queue_id IN (?,?,?) ORDER BY queue_id", qids)]
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    _cands, stats = _process(metadata, [1, 2, 3])(conn, "meta-b0")
    assert stats["insert_conflict_terminal"] == 3
    assert stats["queued"] == 2  # pids 1, 3 supersede; pid 2 parks
    after = [tuple(r) for r in conn.execute(
        "SELECT * FROM review_queue WHERE queue_id IN (?,?,?) ORDER BY queue_id", qids)]
    assert after == before


def test_quarantined_conflict_routes(metadata, monkeypatch):
    """A quarantined row routes to S14 exactly like a rejected row:
    digest-less -> supersede (rule 1)."""
    conn = _db(1)
    base = _terminal_payload(1)
    _queue_row(conn, "metadata_enrich__dp_1", "quarantined", base)
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1])(conn, "meta-b0")
    assert [c["queue_id"] for c in cands] == ["metadata_enrich__dp_1__s2"]
    assert stats["queued"] == 1
    assert stats["insert_conflict_terminal"] == 1
    rows = _rows(conn)
    assert rows["metadata_enrich__dp_1"] == ("quarantined", base)
    assert json.loads(rows["metadata_enrich__dp_1__s2"][1])["supersedes"] == "metadata_enrich__dp_1"

def test_supersede_writes_digest(metadata, monkeypatch):
    """Real two-cycle fixture (DEC-F4): cycle 1 supersedes + writes the
    digest; cycle 2 looks the digest up and parks on equality /
    supersedes on difference; cycle 3 parks the changed point too --
    never re-supersedes unboundedly."""
    conn = _db(2)
    for pid in (1, 2):
        _queue_row(conn, "metadata_enrich__dp_%d" % pid, "rejected",
                   _terminal_payload(pid))
    digest_a = _digest_for(metadata, ["general"])
    digest_b = _digest_for(metadata, ["bugfix/debug"])
    assert digest_a != digest_b
    seen = {}

    def _stub(*a, **k):
        pid = int(a[2].split()[-1])
        seen[pid] = seen.get(pid, 0) + 1
        if pid == 2 and seen[pid] >= 2:
            return _ok_tuple(["bugfix/debug"])
        return _ok_tuple(["general"])

    monkeypatch.setattr(metadata, "enrich_one", _stub)
    process = _process(metadata, [1, 2])
    cands1, stats1 = process(conn, "meta-b0")
    assert stats1["queued"] == 2
    rows = _rows(conn)
    for pid in (1, 2):
        payload = json.loads(rows["metadata_enrich__dp_%d__s2" % pid][1])
        assert payload["enrichment_digest"] == digest_a
    cands2, stats2 = process(conn, "meta-b0")
    assert [c["queue_id"] for c in cands2] == ["metadata_enrich__dp_2__s3"]
    assert stats2["queued"] == 1
    assert stats2["metadata_parked_points"] == [1]
    rows = _rows(conn)
    assert json.loads(rows["metadata_enrich__dp_2__s3"][1])["enrichment_digest"] == digest_b
    assert json.loads(rows["metadata_enrich__dp_2__s3"][1])["supersedes"] == "metadata_enrich__dp_2"
    assert len([q for q in rows if "__s" in q]) == 3
    cands3, stats3 = process(conn, "meta-b0")
    assert cands3 == []
    assert stats3["queued"] == 0
    assert stats3["metadata_parked_points"] == [1, 2]
    rows = _rows(conn)
    assert len([q for q in rows if "__s" in q]) == 3
    assert len([q for q in rows if q.startswith("metadata_park__")]) == 2


def test_supersede_landing_counts_queued(metadata, monkeypatch):
    """DEC-E9/DEC-F7: a supersede landing counts BOTH queued and
    insert_conflict_terminal; a park disposition counts the routing
    only, queued unchanged."""
    conn = _db(2)
    _queue_row(conn, "metadata_enrich__dp_1", "rejected", _terminal_payload(1))
    _queue_row(conn, "metadata_enrich__dp_2", "auto_rejected", _terminal_payload(2))
    _queue_row(conn, "metadata_enrich__dp_2__s2", "pending",
               _terminal_payload(2, digest=_digest_for(metadata, ["general"])))
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1, 2])(conn, "meta-b0")
    assert [c["queue_id"] for c in cands] == ["metadata_enrich__dp_1__s2"]
    assert stats["queued"] == 1
    assert stats["insert_conflict_terminal"] == 2
    assert stats["already_queued"] == 0
    assert stats["qid_conflict_anomaly"] == 0
    assert stats["metadata_parked_points"] == [2]


def test_supersede_seq_exhausted_loud(metadata, monkeypatch):
    """3 failed seq attempts -> SupersedeSeqExhausted carrying the
    stats fragment as an attribute; the message carries
    supersede_seq_exhausted + the attempt count (DEC-C29)."""
    conn = _db(1)
    _queue_row(conn, "metadata_enrich__dp_1", "rejected", _terminal_payload(1))
    for seq in (5, 6, 7):
        _queue_row(conn, "metadata_enrich__dp_1__s%d" % seq, "pending",
                   _terminal_payload(1))
    assert len(_rows(conn)) == 4  # COUNT=4 -> start seq 5
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    with pytest.raises(metadata.SupersedeSeqExhausted) as excinfo:
        _process(metadata, [1])(conn, "meta-b0")
    exc = excinfo.value
    assert "supersede_seq_exhausted" in str(exc)
    assert "attempts=3" in str(exc)
    assert "metadata_enrich__dp_1" in str(exc)
    fragment = exc.stats
    assert isinstance(fragment, dict)
    assert fragment["insert_conflict_terminal"] == 1
    assert fragment["queued"] == 0
    assert fragment["supersede_attempts"] == 3
    assert fragment["pid"] == 1
    assert fragment["qid"] == "metadata_enrich__dp_1"
    assert fragment["attempted"] == 1
    assert fragment["candidates"] == 0
    assert fragment["already_queued"] == 0
    assert fragment["qid_conflict_anomaly"] == 0
    assert len(_rows(conn)) == 4  # no new row landed


def test_latest_digest_prefers_highest_seq(metadata, monkeypatch):
    """DEC-F4 ordering: the highest __s<seq> wins over the latest
    ingested_at, in both directions. Pid 1: __s3 (older) beats __s2
    (newer) -> its digest matches -> park. Pid 2: __s2 beats the base
    row (seq 0, newer) -> its digest differs -> supersede."""
    conn = _db(2)
    digest_new = _digest_for(metadata, ["general"])
    _queue_row(conn, "metadata_enrich__dp_1", "rejected", _terminal_payload(1))
    _queue_row(conn, "metadata_enrich__dp_1__s2", "pending",
               _terminal_payload(1, digest="c" * 64), ingested_at="2026-02-01T00:00:00+00:00")
    _queue_row(conn, "metadata_enrich__dp_1__s3", "pending",
               _terminal_payload(1, digest=digest_new), ingested_at="2026-01-01T00:00:00+00:00")
    _queue_row(conn, "metadata_enrich__dp_2", "rejected",
               _terminal_payload(2, digest=digest_new), ingested_at="2026-02-01T00:00:00+00:00")
    _queue_row(conn, "metadata_enrich__dp_2__s2", "pending",
               _terminal_payload(2, digest="d" * 64), ingested_at="2026-01-01T00:00:00+00:00")
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1, 2])(conn, "meta-b0")
    assert [c["queue_id"] for c in cands] == ["metadata_enrich__dp_2__s3"]
    assert stats["queued"] == 1
    assert stats["metadata_parked_points"] == [1]


def test_benchmark_supersede_replay(metadata, monkeypatch, tmp_path):
    """Plan benchmark: ~15-point replay through the real worker path
    with a stubbed model: rejected/auto_rejected/quarantined fixtures,
    three passes (supersede -> park-or-supersede -> converge), clause
    membership + termination asserted. Fixture run <60s."""
    db = _file_db(tmp_path, "supersede.db", 15)
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    statuses = ["rejected"] * 5 + ["auto_rejected"] * 5 + ["quarantined"] * 5
    for pid, status in enumerate(statuses, start=1):
        _queue_row(conn, "metadata_enrich__dp_%d" % pid, status, _terminal_payload(pid))
    assert {pid for ids in metadata.build_clusters(str(db), 20).values()
            for pid in ids} == set(range(1, 16))
    seen = {}

    def _stub(*a, **k):
        pid = int(a[2].split()[-1])
        seen[pid] = seen.get(pid, 0) + 1
        if pid == 15 and seen[pid] >= 2:
            return _ok_tuple(["bugfix/debug"])
        return _ok_tuple(["general"])

    monkeypatch.setattr(metadata, "enrich_one", _stub)
    process = _process(metadata, list(range(1, 16)))
    started = time.monotonic()
    cands1, stats1 = process(conn, "meta-b0")
    assert len(cands1) == 15
    assert stats1["queued"] == 15
    assert stats1["insert_conflict_terminal"] == 15
    cands2, stats2 = process(conn, "meta-b0")
    assert [c["queue_id"] for c in cands2] == ["metadata_enrich__dp_15__s3"]
    assert stats2["queued"] == 1
    assert stats2["insert_conflict_terminal"] == 15
    assert stats2["metadata_parked_points"] == list(range(1, 15))
    # Clause membership: every point is excluded from re-enrichment
    # (park arm + pending supersede rows).
    assert [pid for ids in metadata.build_clusters(str(db), 20).values()
            for pid in ids] == []
    rows_after_2 = _rows(conn)
    assert len([q for q in rows_after_2 if "__s" in q]) == 16
    cands3, stats3 = process(conn, "meta-b0")
    elapsed = time.monotonic() - started
    assert elapsed < 60
    assert cands3 == []
    assert stats3["queued"] == 0
    assert stats3["insert_conflict_terminal"] == 15
    assert stats3["metadata_parked_points"] == list(range(1, 16))
    # Termination: no new supersede row on pass 3; the only new row is
    # pid 15's first park (re-parks refresh the same park row).
    rows_after_3 = _rows(conn)
    assert len([q for q in rows_after_3 if "__s" in q]) == 16
    assert len(rows_after_3) == len(rows_after_2) + 1
    assert len([q for q in rows_after_3 if q.startswith("metadata_park__")]) == 15
    conn.close()
