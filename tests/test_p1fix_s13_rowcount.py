"""p1fix S13: rowcount-checked queue landing (X3, MEDIUM).

Plan v8 Sprint 13. Landing is proved, never assumed: cursor.rowcount
after INSERT OR IGNORE (1 = inserted, 0 = conflict) decides whether the
candidate enters finals. On conflict the existing row is re-SELECTed
(same transaction, before the per-point commit) and routed by the
status-routing table shared with S14 (DEC-F3 plan order): (i)
pending/applying/applied + same target -> already_queued; (ii) terminal
status -> S14 routing count; (iii) 'parked' on a candidate qid ->
qid_conflict_anomaly; (iv) different target / unparseable payload /
other status -> qid_conflict_anomaly. S13 writes NOTHING new on the
conflict path: the branches route or count only.

Notes: the re-SELECT's CASE WHEN json_valid guard keeps the query total
(bare json_extract raises on malformed JSON, verified on SQLite 3.53.1)
so the DEC-F3 terminal+unparseable overlap routes instead of raising;
the guard mirrors S14's seq-query predicate (DEC-E6). The RETURNING
test pins the dormant U-D1-B fallback procedure; production uses
rowcount (verified reliable on connect_writer cursors).
"""
from __future__ import annotations

import importlib.util
import json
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
_MODULE_NAME = "test_p1fix_s13_rowcount_module"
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
        evidence_snippet TEXT, tags TEXT, deleted_at TEXT, confidence REAL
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


def _queue_row(conn, qid, status, payload_json):
    conn.execute(
        "INSERT INTO review_queue(queue_id,cluster_id,candidate_type,payload_json,"
        "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,?,?)",
        (qid, "metadata_enrich", "metadata_enrich", payload_json, "[70]", status, NOW))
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


def _ok_tuple(subjects, dropped=0):
    return ({"subjects": subjects, "tags": [], "aliases": [], "confidence": 0.8},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": dropped, "error_excerpt": ""})


def test_phantom_success_eliminated(metadata, monkeypatch):
    """A duplicate qid is silently ignored by INSERT OR IGNORE, but the
    candidate must NOT be reported: no finals entry, no overwrite of
    the existing row, already_queued counted."""
    conn = _db(1)
    payload = json.dumps({"target_table": "distilled_points", "target_id": 1,
                          "suggested_subjects": ["old"], "suggested_tags": [],
                          "suggested_aliases": [], "suggested_confidence": 0.5,
                          "old_subject": "general", "evidence": "evidence 1"},
                         ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_1", "pending", payload)
    job = _Job()
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1], job)(conn, "meta-b0")
    assert cands == []
    assert stats["queued"] == 0
    assert stats["already_queued"] == 1
    assert stats["insert_conflict_terminal"] == 0
    assert stats["qid_conflict_anomaly"] == 0
    assert stats["candidates"] == 0
    rows = _rows(conn)
    assert list(rows) == ["metadata_enrich__dp_1"]
    assert rows["metadata_enrich__dp_1"] == ("pending", payload)


def test_fresh_qid_appends_once(metadata, monkeypatch):
    conn = _db(2)
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1, 2])(conn, "meta-b0")
    assert [c["queue_id"] for c in cands] == ["metadata_enrich__dp_1", "metadata_enrich__dp_2"]
    assert stats["queued"] == 2
    assert stats["already_queued"] == 0
    assert stats["insert_conflict_terminal"] == 0
    assert stats["qid_conflict_anomaly"] == 0
    assert stats["candidates"] == 2
    rows = _rows(conn)
    assert len(rows) == 2
    for pid in (1, 2):
        _status, payload_json = rows["metadata_enrich__dp_%d" % pid]
        assert json.loads(payload_json)["target_id"] == pid


def test_terminal_conflict_routes_to_x4(metadata, monkeypatch):
    """DEC-F3: a terminal status routes to S14 even with an unparseable
    payload or a differing payload target. S14 pinned-behavior change
    #3: the routing still counts (terminal 3, anomaly 0), but the S14
    disposition now supersedes each digest-less conflict (rule 1) --
    the S13-era "no supersede row" shape is gone by design. Pid 2's
    supersede is __s1 (its malformed base row is excluded from the seq
    COUNT by json_valid) and pid 3's is __s1 too (its base row targets
    999, not pid 3, so COUNT=0 there as well -- plan-literal COUNT
    shape: only rows FOR THE TARGET count)."""
    conn = _db(3)
    p1 = json.dumps({"target_id": 1}, ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_1", "rejected", p1)
    _queue_row(conn, "metadata_enrich__dp_2", "quarantined", "{not json")
    p3 = json.dumps({"target_id": 999}, ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_3", "auto_rejected", p3)
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1, 2, 3])(conn, "meta-b0")
    assert [c["queue_id"] for c in cands] == ["metadata_enrich__dp_1__s2",
                                              "metadata_enrich__dp_2__s1",
                                              "metadata_enrich__dp_3__s1"]
    assert stats["insert_conflict_terminal"] == 3
    assert stats["queued"] == 3
    assert stats["already_queued"] == 0
    assert stats["qid_conflict_anomaly"] == 0
    rows = _rows(conn)
    assert len(rows) == 6
    assert rows["metadata_enrich__dp_1"] == ("rejected", p1)
    assert rows["metadata_enrich__dp_2"] == ("quarantined", "{not json")
    assert rows["metadata_enrich__dp_3"] == ("auto_rejected", p3)
    for pid, seq in ((1, 2), (2, 1), (3, 1)):
        status, payload_json = rows["metadata_enrich__dp_%d__s%d" % (pid, seq)]
        assert status == "pending"
        payload = json.loads(payload_json)
        assert payload["supersedes"] == "metadata_enrich__dp_%d" % pid
        assert payload["target_id"] == pid
        assert len(payload["enrichment_digest"]) == 64


def test_qid_conflict_anomaly_logged(metadata, monkeypatch):
    """Branches (iii) + (iv): parked-on-candidate-qid (namespace
    violation, DEC-B52), different target, unparseable payload, other
    status. All counted + logged, NO WRITE."""
    conn = _db(4)
    p1 = json.dumps({"target_id": 1}, ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_1", "parked", p1)
    p2 = json.dumps({"target_id": 999}, ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_2", "pending", p2)
    _queue_row(conn, "metadata_enrich__dp_3", "pending", "{broken")
    p4 = json.dumps({"target_id": 4}, ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_4", "weird_status", p4)
    job = _Job()
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [1, 2, 3, 4], job)(conn, "meta-b0")
    assert cands == []
    assert stats["qid_conflict_anomaly"] == 4
    assert stats["queued"] == 0
    assert stats["already_queued"] == 0
    assert stats["insert_conflict_terminal"] == 0
    rows = _rows(conn)
    assert len(rows) == 4
    assert rows["metadata_enrich__dp_1"] == ("parked", p1)
    assert rows["metadata_enrich__dp_2"] == ("pending", p2)
    assert rows["metadata_enrich__dp_3"] == ("pending", "{broken")
    assert rows["metadata_enrich__dp_4"] == ("weird_status", p4)
    assert not [q for q in rows if q.startswith("metadata_park__")]
    anomaly_logs = [m for m in job.logs if m.startswith("qid_conflict_anomaly")]
    assert len(anomaly_logs) == 4
    for pid in (1, 2, 3, 4):
        assert any("metadata_enrich__dp_%d" % pid in m for m in anomaly_logs)
    # Branch (iv) logs qid + both target_ids.
    mismatched = [m for m in anomaly_logs if "metadata_enrich__dp_2" in m]
    assert len(mismatched) == 1
    assert "999" in mismatched[0] and "pid=2" in mismatched[0]


def test_same_target_text_form_target_id(metadata, monkeypatch):
    """DEC-E6: a TEXT-form target_id ('5') CAST-normalizes to 5 and
    routes branch (i); a TEXT-form DIFFERENT target routes branch (iv)."""
    conn = _db(6)
    p5 = json.dumps({"target_id": "5"}, ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_5", "pending", p5)
    p6 = json.dumps({"target_id": "999"}, ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_6", "pending", p6)
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    cands, stats = _process(metadata, [5, 6])(conn, "meta-b0")
    assert cands == []
    assert stats["already_queued"] == 1
    assert stats["qid_conflict_anomaly"] == 1
    assert stats["queued"] == 0
    assert stats["insert_conflict_terminal"] == 0


def test_insert_returning_proves_landing(tmp_path):
    """U-D1-B fallback procedure (dormant): INSERT OR IGNORE ...
    RETURNING yields the row iff THIS run inserted it, zero rows on
    conflict. Pinned through the real connect_writer so the fallback
    stays provable if rowcount ever proves unreliable."""
    from clm_lib.writer_admission import connect_writer

    db = tmp_path / "returning.db"
    conn = connect_writer(str(db), timeout=60, writer="probe-s13-test")
    conn.execute("CREATE TABLE review_queue(queue_id TEXT PRIMARY KEY, status TEXT, payload_json TEXT)")
    conn.commit()
    qid = "metadata_enrich__dp_1"
    fresh = conn.execute(
        "INSERT OR IGNORE INTO review_queue(queue_id,status,payload_json) "
        "VALUES(?,?,?) RETURNING queue_id", (qid, "pending", "{}"))
    assert fresh.fetchall() == [(qid,)]
    conn.commit()
    conflict = conn.execute(
        "INSERT OR IGNORE INTO review_queue(queue_id,status,payload_json) "
        "VALUES(?,?,?) RETURNING queue_id", (qid, "pending", "{}"))
    assert conflict.fetchall() == []
    conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    conn.close()


def test_benchmark_rowcount_replay(metadata, monkeypatch):
    """Plan benchmark: ~20-point replay through the real process
    closure: fresh + pre-existing pending + pre-existing rejected +
    one mismatched-qid row. Fixture run <60s. S14 pinned-behavior
    change #3: the rejected rows supersede (rule 1), so finals/queued
    include the 2 supersede landings."""
    conn = _db(20)
    pre = {}
    for pid in (1, 2, 3):
        payload = json.dumps({"target_id": pid}, ensure_ascii=False)
        _queue_row(conn, "metadata_enrich__dp_%d" % pid, "pending", payload)
        pre[pid] = ("pending", payload)
    for pid in (4, 5):
        payload = json.dumps({"target_id": pid}, ensure_ascii=False)
        _queue_row(conn, "metadata_enrich__dp_%d" % pid, "rejected", payload)
        pre[pid] = ("rejected", payload)
    payload6 = json.dumps({"target_id": 999}, ensure_ascii=False)
    _queue_row(conn, "metadata_enrich__dp_6", "pending", payload6)
    pre[6] = ("pending", payload6)
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **k: _ok_tuple(["general"]))
    started = time.monotonic()
    cands, stats = _process(metadata, list(range(1, 21)))(conn, "meta-b0")
    elapsed = time.monotonic() - started
    assert elapsed < 60
    assert [c["queue_id"] for c in cands] == ["metadata_enrich__dp_4__s2",
                                              "metadata_enrich__dp_5__s2"] + \
                                             ["metadata_enrich__dp_%d" % pid for pid in range(7, 21)]
    assert stats["queued"] == 16
    assert stats["already_queued"] == 3
    assert stats["insert_conflict_terminal"] == 2
    assert stats["qid_conflict_anomaly"] == 1
    assert stats["attempted"] == 20
    assert stats["errors"] == 0
    assert stats["candidates"] == 16
    rows = _rows(conn)
    assert len(rows) == 22
    for pid, expected in pre.items():
        assert rows["metadata_enrich__dp_%d" % pid] == expected
    for pid in (4, 5):
        status, payload_json = rows["metadata_enrich__dp_%d__s2" % pid]
        assert status == "pending"
        assert json.loads(payload_json)["supersedes"] == "metadata_enrich__dp_%d" % pid
    for pid in range(7, 21):
        _status, payload_json = rows["metadata_enrich__dp_%d" % pid]
        assert json.loads(payload_json)["target_id"] == pid
