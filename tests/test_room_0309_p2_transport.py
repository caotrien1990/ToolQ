# pyright: reportArgumentType=false
"""ST03: P2 llm_same exceptions classify; later clusters still run.

Invariant: timeout/transport/poison stay cluster_failed (not job abort).
Auth/config 4xx is nonretryable so a poison cluster cannot starve the rest.
#7 TimeoutError path stays retryable.
"""
from __future__ import annotations

import json
import sqlite3
import urllib.error
from pathlib import Path

import pytest

from test_qnight_common_cluster_failed import _load_common
from test_qnight_p2_p4_regressions import _create_db, _insert_point, dedup


@pytest.fixture
def dedup_db(tmp_path):
    db = tmp_path / "dedup.db"
    _create_db(db)
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE writer_probe(value INTEGER)")
    for pid, point in [(4, "apple orange pear grape"), (3, "apple orange pear grape"),
                       (2, "tiger lion bear wolf"), (1, "tiger lion bear fox")]:
        _insert_point(conn, pid, point=point)
    conn.commit()
    yield db, conn
    conn.close()


def _run_two_clusters(dedup_db, monkeypatch, tmp_path, boom):
    db, conn = dedup_db
    qc = _load_common()
    ledger, queue = tmp_path / "nightly" / "ledger", tmp_path / "nightly" / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    job = qc.QNightJob("dedup", db=str(db), ledger=ledger, queue=queue)
    seen = {}

    def model(*a, **kw):
        with sqlite3.connect(db, timeout=0) as other:
            other.execute("INSERT INTO writer_probe VALUES(1)")
        raise boom

    monkeypatch.setattr(dedup, "llm_same", model)
    real = dedup.make_process_fn("http://unused", {"bad": [2, 1], "later": [4, 3]}, False, job)

    def wrapped(c, cid):
        candidates, stats = real(c, cid)
        seen[cid] = stats
        return candidates, stats

    try:
        result = job.run_clusters(["bad", "later"], wrapped, track_processed=True)
        return result, seen, job, conn
    finally:
        job.cleanup(release_after=False)


def test_http_403_does_not_abort_later_cluster(dedup_db, monkeypatch, tmp_path):
    boom = urllib.error.HTTPError("http://unused", 403, "forbidden", {}, None)
    result, seen, job, conn = _run_two_clusters(dedup_db, monkeypatch, tmp_path, boom)
    assert "later" in seen, seen
    assert result.get("error_name") == "CLUSTER_FAILURES"
    assert seen["bad"].get("retryable") is False
    assert "HTTPError" in seen["bad"]["cluster_failed"]
    assert "403" in seen["bad"]["cluster_failed"] or "forbidden" in seen["bad"]["cluster_failed"]
    assert result["candidates"] == 1
    marked = [json.loads(line)["cluster_id"] for line in Path(job.processed_path).read_text(encoding="utf-8").splitlines()]
    assert "bad" not in marked and "later" in marked
    assert conn.execute("SELECT COUNT(*) FROM writer_probe").fetchone()[0] >= 1


def test_poison_response_is_retryable_and_later_runs(dedup_db, monkeypatch, tmp_path):
    boom = ValueError("DEDUP_RESPONSE_INVALID: expected unambiguous YES or NO")
    result, seen, job, conn = _run_two_clusters(dedup_db, monkeypatch, tmp_path, boom)
    assert "later" in seen, seen
    assert result.get("error_name") == "CLUSTER_FAILURES"
    assert seen["bad"].get("retryable") is True
    assert "ValueError" in seen["bad"]["cluster_failed"]
    assert "DEDUP_RESPONSE_INVALID" in seen["bad"]["cluster_failed"]
    assert result["candidates"] == 1
    marked = [json.loads(line)["cluster_id"] for line in Path(job.processed_path).read_text(encoding="utf-8").splitlines()]
    assert "bad" not in marked and "later" in marked


def test_timeout_stays_retryable_sibling(dedup_db, monkeypatch, tmp_path):
    boom = TimeoutError("DEDUP_REQUEST_DEADLINE")
    result, seen, job, conn = _run_two_clusters(dedup_db, monkeypatch, tmp_path, boom)
    assert seen["bad"].get("retryable") is True
    assert "TimeoutError" in seen["bad"]["cluster_failed"]
    assert "later" in seen
    assert result.get("error_name") == "CLUSTER_FAILURES"
    assert result["candidates"] == 1
