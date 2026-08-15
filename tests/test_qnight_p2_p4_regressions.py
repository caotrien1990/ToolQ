from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
QNIGHT_BIN = ROOT / "qsleep" / "bin"
LEDGER_LIB = ROOT / "qsleep" / "ledger"
for import_dir in (str(QNIGHT_BIN), str(LEDGER_LIB)):
    if import_dir not in sys.path:
        sys.path.insert(0, import_dir)

import clm_qnight_common as common  # noqa: E402
import clm_qtask_dedup as dedup  # noqa: E402
import clm_qtask_purge as purge  # noqa: E402


def _create_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            subject TEXT,
            subtopic TEXT,
            raw_turn_id INTEGER,
            point TEXT,
            observation_count INTEGER,
            confidence REAL,
            tags TEXT,
            point_type TEXT,
            evidence_snippet TEXT,
            created_at TEXT,
            assist_score REAL,
            deleted_at TEXT
        );
        CREATE TABLE review_queue(
            queue_id TEXT PRIMARY KEY,
            cluster_id TEXT,
            candidate_type TEXT,
            payload_json TEXT,
            source_refs_json TEXT,
            status TEXT,
            ingested_at TEXT,
            decided_at TEXT,
            decided_by TEXT,
            applied_point_id INTEGER
        );
        -- FixQ-2621 (ISSUE-05): the purge/dedup query LEFT JOINs raw_turns for
        -- source_type. The fixture predates that join, so every test here died
        -- with "no such table: raw_turns" before reaching its assertion.
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY,
            source_type TEXT,
            status TEXT,
            deleted_at TEXT
        );
        """
    )
    conn.commit()
    conn.close()


def _insert_point(conn, point_id, *, subject="topic", subtopic="part",
                  point="alpha beta gamma delta", observation_count=1,
                  confidence=0.5, evidence="source evidence", created_at="2026-07-01",
                  assist_score=1.0, deleted_at=None) -> None:
    conn.execute(
        "INSERT INTO distilled_points VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (point_id, subject, subtopic, 1000 + point_id, point,
         observation_count, confidence, "[]", "extractive", evidence,
         created_at, assist_score, deleted_at),
    )


class _JobLog:
    def __init__(self):
        self.messages = []

    def log(self, message):
        self.messages.append(message)


def test_keyset_cursor_covers_every_window_and_advances_only_after_success(tmp_path):
    db = tmp_path / "warehouse.db"
    ledger = tmp_path / "ledger"
    _create_db(db)
    conn = sqlite3.connect(db)
    for point_id in range(1, 6):
        _insert_point(conn, point_id)
    conn.commit()

    first = common.plan_warehouse_scan(conn, "dedup", 2, ledger=ledger)
    assert first["ids"] == [5, 4]
    assert first["remaining"] == 3
    assert first["drained"] is False
    for failed_result in (
        {"ok": False},
        {"ok": True, "paused": True},
        {"ok": True, "incomplete": True},
    ):
        assert common.commit_warehouse_scan(first, failed_result) is False
        assert not (ledger / "dedup_warehouse_cursor.json").exists()

    assert common.commit_warehouse_scan(first, {"ok": True}) is True
    phase = dedup._finish_scan_result({"ok": True}, first, True)
    assert phase["remaining"] == 3
    assert phase["incomplete"] is True

    second = common.plan_warehouse_scan(conn, "dedup", 2, ledger=ledger)
    assert second["ids"] == [3, 2]
    assert common.commit_warehouse_scan(second, {"ok": True}) is True
    third = common.plan_warehouse_scan(conn, "dedup", 2, ledger=ledger)
    assert third["ids"] == [1]
    assert third["remaining"] == 0
    assert third["drained"] is True
    assert common.commit_warehouse_scan(third, {"ok": True}) is True
    empty_wrap = common.plan_warehouse_scan(conn, "dedup", 2, ledger=ledger)
    assert empty_wrap["ids"] == []
    assert empty_wrap["wrapped"] is True
    assert common.commit_warehouse_scan(empty_wrap, {"ok": True}) is True
    wrapped_head = common.plan_warehouse_scan(conn, "dedup", 2, ledger=ledger)
    assert wrapped_head["ids"] == [5, 4]
    conn.close()


def test_dedup_reuses_one_best_applied_incumbent_but_pending_is_a_hard_lock(tmp_path):
    db = tmp_path / "dedup.db"
    _create_db(db)
    conn = sqlite3.connect(db)
    _insert_point(conn, 1, observation_count=5, confidence=0.9)
    _insert_point(conn, 2, observation_count=9, confidence=0.8)
    _insert_point(conn, 10, observation_count=1, confidence=0.5)
    _insert_point(conn, 11, subject="unrelated", subtopic="head",
                  point="completely unrelated warehouse head")
    for queue_id, survivor_id in (("applied-1", 1), ("applied-2", 2)):
        conn.execute(
            "INSERT INTO review_queue(queue_id,candidate_type,payload_json,status,applied_point_id) "
            "VALUES(?,?,?,?,?)",
            (queue_id, "dedup_merge",
             json.dumps({"survivor_id": survivor_id,
                         "duplicate_ids": [100 + survivor_id]}),
             "applied", survivor_id),
        )
    conn.commit()
    conn.close()

    clusters, scan = dedup.build_clusters(db, 2, ledger=tmp_path / "ledger-a")
    target_cluster = next(ids for ids in clusters.values() if 10 in ids)
    assert target_cluster == [10, 2]
    assert 1 not in target_cluster
    assert scan["ids"] == [11, 10]

    conn = sqlite3.connect(db)
    conn.execute(
        "INSERT INTO review_queue(queue_id,candidate_type,payload_json,status) VALUES(?,?,?,?)",
        ("pending-lock", "dedup_merge",
         json.dumps({"survivor_id": 10, "duplicate_ids": [999]}), "pending"),
    )
    conn.commit()
    conn.close()
    locked_clusters, _ = dedup.build_clusters(db, 2, ledger=tmp_path / "ledger-b")
    assert all(10 not in ids for ids in locked_clusters.values())


def test_dedup_queue_identity_is_deterministic_and_replay_safe(tmp_path):
    db = tmp_path / "dedup-replay.db"
    _create_db(db)
    conn = sqlite3.connect(db)
    _insert_point(conn, 1, observation_count=2)
    _insert_point(conn, 2, observation_count=5)
    conn.commit()
    conn.row_factory = sqlite3.Row
    process = dedup.make_process_fn("http://unused", {"same": [2, 1]}, True, _JobLog())
    first, _ = process(conn, "same")
    second, _ = process(conn, "same")
    assert len(first) == 1
    assert second == []
    assert first[0]["queue_id"] == dedup._dedup_queue_id(2, [1])
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    conn.close()


def test_purge_clean_head_windows_do_not_starve_an_old_candidate_and_queue_is_replay_safe(tmp_path):
    db = tmp_path / "purge.db"
    ledger = tmp_path / "purge-ledger"
    _create_db(db)
    conn = sqlite3.connect(db)
    _insert_point(conn, 1, subject="old", point="No response requested",
                  evidence="", created_at="2020-01-01", assist_score=None)
    for point_id in range(2, 6):
        _insert_point(conn, point_id, subject="clean-%d" % point_id,
                      point="healthy point number %d with enough detail" % point_id)
    conn.commit()
    conn.close()

    for expected_ids in ([5, 4], [3, 2]):
        clusters, scan = purge.build_clusters(db, 2, ledger=ledger)
        assert scan["ids"] == expected_ids
        conn = sqlite3.connect(db)
        conn.row_factory = sqlite3.Row
        process = purge.make_process_fn(clusters, "report", "2026-01-01", _JobLog())
        flagged = []
        for cluster_id in sorted(clusters):
            rows, _ = process(conn, cluster_id)
            flagged.extend(rows)
        conn.close()
        assert flagged == []
        assert common.commit_warehouse_scan(scan, {"ok": True}) is True

    clusters, scan = purge.build_clusters(db, 2, ledger=ledger)
    assert scan["ids"] == [1]
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    process = purge.make_process_fn(clusters, "delete", "2026-01-01", _JobLog())
    cluster_id = next(iter(clusters))
    first, _ = process(conn, cluster_id)
    second, _ = process(conn, cluster_id)
    assert [row["queue_id"] for row in first] == ["purge_candidate__dp_1__junk"]
    assert second == []
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    conn.close()
    assert common.commit_warehouse_scan(scan, {"ok": True}) is True


def test_qnight_rerun_of_all_processed_clusters_is_terminal_100_percent(tmp_path):
    db = tmp_path / "job.db"
    sqlite3.connect(db).close()
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    processed = ledger / "processed_clusters.jsonl"
    processed.write_text(
        "\n".join(json.dumps({"job_type": "metadata", "cluster_id": cid})
                    for cid in ("c1", "c2")) + "\n",
        encoding="utf-8",
    )
    job = common.QNightJob("metadata", db=str(db), ledger=ledger,
                           queue=tmp_path / "queue")
    try:
        result = job.run_clusters(
            ["c1", "c2"],
            lambda _conn, _cid: (_ for _ in ()).throw(
                AssertionError("processed cluster must not rerun")),
        )
    finally:
        job.cleanup()
    progress = json.loads((ledger / "metadata_progress.json").read_text(encoding="utf-8"))
    assert result["clusters"] == 0
    assert result["skipped_processed"] == 2
    assert result["finished"] is True
    assert progress["running"] is False
    assert progress["done"] == 2
    assert progress["pct"] == 100.0
    assert progress["finished"] is True


def test_qnight_process_exception_writes_terminal_failure_before_reraising(tmp_path):
    db = tmp_path / "job-error.db"
    sqlite3.connect(db).close()
    ledger = tmp_path / "ledger"
    job = common.QNightJob("dedup", db=str(db), ledger=ledger,
                           queue=tmp_path / "queue")

    def fail(_conn, _cluster_id):
        raise RuntimeError("model exploded")

    try:
        with pytest.raises(RuntimeError, match="model exploded"):
            job.run_clusters(["c1"], fail, track_processed=False)
    finally:
        job.cleanup()
    progress = json.loads((ledger / "dedup_progress.json").read_text(encoding="utf-8"))
    assert progress["running"] is False
    assert progress["failed"] is True
    assert progress["finished"] is False
    assert progress["failed_cluster"] == "c1"
    assert progress["error_type"] == "RuntimeError"
    assert "model exploded" in progress["error"]


def test_log_rotation_is_bounded_and_leaves_no_rotation_lock(tmp_path):
    log_path = tmp_path / "metadata.log"
    for marker in range(5):
        log_path.write_text((str(marker) * 16), encoding="utf-8")
        assert common._rotate_log(log_path, max_bytes=8, backups=3) is True
    assert not log_path.exists()
    assert (tmp_path / "metadata.log.1").exists()
    assert (tmp_path / "metadata.log.2").exists()
    assert (tmp_path / "metadata.log.3").exists()
    assert not (tmp_path / "metadata.log.4").exists()
    assert not (tmp_path / "metadata.log.rotate.lock").exists()