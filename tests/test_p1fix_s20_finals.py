"""S20 finals exclusion (E2): ingest-side exclusion of *-final-*.jsonl.

Plan: STAGE2_PLAN.md Sprint 20 (v8, SHA b6072a27...). Finals are a
REDUNDANT publication (the worker INSERTs review_queue rows directly);
their 5-key writer shape has no queue_version, so _read_publication
counts every finals line invalid (230,196 lines + 4,030 receipts at the
plan's measurement). The fix is exclusion ONLY, at the ingest driver:

- DEC-C28: the predicate + counter live in _ingest_queue (the caller),
  covering BOTH fresh scans and cached-receipt replays. _iter_receipts
  is UNCHANGED (still yields every receipt).
- Skipped finals do NOT count in result["files"]; they count ONLY in
  result["files_skipped_finals"].
- Files/paths untouched; no new commit point; activation needs a
  separately approved :8082 restart (G-RESTART) -- these tests drive
  ingest_queue directly on scratch queue dirs + scratch DBs.

Predicate shape (U-D1-11a, decided by the Stage-3 enumeration, NOT
assumed): the basename glob *-final-*.jsonl. The exact-stem regex was
REJECTED: the live queue dir holds 1,299 legacy finals WITHOUT the
uuid suffix (e.g. dedup-final-20260625-232020.jsonl) which the regex
would miss. Live re-count 18/11/2026: 8,233 *.jsonl = 4,207 finals-glob
+ 4,026 *.queue.jsonl + 0 other shapes; 0 candidate files contain
"-final-". Both stem shapes are pinned by these tests.

Harness notes: review_ingest is imported via the package (as the
incremental tests do); ingest_queue is driven directly with the
deadline-test harness shape (connect_writer + plain sqlite3 read
connection + no-op ensure_review + BEGIN IMMEDIATE). The scratch DB is
built with ensure_schema (review_queue included); _land_batch creates
its own receipt tables. The queue dir sits UNDER the tmp root so the
HOME-containment check in _file_identity passes.
"""

import json
import os
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))

from clm_lib import review_ingest  # noqa: E402
from clm_lib import writer_admission as admission  # noqa: E402
from clm_lib.schema import ensure_schema  # noqa: E402

UUID32 = "0123456789abcdef0123456789abcdef"


def _candidate(qid, cluster="c1"):
    return {
        "queue_version": "candidate-queue.1",
        "queue_id": qid,
        "cluster_id": cluster,
        "candidate_type": "metadata_enrich",
        "payload": {"target_id": 7, "point": "p"},
        "source_refs": ["raw:1"],
    }


def _finals_line(qid, target):
    # The 5-key writer shape (worker :564-565): no queue_version, no
    # candidate_type, no payload/source_refs -- dead with ingest.
    return {
        "queue_id": qid,
        "target_id": target,
        "subjects": ["s"],
        "tags": [],
        "confidence": 0.9,
    }


def _publish(qdir, name, rows):
    path = qdir / name
    path.write_bytes("".join(json.dumps(r) + "\n" for r in rows).encode("utf-8"))
    return path


def _init_db(db_path):
    conn = sqlite3.connect(db_path)
    ensure_schema(conn)
    conn.commit()
    conn.close()


def _run(qdir, root, db_path):
    return review_ingest.ingest_queue(
        str(qdir),
        str(root),
        lambda: admission.connect_writer(db_path),
        lambda: sqlite3.connect(db_path),
        lambda c: None,
        lambda c: c.execute("BEGIN IMMEDIATE"),
    )


def _queue_rows(db_path):
    with sqlite3.connect(db_path) as conn:
        return conn.execute(
            "SELECT queue_id, cluster_id, candidate_type, payload_json"
            " FROM review_queue ORDER BY queue_id"
        ).fetchall()


def _receipt_rows(db_path):
    with sqlite3.connect(db_path) as conn:
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table'"
            " AND name='review_ingest_files'"
        ).fetchone()
        if not exists:
            return []
        return conn.execute(
            "SELECT file_path, record_count, invalid_count"
            " FROM review_ingest_files ORDER BY file_path"
        ).fetchall()


def _seed_receipt(db_path, qdir, path, record_count, invalid_count, samples):
    """Seed a pre-S20-era cached receipt for one file (exact fingerprint)."""
    fingerprint = review_ingest._identity(os.stat(path, follow_symlinks=False))
    queue_dir = os.path.normcase(os.path.abspath(str(qdir)))
    file_path = os.path.normcase(os.path.abspath(str(path)))
    with sqlite3.connect(db_path) as conn:
        conn.execute(review_ingest._TABLE)
        conn.execute(
            "INSERT INTO review_ingest_files (queue_dir, file_path, fingerprint,"
            " receipt_version, record_count, invalid_count, invalid_samples_json,"
            " landed_at, conflict_count, conflict_samples_json)"
            " VALUES (?, ?, ?, 1, ?, ?, ?, 'old', 0, '[]')",
            (
                queue_dir,
                file_path,
                fingerprint,
                record_count,
                invalid_count,
                json.dumps(samples),
            ),
        )
        conn.commit()


def test_finals_excluded_from_ingest(tmp_path):
    qdir = tmp_path / "queue"
    qdir.mkdir()
    db = tmp_path / "fixture.db"
    _init_db(db)
    new_stem = _publish(
        qdir,
        "metadata-final-20261118-120000-%s.jsonl" % UUID32,
        [_finals_line("metadata_enrich__dp_1", 1) for _ in range(3)],
    )
    legacy_stem = _publish(
        qdir,
        "dedup-final-20260625-232020.jsonl",
        [_finals_line("metadata_enrich__dp_2", 2) for _ in range(2)],
    )
    cand = _publish(
        qdir, "c1.queue.jsonl", [_candidate("q-a"), _candidate("q-b")]
    )
    cand_bytes = cand.read_bytes()

    first = _run(qdir, tmp_path, db)
    assert first["ok"] is True, first
    assert first["files_skipped_finals"] == 2, first
    assert first["files"] == 1, first
    assert first["ingested"] == 2, first
    assert first["skipped_invalid"] == 0, first
    assert first["invalid_samples"] == [], first
    assert first["files_read"] == 1, first
    assert first["files_cached"] == 0, first
    assert first["bytes_read"] == len(cand_bytes), first
    assert [row[0] for row in _queue_rows(db)] == ["q-a", "q-b"]
    receipts = _receipt_rows(db)
    assert len(receipts) == 1, receipts
    assert receipts[0][0].endswith("c1.queue.jsonl"), receipts

    # Second scan: the candidate replays from its receipt; the finals
    # are skipped again (fresh path -- they never earned receipts).
    second = _run(qdir, tmp_path, db)
    assert second["files_skipped_finals"] == 2, second
    assert second["files"] == 1, second
    assert second["files_cached"] == 1, second
    assert second["files_read"] == 0, second
    assert second["skipped_invalid"] == 0, second
    assert second["skipped_dup"] == 2, second
    assert second["ingested"] == 0, second
    assert len(_receipt_rows(db)) == 1
    assert new_stem.exists() and legacy_stem.exists()


def test_candidate_files_still_ingested(tmp_path):
    qdir = tmp_path / "queue"
    qdir.mkdir()
    db = tmp_path / "fixture.db"
    _init_db(db)
    _publish(qdir, "clusterA.queue.jsonl", [_candidate("q-1"), _candidate("q-2")])
    _publish(qdir, "plain.jsonl", [_candidate("q-3", cluster="c9")])

    result = _run(qdir, tmp_path, db)
    assert result["ok"] is True, result
    assert result["files_skipped_finals"] == 0, result
    assert result["files"] == 2, result
    assert result["ingested"] == 3, result
    assert result["skipped_invalid"] == 0, result
    rows = _queue_rows(db)
    assert [row[0] for row in rows] == ["q-1", "q-2", "q-3"], rows
    assert json.loads(rows[0][3]) == {"target_id": 7, "point": "p"}, rows
    assert rows[2][1] == "c9", rows
    assert len(_receipt_rows(db)) == 2


def test_skipped_invalid_drops(tmp_path):
    qdir = tmp_path / "queue"
    qdir.mkdir()
    db = tmp_path / "fixture.db"
    _init_db(db)
    # A pre-S20 cached receipt for a finals file: 732 invalid lines.
    finals = _publish(
        qdir,
        "metadata-final-20261116-145700-%s.jsonl" % UUID32,
        [_finals_line("metadata_enrich__dp_9", 9)],
    )
    _seed_receipt(db, qdir, finals, 0, 732, [])
    # A candidate file with a genuine cached invalid line.
    cand = _publish(qdir, "c9.queue.jsonl", [_candidate("q-keep")])
    seeded_sample = {"file": str(cand), "line": 1, "error": "seeded"}
    _seed_receipt(db, qdir, cand, 1, 1, [seeded_sample])

    result = _run(qdir, tmp_path, db)
    assert result["ok"] is True, result
    assert result["files_skipped_finals"] == 1, result
    assert result["files"] == 1, result
    assert result["files_cached"] == 1, result
    assert result["files_read"] == 0, result
    # The finals' 732 cached invalid lines must NOT replay.
    assert result["skipped_invalid"] == 1, result
    assert result["invalid_samples"] == [seeded_sample], result
    assert result["skipped_dup"] == 1, result
    assert result["ingested"] == 0, result
    # The historical finals receipt is untouched (rollback note: receipts
    # already written are historical and untouched).
    receipts = {
        os.path.basename(row[0]): (row[1], row[2]) for row in _receipt_rows(db)
    }
    assert receipts[os.path.basename(str(finals))] == (0, 732), receipts


def test_finals_bytes_untouched(tmp_path):
    qdir = tmp_path / "queue"
    qdir.mkdir()
    db = tmp_path / "fixture.db"
    _init_db(db)
    _publish(
        qdir,
        "metadata-final-20261118-120000-%s.jsonl" % UUID32,
        [_finals_line("metadata_enrich__dp_1", 1)],
    )
    _publish(
        qdir,
        "purge-final-20260701-030649.jsonl",
        [_finals_line("metadata_enrich__dp_2", 2)],
    )
    _publish(qdir, "c1.queue.jsonl", [_candidate("q-a")])

    def snapshot():
        snap = {}
        for path in sorted(qdir.iterdir()):
            st = path.stat()
            snap[path.name] = (path.read_bytes(), st.st_mtime_ns, st.st_size)
        return snap

    before = snapshot()
    _run(qdir, tmp_path, db)
    _run(qdir, tmp_path, db)
    after = snapshot()
    assert after == before, "exclusion must perform zero file writes"
    assert sorted(p.name for p in qdir.iterdir()) == sorted(before)


def test_iter_receipts_still_yields_finals(tmp_path):
    # DEC-C28 structural pin: the generator is UNCHANGED -- it yields
    # every receipt including finals; the filter lives in the caller.
    qdir = tmp_path / "queue"
    qdir.mkdir()
    db = tmp_path / "fixture.db"
    _init_db(db)
    _publish(
        qdir,
        "rerank-final-20261118-120000-%s.jsonl" % UUID32,
        [_finals_line("metadata_enrich__dp_1", 1)],
    )
    _publish(qdir, "c1.queue.jsonl", [_candidate("q-a")])
    with admission.writer_deadline(time.monotonic() + 30):
        yielded = list(
            review_ingest._iter_receipts(lambda: sqlite3.connect(db), str(qdir))
        )
    names = sorted(os.path.basename(path) for path, _ in yielded)
    assert names == ["c1.queue.jsonl", "rerank-final-20261118-120000-%s.jsonl" % UUID32], names


def test_benchmark_200_file_queue_dir(tmp_path):
    # Plan benchmark: 200 files (50 finals-shaped, 150 candidate-shaped
    # incl. 20 invalid); assert counts + receipts. Timing: exclusion is
    # a filename check -- no bound at stake (plan).
    qdir = tmp_path / "queue"
    qdir.mkdir()
    db = tmp_path / "fixture.db"
    _init_db(db)
    for i in range(25):
        _publish(
            qdir,
            "metadata-final-20261118-%06d-%s.jsonl" % (i, UUID32),
            [_finals_line("metadata_enrich__dp_%d" % i, i)],
        )
    for i in range(25):
        _publish(
            qdir,
            "dedup-final-202607%02d-120000.jsonl" % (i + 1),
            [_finals_line("metadata_enrich__dp_%d" % (100 + i), 100 + i)],
        )
    cand_bytes = 0
    for i in range(130):
        path = _publish(qdir, "cluster%03d.queue.jsonl" % i, [_candidate("qb-%03d" % i)])
        cand_bytes += len(path.read_bytes())
    for i in range(20):
        # Invalid lines in NON-finals filenames: they still count invalid.
        path = _publish(qdir, "bad%02d.queue.jsonl" % i, [{"not": "a candidate"}])
        cand_bytes += len(path.read_bytes())

    result = _run(qdir, tmp_path, db)
    assert result["ok"] is True, result
    assert result["files_skipped_finals"] == 50, result
    assert result["files"] == 150, result
    assert result["files_read"] == 150, result
    assert result["ingested"] == 130, result
    assert result["skipped_invalid"] == 20, result
    assert result["bytes_read"] == cand_bytes, result
    assert len(_queue_rows(db)) == 130
    assert len(_receipt_rows(db)) == 150
