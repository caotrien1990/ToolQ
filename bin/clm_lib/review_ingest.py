"""Incremental candidate-queue ingest with transactional landed-file receipts.

queue_builder publishes immutable files by hard link. Identity + metadata changes
invalidate a receipt; queue IDs alone never authorize skipping conflict checks.
"""
from __future__ import annotations

import fnmatch
import glob
import json
import os
import sqlite3
from collections.abc import Callable
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from itertools import islice

from clm_lib.error_format import err_type_and_tail
from clm_lib.writer_admission import WriterDeadline, writer_deadline, writer_budget_remaining
from clm_text_integrity import CONTROL_CHARS, SCAN_DEPTH_EXCEEDED, string_leaves
import time

_MAX_LINE = 4 * 1024 * 1024
_MAX_FILE = 32 * 1024 * 1024
_BATCH_BYTES = 4 * 1024 * 1024
_BATCH_FILES = 64
_RECEIPT_VERSION = 1
_TABLE = """CREATE TABLE IF NOT EXISTS review_ingest_files (
    queue_dir TEXT NOT NULL,
    file_path TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,
    receipt_version INTEGER NOT NULL,
    record_count INTEGER NOT NULL,
    invalid_count INTEGER NOT NULL,
    invalid_samples_json TEXT NOT NULL,
    landed_at TEXT NOT NULL,
    conflict_count INTEGER NOT NULL DEFAULT 0,
    conflict_samples_json TEXT NOT NULL DEFAULT '[]'
)"""
_QUARANTINE_TABLE = """CREATE TABLE IF NOT EXISTS review_ingest_quarantine (
    file_path TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    record_index INTEGER NOT NULL,
    queue_id TEXT NOT NULL,
    incoming_record_json TEXT NOT NULL,
    existing_record_json TEXT NOT NULL,
    quarantined_at TEXT NOT NULL,
    PRIMARY KEY(file_path, fingerprint, record_index)
)"""

Record = tuple[str, str, str, str, str]
Connect = Callable[[], sqlite3.Connection]
_INGEST_BUDGET_S = 90.0  # Runner's HTTP budget is 120s; leave room for rollback/response.


class CommitOutcomeUnknown(sqlite3.OperationalError):
    """The callback must not claim rollback after an uncertain commit."""


class IngestDeadline(Exception):
    """Stop without acknowledging the unfinished batch."""


@contextmanager
def _batch_connection(connect: Connect):
    conn = connect()
    try:
        yield conn
    finally:
        try:
            conn.close()
        except BaseException as exc:
            # Closing can fail after commit; it cannot prove zero landed rows.
            raise CommitOutcomeUnknown("REVIEW_INGEST_CLOSE_UNKNOWN") from exc


def _check_budget() -> None:
    if writer_budget_remaining() == 0:
        raise IngestDeadline("REVIEW_INGEST_DEADLINE")


def _deadline_connect(factory: Connect) -> sqlite3.Connection:
    _check_budget()
    conn = factory()
    try:
        _check_budget()
        remaining = writer_budget_remaining()
        assert remaining is not None
        busy = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
        conn.execute("PRAGMA busy_timeout=%d" % min(busy, int(remaining * 1000)))
        conn.set_progress_handler(lambda: int(writer_budget_remaining() == 0), 1000)
        return conn
    except BaseException:
        conn.close()
        raise


def _identity(st: os.stat_result) -> str:
    return json.dumps((st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns))


def _file_identity(path: str, root: str) -> str:
    resolved = os.path.normcase(os.path.realpath(path))
    if os.path.commonpath([root, resolved]) != root:
        raise ValueError("queue file escapes HOME")
    return _identity(os.stat(path))


def _reject_constant(value: str) -> None:
    raise ValueError("nonfinite JSON number")


@dataclass
class _Publication:
    path: str
    fingerprint: str
    records: list[Record]
    invalid_count: int
    invalid_samples: list[dict[str, Any]]
    size: int


def _leaf_byte_failure(value: Any) -> tuple[str, tuple[Any, ...]] | None:
    """First byte-check failure in a parsed value's string leaves, else None.

    Same precedence as S7's single-slot rule: a definite corruption code wins
    over depth exceedance (the sentinel reports scan-incompleteness, not
    content). Returns (code, leaf path) for the deciding leaf.
    """
    seen_control: tuple[Any, ...] | None = None
    for path, leaf in string_leaves(value):
        if leaf is SCAN_DEPTH_EXCEEDED:
            if seen_control is not None:
                return ("control_char_present", seen_control)
            return ("scan_depth_exceeded", path)
        if "\x00" in leaf:
            return ("nul_byte_present", path)
        if seen_control is None and any(ch in CONTROL_CHARS for ch in leaf):
            seen_control = path
    if seen_control is not None:
        return ("control_char_present", seen_control)
    return None


def _read_publication(path: str, root: str, fingerprint: str) -> _Publication:
    records: list[Record] = []
    invalid: list[dict[str, Any]] = []
    invalid_count = total = 0
    with open(path, "rb") as fh:
        if _identity(os.fstat(fh.fileno())) != fingerprint:
            raise ValueError("QUEUE_FILE_CHANGED")
        if os.fstat(fh.fileno()).st_size > _MAX_FILE:
            raise ValueError("queue file exceeds 32 MiB; split into smaller files")
        lineno = 0
        while True:
            _check_budget()
            raw = fh.readline(_MAX_LINE + 1)
            if not raw:
                break
            lineno += 1
            total += len(raw)
            if len(raw) > _MAX_LINE or total > _MAX_FILE:
                raise ValueError("queue read budget exceeded")
            if not raw.strip():
                continue
            try:
                row = json.loads(raw.decode("utf-8-sig" if lineno == 1 else "utf-8"),
                                 parse_constant=_reject_constant)
                if not isinstance(row, dict) or row.get("queue_version") != "candidate-queue.1":
                    raise ValueError("expected candidate-queue.1 object")
                qid, cluster, kind = row.get("queue_id"), row.get("cluster_id", ""), row.get("candidate_type")
                if not isinstance(qid, str) or not qid.strip() or len(qid) > 512:
                    raise ValueError("queue_id must be a nonempty string of at most 512 characters")
                if not isinstance(cluster, str) or not isinstance(kind, str) or not kind.strip():
                    raise ValueError("cluster_id and candidate_type must be strings")
                payload, refs = row.get("payload"), row.get("source_refs")
                if not isinstance(payload, dict) or not isinstance(refs, list):
                    raise ValueError("payload must be an object and source_refs a list")
                failure = _leaf_byte_failure(row)
                if failure is not None:
                    code, leaf_path = failure
                    detail = ".".join(str(part) for part in leaf_path)[:120]
                    raise ValueError(f"{code}:{detail}")
                records.append((qid, cluster, kind,
                                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                                json.dumps(refs, ensure_ascii=False, allow_nan=False)))
            except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
                invalid_count += 1
                if len(invalid) < 20:
                    invalid.append({"file": path, "line": lineno, "error": str(exc)[:160]})
        if _identity(os.fstat(fh.fileno())) != fingerprint:
            raise ValueError("QUEUE_FILE_CHANGED")
    if _file_identity(path, root) != fingerprint:
        raise ValueError("QUEUE_FILE_CHANGED")
    return _Publication(path, fingerprint, records, invalid_count, invalid, total)


def _load_receipts(connect_readonly: Connect, qdir: str,
                   paths: list[str]) -> dict[str, tuple[Any, ...]]:
    if not paths:
        return {}
    with closing(connect_readonly()) as conn:
        # Bootstrap remains read-only until there is a publication to land.
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='review_ingest_files'"
        ).fetchone()
        if not exists:
            return {}
        columns = {row[1] for row in conn.execute("PRAGMA table_info(review_ingest_files)")}
        conflict_fields = ("conflict_count,conflict_samples_json"
                           if "conflict_count" in columns and "conflict_samples_json" in columns
                           else "0,'[]'")
        return {str(row[0]): tuple(row[1:]) for row in conn.execute(
            "SELECT file_path,fingerprint,receipt_version,record_count,invalid_count,"
            "invalid_samples_json," + conflict_fields +
            " FROM review_ingest_files WHERE queue_dir=? AND file_path IN ("
            + ",".join("?" for _ in paths) + ")", (qdir, *paths)
        )}


def _iter_receipts(connect_readonly: Connect, qdir: str):
    # Enumerate current publications lazily; archived receipts never enter memory.
    paths = (os.path.normcase(os.path.abspath(path))
             for path in glob.iglob(os.path.join(qdir, "*.jsonl")))
    while window := list(islice(paths, _BATCH_FILES)):
        _check_budget()
        receipts = _load_receipts(connect_readonly, qdir, window)
        for path in window:
            yield path, receipts.get(path)


def _same_receipt(receipt: tuple[Any, ...] | None, fingerprint: str) -> bool:
    return receipt is not None and receipt[0] == fingerprint and receipt[1] == _RECEIPT_VERSION


def _same_json(left: str, right: str) -> bool:
    if left == right:
        return True

    def canonical(value: str) -> str:
        return json.dumps(json.loads(value), sort_keys=True, ensure_ascii=False, allow_nan=False)
    return canonical(left) == canonical(right)


def _land_batch(batch: list[_Publication], qdir: str, root: str, connect: Connect,
                ensure_review: Callable[[sqlite3.Connection], Any],
                begin: Callable[[sqlite3.Connection], Any]
                ) -> tuple[int, int, int, list[dict[str, Any]]]:
    inserted = duplicates = conflict_count = 0
    samples: list[dict[str, Any]] = []
    with _batch_connection(connect) as conn:
        try:
            ensure_review(conn)
            begin(conn)
            conn.execute(_TABLE)
            columns = {row[1] for row in conn.execute("PRAGMA table_info(review_ingest_files)")}
            if "conflict_count" not in columns:
                conn.execute("ALTER TABLE review_ingest_files ADD COLUMN conflict_count INTEGER NOT NULL DEFAULT 0")
            if "conflict_samples_json" not in columns:
                conn.execute("ALTER TABLE review_ingest_files ADD COLUMN conflict_samples_json TEXT NOT NULL DEFAULT '[]'")
            conn.execute(_QUARANTINE_TABLE)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_review_ingest_files_dir ON review_ingest_files(queue_dir)")
            stamp = datetime.now(timezone.utc).isoformat()
            for publication in batch:
                _check_budget()
                if _file_identity(publication.path, root) != publication.fingerprint:
                    raise ValueError("QUEUE_FILE_CHANGED: " + publication.path)
                # Another request may have landed or quarantined this exact file.
                receipt = conn.execute(
                    "SELECT fingerprint,receipt_version,record_count,conflict_count,"
                    "conflict_samples_json FROM review_ingest_files WHERE file_path=?",
                    (publication.path,)
                ).fetchone()
                if _same_receipt(tuple(receipt) if receipt else None, publication.fingerprint):
                    duplicates += receipt[2]
                    conflict_count += receipt[3]
                    samples.extend(json.loads(receipt[4])[:max(0, 20 - len(samples))])
                    continue
                file_conflicts = 0
                file_samples: list[dict[str, Any]] = []
                for record_index, record in enumerate(publication.records, 1):
                    _check_budget()
                    qid, cluster, kind, payload_json, refs_json = record
                    prior = conn.execute(
                        "SELECT cluster_id,candidate_type,payload_json,source_refs_json "
                        "FROM review_queue WHERE queue_id=?", (qid,)
                    ).fetchone()
                    if prior is not None:
                        if ((prior[0] or "") != cluster or prior[1] != kind
                                or not _same_json(prior[2], payload_json)
                                or not _same_json(prior[3], refs_json)):
                            # Preserve both versions atomically with the receipt. Never
                            # overwrite the accepted candidate or poison unrelated work.
                            conn.execute(
                                "INSERT INTO review_ingest_quarantine VALUES (?,?,?,?,?,?,?)",
                                (publication.path, publication.fingerprint, record_index, qid,
                                 json.dumps(record, ensure_ascii=False),
                                 json.dumps([qid, *prior], ensure_ascii=False), stamp),
                            )
                            file_conflicts += 1
                            if len(file_samples) < 20:
                                file_samples.append({
                                    "file": publication.path, "record_index": record_index,
                                    "queue_id": qid, "error_name": "QUEUE_ID_CONFLICT",
                                    "error": "QUEUE_ID_CONFLICT: existing candidate has different content",
                                })
                            continue
                        duplicates += 1
                        continue
                    conn.execute(
                        "INSERT INTO review_queue "
                        "(queue_id,cluster_id,candidate_type,payload_json,source_refs_json,status,ingested_at) "
                        "VALUES (?,?,?,?,?,'pending',?)",
                        (qid, cluster, kind, payload_json, refs_json, stamp),
                    )
                    inserted += 1
                conn.execute(
                    "INSERT INTO review_ingest_files "
                    "(queue_dir,file_path,fingerprint,receipt_version,record_count,invalid_count,"
                    "invalid_samples_json,landed_at,conflict_count,conflict_samples_json) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(file_path) DO UPDATE SET queue_dir=excluded.queue_dir,"
                    "fingerprint=excluded.fingerprint,receipt_version=excluded.receipt_version,"
                    "record_count=excluded.record_count,invalid_count=excluded.invalid_count,"
                    "invalid_samples_json=excluded.invalid_samples_json,landed_at=excluded.landed_at,"
                    "conflict_count=excluded.conflict_count,conflict_samples_json=excluded.conflict_samples_json",
                    (qdir, publication.path, publication.fingerprint, _RECEIPT_VERSION,
                     len(publication.records) - file_conflicts, publication.invalid_count,
                     json.dumps(publication.invalid_samples, ensure_ascii=False), stamp,
                     file_conflicts, json.dumps(file_samples, ensure_ascii=False)),
                )
                conflict_count += file_conflicts
                samples.extend(file_samples[:max(0, 20 - len(samples))])
            # A file changed during SQL work must remain retryable, not acknowledged.
            for publication in batch:
                if _file_identity(publication.path, root) != publication.fingerprint:
                    raise ValueError("QUEUE_FILE_CHANGED: " + publication.path)
            _check_budget()
            # Commit can wait for readers in rollback-journal fixtures too.
            remaining = writer_budget_remaining()
            if remaining is not None:
                busy = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
                conn.execute("PRAGMA busy_timeout=%d" % min(busy, int(remaining * 1000)))
            try:
                conn.commit()
            except BaseException as exc:
                # A lost acknowledgement cannot prove the commit did not land.
                raise CommitOutcomeUnknown("REVIEW_INGEST_COMMIT_UNKNOWN") from exc
        except BaseException:
            try:
                conn.rollback()
            except BaseException as exc:
                raise CommitOutcomeUnknown("REVIEW_INGEST_ROLLBACK_UNKNOWN") from exc
            raise
    return inserted, duplicates, conflict_count, samples


def ingest_queue(qdir: str, root: str, connect: Connect, connect_readonly: Connect,
                 ensure_review: Callable[[sqlite3.Connection], Any],
                 begin: Callable[[sqlite3.Connection], Any]) -> dict[str, Any]:
    """One request budget covers parsing, admission and SQL; receipts allow resume."""
    started = time.monotonic()
    with writer_deadline(started + _INGEST_BUDGET_S):
        result = _ingest_queue(qdir, root, lambda: _deadline_connect(connect),
                               lambda: _deadline_connect(connect_readonly), ensure_review, begin)
    result["elapsed_ms"] = round((time.monotonic() - started) * 1000, 3)
    result["budget_s"] = _INGEST_BUDGET_S
    return result


def _ingest_queue(qdir: str, root: str, connect: Connect, connect_readonly: Connect,
                  ensure_review: Callable[[sqlite3.Connection], Any],
                  begin: Callable[[sqlite3.Connection], Any]) -> dict[str, Any]:
    """Read receipts without writer admission; land changed files in bounded batches."""
    qdir = os.path.normcase(os.path.abspath(qdir))
    result: dict[str, Any] = {
        "ok": True, "result": "review_ingest", "queue_dir": qdir,
        "files": 0, "ingested": 0, "skipped_dup": 0, "skipped_invalid": 0,
        "invalid_samples": [], "errors": [], "error_count": 0,
        "files_cached": 0, "files_read": 0, "files_skipped_finals": 0, "records_parsed": 0,
        "bytes_read": 0, "db_transactions": 0, "committed_batches": 0,
    }

    def error(path: str, exc: Exception, *, check_deadline: bool = True) -> None:
        if isinstance(exc, CommitOutcomeUnknown):
            result["outcome_uncertain"] = True
        if check_deadline:
            if isinstance(exc, WriterDeadline):
                raise IngestDeadline('REVIEW_INGEST_DEADLINE') from exc
            _check_budget()
        result["ok"] = False
        result["error_count"] += 1
        if len(result["errors"]) < 20:
            result["errors"].append({"file": path, "error_name": type(exc).__name__,
                                     "error": err_type_and_tail(exc, 200)})

    def conflicts(count: int, samples: list[dict[str, Any]]) -> None:
        if count:
            result["ok"] = False
            result["error_count"] += count
            result["errors"].extend(samples[:max(0, 20 - len(result["errors"]))])

    batch: list[_Publication] = []
    batch_bytes = 0

    def flush() -> bool:
        if not batch:
            return True
        try:
            result["db_transactions"] += 1
            inserted, duplicates, conflict_count, samples = _land_batch(
                batch, qdir, root, connect, ensure_review, begin)
            result["committed_batches"] += 1
            result["ingested"] += inserted
            result["skipped_dup"] += duplicates
            conflicts(conflict_count, samples)
            batch.clear()
            return True
        except (sqlite3.Error, OSError, ValueError, TypeError, RecursionError) as exc:
            error(qdir, exc)
            return False

    try:
        for path, receipt in _iter_receipts(connect_readonly, qdir):
            _check_budget()
            # S20 (DEC-C28): finals exclusion, caller-side -- covers fresh
            # scans AND cached-receipt replays; skipped files never count
            # in result["files"] and are counted only in files_skipped_finals.
            if fnmatch.fnmatchcase(os.path.basename(path), "*-final-*.jsonl"):
                result["files_skipped_finals"] += 1
                continue
            result["files"] += 1
            try:
                # Replay needs identity only, not expensive realpath/open per file.
                # lstat prevents a replacement symlink from borrowing the old target receipt.
                fingerprint = _identity(os.stat(path, follow_symlinks=False))
                # Receipt window is released before the next bounded lookup.
                if _same_receipt(receipt, fingerprint):
                    assert receipt is not None
                    result["files_cached"] += 1
                    result["skipped_dup"] += receipt[2]
                    result["skipped_invalid"] += receipt[3]
                    result["invalid_samples"].extend(json.loads(receipt[4])[:20 - len(result["invalid_samples"])])
                    conflicts(receipt[5], json.loads(receipt[6]))
                    continue
                # Uncached content always gets the HOME containment check before open.
                fingerprint = _file_identity(path, root)
                publication = _read_publication(path, root, fingerprint)
                result["files_read"] += 1
                result["records_parsed"] += len(publication.records) + publication.invalid_count
                result["bytes_read"] += publication.size
                result["skipped_invalid"] += publication.invalid_count
                result["invalid_samples"].extend(publication.invalid_samples[:20 - len(result["invalid_samples"])])
            except (OSError, ValueError, TypeError, RecursionError) as exc:
                error(path, exc)
                continue
            if batch and (len(batch) >= _BATCH_FILES or batch_bytes + publication.size > _BATCH_BYTES):
                if not flush():
                    return result
                batch_bytes = 0
            batch.append(publication)
            batch_bytes += publication.size
        flush()
    except (sqlite3.Error, OSError, IngestDeadline) as exc:
        if isinstance(exc, (IngestDeadline, WriterDeadline)) or writer_budget_remaining() == 0:
            # Prior batches and their receipts are durable; this batch was rolled back.
            result.update(ok=False, deferred=True, retryable=True, incomplete=True,
                          error_name="REVIEW_INGEST_DEADLINE", error=str(exc))
        else:
            error(qdir, exc, check_deadline=False)
    return result
