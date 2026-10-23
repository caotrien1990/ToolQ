"""Incremental candidate-queue ingest with transactional landed-file receipts.

queue_builder publishes immutable files by hard link. Identity + metadata changes
invalidate a receipt; queue IDs alone never authorize skipping conflict checks.
"""
from __future__ import annotations

import glob
import json
import os
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from clm_lib.error_format import err_type_and_tail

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
    landed_at TEXT NOT NULL
)"""

Record = tuple[str, str, str, str, str]
Connect = Callable[[], sqlite3.Connection]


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


def _load_receipts(connect_readonly: Connect, qdir: str) -> dict[str, tuple[Any, ...]]:
    with closing(connect_readonly()) as conn:
        # Bootstrap remains read-only until there is a publication to land.
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='review_ingest_files'"
        ).fetchone()
        if not exists:
            return {}
        return {str(row[0]): tuple(row[1:]) for row in conn.execute(
            "SELECT file_path,fingerprint,receipt_version,record_count,invalid_count,"
            "invalid_samples_json FROM review_ingest_files WHERE queue_dir=?", (qdir,)
        )}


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
                begin: Callable[[sqlite3.Connection], Any]) -> tuple[int, int]:
    inserted = duplicates = 0
    with closing(connect()) as conn:
        try:
            ensure_review(conn)
            begin(conn)
            conn.execute(_TABLE)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_review_ingest_files_dir ON review_ingest_files(queue_dir)")
            stamp = datetime.now(timezone.utc).isoformat()
            for publication in batch:
                if _file_identity(publication.path, root) != publication.fingerprint:
                    raise ValueError("QUEUE_FILE_CHANGED: " + publication.path)
                # Another request may have landed the file between RO scan and admission.
                receipt = conn.execute(
                    "SELECT fingerprint,receipt_version FROM review_ingest_files WHERE file_path=?",
                    (publication.path,)
                ).fetchone()
                if _same_receipt(tuple(receipt) if receipt else None, publication.fingerprint):
                    duplicates += len(publication.records)
                    continue
                for qid, cluster, kind, payload_json, refs_json in publication.records:
                    prior = conn.execute(
                        "SELECT cluster_id,candidate_type,payload_json,source_refs_json "
                        "FROM review_queue WHERE queue_id=?", (qid,)
                    ).fetchone()
                    if prior is not None:
                        if ((prior[0] or "") != cluster or prior[1] != kind
                                or not _same_json(prior[2], payload_json)
                                or not _same_json(prior[3], refs_json)):
                            raise ValueError("QUEUE_ID_CONFLICT: existing candidate has different content")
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
                    "INSERT INTO review_ingest_files VALUES (?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(file_path) DO UPDATE SET queue_dir=excluded.queue_dir,"
                    "fingerprint=excluded.fingerprint,receipt_version=excluded.receipt_version,"
                    "record_count=excluded.record_count,invalid_count=excluded.invalid_count,"
                    "invalid_samples_json=excluded.invalid_samples_json,landed_at=excluded.landed_at",
                    (qdir, publication.path, publication.fingerprint, _RECEIPT_VERSION,
                     len(publication.records), publication.invalid_count,
                     json.dumps(publication.invalid_samples, ensure_ascii=False), stamp),
                )
            # A file changed during SQL work must remain retryable, not acknowledged.
            for publication in batch:
                if _file_identity(publication.path, root) != publication.fingerprint:
                    raise ValueError("QUEUE_FILE_CHANGED: " + publication.path)
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
    return inserted, duplicates


def ingest_queue(qdir: str, root: str, connect: Connect, connect_readonly: Connect,
                 ensure_review: Callable[[sqlite3.Connection], Any],
                 begin: Callable[[sqlite3.Connection], Any]) -> dict[str, Any]:
    """Read receipts without writer admission; land changed files in bounded batches."""
    qdir = os.path.normcase(os.path.abspath(qdir))
    result: dict[str, Any] = {
        "ok": True, "result": "review_ingest", "queue_dir": qdir,
        "files": 0, "ingested": 0, "skipped_dup": 0, "skipped_invalid": 0,
        "invalid_samples": [], "errors": [], "error_count": 0,
        "files_cached": 0, "files_read": 0, "records_parsed": 0,
        "bytes_read": 0, "db_transactions": 0,
    }

    def error(path: str, exc: Exception) -> None:
        result["ok"] = False
        result["error_count"] += 1
        if len(result["errors"]) < 20:
            result["errors"].append({"file": path, "error_name": type(exc).__name__,
                                     "error": err_type_and_tail(exc, 200)})

    batch: list[_Publication] = []
    batch_bytes = 0

    def flush() -> bool:
        if not batch:
            return True
        try:
            result["db_transactions"] += 1
            inserted, duplicates = _land_batch(batch, qdir, root, connect, ensure_review, begin)
            result["ingested"] += inserted
            result["skipped_dup"] += duplicates
            batch.clear()
            return True
        except (sqlite3.Error, OSError, ValueError, TypeError, RecursionError) as exc:
            error(qdir, exc)
            return False

    try:
        receipts = _load_receipts(connect_readonly, qdir)
        for path in glob.iglob(os.path.join(qdir, "*.jsonl")):
            path = os.path.normcase(os.path.abspath(path))
            result["files"] += 1
            try:
                # Replay needs identity only, not expensive realpath/open per file.
                # lstat prevents a replacement symlink from borrowing the old target receipt.
                fingerprint = _identity(os.stat(path, follow_symlinks=False))
                receipt = receipts.get(path)
                if _same_receipt(receipt, fingerprint):
                    assert receipt is not None
                    result["files_cached"] += 1
                    result["skipped_dup"] += receipt[2]
                    result["skipped_invalid"] += receipt[3]
                    result["invalid_samples"].extend(json.loads(receipt[4])[:20 - len(result["invalid_samples"])])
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
    except (sqlite3.Error, OSError) as exc:
        error(qdir, exc)
    return result
