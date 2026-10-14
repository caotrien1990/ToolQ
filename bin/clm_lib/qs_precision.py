"""R7 priority selection and paired canary policy; no live schema migration."""
from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

POLICY_VERSION = "qs-precision-r7.1"
THRESHOLD = 0.35
EXPLORATION_EVERY = 20
STALE_DAYS = 90
REQUIRED = {"id", "raw_turn_id", "point", "confidence", "deleted_at", "verify_status",
            "qwen_verify_status", "vector_eligible", "verify_source", "created_at",
            "subject", "subtopic", "evidence_snippet"}


def number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def unit(value: Any) -> float | None:
    result = number(value)
    return result if result is not None and 0 <= result <= 1 else None


def timestamp(value: Any) -> datetime | None:
    try:
        result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return result.astimezone(timezone.utc) if result.tzinfo else None
    except (TypeError, ValueError, OverflowError):
        return None


def priority(row: dict[str, Any], *, now: datetime, coverage: Any = None) -> dict[str, Any]:
    if now.tzinfo is None:
        raise ValueError("timezone_required")
    unknown: list[str] = []
    confidence = unit(row.get("confidence"))
    if confidence is None:
        confidence = 0.5
        unknown.append("confidence")
    contradiction = unit(row.get("contradiction"))
    if contradiction is None:
        contradiction = 0.0
        unknown.append("contradiction")
    hits = number(row.get("retrieval_hits"))
    if hits is None or hits < 0:
        hits = 0.0
        unknown.append("retrieval_hits")
    feedback_n = number(row.get("feedback_samples"))
    bad_feedback = unit(row.get("bad_feedback"))
    if feedback_n is None or feedback_n < 10 or bad_feedback is None:
        bad_feedback = 0.5
        unknown.append("feedback")
    verified = None
    for field in ("last_verified_at", "qwen_scored_at", "last_retrieved_at", "created_at"):
        verified = timestamp(row.get(field))
        if verified is not None:
            break
    if verified is None or verified > now:
        stale = 0.0
        unknown.append("staleness")
    else:
        stale = min(1.0, (now - verified).total_seconds() / (STALE_DAYS * 86400))
    cov = unit(coverage)
    cycles = number(row.get("backfill_cycles"))
    missing_enabled = cov is not None and cov >= 0.95
    # Eligibility is not vector existence; only an explicit coverage observation counts.
    missing = float(missing_enabled and hits >= 3 and cycles is not None
                    and cycles >= 2 and (row.get("has_vector") is False or
                        type(row.get("has_vector")) is int and row["has_vector"] == 0))
    parts = {"uncertainty": 1 - confidence, "contradiction": contradiction,
             "retrieval_bad_feedback": min(hits / 20, 1.0) * bad_feedback,
             "staleness": stale, "missing_vector": missing}
    score = sum(parts[k] * w for k, w in (("uncertainty", .30), ("contradiction", .20),
                ("retrieval_bad_feedback", .20), ("staleness", .15), ("missing_vector", .15)))
    return {"policy_version": POLICY_VERSION, "score": score, "components": parts,
            "selected": score > THRESHOLD, "unknown": unknown, "degraded": bool(unknown),
            "missing_vector_enabled": missing_enabled}


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def provision_queue(con: sqlite3.Connection) -> None:
    """Explicit offline provisioning only; the worker never calls this on missing schema."""
    con.executescript("""
        CREATE TABLE IF NOT EXISTS qs_precision_cursor (
            corpus_key TEXT PRIMARY KEY, after_id INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS qs_precision_candidates (
            candidate_key TEXT PRIMARY KEY, corpus_key TEXT NOT NULL, point_id INTEGER NOT NULL,
            source_hash TEXT NOT NULL, policy_version TEXT NOT NULL, priority REAL NOT NULL,
            reason TEXT NOT NULL, payload_json TEXT NOT NULL, state TEXT NOT NULL,
            created_at TEXT NOT NULL, UNIQUE(corpus_key, point_id, source_hash, policy_version));
        CREATE INDEX IF NOT EXISTS qs_precision_rank ON qs_precision_candidates(state, priority DESC);
        CREATE TABLE IF NOT EXISTS qs_precision_journal (
            operation_key TEXT PRIMARY KEY, corpus_key TEXT NOT NULL, before_id INTEGER NOT NULL,
            after_id INTEGER NOT NULL, receipt_json TEXT NOT NULL, created_at TEXT NOT NULL);
    """)


def columns(con: sqlite3.Connection, table: str) -> set[str]:
    from clm_lib.sql_identifiers import quote_ident
    return {str(r[1]) for r in con.execute(f"PRAGMA table_info({quote_ident(table)})")}


def scan_page(source: sqlite3.Connection, *, after_id: int, limit: int) -> list[dict[str, Any]]:
    if not 1 <= limit <= 1000 or after_id < 0:
        raise ValueError("invalid_scan_bound")
    available = columns(source, "distilled_points")
    missing = REQUIRED - available
    if missing:
        raise RuntimeError("QS_PRECISION_SCHEMA_MISSING:" + ",".join(sorted(missing)))
    raw_cols = columns(source, "raw_turns")
    if not {"id", "deleted_at", "content_hash"} <= raw_cols:
        raise RuntimeError("QS_PRECISION_RAW_SCHEMA_MISSING")
    # Optional aggregates are projected only when the actual column exists.
    optional = ("retrieval_hits", "last_retrieved_at", "qwen_scored_at", "contradiction",
                "feedback_samples", "bad_feedback", "backfill_cycles", "has_vector")
    selected = sorted(REQUIRED) + [k for k in optional if k in available]
    query = "SELECT " + ",".join('dp."' + k + '"' for k in selected)
    query += """, rt.content_hash AS raw_source_hash, rt.deleted_at AS raw_deleted_at,
                  rt.id AS source_id
                FROM distilled_points dp LEFT JOIN raw_turns rt ON rt.id=dp.raw_turn_id
                WHERE dp.id > ? ORDER BY dp.id LIMIT ?"""
    cursor = source.execute(query, (after_id, limit))
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, record)) for record in cursor.fetchall()]


def enqueue_page(queue: sqlite3.Connection, rows: list[dict[str, Any]], *,
                 corpus_key: str, after_id: int, now: datetime,
                 coverage: Any = None) -> dict[str, Any]:
    if not corpus_key or now.tzinfo is None:
        raise ValueError("corpus_and_timezone_required")
    for table in ("qs_precision_cursor", "qs_precision_candidates", "qs_precision_journal"):
        if not columns(queue, table):
            raise RuntimeError("QS_PRECISION_QUEUE_SCHEMA_MISSING:" + table)
    if queue.in_transaction:
        raise RuntimeError("QS_PRECISION_TRANSACTION_ALREADY_OPEN")
    if len(rows) > 1000:
        raise ValueError("page_too_large")
    ids = [r["id"] for r in rows]
    if ids != sorted(set(ids)) or any(type(i) is not int or i <= after_id for i in ids):
        raise ValueError("non_monotonic_page")
    end = ids[-1] if ids else 0
    operation_key = digest([corpus_key, after_id, rows, POLICY_VERSION, now.isoformat(), coverage])
    queue.execute("BEGIN IMMEDIATE")
    try:
        replay = queue.execute("SELECT receipt_json FROM qs_precision_journal WHERE operation_key=?",
                               (operation_key,)).fetchone()
        if replay:
            queue.commit()
            return json.loads(replay[0])
        current = queue.execute("SELECT after_id FROM qs_precision_cursor WHERE corpus_key=?",
                                (corpus_key,)).fetchone()
        if (int(current[0]) if current else 0) != after_id:
            raise RuntimeError("QS_PRECISION_CURSOR_CHANGED")
        candidate_ids: list[str] = []
        for row in rows:
            # Supersede only this corpus/point; never erase another producer's candidates.
            live = not row.get("deleted_at") and not row.get("raw_deleted_at") and row.get("source_id") is not None
            live = live and row.get("verify_status") not in ("rejected", "quarantine") and row.get("qwen_verify_status") != "rejected"
            source_hash = digest({k: row.get(k) for k in
                                  ("raw_turn_id", "raw_source_hash", "subject", "subtopic", "point", "evidence_snippet", "confidence",
                                   "verify_status", "qwen_verify_status", "verify_source")})
            queue.execute("""UPDATE qs_precision_candidates SET state='superseded'
                WHERE corpus_key=? AND point_id=? AND state='candidate'
                  AND (source_hash!=? OR ?=0)""", (corpus_key, row["id"], source_hash, int(live)))
            if not live:
                continue
            rated = priority(row, now=now, coverage=coverage)
            explore = (row["id"] + now.toordinal()) % EXPLORATION_EVERY == 0
            if not rated["selected"] and not explore:
                queue.execute("""UPDATE qs_precision_candidates SET state='superseded'
                    WHERE corpus_key=? AND point_id=? AND state='candidate'""",
                    (corpus_key, row["id"]))
                continue
            key = digest([corpus_key, row["id"], source_hash, POLICY_VERSION])
            reason = "priority" if rated["selected"] else "exploration"
            payload = {"point_id": row["id"], "source_hash": source_hash, "rating": rated,
                       "reason": reason, "candidate_only": True}
            queue.execute("""INSERT INTO qs_precision_candidates
                VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(candidate_key) DO UPDATE SET
                priority=excluded.priority, reason=excluded.reason, payload_json=excluded.payload_json,
                state='candidate'
                WHERE qs_precision_candidates.state IN ('candidate','superseded')""",
                (key, corpus_key, row["id"], source_hash, POLICY_VERSION, rated["score"],
                 reason, json.dumps(payload, sort_keys=True), "candidate", now.isoformat()))
            published = queue.execute("SELECT state FROM qs_precision_candidates WHERE candidate_key=?", (key,)).fetchone()
            if published and published[0] == "candidate":
                candidate_ids.append(key)
        receipt = {"ok": True, "candidate_only": True, "policy_version": POLICY_VERSION,
                   "scanned": len(rows), "candidate_ids": candidate_ids, "after_id": end}
        # Queue, checkpoint and receipt publish in one SQLite commit.
        queue.execute("INSERT INTO qs_precision_journal VALUES(?,?,?,?,?,?)",
                      (operation_key, corpus_key, after_id, end, json.dumps(receipt, sort_keys=True), now.isoformat()))
        queue.execute("""INSERT INTO qs_precision_cursor VALUES(?,?)
            ON CONFLICT(corpus_key) DO UPDATE SET after_id=excluded.after_id""", (corpus_key, end))
        queue.commit()
        return receipt
    except BaseException:
        queue.rollback()
        raise


def paired_canary(baseline: dict[str, Any], candidate: dict[str, Any], *,
                  consecutive_rollbacks: int = 0) -> dict[str, Any]:
    result: dict[str, Any] = {"allow_apply": False, "candidate_only": True, "deltas": {}}
    if type(consecutive_rollbacks) is not int or consecutive_rollbacks < 0:
        raise ValueError("invalid_rollback_count")
    if consecutive_rollbacks >= 2:
        return {**result, "reason": "circuit_open"}
    for key in ("manifest_hash", "corpus_epoch", "vector_epoch", "label_hash", "query_ids"):
        if baseline.get(key) is None or baseline.get(key) != candidate.get(key):
            return {**result, "reason": "paired_basis_missing_or_changed:" + key}
    for sample in (baseline, candidate):
        for key in ("manifest_hash", "label_hash"):
            value = sample.get(key)
            if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
                return {**result, "reason": "invalid_basis_hash:" + key}
        for key in ("corpus_epoch", "vector_epoch"):
            value = sample.get(key)
            if type(value) is not int or value < 0:
                return {**result, "reason": "invalid_epoch:" + key}
    ids = baseline.get("query_ids")
    if not isinstance(ids, list) or not ids or any(not isinstance(i, str) or not i for i in ids) or len(ids) != len(set(ids)):
        return {**result, "reason": "invalid_query_cohort"}
    for sample in (baseline, candidate):
        if type(sample.get("sample_size")) is not int or sample["sample_size"] != len(ids):
            return {**result, "reason": "sample_denominator_mismatch"}
    for metric in ("recall_at_5", "mrr"):
        before, after = unit(baseline.get(metric)), unit(candidate.get(metric))
        if before is None or before <= 0 or after is None:
            return {**result, "reason": "metric_unknown_or_zero_baseline:" + metric}
        delta = after - before
        result["deltas"][metric] = {"percentage_points": 100 * delta, "relative": delta / before}
        if delta < -0.02 - 1e-12 or delta / before < -0.02 - 1e-12:
            return {**result, "reason": "regression:" + metric}
    return {**result, "allow_apply": True, "candidate_only": False, "reason": "paired_pass"}


def run_candidate_page(db: Path, queue_path: Path, *, limit: int = 512) -> dict[str, Any]:
    if db.resolve() == queue_path.resolve():
        raise ValueError("source_and_queue_must_differ")
    now = datetime.now(timezone.utc)
    # Both files must already exist. Missing provision is a clear gate, never live ALTER.
    source = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True, timeout=1.0)
    source.execute("PRAGMA query_only=ON")
    import time
    deadline = time.monotonic() + 2.0
    source.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
    queue = None
    try:
        from clm_lib.writer_admission import connect_writer
        queue = connect_writer(queue_path.resolve().as_uri() + "?mode=rw", uri=True,
                               timeout=60.0, writer="qs_precision.queue")
        queue.execute("PRAGMA busy_timeout=60000")
        if not columns(queue, "qs_precision_cursor"):
            raise RuntimeError("QS_PRECISION_QUEUE_SCHEMA_MISSING")
        identity = db.stat()
        corpus_key = digest([str(db.resolve()).casefold(), identity.st_dev, identity.st_ino])
        current = queue.execute("SELECT after_id FROM qs_precision_cursor WHERE corpus_key=?", (corpus_key,)).fetchone()
        after_id = int(current[0]) if current else 0
        rows = scan_page(source, after_id=after_id, limit=limit)
        return enqueue_page(queue, rows, corpus_key=corpus_key, after_id=after_id, now=now)
    finally:
        source.close()
        if queue is not None:
            queue.close()
