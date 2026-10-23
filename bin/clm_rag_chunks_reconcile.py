#!/usr/bin/env python3
"""Reconcile distilled_points vs rag_chunks: re-index points whose live chunk is missing.

Background
----------
The distill pipeline (`bin/clm_librarian_distill.py`) is supposed to keep a 1:1
mapping between each live `distilled_points` row and a live `rag_chunks` row
(mirrored into `rag_chunks_fts`). Production drift has produced two desync
shapes on a *live* (not soft-deleted) `distilled_points` row whose `raw_turns`
parent is also live:

- **never_indexed** — the point was distilled but `index_chunk` never wrote a
  chunk (e.g. integrity failure mid-run, crash between transactions).
- **recoverable** — a chunk was written and then soft-deleted (dedup / purge /
  orphan sweep), leaving a tombstoned row but no live chunk.

Both groups should get a fresh live chunk (and matching FTS mirror) so the
search surface covers the source memory point. We deliberately DO NOT touch:

- points that are not indexable (``clm_lib.schema.point_is_indexable``, P6
  2026-09-28): ``verify_status`` or ``qwen_verify_status`` `'rejected'` /
  `'quarantine'` (explicit quality-gate blocks; re-indexing would silently
  un-do the gate) and the low-confidence `'suspect'` hold. `pending` and
  `metadata_reviewed` points ARE targets: retrieval already serves them.
- points on a soft-deleted `raw_turns` (parent tombstone) or a soft-deleted
  `distilled_points` row itself. Those belong to the orphan sweep, not here.

Modes
-----
Default is dry-run: classify candidates, write a manifest, exit 0 *without*
touching the database. ``--apply`` re-indexes at most ``--limit`` points per
run, ``--batch-size`` points per ``BEGIN IMMEDIATE`` transaction, each point
inside its own SAVEPOINT (same insert shape as
``clm_librarian_distill.index_chunk``), and stops between batches once
``--max-seconds`` (counted from the start of discovery) is spent. Rerun to continue: a point with a live chunk is
never a candidate again, so a converged DB reports ``applied=0, skipped=0``.

P6b 2026-09-29, measured on prod (120,808 candidates): the single pass this
replaces loaded every candidate's raw text, wrote it into a 557 MiB manifest at
3.3 GB RSS, took no lock and gave up on a busy DB after 5 s. Discovery now reads
ids and statuses only; a point's text is read inside the write transaction,
where its gate and its live-chunk state are re-checked.

Locking
-------
``--apply`` holds the ``distill`` runlock: it is the same chunk writer as
``index_chunk``, and every other writer already asks ``foreign_writer_running``
about that name. runlock reclaims (taskkills) a live holder whose lock is older
than ``STALE_AFTER_S`` plus a grace, so ``--max-seconds`` must stay below
``STALE_AFTER_S``. A held lock or a foreign writer exits
``EXIT_SKIPPED_OVERLAP`` without touching the DB.

Manifest
--------
A summary, bounded by ``--limit``: counts, id range and sample ids per bucket,
the ids an apply would attempt, capped errors, and for ``--apply`` one inverse
operation (soft-delete chunk + drop FTS row + reset ``rag_indexed``) per
COMMITTED chunk. No raw text. Dry-run writes
``D:/BR/ToolQ_distill/reconcile_dryrun_manifest.json``; each apply run reserves
its own ``reconcile_apply_manifest_<UTC>.json`` before its first write and never
overwrites an existing one, so every run's rollback stays on disk.

Usage
-----
    python bin/clm_rag_chunks_reconcile.py                  # dry-run, no DB write
    python bin/clm_rag_chunks_reconcile.py --db PATH        # point at fixture
    python bin/clm_rag_chunks_reconcile.py --apply          # write (DO NOT use in
                                                            # production without
                                                            # Anh's approval)

Tested by ``bin/clm_rag_chunks_reconcile_test.py`` and
``tests/test_rag_chunks_reconcile_batch.py`` (which also collects the former).
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterator

# Reuse the EXACT chunk-text shape distill produces so back-filled chunks are
# indistinguishable from freshly distilled ones. build_chunk_text internally
# calls validate_text_integrity and returns a string ready to write into
# rag_chunks + rag_chunks_fts.
from clm_librarian_distill import (
    Point,
    RawTurn,
    build_chunk_text,
    utc_now,
)
from clm_lib.runlock import STALE_AFTER_S, acquire_singleton_lock, foreign_writer_running
from clm_lib.schema import point_is_indexable
from clm_lib.utf8_stdout import force_utf8_stdout
from clm_lib.error_format import err_type_and_tail


if __name__ == "__main__":
    force_utf8_stdout()


DEFAULT_DB = Path(
    os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1]
) / "librarian.db"
DEFAULT_MANIFEST_DIR = Path("D:/BR/ToolQ_distill")
DRYRUN_MANIFEST_NAME = "reconcile_dryrun_manifest.json"

DEFAULT_LIMIT = 500
DEFAULT_BATCH_SIZE = 50
DEFAULT_MAX_SECONDS = 600.0
MANIFEST_SAMPLE_IDS = 20
MANIFEST_MAX_ERRORS = 100
LOCK_NAME = "distill"
EXIT_SKIPPED_OVERLAP = 3
ACTIONABLE_BUCKETS = ("recoverable", "legit_never_indexed")

LIVE = "COALESCE({table}.deleted_at, '') = ''"
HAS_LIVE_CHUNK = (
    "EXISTS (SELECT 1 FROM rag_chunks x "
    "WHERE x.point_id = dp.id AND COALESCE(x.deleted_at, '') = '')"
)
HAS_TOMBSTONED_CHUNK = (
    "EXISTS (SELECT 1 FROM rag_chunks x "
    "WHERE x.point_id = dp.id AND x.deleted_at IS NOT NULL AND x.deleted_at <> '')"
)


# ---------------------------------------------------------------------------
# Candidate model
# ---------------------------------------------------------------------------


@dataclass
class Candidate:
    dp_id: int
    raw_turn_id: int
    bucket: str           # 'recoverable' | 'legit_never_indexed' | 'excluded'
    reason: str           # human-readable, stable single line
    exclusion: str | None  # populated when bucket == 'excluded'

    verify_status: str
    qwen_verify_status: str | None
    rag_indexed: int
    live_chunk_count: int
    tombstoned_chunk_count: int
    any_chunk_count: int

    # populated by --apply only
    new_chunk_id: int | None = None
    applied_at: str | None = None


@dataclass
class ReconcileSummary:
    db_path: str
    mode: str                     # 'dry-run' | 'apply'
    generated_at: str
    limit: int = DEFAULT_LIMIT
    batch_size: int = DEFAULT_BATCH_SIZE
    max_seconds: float = DEFAULT_MAX_SECONDS
    start_after_id: int = 0
    finished_at: str | None = None
    fatal_error: str | None = None
    stopped_reason: str | None = None  # apply: 'complete' | 'limit' | 'max_seconds'
    last_dp_id: int | None = None      # last point of the last committed batch
    totals: dict[str, int] = field(default_factory=dict)
    bucket_counts: dict[str, int] = field(default_factory=dict)
    bucket_id_range: dict[str, list[int]] = field(default_factory=dict)
    sample_ids: dict[str, list[int]] = field(default_factory=dict)
    exclusion_counts: dict[str, int] = field(default_factory=dict)
    targets: list[Candidate] = field(default_factory=list)  # first `limit` actionable, by dp_id
    applied_count: int = 0
    skipped_count: int = 0
    error_count: int = 0
    errors: list[dict] = field(default_factory=list)       # capped at MANIFEST_MAX_ERRORS
    inverse_ops: list[dict] = field(default_factory=list)  # apply only, committed chunks only

    @property
    def actionable_total(self) -> int:
        return sum(self.bucket_counts.get(b, 0) for b in ACTIONABLE_BUCKETS)


# ---------------------------------------------------------------------------
# Candidate discovery (read-only)
# ---------------------------------------------------------------------------


# Ids and statuses only: the raw text is read per point in apply_one. Selecting
# it here is what held 3.3 GB for 120,808 prod candidates.
_CANDIDATE_SQL = """
SELECT
    dp.id                  AS dp_id,
    dp.raw_turn_id         AS raw_turn_id,
    dp.verify_status       AS verify_status,
    dp.qwen_verify_status  AS qwen_verify_status,
    dp.rag_indexed         AS rag_indexed,
    (SELECT COUNT(*) FROM rag_chunks rc
      WHERE rc.point_id = dp.id AND COALESCE(rc.deleted_at, '') = '') AS live_chunk_count,
    (SELECT COUNT(*) FROM rag_chunks rc
      WHERE rc.point_id = dp.id AND rc.deleted_at IS NOT NULL AND rc.deleted_at <> '') AS tombstoned_chunk_count,
    (SELECT COUNT(*) FROM rag_chunks rc
      WHERE rc.point_id = dp.id) AS any_chunk_count
FROM distilled_points dp
JOIN raw_turns rt ON rt.id = dp.raw_turn_id
WHERE COALESCE(dp.deleted_at, '') = ''
  AND COALESCE(rt.deleted_at, '') = ''
  AND NOT {has_live}
  AND dp.id > ?
ORDER BY dp.id ASC
""".strip().replace("{has_live}", HAS_LIVE_CHUNK)

# One point, re-read inside the write transaction with the same scope filter as
# discovery: a row that went away or got a live chunk since then returns nothing.
_PAYLOAD_SQL = """
SELECT
    rt.writer, rt.session_id, COALESCE(rt.project, ''), rt.source_path,
    rt.source_line_start, rt.source_line_end, COALESCE(rt.assistant_timestamp, ''),
    rt.user_prompt, rt.assistant_response,
    dp.subject, COALESCE(dp.subtopic, ''), dp.point, COALESCE(dp.evidence_snippet, ''),
    dp.tags, dp.verify_status, dp.qwen_verify_status
FROM distilled_points dp
JOIN raw_turns rt ON rt.id = dp.raw_turn_id
WHERE dp.id = ?
  AND COALESCE(dp.deleted_at, '') = ''
  AND COALESCE(rt.deleted_at, '') = ''
  AND NOT {has_live}
""".strip().replace("{has_live}", HAS_LIVE_CHUNK)


def _classify(verify_status: str | None, qwen_verify_status: str | None,
              tombstoned_chunk_count: int, any_chunk_count: int) -> tuple[str, str, str | None]:
    # P6: one index rule (clm_lib.schema.point_is_indexable). Non-servable
    # points and the suspect hold are excluded; pending/metadata_reviewed are
    # physical-backfill targets, otherwise lifecycle bucket B never converges.
    if not point_is_indexable(verify_status, qwen_verify_status):
        return ("excluded", "not indexable (clm_lib.schema.point_is_indexable)",
                f"verify_status={verify_status!r} qwen_verify_status={qwen_verify_status!r}")
    if tombstoned_chunk_count > 0:
        return ("recoverable",
                "had live chunk before; was soft-deleted (dedup/purge); re-index to restore", None)
    if any_chunk_count == 0:
        return ("legit_never_indexed",
                "point was distilled but index_chunk never ran / never committed", None)
    # Defensive: any_chunk_count > 0 but tombstoned == 0 and live == 0
    # should be impossible; classify conservatively so we never silently
    # skip something.
    return ("excluded", "defensive: unclear chunk history",
            f"chunk_state_unknown(any={any_chunk_count},tomb={tombstoned_chunk_count})")


def iter_candidates(conn: sqlite3.Connection, start_after_id: int = 0) -> Iterator[Candidate]:
    """Yield every live dp+rt pair with NO live rag_chunk, classified, by dp_id.

    This deliberately does NOT filter on ``rag_indexed``: part of the drift we
    are reconciling is exactly ``rag_indexed=1`` with no live chunk. The bucket
    is decided per row.
    """
    for row in conn.execute(_CANDIDATE_SQL, (int(start_after_id),)):
        (dp_id, raw_turn_id, verify_status, qwen_verify_status, rag_indexed,
         live_chunk_count, tombstoned_chunk_count, any_chunk_count) = row
        bucket, reason, exclusion = _classify(
            verify_status, qwen_verify_status,
            int(tombstoned_chunk_count or 0), int(any_chunk_count or 0))
        yield Candidate(
            dp_id=int(dp_id),
            raw_turn_id=int(raw_turn_id),
            bucket=bucket,
            reason=reason,
            exclusion=exclusion,
            verify_status=verify_status or "",
            qwen_verify_status=qwen_verify_status,
            rag_indexed=int(rag_indexed or 0),
            live_chunk_count=int(live_chunk_count or 0),
            tombstoned_chunk_count=int(tombstoned_chunk_count or 0),
            any_chunk_count=int(any_chunk_count or 0),
        )


def discover_candidates(conn: sqlite3.Connection) -> list[Candidate]:
    return list(iter_candidates(conn))


def discover(conn: sqlite3.Connection, summary: ReconcileSummary) -> None:
    """Stream the candidates into bounded per-bucket stats plus the first
    ``summary.limit`` actionable targets."""
    for c in iter_candidates(conn, summary.start_after_id):
        summary.bucket_counts[c.bucket] = summary.bucket_counts.get(c.bucket, 0) + 1
        summary.bucket_id_range.setdefault(c.bucket, [c.dp_id, c.dp_id])[1] = c.dp_id
        sample = summary.sample_ids.setdefault(c.bucket, [])
        if len(sample) < MANIFEST_SAMPLE_IDS:
            sample.append(c.dp_id)
        if c.exclusion:
            summary.exclusion_counts[c.exclusion] = summary.exclusion_counts.get(c.exclusion, 0) + 1
        if c.bucket in ACTIONABLE_BUCKETS and len(summary.targets) < summary.limit:
            summary.targets.append(c)


# ---------------------------------------------------------------------------
# Apply path — mirrors clm_librarian_distill.index_chunk exactly
# ---------------------------------------------------------------------------


def _parse_tags(tags_json_raw: str | None) -> list[str]:
    try:
        tags = json.loads(tags_json_raw or "[]")
    except (ValueError, TypeError):
        return []
    return [str(t) for t in tags] if isinstance(tags, list) else []


def apply_one(conn: sqlite3.Connection, c: Candidate) -> int | None:
    """Insert one chunk + FTS mirror + flip rag_indexed, in the caller's transaction.

    Returns the new rag_chunks.id on success, ``None`` if the row was skipped
    because it left scope since discovery (tombstoned, a concurrent writer
    inserted a live chunk, or its quality gate moved). Raises on integrity
    failure after rolling back its own SAVEPOINT.
    """
    if not conn.in_transaction:
        # An outermost SAVEPOINT opens its own transaction and its RELEASE
        # COMMITS, so outside the caller's BEGIN every point would commit alone
        # and the batch boundary would not exist.
        raise RuntimeError("apply_one needs the caller's open transaction (BEGIN IMMEDIATE)")
    # Every check re-runs INSIDE the transaction so a concurrent writer cannot
    # race past the SELECT-then-INSERT.
    conn.execute("SAVEPOINT reconcile_one")
    try:
        row = conn.execute(_PAYLOAD_SQL, (c.dp_id,)).fetchone()
        if row is None or not point_is_indexable(row[14], row[15]):
            conn.execute("RELEASE reconcile_one")
            return None
        (writer, session_id, project, source_path, source_line_start, source_line_end,
         assistant_timestamp, user_prompt, assistant_response, subject, subtopic,
         point_text, evidence_snippet, tags_json_raw) = row[:14]

        turn = RawTurn(
            id=c.raw_turn_id,
            writer=writer or "",
            session_id=session_id or "",
            project=project or "",
            source_path=source_path or "",
            source_line_start=int(source_line_start or 0),
            source_line_end=int(source_line_end or 0),
            assistant_timestamp=assistant_timestamp or "",
            user_prompt=user_prompt or "",
            assistant_response=assistant_response or "",
        )
        point = Point(
            subject=subject or "",
            subtopic=subtopic or "",
            point=point_text or "",
            confidence=0.5,
            evidence_snippet=evidence_snippet or "",
            tags=_parse_tags(tags_json_raw),
            token_estimate=max(1, len(point_text or "") // 4),
        )
        chunk_text = build_chunk_text(turn, point)
        tags_json = json.dumps(point.tags, ensure_ascii=False)
        now = utc_now()

        cur = conn.execute(
            """
            INSERT INTO rag_chunks(
                point_id, raw_turn_id, writer, session_id, project, subject, subtopic,
                chunk_text, tags_json, source_path, source_line_start, source_line_end,
                token_estimate, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                c.dp_id, c.raw_turn_id, turn.writer, turn.session_id, turn.project,
                point.subject, point.subtopic, chunk_text, tags_json,
                turn.source_path, turn.source_line_start, turn.source_line_end,
                point.token_estimate, now,
            ),
        )
        new_id = int(cur.lastrowid or 0)
        conn.execute(
            "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
            "SELECT id, COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), "
            "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
            "FROM rag_chunks WHERE id=?",
            (new_id,),
        )
        conn.execute(
            "UPDATE distilled_points SET rag_indexed = 1 WHERE id = ?",
            (c.dp_id,),
        )
        conn.execute("RELEASE reconcile_one")
        c.new_chunk_id = new_id
        c.applied_at = now
        return new_id
    except Exception:
        conn.execute("ROLLBACK TO reconcile_one")
        conn.execute("RELEASE reconcile_one")
        raise


def rollback_for_candidate(c: Candidate) -> dict:
    """Produce the inverse operation so a human can revert the apply."""
    if c.new_chunk_id is None:
        return {"dp_id": c.dp_id, "op": "noop", "note": "no chunk inserted"}
    return {
        "dp_id": c.dp_id,
        "op": "soft_delete_chunk",
        "sql": [
            # Mirror routes_write.tombstone: set deleted_at/by/reason, drop FTS row,
            # reset rag_indexed so reruns see the same starting state.
            f"UPDATE rag_chunks SET deleted_at='<now>', "
            f"deleted_by='clm_rag_chunks_reconcile_rollback', "
            f"deleted_reason='rollback of apply_batch' WHERE id={c.new_chunk_id};",
            f"DELETE FROM rag_chunks_fts WHERE rowid={c.new_chunk_id};",
            f"UPDATE distilled_points SET rag_indexed=0 WHERE id={c.dp_id};",
        ],
    }


def _apply_batch(conn: sqlite3.Connection, summary: ReconcileSummary,
                 batch: list[Candidate]) -> None:
    applied: list[Candidate] = []
    skipped = 0
    errors: list[dict] = []
    # IMMEDIATE takes the write lock up front: a DEFERRED read that upgrades to
    # a write can fail SQLITE_BUSY_SNAPSHOT in WAL mode, busy_timeout or not.
    conn.execute("BEGIN IMMEDIATE")
    try:
        for c in batch:
            try:
                new_id = apply_one(conn, c)
            except Exception as exc:
                if not conn.in_transaction:
                    # SQLite rolled the whole transaction back on its own
                    # (SQLITE_FULL, IOERR ...): the points applied before this
                    # one are gone too, so the batch fails as a unit.
                    raise
                # A single corrupt point (e.g. chunk_text integrity / mojibake) must
                # not abort the batch: its SAVEPOINT already rolled back.
                errors.append({"dp_id": c.dp_id,
                               "error": err_type_and_tail(exc, 120).replace(": ", ":", 1)})
                continue
            if new_id is None:
                skipped += 1
            else:
                applied.append(c)
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        for c in applied:
            c.new_chunk_id = None
            c.applied_at = None
        raise
    # Only a committed batch reaches the summary, so every inverse op in the
    # manifest names a chunk that exists.
    summary.applied_count += len(applied)
    summary.skipped_count += skipped
    summary.error_count += len(errors)
    summary.errors.extend(errors[:max(0, MANIFEST_MAX_ERRORS - len(summary.errors))])
    summary.inverse_ops.extend(rollback_for_candidate(c) for c in applied)
    summary.last_dp_id = batch[-1].dp_id


def apply_targets(conn: sqlite3.Connection, summary: ReconcileSummary, *,
                  clock: Callable[[], float] = time.monotonic,
                  started: float | None = None) -> None:
    """Apply ``summary.targets`` batch by batch until done or out of time.

    ``started`` is when the run began; ``run`` passes it so discovery time
    counts against ``max_seconds`` (the runlock TTL runs from acquisition).
    """
    if started is None:
        started = clock()
    summary.stopped_reason = (
        "complete" if summary.actionable_total <= len(summary.targets) else "limit")
    for start in range(0, len(summary.targets), summary.batch_size):
        if clock() - started >= summary.max_seconds:
            summary.stopped_reason = "max_seconds"
            break
        _apply_batch(conn, summary, summary.targets[start:start + summary.batch_size])


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def run(conn: sqlite3.Connection, db_path: str, *, apply: bool,
        limit: int = DEFAULT_LIMIT, batch_size: int = DEFAULT_BATCH_SIZE,
        max_seconds: float = DEFAULT_MAX_SECONDS, start_after_id: int = 0,
        clock: Callable[[], float] = time.monotonic,
        summary: ReconcileSummary | None = None) -> ReconcileSummary:
    """Discover, then (``apply``) re-index the first ``limit`` actionable points.

    Pass ``summary`` to keep a handle on a run that raises: the batches that
    committed before the failure are recorded in it.
    """
    if summary is None:
        summary = ReconcileSummary(db_path=db_path, mode="", generated_at=_now_iso())
    summary.db_path = db_path
    summary.mode = "apply" if apply else "dry-run"
    summary.limit = limit
    summary.batch_size = batch_size
    summary.max_seconds = max_seconds
    summary.start_after_id = start_after_id

    started = clock()
    discover(conn, summary)

    # Reference context totals (read-only, no side effect).
    summary.totals = {
        "raw_turns_total": conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0],
        "raw_turns_live": conn.execute(
            f"SELECT COUNT(*) FROM raw_turns WHERE {LIVE.format(table='raw_turns')}"
        ).fetchone()[0],
        "distilled_points_total": conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0],
        "distilled_points_live": conn.execute(
            f"SELECT COUNT(*) FROM distilled_points WHERE {LIVE.format(table='distilled_points')}"
        ).fetchone()[0],
        "rag_chunks_total": conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0],
        "rag_chunks_live": conn.execute(
            f"SELECT COUNT(*) FROM rag_chunks WHERE {LIVE.format(table='rag_chunks')}"
        ).fetchone()[0],
        "candidates_in_scope": sum(summary.bucket_counts.values()),
        "candidates_actionable": summary.actionable_total,
    }

    if apply:
        apply_targets(conn, summary, clock=clock, started=started)
    summary.finished_at = _now_iso()
    return summary


# ---------------------------------------------------------------------------
# Manifest serialisation
# ---------------------------------------------------------------------------


def default_manifest_path(*, apply: bool) -> Path:
    if not apply:
        return DEFAULT_MANIFEST_DIR / DRYRUN_MANIFEST_NAME
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return DEFAULT_MANIFEST_DIR / f"reconcile_apply_manifest_{stamp}.json"


def write_manifest(summary: ReconcileSummary, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema_version": 2,
        "db_path": summary.db_path,
        "mode": summary.mode,
        "generated_at": summary.generated_at,
        "finished_at": summary.finished_at,
        "fatal_error": summary.fatal_error,
        "limit": summary.limit,
        "batch_size": summary.batch_size,
        "max_seconds": summary.max_seconds,
        "start_after_id": summary.start_after_id,
        "stopped_reason": summary.stopped_reason,
        "last_dp_id": summary.last_dp_id,
        "applied_count": summary.applied_count,
        "skipped_count": summary.skipped_count,
        "error_count": summary.error_count,
        "remaining_actionable": (summary.actionable_total - summary.applied_count
                                 - summary.skipped_count),
        "totals": summary.totals,
        "bucket_counts": summary.bucket_counts,
        "bucket_id_range": summary.bucket_id_range,
        "sample_ids": summary.sample_ids,
        "exclusion_counts": summary.exclusion_counts,
        "target_ids": [c.dp_id for c in summary.targets],
        "errors": summary.errors,
        "inverse_ops": summary.inverse_ops,
    }
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=((__doc__ or "").splitlines() or [""])[0])
    ap.add_argument("--db", default=str(DEFAULT_DB),
                    help=f"librarian.db path (default: {DEFAULT_DB})")
    ap.add_argument("--apply", action="store_true",
                    help="actually write chunks (default: dry-run, no write)")
    ap.add_argument("--manifest", default=None,
                    help="Override manifest output path")
    ap.add_argument("--readonly-uri", action="store_true", default=True,
                    help="Open DB via ?mode=ro URI for dry-run safety (default: on)")
    ap.add_argument("--no-readonly-uri", dest="readonly_uri", action="store_false",
                    help="Open DB normally (required for --apply)")
    ap.add_argument("--limit", type=int, default=DEFAULT_LIMIT,
                    help=f"max points one --apply run re-indexes (default: {DEFAULT_LIMIT})")
    ap.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE,
                    help=f"points per BEGIN IMMEDIATE transaction (default: {DEFAULT_BATCH_SIZE})")
    ap.add_argument("--max-seconds", type=float, default=DEFAULT_MAX_SECONDS,
                    help=f"stop between batches after this long; must stay below the "
                         f"runlock TTL {STALE_AFTER_S}s (default: {DEFAULT_MAX_SECONDS:g})")
    ap.add_argument("--start-after-id", type=int, default=0,
                    help="only consider distilled_points.id > N (step past a stuck point)")
    args = ap.parse_args(argv)
    if args.limit < 1:
        ap.error("--limit must be >= 1")
    if args.batch_size < 1:
        ap.error("--batch-size must be >= 1")
    if not 0 < args.max_seconds < STALE_AFTER_S:
        # acquire_singleton_lock taskkills a live holder whose lock is older than
        # STALE_AFTER_S (+ grace): a longer run would be killed mid-batch.
        ap.error(f"--max-seconds must be > 0 and < {STALE_AFTER_S} (runlock TTL)")
    if args.start_after_id < 0:
        ap.error("--start-after-id must be >= 0")
    return args


def _db_uri(db_path: str, mode: str) -> str:
    # as_uri() percent-encodes ' ', '#', '?' and '%': a raw "file:" + path ended
    # the path at the first '#' and dropped "?mode=" with it.
    return Path(db_path).absolute().as_uri() + "?mode=" + mode


def open_db(db_path: str, readonly: bool) -> sqlite3.Connection:
    if readonly:
        # mode=ro: do not create, do not allow write — guarantees dry-run
        # cannot mutate even on a coding slip (this is the production-safe path).
        conn = sqlite3.connect(_db_uri(db_path, "ro"), uri=True, timeout=1.5)
        conn.execute("PRAGMA query_only=ON")
        return conn
    # mode=rw never creates: a mistyped --db fails here instead of running against
    # a new empty file. Same writer policy as clm_librarian_distill.main: the 5 s
    # default gave up long before a qnight phase or a vector pass released the DB.
    from clm_lib.writer_admission import connect_writer
    conn = connect_writer(_db_uri(db_path, "rw"), uri=True, timeout=60, writer="reconcile")
    conn.execute("PRAGMA busy_timeout=60000")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.apply and args.readonly_uri:
        # Override: --apply requires write access.
        args.readonly_uri = False

    if args.apply:
        if acquire_singleton_lock(LOCK_NAME) is None:
            print(json.dumps({"ok": True, "skipped_overlap": True,
                              "runner": "clm_rag_chunks_reconcile", "lock": LOCK_NAME}))
            return EXIT_SKIPPED_OVERLAP
        busy = foreign_writer_running(LOCK_NAME)
        if busy is not None:
            print(json.dumps({"ok": True, "skipped_overlap": True,
                              "runner": "clm_rag_chunks_reconcile", "busy": busy}))
            return EXIT_SKIPPED_OVERLAP

    # Manifest dir depends on mode unless caller overrode it explicitly.
    manifest_path = (
        Path(args.manifest) if args.manifest else default_manifest_path(apply=args.apply)
    )
    # Open before reserving: a DB that cannot be opened leaves no empty manifest.
    conn = open_db(args.db, readonly=args.readonly_uri)
    if args.apply:
        # Reserve the file before the first write: an apply manifest is the only
        # record of its run's rollback, so an existing one is never overwritten.
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            manifest_path.open("x", encoding="utf-8").close()
        except FileExistsError:
            conn.close()
            print(f"[clm_rag_chunks_reconcile] refusing to overwrite apply manifest "
                  f"{manifest_path}", file=sys.stderr)
            return 2

    summary = ReconcileSummary(db_path=str(args.db), mode="", generated_at=_now_iso())
    try:
        run(conn, str(args.db), apply=args.apply, limit=args.limit,
            batch_size=args.batch_size, max_seconds=args.max_seconds,
            start_after_id=args.start_after_id, summary=summary)
    except BaseException as exc:
        summary.fatal_error = err_type_and_tail(exc, 500)
        raise
    finally:
        write_manifest(summary, manifest_path)
        if not args.readonly_uri:
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        conn.close()

    print(f"[clm_rag_chunks_reconcile] mode={summary.mode}")
    print(f"  db={summary.db_path}")
    print(f"  manifest={manifest_path}")
    print(f"  candidates_in_scope={summary.totals.get('candidates_in_scope', 0)}")
    print(f"  candidates_actionable={summary.totals.get('candidates_actionable', 0)}")
    for bucket, n in sorted(summary.bucket_counts.items()):
        print(f"  bucket[{bucket}]={n}")
    print(f"  limit={summary.limit} targets={len(summary.targets)}")
    if summary.mode == "apply":
        print(f"  applied={summary.applied_count}")
        print(f"  skipped={summary.skipped_count}")
        print(f"  errors={summary.error_count}")
        print(f"  remaining_actionable="
              f"{summary.actionable_total - summary.applied_count - summary.skipped_count}")
        print(f"  stopped_reason={summary.stopped_reason} last_dp_id={summary.last_dp_id}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
