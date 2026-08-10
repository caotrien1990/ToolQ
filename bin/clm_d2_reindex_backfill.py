#!/usr/bin/env python3
"""D2: Reindex llm_backfill points into RAG + fix rag_indexed drift.

Scope
-----
1. **Reindex 626 llm_backfill** (`migration_batch_id='llm_backfill'`): each valid
   point (non-empty point/evidence) gets a chunk built with the EXACT same
   `build_chunk_text` pipeline as `clm_librarian_distill.index_chunk`, then
   INSERT rag_chunks + FTS mirror + set `rag_indexed=1` + `vector_eligible=1`.
   Idempotent: `chunk_id` is unique per point; rerun produces zero new inserts.

2. **Fix 66 rag_indexed drift** (`rag_indexed=1` but no live chunk): reconcile.
   - If point has valid content -> create chunk (same pipeline), keep flag=1.
   - If content is empty/invalid -> set `rag_indexed=0` with a reason recorded.

3. **Dry-run before apply**: counts/plan on a read-only snapshot or `?mode=ro`
   URI, then apply on production with pre/post counts logged.

4. **Audit/invariant**: after apply, verify:
   - 626 llm_backfill reconciled (indexed or ineligible with reason, none silently skipped).
   - 66 drift = 0.
   - chunk_id not duplicated.
   - `rag_indexed` matches index reality.
   - Rerun is idempotent (second run = zero changes).

No hard-delete. No metadata status changes (D3). No commit.

Usage
-----
    # Dry-run on snapshot (safe, read-only)
    python bin/clm_d2_reindex_backfill.py --db "path/to/snapshot.db" --dry-run

    # Dry-run on production (still read-only via ?mode=ro)
    python bin/clm_d2_reindex_backfill.py --db "path/to/librarian.db" --dry-run

    # Apply on production (requires backup already taken)
    python bin/clm_d2_reindex_backfill.py --db "path/to/librarian.db" --apply

    # Rerun to prove idempotency
    python bin/clm_d2_reindex_backfill.py --db "path/to/librarian.db" --apply
"""

from __future__ import annotations

import argparse
import io
import json
import os
import sqlite3
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

# Reuse the EXACT chunk-text shape distill produces so back-filled chunks are
# indistinguishable from freshly distilled ones.
from clm_librarian_distill import (
    Point,
    RawTurn,
    build_chunk_text,
    utc_now,
)


def _force_utf8_stdout() -> None:
    """Match clm_librarian_distill behaviour — keep Vietnamese output readable
    on a cp1252 console without breaking pytest capture."""
    out = getattr(sys, "stdout", None)
    if out is None or not hasattr(out, "buffer"):
        return
    try:
        if (getattr(out, "encoding", "") or "").lower().replace("-", "") == "utf8":
            return
        if not hasattr(out, "fileno"):
            return
        out.fileno()
    except Exception:
        return
    try:
        sys.stdout = io.TextIOWrapper(out.buffer, encoding="utf-8", errors="replace")
    except Exception:
        pass


if __name__ == "__main__":
    _force_utf8_stdout()


DEFAULT_DB = Path(
    os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem"))
) / "librarian.db"

DEFAULT_DRYRUN_MANIFEST = Path("D:/BR/ToolQ_benchmark_archive/2nd_brain/d2_dryrun_manifest.json")
DEFAULT_APPLY_MANIFEST = Path("D:/BR/ToolQ_benchmark_archive/2nd_brain/d2_apply_manifest.json")

LIVE = "COALESCE({table}.deleted_at, '') = ''"
HAS_LIVE_CHUNK = (
    "EXISTS (SELECT 1 FROM rag_chunks x "
    "WHERE x.point_id = dp.id AND COALESCE(x.deleted_at, '') = '')"
)


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------


@dataclass
class BackfillCandidate:
    dp_id: int
    raw_turn_id: int
    bucket: str           # 'llm_backfill' | 'drift_reindex' | 'drift_flag_reset' | 'excluded'
    reason: str           # human-readable, stable single line
    exclusion: str | None  # populated when bucket == 'excluded'

    writer: str
    session_id: str
    project: str
    source_path: str
    source_line_start: int
    source_line_end: int
    assistant_timestamp: str
    user_prompt: str
    assistant_response: str

    subject: str
    subtopic: str
    point_text: str
    evidence_snippet: str
    tags: list[str]
    token_estimate: int
    verify_status: str
    qwen_verify_status: str | None
    rag_indexed: int
    migration_batch_id: str | None

    # populated by --apply only
    new_chunk_id: int | None = None
    applied_at: str | None = None


@dataclass
class D2Summary:
    db_path: str
    mode: str                     # 'dry-run' | 'apply'
    generated_at: str
    totals: dict[str, int] = field(default_factory=dict)
    bucket_counts: dict[str, int] = field(default_factory=dict)
    exclusion_counts: dict[str, int] = field(default_factory=dict)
    applied_count: int = 0
    skipped_count: int = 0
    flag_reset_count: int = 0
    candidates: list[BackfillCandidate] = field(default_factory=list)
    inverse_ops: list[dict] = field(default_factory=list)  # apply only


# ---------------------------------------------------------------------------
# Candidate discovery (read-only)
# ---------------------------------------------------------------------------


_LLM_BACKFILL_SQL = """
SELECT
    dp.id                  AS dp_id,
    dp.raw_turn_id         AS raw_turn_id,
    rt.writer              AS writer,
    rt.session_id          AS session_id,
    COALESCE(rt.project, '')          AS project,
    rt.source_path         AS source_path,
    rt.source_line_start   AS source_line_start,
    rt.source_line_end     AS source_line_end,
    COALESCE(rt.assistant_timestamp, '') AS assistant_timestamp,
    rt.user_prompt         AS user_prompt,
    rt.assistant_response  AS assistant_response,
    dp.subject             AS subject,
    COALESCE(dp.subtopic, '')           AS subtopic,
    dp.point               AS point_text,
    COALESCE(dp.evidence_snippet, '')   AS evidence_snippet,
    dp.tags                AS tags_json_raw,
    dp.verify_status       AS verify_status,
    dp.qwen_verify_status  AS qwen_verify_status,
    dp.rag_indexed         AS rag_indexed,
    dp.migration_batch_id  AS migration_batch_id
FROM distilled_points dp
JOIN raw_turns rt ON rt.id = dp.raw_turn_id
WHERE COALESCE(dp.deleted_at, '') = ''
  AND COALESCE(rt.deleted_at, '') = ''
  AND dp.migration_batch_id = 'llm_backfill'
  AND NOT {has_live}
ORDER BY dp.id ASC
""".strip()


_DRIFT_SQL = """
SELECT
    dp.id                  AS dp_id,
    dp.raw_turn_id         AS raw_turn_id,
    rt.writer              AS writer,
    rt.session_id          AS session_id,
    COALESCE(rt.project, '')          AS project,
    rt.source_path         AS source_path,
    rt.source_line_start   AS source_line_start,
    rt.source_line_end     AS source_line_end,
    COALESCE(rt.assistant_timestamp, '') AS assistant_timestamp,
    rt.user_prompt         AS user_prompt,
    rt.assistant_response  AS assistant_response,
    dp.subject             AS subject,
    COALESCE(dp.subtopic, '')           AS subtopic,
    dp.point               AS point_text,
    COALESCE(dp.evidence_snippet, '')   AS evidence_snippet,
    dp.tags                AS tags_json_raw,
    dp.verify_status       AS verify_status,
    dp.qwen_verify_status  AS qwen_verify_status,
    dp.rag_indexed         AS rag_indexed,
    dp.migration_batch_id  AS migration_batch_id
FROM distilled_points dp
JOIN raw_turns rt ON rt.id = dp.raw_turn_id
WHERE COALESCE(dp.deleted_at, '') = ''
  AND COALESCE(rt.deleted_at, '') = ''
  AND dp.rag_indexed = 1
  AND NOT {has_live}
  AND (dp.migration_batch_id IS NULL OR dp.migration_batch_id != 'llm_backfill')
ORDER BY dp.id ASC
""".strip()


def _is_valid_content(point_text: str, evidence_snippet: str) -> tuple[bool, str]:
    """Check if point content is valid for indexing.

    Returns (is_valid, reason_if_invalid).
    A point is valid if it has non-empty point text and non-empty evidence.
    """
    if not point_text or not point_text.strip():
        return (False, "point_text_empty")
    if not evidence_snippet or not evidence_snippet.strip():
        return (False, "evidence_snippet_empty")
    return (True, "")


def discover_llm_backfill(conn: sqlite3.Connection) -> list[BackfillCandidate]:
    """Return every live llm_backfill dp+rt pair with NO live rag_chunk."""
    has_live_chunk_sql = HAS_LIVE_CHUNK
    sql = _LLM_BACKFILL_SQL.replace("{has_live}", has_live_chunk_sql)
    out: list[BackfillCandidate] = []
    for row in conn.execute(sql):
        (dp_id, raw_turn_id, writer, session_id, project, source_path,
         source_line_start, source_line_end, assistant_timestamp,
         user_prompt, assistant_response,
         subject, subtopic, point_text, evidence_snippet, tags_json_raw,
         verify_status, qwen_verify_status, rag_indexed, migration_batch_id) = row

        is_valid, invalid_reason = _is_valid_content(point_text, evidence_snippet)
        if not is_valid:
            bucket = "excluded"
            exclusion = invalid_reason
            reason = f"llm_backfill point ineligible: {invalid_reason}"
        else:
            bucket = "llm_backfill"
            exclusion = None
            reason = "llm_backfill orphan: rag_indexed=0, no live chunk; reindex into RAG"

        try:
            tags = json.loads(tags_json_raw or "[]")
            if not isinstance(tags, list):
                tags = []
        except (ValueError, TypeError):
            tags = []
        token_estimate = max(1, len(point_text or "") // 4)

        out.append(BackfillCandidate(
            dp_id=int(dp_id),
            raw_turn_id=int(raw_turn_id),
            bucket=bucket,
            reason=reason,
            exclusion=exclusion,
            writer=writer or "",
            session_id=session_id or "",
            project=project or "",
            source_path=source_path or "",
            source_line_start=int(source_line_start or 0),
            source_line_end=int(source_line_end or 0),
            assistant_timestamp=assistant_timestamp or "",
            user_prompt=user_prompt or "",
            assistant_response=assistant_response or "",
            subject=subject or "",
            subtopic=subtopic or "",
            point_text=point_text or "",
            evidence_snippet=evidence_snippet or "",
            tags=[str(t) for t in tags],
            token_estimate=int(token_estimate),
            verify_status=verify_status or "",
            qwen_verify_status=qwen_verify_status,
            rag_indexed=int(rag_indexed or 0),
            migration_batch_id=migration_batch_id,
        ))
    return out


def discover_drift(conn: sqlite3.Connection) -> list[BackfillCandidate]:
    """Return every live dp+rt pair with rag_indexed=1 but NO live rag_chunk
    (excluding llm_backfill, which is handled separately)."""
    has_live_chunk_sql = HAS_LIVE_CHUNK
    sql = _DRIFT_SQL.replace("{has_live}", has_live_chunk_sql)
    out: list[BackfillCandidate] = []
    for row in conn.execute(sql):
        (dp_id, raw_turn_id, writer, session_id, project, source_path,
         source_line_start, source_line_end, assistant_timestamp,
         user_prompt, assistant_response,
         subject, subtopic, point_text, evidence_snippet, tags_json_raw,
         verify_status, qwen_verify_status, rag_indexed, migration_batch_id) = row

        is_valid, invalid_reason = _is_valid_content(point_text, evidence_snippet)
        if not is_valid:
            bucket = "drift_flag_reset"
            exclusion = invalid_reason
            reason = f"drift reconcile: rag_indexed=1 but no live chunk; content invalid ({invalid_reason}); reset flag to 0"
        else:
            bucket = "drift_reindex"
            exclusion = None
            reason = "drift reconcile: rag_indexed=1 but no live chunk; content valid; create chunk"

        try:
            tags = json.loads(tags_json_raw or "[]")
            if not isinstance(tags, list):
                tags = []
        except (ValueError, TypeError):
            tags = []
        token_estimate = max(1, len(point_text or "") // 4)

        out.append(BackfillCandidate(
            dp_id=int(dp_id),
            raw_turn_id=int(raw_turn_id),
            bucket=bucket,
            reason=reason,
            exclusion=exclusion,
            writer=writer or "",
            session_id=session_id or "",
            project=project or "",
            source_path=source_path or "",
            source_line_start=int(source_line_start or 0),
            source_line_end=int(source_line_end or 0),
            assistant_timestamp=assistant_timestamp or "",
            user_prompt=user_prompt or "",
            assistant_response=assistant_response or "",
            subject=subject or "",
            subtopic=subtopic or "",
            point_text=point_text or "",
            evidence_snippet=evidence_snippet or "",
            tags=[str(t) for t in tags],
            token_estimate=int(token_estimate),
            verify_status=verify_status or "",
            qwen_verify_status=qwen_verify_status,
            rag_indexed=int(rag_indexed or 0),
            migration_batch_id=migration_batch_id,
        ))
    return out


def discover_candidates(conn: sqlite3.Connection) -> list[BackfillCandidate]:
    """Return all D2 candidates: llm_backfill orphans + rag_indexed drift."""
    llm_backfill = discover_llm_backfill(conn)
    drift = discover_drift(conn)
    return llm_backfill + drift


# ---------------------------------------------------------------------------
# Apply path — mirrors clm_librarian_distill.index_chunk exactly
# ---------------------------------------------------------------------------


def _point_for_chunk(c: BackfillCandidate) -> Point:
    return Point(
        subject=c.subject,
        subtopic=c.subtopic,
        point=c.point_text,
        confidence=0.5,
        evidence_snippet=c.evidence_snippet,
        tags=c.tags,
        token_estimate=c.token_estimate,
    )


def _raw_turn_for_chunk(c: BackfillCandidate) -> RawTurn:
    return RawTurn(
        id=c.raw_turn_id,
        writer=c.writer,
        session_id=c.session_id,
        project=c.project,
        source_path=c.source_path,
        source_line_start=c.source_line_start,
        source_line_end=c.source_line_end,
        assistant_timestamp=c.assistant_timestamp,
        user_prompt=c.user_prompt,
        assistant_response=c.assistant_response,
    )


def apply_one(conn: sqlite3.Connection, c: BackfillCandidate) -> int | None:
    """Insert one chunk + FTS mirror + flip rag_indexed=1 + vector_eligible=1.

    Returns the new rag_chunks.id on success, ``None`` if the row was skipped
    because a concurrent process already inserted a live chunk. Raises on
    integrity failure (caller decides whether to abort the run).
    """
    # Idempotency guard INSIDE the transaction so a concurrent writer cannot
    # race past the SELECT-then-INSERT.
    conn.execute("SAVEPOINT d2_apply_one")
    try:
        live = conn.execute(
            "SELECT id FROM rag_chunks WHERE point_id=? AND COALESCE(deleted_at,'')=''",
            (c.dp_id,),
        ).fetchone()
        if live:
            conn.execute("RELEASE d2_apply_one")
            return None

        turn = _raw_turn_for_chunk(c)
        point = _point_for_chunk(c)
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
                c.dp_id, c.raw_turn_id, c.writer, c.session_id, c.project,
                c.subject, c.subtopic, chunk_text, tags_json,
                c.source_path, c.source_line_start, c.source_line_end,
                c.token_estimate, now,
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
            "UPDATE distilled_points SET rag_indexed=1, vector_eligible=1 WHERE id=?",
            (c.dp_id,),
        )
        conn.execute("RELEASE d2_apply_one")
        c.new_chunk_id = new_id
        c.applied_at = now
        return new_id
    except Exception:
        conn.execute("ROLLBACK TO d2_apply_one")
        conn.execute("RELEASE d2_apply_one")
        raise


def apply_flag_reset(conn: sqlite3.Connection, c: BackfillCandidate) -> bool:
    """Reset rag_indexed=0 for a drift point with invalid content.

    Returns True if the flag was updated, False if it was already 0.
    """
    conn.execute("SAVEPOINT d2_flag_reset")
    try:
        cur = conn.execute(
            "UPDATE distilled_points SET rag_indexed=0 WHERE id=? AND rag_indexed=1",
            (c.dp_id,),
        )
        updated = cur.rowcount > 0
        conn.execute("RELEASE d2_flag_reset")
        return updated
    except Exception:
        conn.execute("ROLLBACK TO d2_flag_reset")
        conn.execute("RELEASE d2_flag_reset")
        raise


def rollback_for_candidate(c: BackfillCandidate) -> dict:
    """Produce the inverse operation so a human can revert the apply."""
    if c.new_chunk_id is None:
        return {"dp_id": c.dp_id, "op": "noop", "note": "no chunk inserted"}
    return {
        "dp_id": c.dp_id,
        "op": "soft_delete_chunk",
        "sql": [
            f"UPDATE rag_chunks SET deleted_at='<now>', "
            f"deleted_by='clm_d2_reindex_backfill_rollback', "
            f"deleted_reason='rollback of apply_batch' WHERE id={c.new_chunk_id};",
            f"DELETE FROM rag_chunks_fts WHERE rowid={c.new_chunk_id};",
            f"UPDATE distilled_points SET rag_indexed=0, vector_eligible=0 WHERE id={c.dp_id};",
        ],
    }


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def run(conn: sqlite3.Connection, db_path: str, *, apply: bool) -> D2Summary:
    candidates = discover_candidates(conn)

    summary = D2Summary(
        db_path=db_path,
        mode="apply" if apply else "dry-run",
        generated_at=_now_iso(),
        candidates=candidates,
    )
    for c in candidates:
        summary.bucket_counts[c.bucket] = summary.bucket_counts.get(c.bucket, 0) + 1
        if c.exclusion:
            summary.exclusion_counts[c.exclusion] = summary.exclusion_counts.get(c.exclusion, 0) + 1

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
        "llm_backfill_total": conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE migration_batch_id='llm_backfill' AND COALESCE(deleted_at,'')=''"
        ).fetchone()[0],
        "llm_backfill_no_chunk": conn.execute(
            f"SELECT COUNT(*) FROM distilled_points dp WHERE dp.migration_batch_id='llm_backfill' "
            f"AND COALESCE(dp.deleted_at,'')='' AND NOT {HAS_LIVE_CHUNK}"
        ).fetchone()[0],
        "drift_total": conn.execute(
            f"SELECT COUNT(*) FROM distilled_points dp WHERE dp.rag_indexed=1 "
            f"AND COALESCE(dp.deleted_at,'')='' AND NOT {HAS_LIVE_CHUNK}"
        ).fetchone()[0],
        "candidates_in_scope": len(candidates),
        "candidates_actionable": sum(1 for c in candidates if c.bucket in ("llm_backfill", "drift_reindex")),
    }

    if not apply:
        return summary

    # ---- apply mode -------------------------------------------------------
    actionable = [c for c in candidates if c.bucket in ("llm_backfill", "drift_reindex")]
    for c in actionable:
        new_id = apply_one(conn, c)
        if new_id is None:
            summary.skipped_count += 1
        else:
            summary.applied_count += 1
            summary.inverse_ops.append(rollback_for_candidate(c))

    # Flag resets for drift with invalid content
    flag_reset = [c for c in candidates if c.bucket == "drift_flag_reset"]
    for c in flag_reset:
        if apply_flag_reset(conn, c):
            summary.flag_reset_count += 1

    conn.commit()
    return summary


# ---------------------------------------------------------------------------
# Manifest serialisation
# ---------------------------------------------------------------------------


def write_manifest(summary: D2Summary, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema_version": 1,
        "db_path": summary.db_path,
        "mode": summary.mode,
        "generated_at": summary.generated_at,
        "applied_count": summary.applied_count,
        "skipped_count": summary.skipped_count,
        "flag_reset_count": summary.flag_reset_count,
        "totals": summary.totals,
        "bucket_counts": summary.bucket_counts,
        "exclusion_counts": summary.exclusion_counts,
        "candidates": [asdict(c) for c in summary.candidates],
        "inverse_ops": summary.inverse_ops,
    }
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


# ---------------------------------------------------------------------------
# Post-apply invariant verification
# ---------------------------------------------------------------------------


def verify_invariants(conn: sqlite3.Connection) -> dict[str, object]:
    """Run post-apply invariant checks. Returns a dict of check results."""
    checks: dict[str, object] = {}

    # 1. llm_backfill reconciled: no live llm_backfill point without a live chunk
    #    (unless content was invalid, which we don't reset flag for in llm_backfill)
    checks["llm_backfill_no_chunk"] = conn.execute(
        f"SELECT COUNT(*) FROM distilled_points dp "
        f"WHERE dp.migration_batch_id='llm_backfill' "
        f"AND COALESCE(dp.deleted_at,'')='' "
        f"AND NOT {HAS_LIVE_CHUNK}"
    ).fetchone()[0]

    # 2. drift = 0: no rag_indexed=1 without live chunk
    checks["drift_count"] = conn.execute(
        f"SELECT COUNT(*) FROM distilled_points dp "
        f"WHERE dp.rag_indexed=1 "
        f"AND COALESCE(dp.deleted_at,'')='' "
        f"AND NOT {HAS_LIVE_CHUNK}"
    ).fetchone()[0]

    # 3. rag_indexed matches reality: every rag_indexed=1 has a live chunk
    checks["rag_indexed_mismatch"] = conn.execute(
        f"SELECT COUNT(*) FROM distilled_points dp "
        f"WHERE dp.rag_indexed=1 "
        f"AND COALESCE(dp.deleted_at,'')='' "
        f"AND NOT {HAS_LIVE_CHUNK}"
    ).fetchone()[0]

    # 4. No duplicate live chunks per point
    dup_chunks = conn.execute(
        """
        SELECT point_id, COUNT(*) as n FROM rag_chunks
        WHERE COALESCE(deleted_at,'')=''
        GROUP BY point_id HAVING n > 1
        """
    ).fetchall()
    checks["duplicate_live_chunks"] = len(dup_chunks)
    checks["duplicate_live_chunk_details"] = [
        {"point_id": r[0], "count": r[1]} for r in dup_chunks
    ]

    # 5. FTS mirror count == live chunk count (for D2-created chunks only)
    # Pre-existing FTS drift (377 chunks without FTS rows) is outside D2 scope.
    d2_chunks_with_fts = conn.execute(
        """
        SELECT COUNT(*) FROM rag_chunks r
        WHERE COALESCE(r.deleted_at,'')=''
          AND r.point_id IN (SELECT id FROM distilled_points WHERE migration_batch_id='llm_backfill')
          AND EXISTS (SELECT 1 FROM rag_chunks_fts f WHERE f.rowid = r.id)
        """
    ).fetchone()[0]
    d2_chunks_total = conn.execute(
        """
        SELECT COUNT(*) FROM rag_chunks r
        WHERE COALESCE(r.deleted_at,'')=''
          AND r.point_id IN (SELECT id FROM distilled_points WHERE migration_batch_id='llm_backfill')
        """
    ).fetchone()[0]
    checks["d2_chunks_fts_count"] = d2_chunks_with_fts
    checks["d2_chunks_total"] = d2_chunks_total
    checks["d2_fts_match"] = d2_chunks_with_fts == d2_chunks_total

    # Also check drift-reindexed chunks have FTS
    drift_chunks_with_fts = conn.execute(
        """
        SELECT COUNT(*) FROM rag_chunks r
        WHERE COALESCE(r.deleted_at,'')=''
          AND r.point_id IN (
              SELECT dp.id FROM distilled_points dp
              WHERE dp.rag_indexed=1
                AND COALESCE(dp.deleted_at,'')=''
                AND EXISTS (SELECT 1 FROM rag_chunks rc WHERE rc.point_id=dp.id AND COALESCE(rc.deleted_at,'')='')
                AND dp.migration_batch_id != 'llm_backfill'
          )
          AND EXISTS (SELECT 1 FROM rag_chunks_fts f WHERE f.rowid = r.id)
        """
    ).fetchone()[0]
    drift_chunks_total = conn.execute(
        """
        SELECT COUNT(*) FROM rag_chunks r
        WHERE COALESCE(r.deleted_at,'')=''
          AND r.point_id IN (
              SELECT dp.id FROM distilled_points dp
              WHERE dp.rag_indexed=1
                AND COALESCE(dp.deleted_at,'')=''
                AND EXISTS (SELECT 1 FROM rag_chunks rc WHERE rc.point_id=dp.id AND COALESCE(rc.deleted_at,'')='')
                AND dp.migration_batch_id != 'llm_backfill'
          )
        """
    ).fetchone()[0]
    checks["drift_chunks_fts_count"] = drift_chunks_with_fts
    checks["drift_chunks_total"] = drift_chunks_total
    checks["drift_fts_match"] = drift_chunks_with_fts == drift_chunks_total

    # Global FTS state (informational, not a D2 invariant)
    checks["fts_count_global"] = conn.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
    checks["live_chunk_count_global"] = conn.execute(
        "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
    ).fetchone()[0]
    checks["fts_match_global"] = checks["fts_count_global"] == checks["live_chunk_count_global"]

    # 6. llm_backfill vector_eligible=1 for all indexed
    checks["llm_backfill_vector_eligible"] = conn.execute(
        "SELECT COUNT(*) FROM distilled_points dp "
        "WHERE dp.migration_batch_id='llm_backfill' "
        "AND COALESCE(dp.deleted_at,'')='' "
        "AND dp.rag_indexed=1 AND dp.vector_eligible=0"
    ).fetchone()[0]

    return checks


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=((__doc__ or "").splitlines() or [""])[0])
    ap.add_argument("--db", default=str(DEFAULT_DB),
                    help=f"librarian.db path (default: {DEFAULT_DB})")
    ap.add_argument("--dry-run", action="store_true",
                    help="dry-run mode (default: read-only, no write)")
    ap.add_argument("--apply", action="store_true",
                    help="actually write chunks (default: dry-run, no write)")
    ap.add_argument("--manifest", default=None,
                    help="Override manifest output path")
    ap.add_argument("--verify-only", action="store_true",
                    help="Run post-apply invariant verification only (read-only)")
    return ap.parse_args()


def open_db(db_path: str, readonly: bool) -> sqlite3.Connection:
    if readonly:
        uri = "file:" + db_path.replace("\\", "/") + "?mode=ro"
        return sqlite3.connect(uri, uri=True)
    return sqlite3.connect(db_path)


def main() -> int:
    args = parse_args()
    if args.apply and args.dry_run:
        print("ERROR: --apply and --dry-run are mutually exclusive")
        return 1
    if args.apply:
        readonly = False
    else:
        readonly = True

    conn = open_db(args.db, readonly=readonly)
    try:
        if args.verify_only:
            checks = verify_invariants(conn)
            print(json.dumps(checks, indent=2, ensure_ascii=False))
            return 0

        manifest_path = (
            Path(args.manifest) if args.manifest
            else (DEFAULT_APPLY_MANIFEST if args.apply else DEFAULT_DRYRUN_MANIFEST)
        )
        summary = run(conn, str(args.db), apply=args.apply)
        write_manifest(summary, manifest_path)

        print(f"[clm_d2_reindex_backfill] mode={summary.mode}")
        print(f"  db={summary.db_path}")
        print(f"  manifest={manifest_path}")
        print(f"  llm_backfill_total={summary.totals.get('llm_backfill_total', 0)}")
        print(f"  llm_backfill_no_chunk={summary.totals.get('llm_backfill_no_chunk', 0)}")
        print(f"  drift_total={summary.totals.get('drift_total', 0)}")
        print(f"  candidates_in_scope={summary.totals.get('candidates_in_scope', 0)}")
        print(f"  candidates_actionable={summary.totals.get('candidates_actionable', 0)}")
        for bucket, n in sorted(summary.bucket_counts.items()):
            print(f"  bucket[{bucket}]={n}")
        if summary.mode == "apply":
            print(f"  applied={summary.applied_count}")
            print(f"  skipped={summary.skipped_count}")
            print(f"  flag_reset={summary.flag_reset_count}")

            # Post-apply invariant verification
            print("\n=== POST-APPLY INVARIANT CHECKS ===")
            checks = verify_invariants(conn)
            for k, v in checks.items():
                if k != "duplicate_live_chunk_details":
                    print(f"  {k}: {v}")
            if checks.get("duplicate_live_chunk_details"):
                print(f"  duplicate_live_chunk_details: {checks['duplicate_live_chunk_details']}")

            # Verdict (D2-scoped invariants only; pre-existing FTS drift is informational)
            all_ok = (
                checks["llm_backfill_no_chunk"] == 0
                and checks["drift_count"] == 0
                and checks["rag_indexed_mismatch"] == 0
                and checks["duplicate_live_chunks"] == 0
                and checks["d2_fts_match"]
                and checks["drift_fts_match"]
                and checks["llm_backfill_vector_eligible"] == 0
            )
            print(f"\n  INVARIANTS: {'PASS' if all_ok else 'FAIL'}")
            if not all_ok:
                return 1
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
