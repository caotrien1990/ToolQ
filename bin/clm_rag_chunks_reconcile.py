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
touching the database. ``--apply`` performs the insert + FTS mirror + flag
update inside a per-chunk SAVEPOINT (same shape as
``clm_librarian_distill.index_chunk``) and writes an inverse manifest that can
be replayed by hand to roll back.

The script is idempotent: a chunk is only inserted if the live-projection has
NO row for the point. Re-running ``--apply`` on a converged DB reports
``applied=0, skipped=0``.

Manifest
--------
Written to ``--manifest`` (default ``D:/BR/ToolQ_distill/reconcile_dryrun_manifest.json``
in dry-run, ``.../reconcile_apply_manifest.json`` with ``--apply``). Includes
every candidate row with id, reason, source dp/rt identifiers, expected chunk
count (always 1 in dry-run because we add one chunk per point), bucket
assignments and any per-row exclusion. For ``--apply`` the manifest also
contains the inverse operation (``DELETE FROM rag_chunks WHERE id=?`` +
``DELETE FROM rag_chunks_fts WHERE rowid=?``) for rollback.

Usage
-----
    python bin/clm_rag_chunks_reconcile.py                  # dry-run, no DB write
    python bin/clm_rag_chunks_reconcile.py --db PATH        # point at fixture
    python bin/clm_rag_chunks_reconcile.py --apply          # write (DO NOT use in
                                                            # production without
                                                            # Anh's approval)

Tested by ``bin/clm_rag_chunks_reconcile_test.py``.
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
# indistinguishable from freshly distilled ones. build_chunk_text internally
# calls validate_text_integrity and returns a string ready to write into
# rag_chunks + rag_chunks_fts.
from clm_librarian_distill import (
    Point,
    RawTurn,
    build_chunk_text,
    utc_now,
)
from clm_lib.schema import point_is_indexable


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
DEFAULT_DRYRUN_MANIFEST = Path("D:/BR/ToolQ_distill/reconcile_dryrun_manifest.json")
DEFAULT_APPLY_MANIFEST = Path("D:/BR/ToolQ_distill/reconcile_apply_manifest.json")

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

    writer: str
    session_id: str
    project: str
    source_path: str
    source_line_start: int
    source_line_end: int
    assistant_timestamp: str
    user_prompt: str      # truncated to 400 chars by SQL COALESCE/SUBSTR? no - full; we compact in chunk_text
    assistant_response: str  # unused; here for parity with RawTurn shape

    subject: str
    subtopic: str
    point_text: str
    evidence_snippet: str
    tags: list[str]
    token_estimate: int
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
    totals: dict[str, int] = field(default_factory=dict)
    bucket_counts: dict[str, int] = field(default_factory=dict)
    exclusion_counts: dict[str, int] = field(default_factory=dict)
    applied_count: int = 0
    skipped_count: int = 0
    candidates: list[Candidate] = field(default_factory=list)
    inverse_ops: list[dict] = field(default_factory=list)  # apply only


# ---------------------------------------------------------------------------
# Candidate discovery (read-only)
# ---------------------------------------------------------------------------


_CANDIDATE_SQL = """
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
ORDER BY dp.id ASC
""".strip()


def discover_candidates(conn: sqlite3.Connection) -> list[Candidate]:
    """Return every live dp+rt pair with NO live rag_chunk, classified.

    This deliberately does NOT filter on ``rag_indexed``: part of the drift we
    are reconciling is exactly ``rag_indexed=1`` with no live chunk. The bucket
    is decided per row.
    """
    has_live_chunk_sql = HAS_LIVE_CHUNK
    sql = _CANDIDATE_SQL.replace("{has_live}", has_live_chunk_sql)
    out: list[Candidate] = []
    for row in conn.execute(sql):
        (dp_id, raw_turn_id, writer, session_id, project, source_path,
         source_line_start, source_line_end, assistant_timestamp,
         user_prompt, assistant_response,
         subject, subtopic, point_text, evidence_snippet, tags_json_raw,
         verify_status, qwen_verify_status, rag_indexed,
         live_chunk_count, tombstoned_chunk_count, any_chunk_count) = row

        # ---- bucket + exclusion ------------------------------------------
        # P6: one index rule (clm_lib.schema.point_is_indexable). Non-servable
        # points and the suspect hold are excluded; pending/metadata_reviewed are
        # physical-backfill targets, otherwise lifecycle bucket B never converges.
        exclusion: str | None = None
        if not point_is_indexable(verify_status, qwen_verify_status):
            bucket = "excluded"
            exclusion = f"verify_status={verify_status!r} qwen_verify_status={qwen_verify_status!r}"
            reason = "not indexable (clm_lib.schema.point_is_indexable)"
        elif tombstoned_chunk_count > 0:
            bucket = "recoverable"
            reason = "had live chunk before; was soft-deleted (dedup/purge); re-index to restore"
        elif any_chunk_count == 0:
            bucket = "legit_never_indexed"
            reason = "point was distilled but index_chunk never ran / never committed"
        else:
            # Defensive: any_chunk_count > 0 but tombstoned == 0 and live == 0
            # should be impossible; classify conservatively so we never silently
            # skip something.
            bucket = "excluded"
            exclusion = f"chunk_state_unknown(any={any_chunk_count},tomb={tombstoned_chunk_count})"
            reason = "defensive: unclear chunk history"

        try:
            tags = json.loads(tags_json_raw or "[]")
            if not isinstance(tags, list):
                tags = []
        except (ValueError, TypeError):
            tags = []
        token_estimate = max(1, len(point_text or "") // 4)

        out.append(Candidate(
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
            live_chunk_count=int(live_chunk_count or 0),
            tombstoned_chunk_count=int(tombstoned_chunk_count or 0),
            any_chunk_count=int(any_chunk_count or 0),
        ))
    return out


# ---------------------------------------------------------------------------
# Apply path — mirrors clm_librarian_distill.index_chunk exactly
# ---------------------------------------------------------------------------


def _point_for_chunk(c: Candidate) -> Point:
    return Point(
        subject=c.subject,
        subtopic=c.subtopic,
        point=c.point_text,
        confidence=0.5,
        evidence_snippet=c.evidence_snippet,
        tags=c.tags,
        token_estimate=c.token_estimate,
    )


def _raw_turn_for_chunk(c: Candidate) -> RawTurn:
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


def apply_one(conn: sqlite3.Connection, c: Candidate) -> int | None:
    """Insert one chunk + FTS mirror + flip rag_indexed.

    Returns the new rag_chunks.id on success, ``None`` if the row was skipped
    because a concurrent process already inserted a live chunk. Raises on
    integrity failure (caller decides whether to abort the run).
    """
    # Idempotency guard INSIDE the transaction so a concurrent writer cannot
    # race past the SELECT-then-INSERT.
    conn.execute("SAVEPOINT reconcile_one")
    try:
        live = conn.execute(
            "SELECT id FROM rag_chunks WHERE point_id=? AND COALESCE(deleted_at,'')=''",
            (c.dp_id,),
        ).fetchone()
        if live:
            conn.execute("RELEASE reconcile_one")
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


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def run(conn: sqlite3.Connection, db_path: str, *, apply: bool) -> ReconcileSummary:
    candidates = discover_candidates(conn)

    summary = ReconcileSummary(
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
        "candidates_in_scope": len(candidates),
        "candidates_actionable": sum(1 for c in candidates if c.bucket != "excluded"),
    }

    if not apply:
        return summary

    # ---- apply mode -------------------------------------------------------
    actionable = [c for c in candidates if c.bucket in ("recoverable", "legit_never_indexed")]
    for c in actionable:
        try:
            new_id = apply_one(conn, c)
        except Exception as exc:
            # A single corrupt point (e.g. chunk_text integrity / mojibake) must
            # not abort the whole reconcile: its SAVEPOINT already rolled back, so
            # skip it and keep indexing the clean candidates. Record the reason.
            summary.skipped_count += 1
            c.exclusion = f"apply_error:{type(exc).__name__}:{str(exc)[:120]}"
            continue
        if new_id is None:
            summary.skipped_count += 1
        else:
            summary.applied_count += 1
            summary.inverse_ops.append(rollback_for_candidate(c))
    conn.commit()
    return summary


# ---------------------------------------------------------------------------
# Manifest serialisation
# ---------------------------------------------------------------------------


def write_manifest(summary: ReconcileSummary, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema_version": 1,
        "db_path": summary.db_path,
        "mode": summary.mode,
        "generated_at": summary.generated_at,
        "applied_count": summary.applied_count,
        "skipped_count": summary.skipped_count,
        "totals": summary.totals,
        "bucket_counts": summary.bucket_counts,
        "exclusion_counts": summary.exclusion_counts,
        "candidates": [asdict(c) for c in summary.candidates],
        "inverse_ops": summary.inverse_ops,
    }
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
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
    return ap.parse_args()


def open_db(db_path: str, readonly: bool) -> sqlite3.Connection:
    if readonly:
        # URI form: do not create, do not allow write — guarantees dry-run
        # cannot mutate even on a coding slip (this is the production-safe path).
        uri = "file:" + db_path.replace("\\", "/") + "?mode=ro"
        return sqlite3.connect(uri, uri=True)
    return sqlite3.connect(db_path)


def main() -> int:
    args = parse_args()
    if args.apply and args.readonly_uri:
        # Override: --apply requires write access.
        args.readonly_uri = False

    conn = open_db(args.db, readonly=args.readonly_uri)
    try:
        # Manifest dir depends on mode unless caller overrode it explicitly.
        manifest_path = (
            Path(args.manifest) if args.manifest
            else (DEFAULT_APPLY_MANIFEST if args.apply else DEFAULT_DRYRUN_MANIFEST)
        )
        summary = run(conn, str(args.db), apply=args.apply)
        write_manifest(summary, manifest_path)

        print(f"[clm_rag_chunks_reconcile] mode={summary.mode}")
        print(f"  db={summary.db_path}")
        print(f"  manifest={manifest_path}")
        print(f"  candidates_in_scope={summary.totals.get('candidates_in_scope', 0)}")
        print(f"  candidates_actionable={summary.totals.get('candidates_actionable', 0)}")
        for bucket, n in sorted(summary.bucket_counts.items()):
            print(f"  bucket[{bucket}]={n}")
        if summary.mode == "apply":
            print(f"  applied={summary.applied_count}")
            print(f"  skipped={summary.skipped_count}")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
