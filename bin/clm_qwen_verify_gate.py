#!/usr/bin/env python3
"""CP09: deterministic Qwen-score -> qwen_verify_status gate.

Reads scores from qwen_semantic_scores (dedup: latest per point), applies
provenance guard (only NULL/legacy_heuristic/qwen_auto rows), maps each to a
deterministic (qwen_verify_status, vector_eligible) pair via classify(), and
writes the result into distilled_points.  Idempotent: running twice produces
identical state.

Default mode is dry-run (read-only, prints what *would* change).  Pass
--apply --yes to actually UPDATE the DB.  Always run against a BACKUP COPY.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Threshold constants
PROMOTE_THRESHOLD: float = 0.70
STRONG_THRESHOLD: float = 0.75
REVIEW_FLOOR: float = 0.40

VERIFY_SOURCE: str = "qwen_auto"

V_SEMANTIC_VERIFIED = "semantic_verified"
V_NEEDS_REVIEW = "needs_review"
V_QUARANTINE = "quarantine"

# Helpers


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def connect(path: str | Path, readonly: bool = False) -> sqlite3.Connection:
    p = Path(path).resolve()
    if readonly:
        con = sqlite3.connect(p.as_uri() + "?mode=ro", uri=True)
    else:
        con = sqlite3.connect(p)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    return con


def table_exists(con: sqlite3.Connection, table: str) -> bool:
    return bool(
        con.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (table,),
        ).fetchone()
    )


# Mapping logic


def classify(score: float | None, promote_threshold: float,
             strong_threshold: float, review_floor: float) -> dict[str, Any]:
    """Return a deterministic verdict dict for a single score."""
    if score is None:
        return {"qwen_verify_status": None, "vector_eligible": 0,
                "boundary": 0, "boundary_reason": None}

    if score >= strong_threshold:
        return {"qwen_verify_status": V_SEMANTIC_VERIFIED, "vector_eligible": 1,
                "boundary": 0, "boundary_reason": None}

    if promote_threshold <= score < strong_threshold:
        return {"qwen_verify_status": V_SEMANTIC_VERIFIED, "vector_eligible": 1,
                "boundary": 1,
                "boundary_reason": f"boundary_{promote_threshold}_{strong_threshold}"}

    if review_floor <= score < promote_threshold:
        return {"qwen_verify_status": V_NEEDS_REVIEW, "vector_eligible": 0,
                "boundary": 0, "boundary_reason": None}

    return {"qwen_verify_status": V_QUARANTINE, "vector_eligible": 0,
            "boundary": 0, "boundary_reason": None}


# Core gate logic


def collect_scored_rows(con: sqlite3.Connection,
                        batch: str | None) -> list[dict[str, Any]]:
    """Collect latest score per point, filtered by provenance guard."""
    sql = """
        SELECT
            qs.distilled_point_id  AS point_id,
            qs.score               AS score,
            dp.qwen_verify_status  AS cur_status,
            dp.vector_eligible     AS cur_ve,
            dp.verify_source       AS cur_source,
            dp.migration_batch_id  AS cur_batch
        FROM qwen_semantic_scores qs
        JOIN distilled_points dp  ON dp.id = qs.distilled_point_id
        WHERE qs.score IS NOT NULL
          AND (dp.verify_source IS NULL
               OR dp.verify_source IN ('legacy_heuristic', 'qwen_auto'))
          AND qs.id = (
              SELECT qs2.id FROM qwen_semantic_scores qs2
              WHERE qs2.distilled_point_id = qs.distilled_point_id
              ORDER BY qs2.scored_at DESC, qs2.id DESC
              LIMIT 1
          )
    """
    params: list[Any] = []
    if batch and batch != "all":
        sql += " AND dp.migration_batch_id = ?"
        params.append(batch)
    sql += " ORDER BY qs.distilled_point_id"
    return [dict(r) for r in con.execute(sql, params)]


def count_skipped_by_provenance(con: sqlite3.Connection,
                                batch: str | None) -> int:
    """Count rows skipped due to provenance guard (protected verify_source)."""
    sql = """
        SELECT COUNT(*) AS n
        FROM qwen_semantic_scores qs
        JOIN distilled_points dp ON dp.id = qs.distilled_point_id
        WHERE qs.score IS NOT NULL
          AND dp.verify_source IN ('agent_feedback_promote', 'agent_quarantine',
                                   'human_override', 'qsleep_repair')
          AND qs.id = (
              SELECT qs2.id FROM qwen_semantic_scores qs2
              WHERE qs2.distilled_point_id = qs.distilled_point_id
              ORDER BY qs2.scored_at DESC, qs2.id DESC
              LIMIT 1
          )
    """
    params: list[Any] = []
    if batch and batch != "all":
        sql += " AND dp.migration_batch_id = ?"
        params.append(batch)
    row = con.execute(sql, params).fetchone()
    return row["n"] if row else 0


def plan_gate(con: sqlite3.Connection,
              promote_threshold: float,
              strong_threshold: float,
              review_floor: float,
              batch: str | None) -> list[dict[str, Any]]:
    rows = collect_scored_rows(con, batch)
    mutations: list[dict[str, Any]] = []
    for r in rows:
        verdict = classify(r["score"], promote_threshold, strong_threshold, review_floor)
        new_status = verdict["qwen_verify_status"]
        new_ve = verdict["vector_eligible"]

        # Idempotent: skip when current state already matches desired
        if (r["cur_status"] == new_status and r["cur_ve"] == new_ve
                and r.get("cur_source") == VERIFY_SOURCE):
            continue

        mutations.append({
            "point_id": r["point_id"],
            "score": r["score"],
            "old_status": r["cur_status"],
            "new_status": new_status,
            "old_ve": r["cur_ve"],
            "new_ve": new_ve,
            "boundary": verdict["boundary"],
            "boundary_reason": verdict["boundary_reason"],
        })
    return mutations


def apply_gate(con: sqlite3.Connection,
               mutations: list[dict[str, Any]],
               dry_run: bool = True,
               log_transitions: bool = False) -> dict[str, Any]:
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:23] + "Z"

    counts: dict[str, int] = {
        V_SEMANTIC_VERIFIED: 0, V_NEEDS_REVIEW: 0, V_QUARANTINE: 0,
        "boundary": 0, "vector_eligible_1": 0,
    }

    if dry_run:
        for m in mutations:
            counts[m["new_status"]] += 1
            if m["boundary"]:
                counts["boundary"] += 1
            if m["new_ve"] == 1:
                counts["vector_eligible_1"] += 1
        return {"mode": "dry_run", "total_mutations": len(mutations), "counts": counts}

    con.execute("BEGIN")
    try:
        for m in mutations:
            con.execute(
                """UPDATE distilled_points
                   SET qwen_verify_status=?,
                       vector_eligible=?,
                       verify_source=?,
                       qwen_scored_at=?
                   WHERE id=?""",
                (m["new_status"], m["new_ve"], VERIFY_SOURCE, now_iso, m["point_id"]),
            )
            counts[m["new_status"]] += 1
            if m["boundary"]:
                counts["boundary"] += 1
            if m["new_ve"] == 1:
                counts["vector_eligible_1"] += 1

            if log_transitions and m["new_status"] != m["old_status"]:
                reason = m.get("boundary_reason") or f"qwen_score={m['score']}"
                con.execute(
                    """INSERT INTO status_transition_log
                       (entity_table, entity_id, status_column,
                        from_status, to_status, source, reason, created_at)
                       VALUES (?,?,?,?,?,?,?,?)""",
                    ("distilled_points", m["point_id"], "qwen_verify_status",
                     m["old_status"], m["new_status"], VERIFY_SOURCE,
                     reason, now_iso),
                )
        con.commit()
    except Exception:
        con.rollback()
        raise

    return {"mode": "apply", "total_mutations": len(mutations), "counts": counts}


# CLI entry point


def run(args: argparse.Namespace) -> dict[str, Any]:
    db = Path(args.db)
    if not db.exists():
        raise FileNotFoundError(str(db))

    promote_threshold = args.promote_threshold

    # Validate promote-threshold range
    if not (REVIEW_FLOOR <= promote_threshold <= STRONG_THRESHOLD):
        raise ValueError(
            f"--promote-threshold ({promote_threshold}) must be "
            f"between REVIEW_FLOOR ({REVIEW_FLOOR}) and "
            f"STRONG_THRESHOLD ({STRONG_THRESHOLD})"
        )

    # --apply requires --yes safety guard
    if args.apply and not args.yes:
        raise RuntimeError(
            "--apply requires --yes flag. "
            "Use --dry-run (default) for safe read-only mode."
        )

    with connect(db, readonly=not args.apply) as con:
        scored = collect_scored_rows(con, args.batch)
        mutations = plan_gate(con, promote_threshold, STRONG_THRESHOLD,
                              REVIEW_FLOOR, args.batch)
        has_stl = table_exists(con, "status_transition_log")
        skipped_pv = count_skipped_by_provenance(con, args.batch)
        result = apply_gate(con, mutations, dry_run=not args.apply,
                            log_transitions=has_stl)

    result["db"] = str(db)
    result["batch"] = args.batch or "all"
    result["scored_rows_found"] = len(scored)
    result["skipped_by_provenance"] = skipped_pv
    result["status_transition_log_available"] = has_stl
    result["ok"] = True
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="CP09: deterministic Qwen-score gating for distilled_points")
    parser.add_argument("--db", default=None,
                        help="Path to librarian.db (default: ../librarian.db)")
    parser.add_argument("--apply", action="store_true",
                        help="Actually write changes to the DB")
    parser.add_argument("--yes", action="store_true",
                        help="Confirm --apply (safety guard)")
    parser.add_argument("--batch", default=None,
                        help="migration_batch_id filter (default: all)")
    parser.add_argument("--promote-threshold", type=float, default=PROMOTE_THRESHOLD,
                        help=f"Promote threshold (default: {PROMOTE_THRESHOLD})")
    args = parser.parse_args(argv)

    if args.db is None:
        args.db = str(Path(__file__).resolve().parents[1] / 'librarian.db')

    try:
        result = run(args)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc),
                         "error_type": type(exc).__name__}, indent=2), flush=True)
        return 1

    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
