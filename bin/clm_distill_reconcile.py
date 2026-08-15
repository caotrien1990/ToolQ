"""Distill lifecycle reconciliation for librarian.db (FixQ-2617 / ISSUE-03).

Four state classes disagreed with reality:

  A  raw_turns.status='distilled' with no live distilled_point
     -> the raw was marked done before (or despite) its point commit, so the
        retry selector skips it forever and that memory is silently lost.
  B  distilled_point with no live rag_chunk
     -> the point exists but is unreachable through RAG retrieval.
  C  point.rag_indexed=0 while a live chunk exists
     -> the flag under-reports coverage; the chunk is real.
  D  point.rag_indexed=1 while no live chunk exists
     -> the flag over-reports coverage and lies to every coverage metric.

Repair policy is deliberately asymmetric, because only C and D are *flag* bugs
that can be fixed from data already present:

  A -> reset raw status to 'captured' so the normal distill retry picks it up.
       No content is invented; the raw is simply eligible again.
  B -> report only. A missing chunk needs re-distillation, which is a pipeline
       run, not a state edit.
  C -> set rag_indexed=1 (a live chunk demonstrably exists).
  D -> set rag_indexed=0 (no chunk exists, so the claim is false).

Usage:
    python clm_distill_reconcile.py --db <path>                       # dry-run
    python clm_distill_reconcile.py --db <path> --apply --backup <p>
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from pathlib import Path

Q_A = ("SELECT COUNT(*) FROM raw_turns r WHERE r.status='distilled' "
       "AND r.deleted_at IS NULL AND NOT EXISTS ("
       "SELECT 1 FROM distilled_points p WHERE p.raw_turn_id=r.id "
       "AND p.deleted_at IS NULL)")
Q_B = ("SELECT COUNT(*) FROM distilled_points p WHERE p.deleted_at IS NULL "
       "AND NOT EXISTS (SELECT 1 FROM rag_chunks g WHERE g.point_id=p.id "
       "AND g.deleted_at IS NULL)")
Q_C = ("SELECT COUNT(*) FROM distilled_points p WHERE p.deleted_at IS NULL "
       "AND p.rag_indexed=0 AND EXISTS (SELECT 1 FROM rag_chunks g "
       "WHERE g.point_id=p.id AND g.deleted_at IS NULL)")
Q_D = ("SELECT COUNT(*) FROM distilled_points p WHERE p.deleted_at IS NULL "
       "AND p.rag_indexed=1 AND NOT EXISTS (SELECT 1 FROM rag_chunks g "
       "WHERE g.point_id=p.id AND g.deleted_at IS NULL)")

FIX_A = ("UPDATE raw_turns SET status='captured' WHERE status='distilled' "
         "AND deleted_at IS NULL AND NOT EXISTS ("
         "SELECT 1 FROM distilled_points p WHERE p.raw_turn_id=raw_turns.id "
         "AND p.deleted_at IS NULL)")
FIX_C = ("UPDATE distilled_points SET rag_indexed=1 WHERE deleted_at IS NULL "
         "AND rag_indexed=0 AND EXISTS (SELECT 1 FROM rag_chunks g "
         "WHERE g.point_id=distilled_points.id AND g.deleted_at IS NULL)")
FIX_D = ("UPDATE distilled_points SET rag_indexed=0 WHERE deleted_at IS NULL "
         "AND rag_indexed=1 AND NOT EXISTS (SELECT 1 FROM rag_chunks g "
         "WHERE g.point_id=distilled_points.id AND g.deleted_at IS NULL)")


def measure(conn: sqlite3.Connection) -> dict[str, int]:
    return {
        "A_distilled_raw_without_point": conn.execute(Q_A).fetchone()[0],
        "B_point_without_chunk": conn.execute(Q_B).fetchone()[0],
        "C_chunk_present_flag_zero": conn.execute(Q_C).fetchone()[0],
        "D_flag_one_chunk_absent": conn.execute(Q_D).fetchone()[0],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", required=True)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--backup", help="existing backup path; required with --apply")
    args = ap.parse_args(argv)

    db = Path(args.db)
    if not db.exists():
        print(f"ERROR: db not found: {db}", file=sys.stderr)
        return 2
    if args.apply:
        if not args.backup:
            print("ERROR: --apply requires --backup", file=sys.stderr)
            return 2
        if not Path(args.backup).exists():
            print(f"ERROR: backup not found: {args.backup}", file=sys.stderr)
            return 2

    t0 = time.time()
    conn = sqlite3.connect(f"file:{db}?mode={'rw' if args.apply else 'ro'}",
                           uri=True, timeout=300)
    conn.execute("PRAGMA busy_timeout=60000")
    if not args.apply:
        conn.execute("PRAGMA query_only=ON")

    report = {"db": str(db), "mode": "apply" if args.apply else "dry_run",
              "before": measure(conn), "updated": {}, "after": None}

    if args.apply:
        try:
            conn.execute("BEGIN IMMEDIATE")
            report["updated"]["A_raw_reset_to_captured"] = conn.execute(FIX_A).rowcount
            report["updated"]["C_flag_set_to_1"] = conn.execute(FIX_C).rowcount
            report["updated"]["D_flag_set_to_0"] = conn.execute(FIX_D).rowcount
            conn.execute("COMMIT")
        except Exception as exc:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            report["error"] = f"{type(exc).__name__}: {exc}"
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 5

    report["after"] = measure(conn)
    # B is reported, never auto-fixed: re-distillation is a pipeline run.
    report["residual_requires_redistill"] = report["after"]["B_point_without_chunk"]
    report["repairable_classes_clean"] = all(
        report["after"][k] == 0
        for k in ("A_distilled_raw_without_point",
                  "C_chunk_present_flag_zero", "D_flag_one_chunk_absent"))
    report["elapsed_sec"] = round(time.time() - t0, 1)
    conn.close()
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
