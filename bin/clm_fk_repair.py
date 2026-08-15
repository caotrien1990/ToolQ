"""Foreign-key integrity repair for librarian.db (FixQ-2616 / ISSUE-02).

`PRAGMA foreign_key_check` reported 1,331 rows whose parent no longer exists.
Every affected table holds *derived* metadata — semantic scores, tags and vector
copies — so a row whose parent point/raw/chunk was hard-deleted describes memory
that is gone. Such rows cannot be repaired by relinking (there is nothing to
relink to) and they actively corrupt scoring, tagging and vector joins, so the
policy is delete-orphan per relation.

Safety model:
  * default is --dry-run: it only reports, never writes;
  * --apply requires an explicit --backup path that must already exist;
  * every delete runs inside one transaction and is verified by re-running
    foreign_key_check before commit;
  * the run is idempotent — a second --apply deletes zero rows.

Usage:
    python clm_fk_repair.py --db <path>                       # dry-run report
    python clm_fk_repair.py --db <path> --apply --backup <p>  # repair
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from collections import Counter
from pathlib import Path

# Relation -> policy. "delete_orphan" removes the child row whose parent is gone.
# Nothing here relinks: a missing parent means the described memory is gone.
POLICY: dict[tuple[str, str], str] = {
    ("qwen_semantic_scores", "distilled_points"): "delete_orphan",
    ("memory_tags", "distilled_points"): "delete_orphan",
    ("memory_tags", "raw_turns"): "delete_orphan",
    ("vector_chunks_v2", "distilled_points"): "delete_orphan",
    ("vector_chunks_v2", "rag_chunks"): "delete_orphan",
}


def scan(conn: sqlite3.Connection) -> list[tuple]:
    """Return raw foreign_key_check rows: (table, rowid, parent, fkid)."""
    return conn.execute("PRAGMA foreign_key_check").fetchall()


def summarize(rows: list[tuple]) -> dict[str, int]:
    counts = Counter((r[0], r[2]) for r in rows)
    return {f"{child} -> {parent}": n for (child, parent), n in counts.most_common()}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", required=True)
    ap.add_argument("--apply", action="store_true",
                    help="perform deletes (default is dry-run)")
    ap.add_argument("--backup",
                    help="path to an existing backup; required with --apply")
    ap.add_argument("--json", action="store_true", help="machine-readable output")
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
    mode = "rw" if args.apply else "ro"
    conn = sqlite3.connect(f"file:{db}?mode={mode}", uri=True, timeout=300)
    # The capture/distill writers hold WAL locks; without an explicit busy
    # timeout BEGIN IMMEDIATE would fail fast against a live system instead of
    # waiting its turn.
    conn.execute("PRAGMA busy_timeout=60000")
    if not args.apply:
        conn.execute("PRAGMA query_only=ON")

    before = scan(conn)
    report = {
        "db": str(db),
        "mode": "apply" if args.apply else "dry_run",
        "violations_before": len(before),
        "by_relation_before": summarize(before),
        "unknown_relations": [],
        "deleted": {},
        "violations_after": None,
        "idempotent": None,
    }

    # Refuse to touch anything this script has no explicit policy for.
    for child, _rowid, parent, _fkid in before:
        if (child, parent) not in POLICY and f"{child} -> {parent}" not in report["unknown_relations"]:
            report["unknown_relations"].append(f"{child} -> {parent}")
    if report["unknown_relations"]:
        report["error"] = "unknown relation without policy; refusing to repair"
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 3

    if args.apply and before:
        by_table: dict[str, list[int]] = {}
        for child, rowid, _parent, _fkid in before:
            by_table.setdefault(child, []).append(int(rowid))
        try:
            conn.execute("BEGIN IMMEDIATE")
            for table, rowids in by_table.items():
                deleted = 0
                for off in range(0, len(rowids), 500):
                    batch = rowids[off:off + 500]
                    ph = ",".join("?" * len(batch))
                    cur = conn.execute(
                        f"DELETE FROM {table} WHERE rowid IN ({ph})", batch)
                    deleted += cur.rowcount
                report["deleted"][table] = deleted
            remaining = scan(conn)
            if remaining:
                conn.execute("ROLLBACK")
                report["error"] = (
                    f"{len(remaining)} violations remained inside the transaction; "
                    "rolled back, database unchanged")
                report["violations_after"] = len(remaining)
                print(json.dumps(report, indent=2, ensure_ascii=False))
                return 4
            conn.execute("COMMIT")
        except Exception as exc:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            report["error"] = f"{type(exc).__name__}: {exc}"
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 5

    after = scan(conn)
    report["violations_after"] = len(after)
    report["by_relation_after"] = summarize(after)
    report["idempotent"] = (len(after) == 0) if args.apply else None
    report["elapsed_sec"] = round(time.time() - t0, 1)
    conn.close()

    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
