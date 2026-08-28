# -*- coding: utf-8 -*-
"""prune_benchmark.py — Phase 0 Task 0.2: Prune dead points from golden benchmark.

Reads real_golden_queries from librarian.db, checks each row's expected_point_ids
against distilled_points, and outputs pruned (alive) + dead sets as JSON.

Usage:
    python scripts/prune_benchmark.py [--db librarian.db] [--out-dir metrics/]
"""

import hashlib
import json
import sqlite3
import sys
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "librarian.db"
OUT_DIR = Path(__file__).resolve().parent.parent / "metrics"


def parse_point_ids(raw: str) -> list[int]:
    """Parse '[5207]' or '[3550, 3548]' or '5207' into list of ints."""
    raw = raw.strip()
    if raw.startswith("["):
        raw = raw[1:]
    if raw.endswith("]"):
        raw = raw[:-1]
    if not raw:
        return []
    return [int(x.strip()) for x in raw.split(",") if x.strip()]


def main():
    db_path = DB_PATH
    out_dir = OUT_DIR

    for i, arg in enumerate(sys.argv[1:], 1):
        if arg == "--db" and i < len(sys.argv) - 1:
            db_path = Path(sys.argv[i + 1])
        elif arg == "--out-dir" and i < len(sys.argv) - 1:
            out_dir = Path(sys.argv[i + 1])

    conn = sqlite3.connect(str(db_path))

    # Get all alive point IDs
    alive_ids = set()
    for row in conn.execute("SELECT id FROM distilled_points"):
        alive_ids.add(row[0])
    print(f"Alive distilled_points: {len(alive_ids)}")

    # Read all benchmark rows
    rows = conn.execute(
        "SELECT id, query_text, expected_point_ids, qtype, source_point_id, built_at, batch_id "
        "FROM real_golden_queries"
    ).fetchall()
    print(f"Total benchmark rows: {len(rows)}")

    alive_rows = []
    dead_rows = []
    dead_by_qtype = {}
    alive_by_qtype = {}

    for r in rows:
        row_id, query_text, epids_raw, qtype, source_point_id, built_at, batch_id = r
        epids = parse_point_ids(epids_raw)

        all_alive = all(pid in alive_ids for pid in epids) if epids else False
        row_dict = {
            "id": row_id,
            "query_text": query_text,
            "expected_point_ids": epids,
            "qtype": qtype,
            "source_point_id": source_point_id,
            "built_at": built_at,
            "batch_id": batch_id,
        }

        if all_alive:
            alive_rows.append(row_dict)
            alive_by_qtype[qtype] = alive_by_qtype.get(qtype, 0) + 1
        else:
            dead_pids = [pid for pid in epids if pid not in alive_ids]
            row_dict["dead_point_ids"] = dead_pids
            dead_rows.append(row_dict)
            dead_by_qtype[qtype] = dead_by_qtype.get(qtype, 0) + 1

    conn.close()

    # Compute SHA256 of alive set
    alive_json = json.dumps(alive_rows, sort_keys=True, ensure_ascii=False)
    sha256 = hashlib.sha256(alive_json.encode("utf-8")).hexdigest()

    # Stats
    stats = {
        "source_table": "real_golden_queries",
        "total_rows": len(rows),
        "alive_rows": len(alive_rows),
        "dead_rows": len(dead_rows),
        "alive_pct": round(len(alive_rows) / len(rows) * 100, 1) if rows else 0,
        "alive_by_qtype": alive_by_qtype,
        "dead_by_qtype": dead_by_qtype,
        "sha256_alive_set": sha256,
    }

    print(f"\nAlive: {len(alive_rows)} ({stats['alive_pct']}%)")
    print(f"Dead:  {len(dead_rows)}")
    print(f"\nAlive by qtype: {alive_by_qtype}")
    print(f"Dead by qtype:  {dead_by_qtype}")
    print(f"\nSHA256 of alive set: {sha256}")

    # Write outputs
    out_dir.mkdir(parents=True, exist_ok=True)

    alive_path = out_dir / "benchmark_v1_alive.json"
    dead_path = out_dir / "benchmark_v1_dead.json"
    stats_path = out_dir / "benchmark_v1_stats.json"

    with open(alive_path, "w", encoding="utf-8") as f:
        json.dump(alive_rows, f, indent=2, ensure_ascii=False)
    print(f"\nWrote {alive_path}")

    with open(dead_path, "w", encoding="utf-8") as f:
        json.dump(dead_rows, f, indent=2, ensure_ascii=False)
    print(f"Wrote {dead_path}")

    with open(stats_path, "w", encoding="utf-8") as f:
        json.dump(stats, f, indent=2, ensure_ascii=False)
    print(f"Wrote {stats_path}")


if __name__ == "__main__":
    main()
