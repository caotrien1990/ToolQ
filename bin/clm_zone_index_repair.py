#!/usr/bin/env python3
"""Audit and repair the raw_turns -> zone_index routing invariant."""
from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

HOME = Path(__file__).resolve().parents[1]
DB = HOME / "librarian.db"
SAMPLE_LIMIT = 10


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect_database(path: Path, readonly: bool) -> sqlite3.Connection:
    if readonly:
        conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
        conn.execute("PRAGMA query_only=ON")
    else:
        conn = sqlite3.connect(str(path), timeout=60)
    conn.execute("PRAGMA busy_timeout=%d" % (30000 if readonly else 60000))
    return conn


def _finding(conn: sqlite3.Connection, sql: str, sample_limit: int) -> dict:
    ids = [row[0] for row in conn.execute(sql + " ORDER BY id LIMIT ?", (sample_limit,))]
    count = conn.execute("SELECT COUNT(*) FROM (" + sql + ")").fetchone()[0]
    return {"count": count, "sample_ids": ids}


def audit(conn: sqlite3.Connection, sample_limit: int = SAMPLE_LIMIT) -> dict:
    findings = {
        "missing": _finding(
            conn,
            "SELECT r.id AS id FROM raw_turns r "
            "WHERE COALESCE(r.deleted_at,'')='' "
            "AND NOT EXISTS (SELECT 1 FROM zone_index i WHERE i.raw_turn_id=r.id)",
            sample_limit,
        ),
        "multiple": _finding(
            conn,
            "SELECT r.id AS id FROM raw_turns r JOIN zone_index i ON i.raw_turn_id=r.id "
            "WHERE COALESCE(r.deleted_at,'')='' GROUP BY r.id HAVING COUNT(*)<>1",
            sample_limit,
        ),
        "mismatch": _finding(
            conn,
            "SELECT DISTINCT r.id AS id FROM raw_turns r JOIN zone_index i ON i.raw_turn_id=r.id "
            "WHERE COALESCE(r.deleted_at,'')='' AND r.zone IS NOT i.zone",
            sample_limit,
        ),
        "orphan": _finding(
            conn,
            "SELECT DISTINCT i.raw_turn_id AS id FROM zone_index i "
            "WHERE NOT EXISTS (SELECT 1 FROM raw_turns r WHERE r.id=i.raw_turn_id)",
            sample_limit,
        ),
        "deleted_residue": _finding(
            conn,
            "SELECT DISTINCT r.id AS id FROM raw_turns r JOIN zone_index i ON i.raw_turn_id=r.id "
            "WHERE COALESCE(r.deleted_at,'')<>''",
            sample_limit,
        ),
        "unknown_zone": _finding(
            conn,
            "SELECT r.id AS id FROM raw_turns r LEFT JOIN zones z ON z.name=r.zone "
            "WHERE COALESCE(r.deleted_at,'')='' AND z.name IS NULL",
            sample_limit,
        ),
    }
    return findings


def audit_ok(findings: dict) -> bool:
    return all(item["count"] == 0 for item in findings.values())


def expected_subzone(writer: str, zone: str) -> str | None:
    return writer if zone == "Z1" and writer in ("claude", "codex", "zcode") else None


def repair(
    conn: sqlite3.Connection,
    fault_injector: Callable[[str, sqlite3.Connection], None] | None = None,
) -> dict:
    counts = {"orphan_removed": 0, "deleted_residue_removed": 0, "rebuilt": 0}
    conn.execute("BEGIN IMMEDIATE")
    try:
        cursor = conn.execute(
            "DELETE FROM zone_index WHERE NOT EXISTS "
            "(SELECT 1 FROM raw_turns r WHERE r.id=zone_index.raw_turn_id)"
        )
        counts["orphan_removed"] = cursor.rowcount
        cursor = conn.execute(
            "DELETE FROM zone_index WHERE EXISTS "
            "(SELECT 1 FROM raw_turns r WHERE r.id=zone_index.raw_turn_id "
            "AND COALESCE(r.deleted_at,'')<>'')"
        )
        counts["deleted_residue_removed"] = cursor.rowcount
        if fault_injector:
            fault_injector("after_cleanup", conn)

        rows = conn.execute(
            "SELECT r.id, r.writer, r.zone, r.created_at FROM raw_turns r "
            "JOIN zones z ON z.name=r.zone "
            "LEFT JOIN zone_index i ON i.raw_turn_id=r.id "
            "WHERE COALESCE(r.deleted_at,'')='' "
            "GROUP BY r.id, r.writer, r.zone, r.created_at "
            "HAVING COUNT(i.raw_turn_id)<>1 "
            "OR SUM(CASE WHEN i.zone IS r.zone THEN 0 ELSE 1 END)<>0 "
            "ORDER BY r.id"
        ).fetchall()
        for raw_id, writer, zone, created_at in rows:
            conn.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (raw_id,))
            conn.execute(
                "INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,?,?)",
                (raw_id, zone, expected_subzone(writer, zone), created_at or utc_now()),
            )
            counts["rebuilt"] += 1
            if fault_injector:
                fault_injector("after_rebuild", conn)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {**counts, "after": audit(conn)}


def create_backup(source_path: Path, backup_dir: Path) -> Path:
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    backup = backup_dir / (source_path.name + ".zone-index-" + stamp + ".bak")
    if backup.exists():
        raise FileExistsError(str(backup))
    with connect_database(source_path, readonly=True) as source, sqlite3.connect(str(backup)) as dst:
        source.backup(dst)
    with sqlite3.connect(str(backup)) as check:
        integrity = str(check.execute("PRAGMA integrity_check").fetchone()[0])
    if integrity != "ok":
        backup.unlink(missing_ok=True)
        raise RuntimeError(f"backup_integrity_check_failed:{integrity}")
    return backup


def run(
    args: argparse.Namespace,
    fault_injector: Callable[[str, sqlite3.Connection], None] | None = None,
) -> dict:
    db = Path(args.db)
    if not db.is_file():
        raise FileNotFoundError(str(db))
    apply = bool(args.apply)
    with connect_database(db, readonly=not apply) as conn:
        before = audit(conn)
    result = {"ok": audit_ok(before), "db": str(db), "apply": apply, "before": before}
    if apply:
        backup = create_backup(db, Path(args.backup_dir))
        result["backup"] = str(backup)
        with connect_database(db, readonly=False) as conn:
            result.update(repair(conn, fault_injector=fault_injector))
        result["ok"] = audit_ok(result["after"])
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Audit or repair ToolQ zone_index")
    parser.add_argument("--db", type=Path, default=DB)
    parser.add_argument("--apply", action="store_true", help="create a backup and apply repairs")
    parser.add_argument("--backup-dir", type=Path, default=HOME / "backups")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = run(args)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": {"type": type(exc).__name__, "message": str(exc)}}, ensure_ascii=False))
        return 1
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
