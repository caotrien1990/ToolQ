#!/usr/bin/env python3
"""Phase 0 backup, manifest, and advisory lock tooling for ToolQ Qwen migration.

Creates a consistent SQLite backup plus bounded metadata artifacts before any
Qwen schema/vector mutation is allowed. The script is intentionally standalone
so it can run against a backup/test DB during verification and later against
live ToolQ under the council lock process.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_OUT = HOME / "staging" / "qwen-phase0-backup"
DEFAULT_LOCK = HOME / "staging" / "qwen-phase0-backup.lock"
VERSION = "qwen-phase0-backup.v1"
TARGET_TABLES = ("distilled_points", "rag_chunks", "vector_chunks")
TABLE_BACKUP_FILES = {
    "distilled_points": "distilled_points_backup_v0.sqlite",
    "rag_chunks": "rag_chunks_backup_v0.sqlite",
    "vector_chunks": "vector_chunks_backup_v2.sqlite",
}
COUNT_TABLES = (
    "raw_turns",
    "distilled_points",
    "rag_chunks",
    "vector_chunks",
    "review_queue",
    "rerank_cache",
    "zone_index",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def safe_run_id(value: str) -> str:
    if not value:
        return run_id()
    path = Path(value)
    if path.name != value or value in {".", ".."}:
        raise ValueError(f"unsafe_run_id:{value}")
    return value


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def file_record(path: Path, label: str) -> dict[str, Any]:
    stat = path.stat()
    return {
        "label": label,
        "path": str(path),
        "size_bytes": stat.st_size,
        "sha256": sha256_file(path),
    }


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class _AutoCloseReadonly(sqlite3.Connection):
    def __exit__(self, exc_type, exc, tb):  # type: ignore[override]
        try:
            return super().__exit__(exc_type, exc, tb)
        finally:
            self.close()


def connect_readonly(db: Path) -> sqlite3.Connection:
    uri = db.resolve().as_uri() + "?mode=ro"
    con = sqlite3.connect(uri, uri=True, factory=_AutoCloseReadonly)
    try:
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA query_only=ON")
        return con
    except BaseException:
        con.close()
        raise


def connect_rw(path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    return con


@contextmanager
def advisory_lock(lock_path: Path, force: bool = False) -> Iterator[None]:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    if force and lock_path.exists():
        lock_path.unlink()
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    payload = json.dumps(
        {"pid": os.getpid(), "created_at": utc_now(), "version": VERSION},
        ensure_ascii=False,
    )
    try:
        fd = os.open(str(lock_path), flags)
    except FileExistsError as exc:
        raise RuntimeError(f"lock_exists:{lock_path}") from exc
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload)
        yield
    finally:
        try:
            lock_path.unlink()
        except OSError:
            pass


def sqlite_table_names(con: sqlite3.Connection) -> set[str]:
    rows = con.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
    )
    return {str(r["name"]) for r in rows}


def schema_sql(con: sqlite3.Connection) -> str:
    rows = con.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_master "
        "WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' "
        "ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'index' THEN 1 ELSE 2 END, name"
    )
    lines: list[str] = []
    for row in rows:
        lines.append(str(row["sql"]).rstrip(";") + ";")
    return "\n\n".join(lines) + "\n"


def collect_counts(con: sqlite3.Connection) -> dict[str, int | None]:
    names = sqlite_table_names(con)
    counts: dict[str, int | None] = {}
    for table in COUNT_TABLES:
        if table in names:
            counts[table] = int(con.execute(f"SELECT COUNT(*) FROM {quote_ident(table)}").fetchone()[0])
        else:
            counts[table] = None
    return counts


def collect_status_counts(con: sqlite3.Connection) -> dict[str, int]:
    names = sqlite_table_names(con)
    if "distilled_points" not in names:
        return {}
    cols = {str(r["name"]) for r in con.execute("PRAGMA table_info(distilled_points)")}
    if "verify_status" not in cols:
        return {}
    rows = con.execute(
        "SELECT COALESCE(verify_status, '') AS status, COUNT(*) AS n "
        "FROM distilled_points GROUP BY verify_status ORDER BY n DESC"
    )
    return {str(r["status"]): int(r["n"]) for r in rows}


def collect_zone_counts(con: sqlite3.Connection) -> dict[str, int]:
    names = sqlite_table_names(con)
    if "raw_turns" not in names:
        return {}
    cols = {str(r["name"]) for r in con.execute("PRAGMA table_info(raw_turns)")}
    if "zone" not in cols:
        return {}
    rows = con.execute(
        "SELECT COALESCE(zone, '') AS zone, COUNT(*) AS n "
        "FROM raw_turns GROUP BY zone ORDER BY n DESC"
    )
    return {str(r["zone"]): int(r["n"]) for r in rows}


def collect_baseline(con: sqlite3.Connection) -> dict[str, Any]:
    return {
        "row_counts": collect_counts(con),
        "verify_status_counts": collect_status_counts(con),
        "zone_counts": collect_zone_counts(con),
    }


def integrity_check(con: sqlite3.Connection) -> str:
    row = con.execute("PRAGMA integrity_check").fetchone()
    return str(row[0]) if row else "missing_integrity_result"


def backup_database(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    with connect_readonly(src) as source, connect_rw(dst) as target:
        source_check = integrity_check(source)
        if source_check.lower() != "ok":
            raise RuntimeError(f"source_integrity_check_failed:{source_check}")
        source.backup(target)
        target_check = integrity_check(target)
        if target_check.lower() != "ok":
            raise RuntimeError(f"backup_integrity_check_failed:{target_check}")


def export_one_table(source: sqlite3.Connection, table: str, dst: Path) -> bool:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        dst.unlink()
    row = source.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    if not row or not row["sql"]:
        return False
    with connect_rw(dst) as target:
        target.execute(str(row["sql"]))
        cols = [str(r["name"]) for r in source.execute(f"PRAGMA table_info({quote_ident(table)})")]
        col_sql = ", ".join(quote_ident(c) for c in cols)
        placeholders = ", ".join("?" for _ in cols)
        rows = source.execute(f"SELECT {col_sql} FROM {quote_ident(table)}")
        target.executemany(
            f"INSERT INTO {quote_ident(table)} ({col_sql}) VALUES ({placeholders})",
            (tuple(r[c] for c in cols) for r in rows),
        )
        target.commit()
        target_check = integrity_check(target)
        if target_check.lower() != "ok":
            raise RuntimeError(f"table_backup_integrity_check_failed:{table}:{target_check}")
    return True


def export_tables(src: Path, run_dir: Path, tables: tuple[str, ...] = TARGET_TABLES) -> dict[str, Path]:
    exported: dict[str, Path] = {}
    with connect_readonly(src) as source:
        names = sqlite_table_names(source)
        for table in tables:
            if table not in names:
                continue
            dst = run_dir / TABLE_BACKUP_FILES[table]
            if export_one_table(source, table, dst):
                exported[table] = dst
    return exported


def write_json(path: Path, data: dict[str, Any]) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def build_manifest(
    source_db: Path,
    count_db: Path,
    artifacts: list[dict[str, Any]],
    started_at: str,
    finished_at: str,
) -> dict[str, Any]:
    with connect_readonly(count_db) as con:
        baseline = collect_baseline(con)
        return {
            "version": VERSION,
            "started_at": started_at,
            "finished_at": finished_at,
            "source_db": str(source_db),
            "count_source_db": str(count_db),
            **baseline,
            "artifacts": artifacts,
            "qwen_migration_allowed": False,
            "gate": "sha256_artifacts_must_verify_before_mutation",
            "requires_verification": True,
        }


def verify_manifest(manifest_path: Path) -> dict[str, Any]:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    checks = []
    ok = True
    for idx, artifact in enumerate(manifest.get("artifacts", [])):
        label = artifact.get("label", f"artifact_{idx}") if isinstance(artifact, dict) else f"artifact_{idx}"
        artifact_ok = isinstance(artifact, dict) and bool(artifact.get("path"))
        path = Path(str(artifact.get("path", ""))) if isinstance(artifact, dict) else Path("")
        exists = path.exists() if artifact_ok else False
        sha = None
        error = None
        if exists:
            try:
                sha = sha256_file(path)
            except OSError as exc:
                error = f"{type(exc).__name__}:{exc}"
        match = bool(artifact_ok and exists and error is None and sha == artifact.get("sha256"))
        checks.append({
            "label": label,
            "path": str(path),
            "exists": exists,
            "expected_sha256": artifact.get("sha256") if isinstance(artifact, dict) else None,
            "actual_sha256": sha,
            "error": error,
            "match": match,
        })
        ok = ok and bool(match)
    return {
        "ok": ok,
        "manifest": str(manifest_path),
        "manifest_sha256": sha256_file(manifest_path),
        "checks": checks,
    }


def run_backup(args: argparse.Namespace) -> dict[str, Any]:
    if args.verify_manifest:
        return verify_manifest(Path(args.verify_manifest))
    db = Path(args.db)
    if not db.exists():
        raise FileNotFoundError(str(db))
    out_root = Path(args.out_dir)
    run_dir = out_root / safe_run_id(args.run_id)
    lock_path = Path(args.lock_file)
    if args.dry_run:
        with connect_readonly(db) as con:
            source_integrity = integrity_check(con)
            con.execute("BEGIN")
            try:
                baseline = collect_baseline(con)
            finally:
                con.execute("ROLLBACK")
            return {
                "ok": True,
                "dry_run": True,
                "version": VERSION,
                "source_db": str(db),
                "planned_run_dir": str(run_dir),
                **baseline,
                "source_integrity_check": source_integrity,
                "mutations": 0,
            }
    with advisory_lock(lock_path, force=args.force_lock):
        started = utc_now()
        run_dir.mkdir(parents=True, exist_ok=False)
        db_backup = run_dir / "librarian_pre_qwen_v0.db"
        schema_dump = run_dir / "schema_dump_v0.sql"
        backup_database(db, db_backup)
        exported = export_tables(db_backup, run_dir)
        with connect_readonly(db_backup) as con:
            schema_dump.write_text(schema_sql(con), encoding="utf-8")
        artifacts = [
            file_record(db_backup, "librarian_pre_qwen_v0.db"),
            file_record(schema_dump, "schema_dump_v0.sql"),
        ]
        for table, path in exported.items():
            artifacts.append(file_record(path, TABLE_BACKUP_FILES[table]))
        finished = utc_now()
        manifest = build_manifest(db, db_backup, artifacts, started, finished)
        manifest["exported_tables"] = {table: str(path) for table, path in exported.items()}
        manifest_path = run_dir / "baseline_manifest_v0.json"
        write_json(manifest_path, manifest)
        verification = verify_manifest(manifest_path)
        write_json(run_dir / "sha256_verification_v0.json", verification)
        return {
            "ok": bool(verification["ok"]),
            "dry_run": False,
            "run_dir": str(run_dir),
            "manifest": str(manifest_path),
            "verification": verification,
            "exported_tables": {table: str(path) for table, path in exported.items()},
        }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="ToolQ Qwen Phase 0 backup/manifest/lock")
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--out-dir", default=str(DEFAULT_OUT))
    ap.add_argument("--lock-file", default=str(DEFAULT_LOCK))
    ap.add_argument("--run-id", default="")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force-lock", action="store_true")
    ap.add_argument("--verify-manifest", default="", help="Verify an existing baseline_manifest_v0.json and exit")
    args = ap.parse_args(argv)
    try:
        result = run_backup(args)
    except Exception as exc:
        result = {"ok": False, "error": str(exc), "error_type": type(exc).__name__}
        print(json.dumps(result, ensure_ascii=False, indent=2), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
