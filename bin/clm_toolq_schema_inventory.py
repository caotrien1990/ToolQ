#!/usr/bin/env python3
"""ToolQ Phase A schema inventory (read-only).

Reads SQLite metadata only, never dumps row content, and writes bounded report
artifacts under staging/toolq-shadow by default.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_CHROMA = HOME / "chroma"
DEFAULT_GEMMA_AUDIT = HOME / "staging" / "gemma-audit"
DEFAULT_OUT = HOME / "staging" / "toolq-shadow"
TARGET_TABLES = ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks")
VERSION = "toolq-phase-a.1"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str | None:
    if not path.exists() or not path.is_file():
        return None
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def file_info(path: Path) -> dict[str, Any]:
    exists = path.exists()
    stat = path.stat() if exists else None
    return {
        "path": str(path),
        "exists": exists,
        "size_bytes": stat.st_size if stat else 0,
        "mtime_epoch": stat.st_mtime if stat else None,
        "sha256": sha256_file(path) if exists and stat and stat.st_size <= 50 * 1024 * 1024 else None,
    }


class _AutoCloseReadonly(sqlite3.Connection):
    def __exit__(self, exc_type, exc, tb):  # type: ignore[override]
        try:
            return super().__exit__(exc_type, exc, tb)
        finally:
            self.close()


def connect_readonly(db: Path) -> sqlite3.Connection:
    uri = db.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, factory=_AutoCloseReadonly)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        return conn
    except BaseException:
        conn.close()
        raise


def rows_to_dicts(rows) -> list[dict[str, Any]]:
    return [dict(r) for r in rows]


def sqlite_schema(con: sqlite3.Connection) -> dict[str, Any]:
    tables = rows_to_dicts(con.execute(
        "SELECT name, type, sql FROM sqlite_master "
        "WHERE type IN ('table','view') AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ))
    indexes = rows_to_dicts(con.execute(
        "SELECT name, tbl_name, sql FROM sqlite_master "
        "WHERE type='index' AND name NOT LIKE 'sqlite_%' ORDER BY tbl_name, name"
    ))
    table_names = [t["name"] for t in tables if t["type"] == "table"]

    columns: dict[str, list[dict[str, Any]]] = {}
    counts: dict[str, int | None] = {}
    present_targets: list[str] = []
    missing_targets: list[str] = []
    for name in table_names:
        columns[name] = rows_to_dicts(con.execute(f"PRAGMA table_info({quote_ident(name)})"))
        if name in TARGET_TABLES:
            present_targets.append(name)
            counts[name] = int(con.execute(f"SELECT COUNT(*) AS n FROM {quote_ident(name)}").fetchone()["n"])
    for name in TARGET_TABLES:
        if name not in table_names:
            missing_targets.append(name)
            counts[name] = None

    query_only = int(con.execute("PRAGMA query_only").fetchone()[0])
    return {
        "tables": tables,
        "indexes": indexes,
        "columns": columns,
        "target_tables": {
            "expected": list(TARGET_TABLES),
            "present": present_targets,
            "missing": missing_targets,
            "row_counts": counts,
        },
        "query_only": query_only,
    }


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def gemma_audit_inventory(root: Path) -> dict[str, Any]:
    if not root.exists():
        return {"path": str(root), "exists": False, "runs": 0, "total_bytes": 0, "latest": [], "cleanup_recommendations": []}
    dirs = [p for p in root.iterdir() if p.is_dir()]
    records = []
    total = 0
    for d in dirs:
        size = sum(f.stat().st_size for f in d.rglob("*") if f.is_file())
        total += size
        records.append({"name": d.name, "path": str(d), "size_bytes": size, "mtime_epoch": d.stat().st_mtime})
    records.sort(key=lambda r: (r["mtime_epoch"] or 0), reverse=True)
    cleanup = []
    for r in records[3:]:
        cleanup.append({
            "path": r["path"],
            "size_bytes": r["size_bytes"],
            "suggested_action": "archive_or_delete_after_manual_review",
            "reason": "older_than_latest_3_gemma_audit_runs",
        })
    return {
        "path": str(root),
        "exists": True,
        "runs": len(records),
        "total_bytes": total,
        "latest": records[:3],
        "cleanup_recommendations": cleanup,
    }


def chroma_inventory(root: Path) -> dict[str, Any]:
    if not root.exists():
        return {"path": str(root), "exists": False, "sqlite_files": [], "hnsw_files": []}
    sqlite_files = [file_info(p) for p in root.rglob("*.sqlite3")]
    hnsw_files = [file_info(p) for p in root.rglob("*.bin")]
    return {
        "path": str(root),
        "exists": True,
        "sqlite_files": sqlite_files,
        "hnsw_files": hnsw_files,
    }


def build_inventory(args: argparse.Namespace) -> dict[str, Any]:
    db = Path(args.db)
    db_info = file_info(db)
    wal_info = file_info(Path(str(db) + "-wal"))
    shm_info = file_info(Path(str(db) + "-shm"))
    schema: dict[str, Any] = {
        "error": "db_not_found" if not db.exists() else None,
        "tables": [],
        "indexes": [],
        "columns": {},
        "target_tables": {
            "expected": list(TARGET_TABLES),
            "present": [],
            "missing": list(TARGET_TABLES),
            "row_counts": {name: None for name in TARGET_TABLES},
        },
        "query_only": None,
    }
    if db.exists():
        try:
            with connect_readonly(db) as con:
                schema = sqlite_schema(con)
        except Exception as exc:
            schema = {"error": repr(exc)}
    return {
        "version": VERSION,
        "generated_at": utc_now(),
        "mode": "read_only_schema_inventory",
        "mutations": 0,
        "inputs": {
            "db": db_info,
            "wal": wal_info,
            "shm": shm_info,
            "chroma_dir": str(Path(args.chroma_dir)),
            "gemma_audit_dir": str(Path(args.gemma_audit_dir)),
        },
        "sqlite": schema,
        "chroma": chroma_inventory(Path(args.chroma_dir)),
        "gemma_audit": gemma_audit_inventory(Path(args.gemma_audit_dir)),
        "safety": {
            "raw_content_dumped": False,
            "db_write_attempted": False,
            "query_only_required": True,
            "snapshot_created": False,
            "cleanup_performed": False,
        },
    }


def render_markdown(inv: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("# ToolQ Phase A Schema Inventory")
    lines.append("")
    lines.append(f"- generated_at: {inv['generated_at']}")
    lines.append(f"- mode: `{inv['mode']}` | mutations: `{inv['mutations']}`")
    lines.append("- safety: read-only schema/metadata only; no raw memory dump; no snapshot created; no cleanup performed.")
    lines.append("")
    db = inv["inputs"]["db"]
    wal = inv["inputs"]["wal"]
    lines.append("## SQLite DB")
    lines.append("")
    lines.append(f"- db: `{db['path']}` exists={db['exists']} size={db['size_bytes']}")
    lines.append(f"- wal: `{wal['path']}` exists={wal['exists']} size={wal['size_bytes']}")
    lines.append("")
    sqlite = inv["sqlite"]
    if sqlite.get("error"):
        lines.append(f"- ERROR: `{sqlite['error']}`")
    else:
        targets = sqlite["target_tables"]
        lines.append(f"- query_only: `{sqlite['query_only']}`")
        lines.append(f"- target present: {targets['present']}")
        lines.append(f"- target missing: {targets['missing']}")
        lines.append("")
        lines.append("### Target Tables")
        lines.append("")
        lines.append("| table | rows | columns |")
        lines.append("|---|---:|---|")
        for name in targets["expected"]:
            cols = sqlite["columns"].get(name, [])
            col_names = ", ".join(c["name"] for c in cols) if cols else "(missing)"
            lines.append(f"| `{name}` | {targets['row_counts'].get(name)} | {col_names} |")
        lines.append("")
        lines.append("### All Tables")
        lines.append("")
        for table in sqlite["tables"]:
            lines.append(f"- `{table['name']}` ({table['type']})")
    lines.append("")
    chroma = inv["chroma"]
    lines.append("## Chroma")
    lines.append("")
    lines.append(f"- dir: `{chroma['path']}` exists={chroma['exists']}")
    lines.append(f"- sqlite files: {len(chroma.get('sqlite_files', []))}")
    lines.append(f"- hnsw/bin files: {len(chroma.get('hnsw_files', []))}")
    lines.append("")
    ga = inv["gemma_audit"]
    lines.append("## Gemma Audit Staging")
    lines.append("")
    lines.append(f"- dir: `{ga['path']}` exists={ga['exists']} runs={ga['runs']} total_bytes={ga['total_bytes']}")
    lines.append(f"- cleanup candidates (not applied): {len(ga['cleanup_recommendations'])}")
    for item in ga["cleanup_recommendations"][:20]:
        lines.append(f"  - `{item['path']}` size={item['size_bytes']} action={item['suggested_action']}")
    lines.append("")
    lines.append("## Next Safe Steps")
    lines.append("")
    lines.append("1. Review missing/present target tables before building eval harness.")
    lines.append("2. If cleanup is approved, archive/delete only old Gemma audit runs listed as candidates, keeping latest 3.")
    lines.append("3. Build Eval Harness v1 from this schema; keep all outputs under `staging/toolq-shadow`.")
    return "\n".join(lines) + "\n"


def write_outputs(inv: dict[str, Any], out_dir: Path) -> dict[str, str]:
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "schema-inventory.json"
    md_path = out_dir / "schema-inventory.md"
    meta_path = out_dir / "schema-inventory-run_meta.json"
    cleanup_path = out_dir / "cleanup-audit.jsonl"

    json_path.write_text(json.dumps(inv, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    md_path.write_text(render_markdown(inv), encoding="utf-8")
    cleanup_lines = [
        json.dumps(item, ensure_ascii=False, sort_keys=True)
        for item in inv["gemma_audit"]["cleanup_recommendations"]
    ]
    cleanup_path.write_text(("\n".join(cleanup_lines) + "\n") if cleanup_lines else "", encoding="utf-8")
    meta = {
        "version": VERSION,
        "generated_at": inv["generated_at"],
        "mode": inv["mode"],
        "mutations": 0,
        "outputs": {
            "schema_inventory_json": str(json_path),
            "schema_inventory_md": str(md_path),
            "cleanup_audit_jsonl": str(cleanup_path),
        },
        "target_present": inv["sqlite"].get("target_tables", {}).get("present", []),
        "target_missing": inv["sqlite"].get("target_tables", {}).get("missing", []),
        "db_sha256": inv["inputs"]["db"]["sha256"],
    }
    meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return {"json": str(json_path), "md": str(md_path), "meta": str(meta_path), "cleanup": str(cleanup_path)}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="ToolQ Phase A read-only schema inventory.")
    p.add_argument("--db", default=str(DEFAULT_DB))
    p.add_argument("--chroma-dir", default=str(DEFAULT_CHROMA))
    p.add_argument("--gemma-audit-dir", default=str(DEFAULT_GEMMA_AUDIT))
    p.add_argument("--out-dir", default=str(DEFAULT_OUT))
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    inv = build_inventory(args)
    paths = write_outputs(inv, Path(args.out_dir))
    print(f"[ToolQ-A] mode=read_only_schema_inventory mutations=0 db={args.db}")
    if inv["sqlite"].get("error"):
        print(f"  sqlite_error: {inv['sqlite']['error']}")
    else:
        print(f"  target_present={inv['sqlite']['target_tables']['present']}")
        print(f"  target_missing={inv['sqlite']['target_tables']['missing']}")
    for label, path in paths.items():
        print(f"  wrote {label}: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
