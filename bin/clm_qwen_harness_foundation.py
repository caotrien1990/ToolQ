#!/usr/bin/env python3
"""DEVINE P0 foundation for the ToolQ Qwen pipeline.

Default mode is dry-run/read-only. Use --apply to create the harness tables and
write harness_config.json v3.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from clm_text_integrity import looks_like_mojibake

HOME = Path(__file__).resolve().parents[1]
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_CONFIG = HOME / "harness_config.json"
CONFIG_SCHEMA_VERSION = 3
MIGRATION_BATCH_ID = "devine_p0_foundation_v0"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def connect(path: Path, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
        con.execute("PRAGMA query_only=ON")
    else:
        con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    return con


def table_exists(con: sqlite3.Connection, table: str) -> bool:
    return bool(con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone())


def columns(con: sqlite3.Connection, table: str) -> set[str]:
    if not table_exists(con, table):
        return set()
    return {str(r["name"]) for r in con.execute(f"PRAGMA table_info({quote_ident(table)})")}


def index_exists(con: sqlite3.Connection, index: str) -> bool:
    return bool(con.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name=?", (index,)).fetchone())


def build_config() -> dict[str, Any]:
    return {
        "schema_version": CONFIG_SCHEMA_VERSION,
        "name": "toolq-qwen-harness",
        "mode_policy": {
            "default": "DRY_RUN",
            "dry_run_blocks": False,
            "live_auto_degrade_after_consecutive_blocks": 3,
            "dry_run_auto_promote_clean_cycles": 3,
        },
        "thresholds": {
            "mojibake_warn_rate": 0.02,
            "mojibake_block_rate": 0.05,
            "distill_null_block_rate": 0.05,
            "query_p95_warn_ms": 500,
            "query_p95_block_ms": 1000,
            "embedding_error_block_rate": 0.10,
        },
        "phases": {
            "P0_FOUNDATION": {"depends_on": []},
            "P1_DRY_RUN": {"depends_on": ["P0_FOUNDATION"]},
            "VERIFY": {"depends_on": ["P1_DRY_RUN"]},
            "VECTORIZING": {"depends_on": ["VERIFY"]},
            "QSLEEP_AUDIT": {"depends_on": ["VECTORIZING"]},
        },
        "evidence_table": "harness_evidence",
        "status_transition_table": "status_transition_log",
        "migration_batch_id": MIGRATION_BATCH_ID,
    }


def ddl_statements() -> list[str]:
    return [
        """
        CREATE TABLE IF NOT EXISTS harness_evidence (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            phase TEXT NOT NULL,
            check_name TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('PASS','WARN','BLOCK','INFO')),
            severity TEXT CHECK(severity IS NULL OR severity IN ('P0','P1','P2','P3','INFO')),
            evidence_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            source TEXT,
            migration_batch_id TEXT DEFAULT 'devine_p0_foundation_v0'
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_harness_evidence_phase ON harness_evidence(phase, check_name, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_harness_evidence_status ON harness_evidence(status, created_at)",
        """
        CREATE TABLE IF NOT EXISTS status_transition_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_table TEXT NOT NULL,
            entity_id INTEGER NOT NULL,
            status_column TEXT NOT NULL,
            from_status TEXT,
            to_status TEXT,
            source TEXT,
            reason TEXT,
            created_at TEXT NOT NULL,
            migration_batch_id TEXT DEFAULT 'devine_p0_foundation_v0'
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_status_transition_entity ON status_transition_log(entity_table, entity_id, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_status_transition_to_status ON status_transition_log(to_status, created_at)",
    ]


def collect_state(con: sqlite3.Connection, config_path: Path) -> dict[str, Any]:
    return {
        "harness_evidence_exists": table_exists(con, "harness_evidence"),
        "harness_evidence_columns": sorted(columns(con, "harness_evidence")),
        "status_transition_log_exists": table_exists(con, "status_transition_log"),
        "status_transition_log_columns": sorted(columns(con, "status_transition_log")),
        "idx_harness_evidence_phase_exists": index_exists(con, "idx_harness_evidence_phase"),
        "idx_harness_evidence_status_exists": index_exists(con, "idx_harness_evidence_status"),
        "idx_status_transition_entity_exists": index_exists(con, "idx_status_transition_entity"),
        "idx_status_transition_to_status_exists": index_exists(con, "idx_status_transition_to_status"),
        "config_exists": config_path.exists(),
        "config_schema_version": read_config_schema_version(config_path),
    }


def read_config_schema_version(path: Path) -> int | None:
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    version = data.get("schema_version")
    return int(version) if isinstance(version, int) else None


def validate_foundation(con: sqlite3.Connection, config_path: Path) -> None:
    missing = []
    for table in ("harness_evidence", "status_transition_log"):
        if not table_exists(con, table):
            missing.append(f"missing_table:{table}")
    for index in (
        "idx_harness_evidence_phase",
        "idx_harness_evidence_status",
        "idx_status_transition_entity",
        "idx_status_transition_to_status",
    ):
        if not index_exists(con, index):
            missing.append(f"missing_index:{index}")
    if read_config_schema_version(config_path) != CONFIG_SCHEMA_VERSION:
        missing.append("missing_or_bad_harness_config_v3")
    if missing:
        raise RuntimeError(",".join(missing))


def apply_foundation(con: sqlite3.Connection, config_path: Path) -> dict[str, Any]:
    before = collect_state(con, config_path)
    con.execute("BEGIN")
    try:
        for statement in ddl_statements():
            con.execute(statement)
        con.execute(
            """
            INSERT INTO harness_evidence(run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id)
            SELECT ?, 'P0_FOUNDATION', 'foundation_schema_apply', 'PASS', 'INFO', ?, ?, 'clm_qwen_harness_foundation', ?
            WHERE NOT EXISTS (
                SELECT 1 FROM harness_evidence
                WHERE run_id=? AND phase='P0_FOUNDATION' AND check_name='foundation_schema_apply'
            )
            """,
            (
                MIGRATION_BATCH_ID,
                json.dumps({"tables": ["harness_evidence", "status_transition_log"], "config": str(config_path)}, sort_keys=True),
                utc_now(),
                MIGRATION_BATCH_ID,
                MIGRATION_BATCH_ID,
            ),
        )
        con.commit()
    except Exception:
        con.rollback()
        raise
    config_path.write_text(json.dumps(build_config(), indent=2, sort_keys=True) + "\n", encoding="utf-8")
    validate_foundation(con, config_path)
    return {"before": before, "after": collect_state(con, config_path)}


def evaluate_rate(total: int, bad: int, warn_rate: float, block_rate: float) -> dict[str, Any]:
    if total <= 0:
        rate = 0.0
    else:
        rate = bad / total
    status = "PASS"
    if rate >= block_rate:
        status = "BLOCK"
    elif rate >= warn_rate:
        status = "WARN"
    return {"total": total, "bad": bad, "rate": rate, "status": status}


def evaluate_mojibake_texts(texts: list[str], warn_rate: float = 0.02, block_rate: float = 0.05) -> dict[str, Any]:
    bad = sum(1 for text in texts if looks_like_mojibake(text or ""))
    result = evaluate_rate(len(texts), bad, warn_rate, block_rate)
    result["check_name"] = "mojibake_p0_guard"
    return result


def evaluate_null_rows(rows: list[dict[str, Any]], required_fields: list[str], block_rate: float = 0.05) -> dict[str, Any]:
    if not required_fields:
        raise ValueError("required_fields_empty")
    bad = 0
    for row in rows:
        if any(row.get(field) in (None, "") for field in required_fields):
            bad += 1
    result = evaluate_rate(len(rows), bad, block_rate, block_rate)
    result["check_name"] = "distill_null_guard"
    result["required_fields"] = list(required_fields)
    return result


def run(args: argparse.Namespace) -> dict[str, Any]:
    db = Path(args.db)
    config = Path(args.config)
    if not db.exists():
        raise FileNotFoundError(str(db))
    if args.apply:
        with closing(connect(db, readonly=False)) as con:
            result = apply_foundation(con, config)
            return {"ok": True, "mode": "apply", "db": str(db), "config": str(config), **result}
    with closing(connect(db, readonly=True)) as con:
        state = collect_state(con, config)
        if args.verify:
            validate_foundation(con, config)
        return {"ok": True, "mode": "verify" if args.verify else "dry_run", "db": str(db), "config": str(config), "state": state, "mutations": 0}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ToolQ DEVINE P0 harness foundation")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = run(args)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc), "error_type": type(exc).__name__}, indent=2), flush=True)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
