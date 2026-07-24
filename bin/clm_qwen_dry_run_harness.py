#!/usr/bin/env python3
"""DEVINE P1 dry-run harness for ToolQ Qwen rollout.

This runner records preflight/phase evidence without running Qwen inference.
Default mode is read-only simulation; use --write-evidence to append rows to
the harness_evidence table.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import time
import urllib.error
import urllib.request
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

import clm_qwen_harness_foundation as foundation

HOME = Path(__file__).resolve().parents[1]
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_CONFIG = HOME / "harness_config.json"
DEFAULT_RUN_ID = "devine_p1_dry_run_v0"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_config(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if int(data.get("schema_version", -1)) != foundation.CONFIG_SCHEMA_VERSION:
        raise RuntimeError("bad_harness_config_schema_version")
    return data


def dry_status(raw_status: str, mode: str) -> str:
    raw = raw_status.upper()
    if raw not in {"PASS", "WARN", "BLOCK", "INFO"}:
        raise ValueError(f"bad_status:{raw_status}")
    if mode.upper() == "DRY_RUN" and raw == "BLOCK":
        return "WARN"
    return raw


def evidence_record(
    run_id: str,
    phase: str,
    check_name: str,
    raw_status: str,
    evidence: dict[str, Any],
    *,
    mode: str = "DRY_RUN",
    severity: str = "INFO",
    source: str = "clm_qwen_dry_run_harness",
) -> dict[str, Any]:
    effective = dry_status(raw_status, mode)
    payload = dict(evidence)
    payload["raw_status"] = raw_status
    payload["effective_status"] = effective
    payload["mode"] = mode
    return {
        "run_id": run_id,
        "phase": phase,
        "check_name": check_name,
        "status": effective,
        "severity": severity,
        "evidence_json": json.dumps(payload, sort_keys=True),
        "created_at": utc_now(),
        "source": source,
        "migration_batch_id": run_id,
    }


def write_evidence(con: sqlite3.Connection, records: list[dict[str, Any]]) -> None:
    con.executemany(
        """
        INSERT INTO harness_evidence(
            run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id
        )
        VALUES(
            :run_id, :phase, :check_name, :status, :severity, :evidence_json, :created_at, :source, :migration_batch_id
        )
        """,
        records,
    )
    con.commit()


def table_count(con: sqlite3.Connection, table: str) -> int:
    return int(con.execute(f"SELECT COUNT(*) FROM {foundation.quote_ident(table)}").fetchone()[0])


def qwen_health(url: str | None, timeout_sec: float, require: bool) -> tuple[str, dict[str, Any]]:
    if not url:
        return ("BLOCK" if require else "INFO", {"configured": False, "required": require})
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(url, timeout=timeout_sec) as response:
            body = response.read(200).decode("utf-8", errors="replace")
            ok = 200 <= int(response.status) < 300
            return (
                "PASS" if ok else "BLOCK",
                {
                    "configured": True,
                    "status": response.status,
                    "body_prefix": body,
                    "elapsed_ms": int((time.perf_counter() - started) * 1000),
                },
            )
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return (
            "BLOCK" if require else "WARN",
            {
                "configured": True,
                "error": type(exc).__name__,
                "message": str(exc),
                "elapsed_ms": int((time.perf_counter() - started) * 1000),
            },
        )


def collect_preflight(
    con: sqlite3.Connection,
    config: dict[str, Any],
    *,
    db_path: Path,
    qwen_health_url: str | None,
    require_qwen_health: bool,
    cost_budget_remaining_percent: float,
    run_id: str,
    mode: str = "DRY_RUN",
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    thresholds = config.get("thresholds", {})
    records.append(evidence_record(run_id, "P1_DRY_RUN", "db_ping", "PASS", {"db": str(db_path), "distilled_points": table_count(con, "distilled_points")}, mode=mode))
    records.append(evidence_record(run_id, "P1_DRY_RUN", "schema_config_v3", "PASS", {"schema_version": config.get("schema_version")}, mode=mode))
    foundation_rows = int(
        con.execute(
            "SELECT COUNT(*) FROM harness_evidence WHERE phase='P0_FOUNDATION' AND check_name='foundation_schema_apply' AND status='PASS'"
        ).fetchone()[0]
    )
    records.append(
        evidence_record(
            run_id,
            "P1_DRY_RUN",
            "depends_on_p0_foundation",
            "PASS" if foundation_rows > 0 else "BLOCK",
            {"foundation_rows": foundation_rows},
            mode=mode,
            severity="P0" if foundation_rows <= 0 else "INFO",
        )
    )
    free_bytes = shutil.disk_usage(db_path.parent).free
    records.append(
        evidence_record(
            run_id,
            "P1_DRY_RUN",
            "disk_free_gte_1gb",
            "PASS" if free_bytes >= 1024 * 1024 * 1024 else "BLOCK",
            {"free_bytes": free_bytes, "threshold_bytes": 1024 * 1024 * 1024},
            mode=mode,
            severity="P1",
        )
    )
    raw_health, health_evidence = qwen_health(qwen_health_url, 2.0, require_qwen_health)
    records.append(evidence_record(run_id, "P1_DRY_RUN", "qwen_health", raw_health, health_evidence, mode=mode, severity="P1"))
    raw_cost = "PASS" if cost_budget_remaining_percent > 5.0 else "BLOCK"
    records.append(
        evidence_record(
            run_id,
            "P1_DRY_RUN",
            "cost_budget_gt_5pct",
            raw_cost,
            {"remaining_percent": cost_budget_remaining_percent, "threshold_percent": 5.0},
            mode=mode,
            severity="P1",
        )
    )
    records.append(
        evidence_record(
            run_id,
            "P1_DRY_RUN",
            "dry_run_policy",
            "PASS",
            {
                "dry_run_blocks_configured": bool(config.get("mode_policy", {}).get("dry_run_blocks")),
                "zero_effective_blocks_enforced": True,
                "mojibake_warn_rate": thresholds.get("mojibake_warn_rate"),
                "mojibake_block_rate": thresholds.get("mojibake_block_rate"),
            },
            mode=mode,
        )
    )
    return records


@contextmanager
def harness_phase_guard(phase: str, *, run_id: str, mode: str = "DRY_RUN") -> Iterator[list[dict[str, Any]]]:
    records: list[dict[str, Any]] = []
    started = time.perf_counter()
    records.append(evidence_record(run_id, phase, "phase_start", "PASS", {}, mode=mode))
    try:
        yield records
    except Exception as exc:
        records.append(
            evidence_record(
                run_id,
                phase,
                "phase_exception",
                "BLOCK",
                {"error_type": type(exc).__name__, "error": str(exc)},
                mode=mode,
                severity="P0",
            )
        )
        raise
    finally:
        records.append(
            evidence_record(
                run_id,
                phase,
                "phase_elapsed_ms",
                "PASS",
                {"elapsed_ms": int((time.perf_counter() - started) * 1000)},
                mode=mode,
            )
        )


def harness_phase_verify(phase: str, *, run_id: str, mode: str = "DRY_RUN") -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def decorate(func: Callable[..., Any]) -> Callable[..., Any]:
        def wrapper(*args: Any, **kwargs: Any) -> tuple[Any, list[dict[str, Any]]]:
            with harness_phase_guard(phase, run_id=run_id, mode=mode) as records:
                result = func(*args, **kwargs)
                records.append(evidence_record(run_id, phase, "phase_result", "PASS", {"result_type": type(result).__name__}, mode=mode))
                return result, records

        return wrapper

    return decorate


def run(args: argparse.Namespace) -> dict[str, Any]:
    db = Path(args.db)
    config_path = Path(args.config)
    run_id = args.run_id
    config = load_config(config_path)
    cost = float(args.cost_budget_remaining_percent)
    with closing(foundation.connect(db, readonly=not args.write_evidence)) as con:
        foundation.validate_foundation(con, config_path)
        records = collect_preflight(
            con,
            config,
            db_path=db,
            qwen_health_url=args.qwen_health_url,
            require_qwen_health=args.require_qwen_health,
            cost_budget_remaining_percent=cost,
            run_id=run_id,
            mode="DRY_RUN",
        )
        if args.write_evidence:
            write_evidence(con, records)
    block_count = sum(1 for r in records if r["status"] == "BLOCK")
    raw_block_count = sum(1 for r in records if json.loads(r["evidence_json"]).get("raw_status") == "BLOCK")
    return {
        "ok": block_count == 0,
        "mode": "DRY_RUN",
        "run_id": run_id,
        "db": str(db),
        "config": str(config_path),
        "write_evidence": bool(args.write_evidence),
        "checks": len(records),
        "block_count": block_count,
        "raw_block_count": raw_block_count,
        "records": records,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ToolQ DEVINE P1 dry-run harness")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--run-id", default=DEFAULT_RUN_ID)
    parser.add_argument("--qwen-health-url")
    parser.add_argument("--require-qwen-health", action="store_true")
    parser.add_argument("--cost-budget-remaining-percent", type=float, default=float(os.environ.get("QWEN_COST_BUDGET_REMAINING_PERCENT", "100")))
    parser.add_argument("--write-evidence", action="store_true")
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
