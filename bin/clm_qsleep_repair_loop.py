#!/usr/bin/env python3
"""QSleep repair loop — re-verify timeout/error groups that failed due to infra.

Reads failed groups from the QSleep ledger, collects the un-verified rows,
re-runs semantic verification, and optionally writes decisions and re-indexes.
Dry-run by default; pass --apply to commit.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import time as time_mod
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    import clm_qwen_verify_runner as V
except ImportError:
    V = None

try:
    import clm_librarian_vector as LV
except ImportError:
    LV = None

HOME = Path(__file__).resolve().parents[1]
DEFAULT_DB = HOME / "librarian.db"
DEFAULT_LEDGER = HOME / "qsleep" / "ledger" / "qsleep_failed_groups.jsonl"
REPAIR_RUN_ID_PREFIX = "qsleep_repair"
ALLOWED_REASONS = {"kick_timeout", "hermes_timeout", "kick_oserror"}
SEMANTIC_THRESHOLD = 0.70


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect(path: Path, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30.0)
        con.execute("PRAGMA query_only=ON")
    else:
        con = sqlite3.connect(path, timeout=60.0)
        con.execute("PRAGMA busy_timeout=60000")
    con.row_factory = sqlite3.Row
    return con


def read_failed_groups(ledger_path: Path) -> list[dict[str, Any]]:
    """Read failed groups from ledger. Filters to infra-recoverable reasons only.

    Returns empty list if file does not exist.
    """
    if not ledger_path.exists():
        return []
    groups: list[dict[str, Any]] = []
    with open(ledger_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            reason = str(entry.get("reason") or "")
            if reason not in ALLOWED_REASONS:
                continue
            groups.append(entry)
    return groups


def collect_repair_rows(con: sqlite3.Connection, raw_ids: list[int]) -> list[sqlite3.Row]:
    """Collect distilled_points rows that are candidates for repair."""
    if not raw_ids:
        return []
    placeholders = ",".join("?" for _ in raw_ids)
    return con.execute(
        f"""
        SELECT id, raw_turn_id, subject, subtopic, point, evidence_snippet, confidence,
               verify_status, qwen_verify_status, vector_eligible, verify_source
        FROM distilled_points
        WHERE raw_turn_id IN ({placeholders})
          AND qwen_verify_status IS NULL
          AND COALESCE(vector_eligible, 0) = 0
          AND COALESCE(verify_status, '') NOT IN ('rejected', 'quarantine')
          AND COALESCE(verify_source, '') IN ('legacy_heuristic','qsleep_repair')
          AND COALESCE(deleted_at, '') = ''
        ORDER BY id ASC
        """,
        raw_ids,
    ).fetchall()


def verdict_for_score(score: float) -> str:
    if score >= SEMANTIC_THRESHOLD:
        return "semantic_verified"
    return "needs_review"


def write_repair_decisions(
    con: sqlite3.Connection,
    decisions: list[dict[str, Any]],
    run_id: str,
) -> None:
    """Write repair decisions setting verify_source='qsleep_repair'."""
    if V is None:
        raise RuntimeError("verify_runner_unavailable")
    V.validate_decisions(decisions)
    now = utc_now()
    con.execute("BEGIN IMMEDIATE")
    try:
        for item in decisions:
            pid = int(item["distilled_point_id"])
            current = con.execute(
                "SELECT raw_turn_id, subject, subtopic, point, evidence_snippet, confidence, "
                "qwen_verify_status, vector_eligible, verify_status, verify_source, deleted_at "
                "FROM distilled_points WHERE id=?", (pid,)
            ).fetchone()
            if (
                not current or current["qwen_verify_status"] is not None
                or int(current["vector_eligible"] or 0) != 0
                or bool(current["deleted_at"])
                or (current["verify_status"] or "") in ("rejected", "quarantine")
                or (item.get("point_snapshot") is not None and item["point_snapshot"] != V.point_snapshot(current))
            ):
                continue
            con.execute(
                "INSERT INTO qwen_semantic_scores(distilled_point_id, score, verdict, evidence_summary, scored_at, model_version, migration_batch_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (pid, float(item["score"]), item["verdict"], "qsleep repair re-verify", now, item["model_version"], run_id),
            )
            con.execute(
                "UPDATE distilled_points SET qwen_verify_status=?, vector_eligible=?, verify_source='qsleep_repair', qwen_score=?, qwen_scored_at=?, migration_batch_id=? WHERE id=?",
                (item["verdict"], int(item["vector_eligible"]), float(item["score"]), now, run_id, pid),
            )
            con.execute(
                "INSERT INTO status_transition_log(entity_table, entity_id, status_column, from_status, to_status, source, reason, created_at, migration_batch_id) VALUES('distilled_points', ?, 'qwen_verify_status', NULL, ?, 'qsleep_repair_loop', ?, ?, ?)",
                (pid, item["verdict"], item["model_version"], now, run_id),
            )
        con.execute(
            "INSERT INTO harness_evidence(run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id) VALUES(?, 'REPAIR', 'repair_batch_apply', 'PASS', 'INFO', ?, ?, 'clm_qsleep_repair_loop', ?)",
            (run_id, json.dumps({"decisions": len(decisions)}, sort_keys=True), now, run_id),
        )
        con.commit()
    except Exception:
        con.rollback()
        raise


def repair_rows(
    con: sqlite3.Connection,
    rows: list[sqlite3.Row],
    scorer: str,
    args: argparse.Namespace,
) -> dict[str, Any]:
    """Re-verify each row. Errors are isolated (skip, continue)."""
    if V is None:
        raise RuntimeError("verify_runner_unavailable")
    decisions: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for row in rows:
        try:
            score, model_version, scorer_verdict = V.score_row(row, scorer, args)
            text = "\n".join(str(row[k] or "") for k in ("subject", "subtopic", "point", "evidence_snippet"))
            score, verdict = V.judge_decision(score, scorer_verdict, scorer, text)
        except Exception as exc:
            errors.append({"id": int(row["id"]), "raw_turn_id": int(row["raw_turn_id"]), "error": str(exc), "retryable": True})
            continue
        decisions.append({
            "distilled_point_id": int(row["id"]),
            "raw_turn_id": int(row["raw_turn_id"]),
            "score": score,
            "verdict": verdict,
            "vector_eligible": 1 if verdict == "semantic_verified" else 0,
            "model_version": model_version,
            "scorer": scorer,
            "verify_source": "qsleep_repair",
            "point_snapshot": V.point_snapshot(row),
        })
    attempted = len(rows)
    repaired_ok = len(decisions)
    rate = repaired_ok / attempted if attempted > 0 else 1.0
    return {"attempted": attempted, "repaired_ok": repaired_ok, "rate": rate, "errors": errors, "decisions": decisions}


def harness_evidence(
    con: sqlite3.Connection,
    run_id: str,
    status: str,
    evidence: dict[str, Any],
) -> None:
    now = utc_now()
    con.execute(
        "INSERT INTO harness_evidence(run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id) VALUES (?, 'REPAIR', 'qsleep_repair_success_rate', ?, 'INFO', ?, ?, 'clm_qsleep_repair_loop', ?)",
        (run_id, status, json.dumps(evidence, sort_keys=True), now, run_id),
    )


def update_ledger(ledger_path: Path, group: dict[str, Any], decisions: list[dict[str, Any]]) -> None:
    """Append a repaired marker to the ledger. Does NOT delete existing entries."""
    entry = {
        "raw_ids": group["raw_ids"], "reason": group["reason"], "repaired_at": utc_now(),
        "repaired_rows": len(decisions), "event": "repaired",
    }
    with open(ledger_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n")


def run(args: argparse.Namespace) -> dict[str, Any]:
    if args.apply and args.scorer == "confidence_mock" and not getattr(args, "allow_mock_apply", False):
        raise RuntimeError("mock_apply_requires_allow_mock_apply")
    if args.apply and args.scorer != "confidence_mock" and not getattr(args, "allow_local_llm", False):
        raise RuntimeError("local_llm_requires_allow_local_llm")
    ledger_path = Path(args.ledger) if args.ledger else DEFAULT_LEDGER
    db_path = Path(args.db)
    run_id = f"{REPAIR_RUN_ID_PREFIX}_{int(time_mod.time())}"

    groups = read_failed_groups(ledger_path)
    if not groups:
        return {"ok": True, "mode": "dry_run" if not args.apply else "apply", "run_id": run_id, "groups_found": 0, "groups_repaired": 0}

    con = connect(db_path, readonly=not args.apply)
    total_attempted = 0
    total_repaired = 0
    total_errors = 0
    by_group: list[dict[str, Any]] = []

    for group in groups:
        raw_ids = group.get("raw_ids") or []
        if not raw_ids:
            continue
        rows = collect_repair_rows(con, raw_ids)
        if not rows:
            by_group.append({"raw_ids": raw_ids, "rows_found": 0, "skipped": True})
            continue
        result = repair_rows(con, rows, args.scorer, args)
        total_attempted += result["attempted"]
        total_repaired += result["repaired_ok"]
        total_errors += len(result["errors"])

        if args.apply and result["decisions"]:
            write_repair_decisions(con, result["decisions"], run_id)
            if LV is not None:
                try:
                    LV.index_vectors(con, limit=len(result["decisions"]))
                except Exception:
                    pass
            update_ledger(ledger_path, group, result["decisions"])

        by_group.append({
            "raw_ids": raw_ids, "rows_found": len(rows), "attempted": result["attempted"],
            "repaired_ok": result["repaired_ok"], "errors": len(result["errors"]),
        })

    rate = total_repaired / total_attempted if total_attempted > 0 else 1.0
    status = "PASS" if rate >= 0.80 else "WARN"

    if args.apply:
        evidence = {"attempted": total_attempted, "repaired_ok": total_repaired, "rate": round(rate, 4), "by_group": by_group}
        harness_evidence(con, run_id, status, evidence)
        con.commit()

    con.close()

    return {
        "ok": total_errors == 0, "partial": total_errors > 0 and total_repaired > 0,
        "mode": "apply" if args.apply else "dry_run", "run_id": run_id,
        "db": str(db_path), "groups_found": len(groups),
        "total_attempted": total_attempted, "total_repaired": total_repaired,
        "total_errors": total_errors, "repair_success_rate": round(rate, 4),
        "harness_status": status, "by_group": by_group,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="QSleep repair loop — re-verify infra-timeout groups")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--ledger", default=str(DEFAULT_LEDGER))
    parser.add_argument("--limit", type=int, default=200)
    parser.add_argument("--scorer", default="confidence_mock", choices=["confidence_mock", "local_qwen_server"])
    parser.add_argument("--qwen-server-url", default="http://127.0.0.1:8088")
    parser.add_argument("--qwen-server-model", default="qwen-local")
    parser.add_argument("--qwen-server-timeout-sec", type=int, default=120)
    parser.add_argument("--max-tokens", type=int, default=160)
    parser.add_argument("--allow-local-llm", action="store_true")
    parser.add_argument("--allow-mock-apply", action="store_true")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    if not args.apply:
        args.scorer = "confidence_mock"
    try:
        result = run(args)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc), "error_type": type(exc).__name__}, indent=2), flush=True)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
