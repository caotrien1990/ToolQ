"""Bounded observational reads: offline metrics and typed provenance, no COUNT/DDL."""
from __future__ import annotations

import json
import math
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from clm_lib.error_format import err_type_and_tail
from typing import Any

MAX_ARTIFACT_BYTES = 1024 * 1024

# The scheduled-readonly producer (scripts/metrics_snapshot.py, invoked by the
# distill runner) publishes metrics.json. Measured live rhythm: the Task Scheduler
# task ClaudeMemLibrarianDistill repeats every PT10M, so the real cadence is 10
# minutes. That trigger is not versioned in this repo (the installer only sets
# the action), so the cadence is a live-task fact, not something a reader can
# confirm from source alone.
#
# "Stale" must mean the producer missed its rhythm, not that the snapshot is
# minutes old. 1800s is three 10-minute cadences of grace: a healthy artifact
# stays fresh, a dead producer is always flagged. The threshold stays at 1800
# rather than 1.5 cadences (900s): tests/test_room_0309_observability.py pins
# 1200s and 1800s as fresh and 2400s as stale, and that pinned behavior wins over
# a tighter grace window. Change the constant only together with those pins.
#
# dashboard_publisher does NOT rewrite metrics.json on its ~60s cadence (commit
# dc3ceb2's message says otherwise; commit messages are immutable, so the
# correction lives here). dashboard_publisher.collect() only READS metrics.json
# (opens it "rb", bin/clm_lib/dashboard_publisher.py:511); interval=60 (Publisher
# __init__, :736) is an in-memory snapshot refresh. metrics_snapshot.py is the
# only writer.
STALE_AFTER_SECONDS = 1800


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def number(value: Any) -> float | int | None:
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def stamp_age_seconds(stamp: Any, now: datetime | None = None) -> float | None:
    """Seconds since a tz-aware ISO stamp. A naive stamp has no knowable zone, so no age."""
    if not isinstance(stamp, str):
        return None
    try:
        parsed = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return ((now or datetime.now(timezone.utc)) - parsed).total_seconds()


def _journal_mode_from_header(db_path: Path) -> str | None:
    """Report the file format without opening a SQLite connection."""
    try:
        with db_path.open("rb") as handle:
            header = handle.read(20)
    except OSError:
        return None
    if len(header) != 20 or header[:16] != b"SQLite format 3\x00":
        return None
    versions = header[18:20]
    if versions == b"\x02\x02":
        return "wal"
    if versions == b"\x01\x01":
        return "rollback"
    return None


def snapshot(home: Path, *, now: datetime | None = None) -> dict[str, Any]:
    """Only the scheduled snapshot is read; opening a UI tab never scans SQL."""
    result: dict[str, Any] = {"ok": True, "result": "observability", "read_only": True,
        "status": "unknown", "stale": True, "generated_at": None, "observed_at": utc_now(), "journal_mode": _journal_mode_from_header(home / "librarian.db"),
        "counts": {}, "coverage": {}, "quality": {}, "review": {}, "zones": [],
        "source_breakdown": [], "contamination": {}, "degraded": []}
    try:
        with (home / "metrics" / "metrics.json").open("rb") as file:
            raw = file.read(MAX_ARTIFACT_BYTES + 1)
        if len(raw) > MAX_ARTIFACT_BYTES:
            raise ValueError("METRICS_ARTIFACT_TOO_LARGE")
        data = json.loads(raw)
        if not isinstance(data, dict) or not isinstance(data.get("db"), dict):
            raise ValueError("METRICS_ARTIFACT_SCHEMA")
        stamp = data.get("ts_utc")
        age = stamp_age_seconds(stamp, now)
        result.update(generated_at=stamp, age_seconds=age, stale=age is None or age < 0 or age > STALE_AFTER_SECONDS,
                      run_id=data.get("run_id"), measurement_contract=data.get("measurement_contract"))
        result["counts"] = {name: number((data["db"].get(name) or {}).get("rowcount"))
                            for name in ("raw_turns", "distilled_points", "rag_chunks")}
        cov = data.get("coverage") or {}
        def ratio(numerator, denominator):
            n, d = number(numerator), number(denominator)
            valid = n is not None and d is not None and 0 <= n <= d and d > 0
            return {"numerator": n, "denominator": d, "ratio": n / d if valid and n is not None and d is not None else None,
                    "status": "measured" if valid else "unknown"}
        # Do not infer a raw->point funnel by dividing rows from different entities.
        result["coverage"] = {"raw_to_distilled": ratio(None, None),
            "distilled_to_rag": ratio(None, None),
            "rag_to_vector": ratio(cov.get("_vector_chunks"), cov.get("_total_chunks")),
            "point_verify_status": ratio(cov.get("_verified_points"), cov.get("_total_points"))}
        quality = data.get("quality") or {}
        result["quality"] = {}
        for key in ("suspect_ratio", "encoding", "language"):
            metric = quality.get(key)
            metric = metric if isinstance(metric, dict) else {}
            measured = ratio(metric.get("numerator"), metric.get("denominator"))
            measured.update(population=metric.get("population"), definition=metric.get("definition"))
            result["quality"][key] = measured
        result["quality"]["backlog_age_days"] = number(quality.get("backlog_age_days"))
        result["counts"]["vector_chunks"] = number(cov.get("_vector_chunks"))
        context = data.get("context")
        result["context"] = dict(context if isinstance(context, dict) else {},
                                 zone="*", observation_policy_version="observability-v2")
        for key in ("review", "contamination"):
            result[key] = data.get(key) if isinstance(data.get(key), dict) else {}
        for key in ("zones", "source_breakdown"):
            result[key] = [row for row in data.get(key, []) if isinstance(row, dict)] if isinstance(data.get(key), list) else []
        result["degraded"] = list(cov.get("degraded") or []) + list(data.get("degraded") or [])
        result["degraded"].extend("quality_" + key + "_unknown" for key in
                                  ("suspect_ratio", "encoding", "language")
                                  if result["quality"][key]["status"] == "unknown")
        if data.get("measurement_contract") != "S2.3-R4":
            result["degraded"].append("legacy_metrics_contract")
        result["status"] = "stale" if result["stale"] else "degraded" if result["degraded"] else "snapshot"
    except (OSError, ValueError, TypeError, AttributeError, OverflowError) as exc:
        result.update(status="unknown", stale=True)
        result["degraded"] = [err_type_and_tail(exc, 160).replace(": ", ":", 1)]
    return result


def provenance(conn: sqlite3.Connection, body: dict[str, Any]) -> dict[str, Any]:
    """Resolve a bounded page or explicit typed IDs; absent/dead ancestry stays visible."""
    stamp = utc_now()
    deadline = time.monotonic() + 1.0
    conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
    old_factory = conn.row_factory
    conn.row_factory = sqlite3.Row
    own_transaction = not conn.in_transaction
    result: dict[str, Any] = {"ok": True, "result": "provenance", "generated_at": stamp,
                              "read_only": True, "items": [], "partial": False, "degraded": []}
    try:
        if own_transaction:
            conn.execute("BEGIN")
        refs = body.get("refs")
        if refs is None:
            limit = max(1, min(30, int(body.get("limit") or 30)))
            before = int(body.get("before_id") or 9223372036854775807)
            refs = [{"kind": "point", "id": row[0]} for row in conn.execute(
                "SELECT id FROM distilled_points WHERE id<? ORDER BY id DESC LIMIT ?", (before, limit))]
        if not isinstance(refs, list) or len(refs) > 30:
            raise ValueError("PROVENANCE_REFS_LIMIT")
        tables = {"raw": "raw_turns", "point": "distilled_points", "chunk": "rag_chunks"}
        fields = {"id","raw_turn_id","point_id","deleted_at","subject","point","verify_status",
                  "qwen_verify_status","vector_eligible","rag_indexed","page","bbox","image_id",
                  "source_path","source_type","source_line_start","source_line_end","zone","project",
                  "source_sha256","prompt_sha256"}
        columns = {}
        def lookup(table, ident):
            if table not in columns:
                present = {r[1] for r in conn.execute("PRAGMA table_info("+table+")")}
                columns[table] = sorted(present & fields)
            if "id" not in columns[table]:
                raise ValueError("PROVENANCE_SCHEMA_MISSING:"+table)
            select = ",".join('substr("'+c+'",1,2000) AS "'+c+'"' if c in
                {"subject","point","source_path","bbox"} else '"'+c+'"' for c in columns[table])
            return conn.execute("SELECT "+select+" FROM "+table+" WHERE id=?",(ident,)).fetchone()
        for ref in refs:
            if not isinstance(ref, dict) or ref.get("kind") not in tables or isinstance(ref.get("id"), bool):
                raise ValueError("PROVENANCE_TYPED_REF_REQUIRED")
            raw_ident = ref.get("id")
            if not isinstance(raw_ident, (str, int)) or not str(raw_ident).isascii() or not str(raw_ident).isdigit():
                raise ValueError("PROVENANCE_ID_INVALID")
            kind, ident = ref["kind"], int(raw_ident)
            if not 1 <= ident <= 9223372036854775807:
                raise ValueError("PROVENANCE_ID_INVALID")
            row = lookup(tables[kind], ident)
            item: dict[str, Any] = {"ref": {"kind": kind, "id": ident}, "id": ident,
                "resolvable": False, "reason": "missing", "source_sha256": None}
            if row is not None:
                value = dict(row)
                raw_id = ident if kind == "raw" else value.get("raw_turn_id")
                raw = row if kind == "raw" else lookup("raw_turns", raw_id)
                raw_value = dict(raw) if raw is not None else {}
                parent = None
                if kind == "chunk":
                    parent = lookup("distilled_points", value.get("point_id"))
                parent_value = dict(parent) if parent is not None else {}
                valid_parent = kind != "chunk" or (parent is not None and
                    not parent_value.get("deleted_at") and parent_value.get("raw_turn_id") == raw_id)
                alive = not value.get("deleted_at") and raw is not None and not raw_value.get("deleted_at") and valid_parent
                for key in ("subject", "point", "verify_status", "qwen_verify_status", "vector_eligible",
                            "rag_indexed", "page", "bbox", "image_id"):
                    item[key] = value.get(key)
                for key in ("source_path", "source_type", "source_line_start", "source_line_end", "zone", "project"):
                    item[key] = value.get(key) if value.get(key) is not None else raw_value.get(key)
                item.update(raw_turn_id=raw_id, resolvable=alive,
                            reason="resolved" if alive else "dead_or_missing_ancestor",
                            source_sha256=raw_value.get("source_sha256"),
                            content_sha256=raw_value.get("prompt_sha256"))
            result["items"].append(item)
        result["measured"] = {"sample": len(result["items"]),
            "resolved": sum(item["resolvable"] for item in result["items"]),
            "failed": sum(not item["resolvable"] for item in result["items"])}
        result["partial"] = result["measured"]["failed"] > 0
        if result["partial"]:
            result["degraded"].append("unresolved_ancestry")
        result["next_before_id"] = min((item["id"] for item in result["items"]), default=None)
    except (sqlite3.Error, ValueError, TypeError, KeyError, OverflowError) as exc:
        result.update(ok=False, partial=True)
        result["degraded"].append(err_type_and_tail(exc, 200).replace(": ", ":", 1))
    finally:
        result["measured"] = {"sample": len(result["items"]),
            "resolved": sum(bool(item["resolvable"]) for item in result["items"]),
            "failed": sum(not item["resolvable"] for item in result["items"])}
        conn.set_progress_handler(None, 0)
        conn.row_factory = old_factory
        if own_transaction and conn.in_transaction:
            conn.rollback()
    return result
