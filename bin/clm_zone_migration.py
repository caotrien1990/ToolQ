#!/usr/bin/env python3
"""Manifest-driven staged migration of ToolQ raw-turn zones.

Dry-run is the default and opens the database read-only. Apply updates
``raw_turns.zone`` and ``zone_index`` in one SQLite transaction. This module
never discovers records implicitly: every rule must contain at least one
explicit supported filter.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from clm_lib.sql_identifiers import quote_ident

SCHEMA_VERSION = "toolq-zone-migration.v1"
AUDIT_VERSION = "toolq-zone-migration-audit.v1"
DEFAULT_DB = Path(__file__).resolve().parents[1] / "librarian.db"
FILTER_KEYS = ("explicit_ids", "source_prefixes", "writers", "projects", "current_zones")
SAMPLE_LIMIT_MAX = 100


class ManifestError(ValueError):
    """Raised when a migration manifest does not satisfy the v1 contract."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _nonempty_strings(value: Any, field: str) -> list[str]:
    if not isinstance(value, list) or not value or not all(isinstance(item, str) and item.strip() for item in value):
        raise ManifestError(f"{field} must be a non-empty array of non-empty strings")
    return [item.strip() for item in value]


def validate_manifest(data: Any) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise ManifestError("manifest must be a JSON object")
    if data.get("schema_version") != SCHEMA_VERSION:
        raise ManifestError(f"schema_version must be {SCHEMA_VERSION!r}")
    migration_id = data.get("migration_id")
    if not isinstance(migration_id, str) or not migration_id.strip():
        raise ManifestError("migration_id must be a non-empty string")
    sample_limit = data.get("sample_limit", 10)
    if not isinstance(sample_limit, int) or isinstance(sample_limit, bool) or not 1 <= sample_limit <= SAMPLE_LIMIT_MAX:
        raise ManifestError(f"sample_limit must be an integer from 1 to {SAMPLE_LIMIT_MAX}")
    rules = data.get("rules")
    if not isinstance(rules, list) or not rules:
        raise ManifestError("rules must be a non-empty array")

    seen_rule_ids: set[str] = set()
    normalized_rules: list[dict[str, Any]] = []
    for position, raw_rule in enumerate(rules):
        field = f"rules[{position}]"
        if not isinstance(raw_rule, dict):
            raise ManifestError(f"{field} must be an object")
        rule_id = raw_rule.get("id")
        if not isinstance(rule_id, str) or not rule_id.strip():
            raise ManifestError(f"{field}.id must be a non-empty string")
        rule_id = rule_id.strip()
        if rule_id in seen_rule_ids:
            raise ManifestError(f"duplicate rule id: {rule_id}")
        seen_rule_ids.add(rule_id)

        filters = raw_rule.get("filters")
        if not isinstance(filters, dict):
            raise ManifestError(f"{field}.filters must be an object")
        unknown_filters = sorted(set(filters) - set(FILTER_KEYS) - {"include_soft_deleted"})
        if unknown_filters:
            raise ManifestError(f"{field}.filters has unsupported keys: {unknown_filters}")
        normalized_filters: dict[str, Any] = {}
        for key in FILTER_KEYS:
            if key not in filters:
                continue
            if key == "explicit_ids":
                values = filters[key]
                if not isinstance(values, list) or not values or not all(
                    isinstance(item, int) and not isinstance(item, bool) and item > 0 for item in values
                ):
                    raise ManifestError(f"{field}.filters.explicit_ids must be a non-empty array of positive integers")
                normalized_filters[key] = list(dict.fromkeys(values))
            else:
                normalized_filters[key] = list(dict.fromkeys(_nonempty_strings(filters[key], f"{field}.filters.{key}")))
        if not normalized_filters:
            raise ManifestError(f"{field}.filters must include at least one explicit selector")
        include_deleted = filters.get("include_soft_deleted", False)
        if not isinstance(include_deleted, bool):
            raise ManifestError(f"{field}.filters.include_soft_deleted must be boolean")
        normalized_filters["include_soft_deleted"] = include_deleted

        destination = raw_rule.get("destination")
        if not isinstance(destination, dict):
            raise ManifestError(f"{field}.destination must be an object")
        zone = destination.get("zone")
        subzone = destination.get("subzone")
        if not isinstance(zone, str) or not zone.strip():
            raise ManifestError(f"{field}.destination.zone must be a non-empty string")
        if subzone is not None and (not isinstance(subzone, str) or not subzone.strip()):
            raise ManifestError(f"{field}.destination.subzone must be null or a non-empty string")
        normalized_rules.append(
            {
                "id": rule_id,
                "description": str(raw_rule.get("description", "")),
                "filters": normalized_filters,
                "destination": {"zone": zone.strip(), "subzone": subzone.strip() if subzone else None},
            }
        )
    return {
        "schema_version": SCHEMA_VERSION,
        "migration_id": migration_id.strip(),
        "description": str(data.get("description", "")),
        "sample_limit": sample_limit,
        "rules": normalized_rules,
    }


def load_manifest(path: Path) -> tuple[dict[str, Any], str]:
    raw = path.read_bytes()
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ManifestError(f"invalid manifest JSON: {exc}") from exc
    return validate_manifest(data), hashlib.sha256(raw).hexdigest()


def connect_database(path: Path, readonly: bool) -> sqlite3.Connection:
    if readonly:
        con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
        con.execute("PRAGMA query_only=ON")
    else:
        con = sqlite3.connect(path, timeout=60)
        try:
            con.execute("PRAGMA busy_timeout=60000")
        except Exception:
            con.close()
            raise
    con.row_factory = sqlite3.Row
    return con


def _table_columns(con: sqlite3.Connection, table: str) -> set[str]:
    return {str(row[1]) for row in con.execute(f"PRAGMA table_info({quote_ident(table)})")}


def validate_database(con: sqlite3.Connection) -> None:
    required = {
        "raw_turns": {"id", "writer", "project", "source_path", "created_at", "zone", "deleted_at"},
        "zone_index": {"raw_turn_id", "zone", "subzone", "ingested_at"},
        "zones": {"name", "subzones_json"},
    }
    for table, columns in required.items():
        actual = _table_columns(con, table)
        if not actual:
            raise RuntimeError(f"missing_table:{table}")
        missing = sorted(columns - actual)
        if missing:
            raise RuntimeError(f"missing_columns:{table}:{','.join(missing)}")


def _rule_where(rule: dict[str, Any], include_deleted_clause: bool = True) -> tuple[str, list[Any]]:
    filters = rule["filters"]
    clauses: list[str] = []
    params: list[Any] = []
    column_by_filter = {
        "explicit_ids": "r.id",
        "writers": "r.writer",
        "projects": "r.project",
        "current_zones": "r.zone",
    }
    for key, column in column_by_filter.items():
        values = filters.get(key)
        if values:
            clauses.append(f"{column} IN ({','.join('?' for _ in values)})")
            params.extend(values)
    prefixes = filters.get("source_prefixes")
    if prefixes:
        clauses.append("(" + " OR ".join("r.source_path LIKE ? ESCAPE '\\'" for _ in prefixes) + ")")
        params.extend(_like_prefix(prefix) for prefix in prefixes)
    if include_deleted_clause and not filters["include_soft_deleted"]:
        clauses.append("r.deleted_at IS NULL")
    return " AND ".join(clauses), params


def _like_prefix(prefix: str) -> str:
    escaped = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return escaped + "%"


def _matching_rows(con: sqlite3.Connection, rule: dict[str, Any], include_deleted_clause: bool = True) -> list[sqlite3.Row]:
    where, params = _rule_where(rule, include_deleted_clause=include_deleted_clause)
    return list(
        con.execute(
            "SELECT r.id, r.writer, r.project, r.source_path, r.created_at, r.zone, r.deleted_at "
            f"FROM raw_turns r WHERE {where} ORDER BY r.id",
            params,
        )
    )


def _index_matches(con: sqlite3.Connection, raw_id: int, zone: str, subzone: str | None) -> bool:
    rows = con.execute(
        "SELECT zone, subzone FROM zone_index WHERE raw_turn_id=? ORDER BY zone",
        (raw_id,),
    ).fetchall()
    return len(rows) == 1 and rows[0]["zone"] == zone and rows[0]["subzone"] == subzone


def _subzone_state(con: sqlite3.Connection, zone: str, subzone: str | None) -> tuple[bool, bool]:
    row = con.execute("SELECT subzones_json FROM zones WHERE name=?", (zone,)).fetchone()
    if row is None:
        return False, False
    if subzone is None:
        return True, True
    try:
        values = json.loads(row["subzones_json"] or "[]")
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid_subzones_json:{zone}") from exc
    if not isinstance(values, list):
        raise RuntimeError(f"invalid_subzones_json:{zone}")
    return True, subzone in values


def build_plan(con: sqlite3.Connection, manifest: dict[str, Any]) -> dict[str, Any]:
    validate_database(con)
    sample_limit = manifest["sample_limit"]
    assignments: dict[int, dict[str, Any]] = {}
    conflicts: list[dict[str, Any]] = []
    rule_results: list[dict[str, Any]] = []
    destinations: dict[tuple[str, str | None], dict[str, bool]] = {}

    for rule in manifest["rules"]:
        zone = rule["destination"]["zone"]
        subzone = rule["destination"]["subzone"]
        zone_exists, subzone_registered = _subzone_state(con, zone, subzone)
        destinations[(zone, subzone)] = {
            "zone_exists": zone_exists,
            "subzone_registered": subzone_registered,
        }
        all_rows = _matching_rows(con, rule, include_deleted_clause=False)
        rows = all_rows if rule["filters"]["include_soft_deleted"] else [row for row in all_rows if row["deleted_at"] is None]
        skipped_deleted = 0 if rule["filters"]["include_soft_deleted"] else len(all_rows) - len(rows)
        would_move = 0
        already_current = 0
        samples: list[dict[str, Any]] = []
        for row in rows:
            needs_change = row["zone"] != zone or not _index_matches(con, int(row["id"]), zone, subzone)
            if needs_change:
                would_move += 1
            else:
                already_current += 1
            if len(samples) < sample_limit:
                samples.append(
                    {
                        "id": int(row["id"]),
                        "source_path": row["source_path"],
                        "current_zone": row["zone"],
                        "destination_zone": zone,
                        "destination_subzone": subzone,
                        "would_change": needs_change,
                    }
                )
            assignment = {
                "raw_id": int(row["id"]),
                "zone": zone,
                "subzone": subzone,
                "created_at": row["created_at"],
                "rule_id": rule["id"],
                "needs_change": needs_change,
            }
            prior = assignments.get(assignment["raw_id"])
            if prior and (prior["zone"], prior["subzone"]) != (zone, subzone):
                conflicts.append(
                    {
                        "id": assignment["raw_id"],
                        "rule_ids": [prior["rule_id"], rule["id"]],
                        "destinations": [
                            {"zone": prior["zone"], "subzone": prior["subzone"]},
                            {"zone": zone, "subzone": subzone},
                        ],
                    }
                )
            elif prior is None:
                assignments[assignment["raw_id"]] = assignment
        rule_results.append(
            {
                "id": rule["id"],
                "destination": rule["destination"],
                "counts": {
                    "matched": len(rows),
                    "would_change": would_move,
                    "already_current": already_current,
                    "soft_deleted_skipped": skipped_deleted,
                },
                "samples": samples,
            }
        )

    unique_conflicts = {item["id"]: item for item in conflicts}
    return {
        "rules": rule_results,
        "assignments": list(assignments.values()),
        "destinations": [
            {"zone": zone, "subzone": subzone, **state}
            for (zone, subzone), state in destinations.items()
        ],
        "conflicts": list(unique_conflicts.values()),
    }


def _register_subzone(con: sqlite3.Connection, zone: str, subzone: str | None) -> bool:
    row = con.execute("SELECT subzones_json FROM zones WHERE name=?", (zone,)).fetchone()
    if row is None:
        raise RuntimeError(f"destination_zone_not_found:{zone}")
    if subzone is None:
        return False
    try:
        values = json.loads(row["subzones_json"] or "[]")
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid_subzones_json:{zone}") from exc
    if not isinstance(values, list):
        raise RuntimeError(f"invalid_subzones_json:{zone}")
    if subzone in values:
        return False
    values.append(subzone)
    con.execute("UPDATE zones SET subzones_json=? WHERE name=?", (json.dumps(values, ensure_ascii=False), zone))
    return True


def apply_plan(
    con: sqlite3.Connection,
    plan: dict[str, Any],
    fault_injector: Callable[[str, sqlite3.Connection], None] | None = None,
) -> dict[str, int]:
    missing_zones = sorted({item["zone"] for item in plan["destinations"] if not item["zone_exists"]})
    if missing_zones:
        raise RuntimeError(f"destination_zones_not_found:{','.join(missing_zones)}")
    if plan["conflicts"]:
        raise RuntimeError(f"conflicting_assignments:{len(plan['conflicts'])}")
    counts = {"raw_turns_updated": 0, "zone_index_synced": 0, "subzones_registered": 0}
    con.execute("BEGIN IMMEDIATE")
    try:
        for destination in plan["destinations"]:
            if _register_subzone(con, destination["zone"], destination["subzone"]):
                counts["subzones_registered"] += 1
        if fault_injector:
            fault_injector("after_subzone_registration", con)
        for assignment in plan["assignments"]:
            if not assignment["needs_change"]:
                continue
            cursor = con.execute(
                "UPDATE raw_turns SET zone=? WHERE id=?",
                (assignment["zone"], assignment["raw_id"]),
            )
            counts["raw_turns_updated"] += cursor.rowcount
            if fault_injector:
                fault_injector("after_raw_update", con)
            con.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (assignment["raw_id"],))
            con.execute(
                "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?)",
                (
                    assignment["raw_id"],
                    assignment["zone"],
                    assignment["subzone"],
                    assignment["created_at"] or utc_now(),
                ),
            )
            counts["zone_index_synced"] += 1
            if fault_injector:
                fault_injector("after_index_sync", con)
        con.commit()
    except Exception:
        con.rollback()
        raise
    return counts


def create_backup(source_path: Path, requested: str) -> Path:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    target = Path(requested) if requested != "auto" else source_path.with_name(f"{source_path.name}.zone-migration-{timestamp}.bak")
    if target.resolve() == source_path.resolve():
        raise ValueError("backup path must differ from database path")
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        raise FileExistsError(str(target))
    with connect_database(source_path, readonly=True) as source, sqlite3.connect(target) as backup:
        source.backup(backup)
    with sqlite3.connect(target) as check:
        integrity = str(check.execute("PRAGMA integrity_check").fetchone()[0])
    if integrity != "ok":
        target.unlink(missing_ok=True)
        raise RuntimeError(f"backup_integrity_check_failed:{integrity}")
    return target


def _audit_envelope(
    *,
    mode: str,
    db: Path,
    manifest_path: Path,
    manifest_hash: str,
    manifest: dict[str, Any],
    plan: dict[str, Any],
    started_at: str,
    backup_path: Path | None,
    mutations: dict[str, int],
) -> dict[str, Any]:
    assignments = plan["assignments"]
    return {
        "schema_version": AUDIT_VERSION,
        "report_type": "staged_zone_migration",
        "ok": not plan["conflicts"] and all(item["zone_exists"] for item in plan["destinations"]),
        "mode": mode,
        "started_at": started_at,
        "finished_at": utc_now(),
        "scope": {"database": str(db.resolve()), "soft_deleted_default": "skip"},
        "provenance": {
            "migration_id": manifest["migration_id"],
            "manifest": str(manifest_path.resolve()),
            "manifest_sha256": manifest_hash,
        },
        "backup": {"created": backup_path is not None, "path": str(backup_path.resolve()) if backup_path else None},
        "summary": {
            "rules": len(plan["rules"]),
            "unique_matched": len(assignments),
            "would_change": sum(1 for item in assignments if item["needs_change"]),
            "already_current": sum(1 for item in assignments if not item["needs_change"]),
            "soft_deleted_skipped": sum(item["counts"]["soft_deleted_skipped"] for item in plan["rules"]),
            "conflicts": len(plan["conflicts"]),
            **mutations,
        },
        "destinations": plan["destinations"],
        "results": plan["rules"],
        "conflicts": plan["conflicts"],
    }


def run(
    args: argparse.Namespace,
    fault_injector: Callable[[str, sqlite3.Connection], None] | None = None,
) -> dict[str, Any]:
    started_at = utc_now()
    db = Path(args.db)
    manifest_path = Path(args.manifest)
    if not db.is_file():
        raise FileNotFoundError(str(db))
    if not manifest_path.is_file():
        raise FileNotFoundError(str(manifest_path))
    if bool(args.apply) == bool(args.dry_run):
        raise ValueError("choose exactly one of --dry-run or --apply")
    if args.backup and not args.apply:
        raise ValueError("--backup is only valid with --apply")
    manifest, manifest_hash = load_manifest(manifest_path)
    backup_path: Path | None = None
    mode = "apply" if args.apply else "dry_run"

    if args.dry_run:
        with connect_database(db, readonly=True) as con:
            plan = build_plan(con, manifest)
        mutations = {"raw_turns_updated": 0, "zone_index_synced": 0, "subzones_registered": 0}
    else:
        if args.backup:
            backup_path = create_backup(db, args.backup)
        with connect_database(db, readonly=False) as con:
            plan = build_plan(con, manifest)
            mutations = apply_plan(con, plan, fault_injector=fault_injector)

    return _audit_envelope(
        mode=mode,
        db=db,
        manifest_path=manifest_path,
        manifest_hash=manifest_hash,
        manifest=manifest,
        plan=plan,
        started_at=started_at,
        backup_path=backup_path,
        mutations=mutations,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="ToolQ staged raw-turn zone migration")
    parser.add_argument("--db", default=str(DEFAULT_DB), help="SQLite database (use a fixture/copy for validation)")
    parser.add_argument("--manifest", required=True, help="v1 zone migration manifest JSON")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="plan with a read-only database connection")
    mode.add_argument("--apply", action="store_true", help="apply the plan in one transaction")
    parser.add_argument(
        "--backup",
        nargs="?",
        const="auto",
        metavar="PATH",
        help="before apply, create and integrity-check a SQLite backup (automatic path when PATH omitted)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = run(args)
    except Exception as exc:
        print(
            json.dumps(
                {
                    "schema_version": AUDIT_VERSION,
                    "report_type": "staged_zone_migration",
                    "ok": False,
                    "error": {"type": type(exc).__name__, "message": str(exc)},
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
