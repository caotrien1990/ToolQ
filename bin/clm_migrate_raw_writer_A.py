#!/usr/bin/env python3
"""Add writer ``A`` to the existing raw_turns writer CHECK constraint.

SQLite cannot alter a CHECK constraint in place, so this migration rebuilds the
existing table from its own schema.  No column list or index definition is
hard-coded; newer columns and named indexes are retained.
"""
from __future__ import annotations

import argparse
import re
import sqlite3
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_HOME = Path.home() / ".claude-mem"
TEMP_TABLE = "__raw_turns_writer_a_mig"
FaultInjector = Callable[[str, sqlite3.Connection], None]

_CREATE_TABLE_RE = re.compile(
    r"^(?P<prefix>\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?)"
    r"(?P<name>raw_turns|\"raw_turns\"|`raw_turns`|\[raw_turns\])",
    re.IGNORECASE,
)
_WRITER_CHECK_RE = re.compile(
    r"(?P<open>CHECK\s*\(\s*(?:writer|\"writer\"|`writer`|\[writer\])"
    r"\s+IN\s*\()(?P<values>(?:[^'\)]|'(?:''|[^'])*')*)(?P<close>\)\s*\))",
    re.IGNORECASE,
)
_SQL_STRING_RE = re.compile(r"'((?:''|[^'])*)'")


def _default_db() -> Path:
    import os

    return Path(os.environ.get("CLAUDE_MEM_HOME", str(DEFAULT_HOME))) / "librarian.db"


def _checked_schema(schema: str, table_name: str) -> tuple[str, bool]:
    """Return the schema with ``A`` added and whether a change is needed."""
    matches = list(_WRITER_CHECK_RE.finditer(schema))
    if len(matches) != 1:
        raise RuntimeError("expected_one_raw_turns_writer_check")
    match = matches[0]
    allowed = [value.replace("''", "'") for value in _SQL_STRING_RE.findall(match.group("values"))]
    if "A" in allowed:
        return schema, False
    values = match.group("values").rstrip()
    separator = "," if not values else ", "
    replacement = match.group("open") + values + separator + "'A'" + match.group("close")
    updated = schema[: match.start()] + replacement + schema[match.end() :]
    table_match = _CREATE_TABLE_RE.match(updated)
    if not table_match:
        raise RuntimeError("unsupported_raw_turns_create_sql")
    updated = (
        updated[: table_match.start("name")]
        + '"' + table_name.replace('"', '""') + '"'
        + updated[table_match.end("name") :]
    )
    return updated, True


def _quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _integrity_errors(conn: sqlite3.Connection) -> list[str]:
    return [str(row[0]) for row in conn.execute("PRAGMA integrity_check") if str(row[0]).lower() != "ok"]


def _foreign_key_errors(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in conn.execute("PRAGMA foreign_key_check")]


def create_backup(source: Path, target: Path | None = None) -> Path:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    backup = target or source.with_name(f"{source.name}.writer-A-{timestamp}.bak")
    if backup.resolve() == source.resolve():
        raise ValueError("backup path must differ from database path")
    if backup.exists():
        raise FileExistsError(str(backup))
    backup.parent.mkdir(parents=True, exist_ok=True)
    try:
        with sqlite3.connect(source) as source_conn, sqlite3.connect(backup) as backup_conn:
            source_conn.backup(backup_conn)
        with sqlite3.connect(backup) as check:
            errors = _integrity_errors(check)
            if errors:
                raise RuntimeError(f"backup_integrity_check_failed:{errors[:3]}")
    except Exception:
        backup.unlink(missing_ok=True)
        raise
    return backup


def migrate(
    db_path: str | Path,
    *,
    backup_path: str | Path | None = None,
    fault_injector: FaultInjector | None = None,
) -> dict[str, Any]:
    """Migrate one database, raising on any validation or migration failure.

    ``fault_injector`` is a test hook called at named stages while the migration
    transaction is open.  Raising from it proves that the complete rebuild is
    rolled back.
    """
    db = Path(db_path)
    if not db.is_file():
        raise FileNotFoundError(str(db))

    with sqlite3.connect(db) as inspect_conn:
        row = inspect_conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='raw_turns'"
        ).fetchone()
        if not row or not row[0]:
            raise RuntimeError("raw_turns_table_not_found")
        _, needed = _checked_schema(str(row[0]), TEMP_TABLE)
    if not needed:
        return {"status": "already_migrated", "changed": False, "backup": None}

    conn = sqlite3.connect(db, timeout=60, isolation_level=None)
    backup: Path | None = None
    try:
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute("BEGIN IMMEDIATE")
        try:
            # Hold the writer lock across backup and migration. Otherwise a row
            # committed between these steps would be migrated but absent from the
            # advertised pre-migration backup.
            if fault_injector:
                fault_injector("before_backup", conn)
            backup = create_backup(db, Path(backup_path) if backup_path is not None else None)
            schema_row = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='raw_turns'"
            ).fetchone()
            if not schema_row or not schema_row[0]:
                raise RuntimeError("raw_turns_table_not_found")
            create_sql, still_needed = _checked_schema(str(schema_row[0]), TEMP_TABLE)
            if not still_needed:
                conn.rollback()
                return {"status": "already_migrated", "changed": False, "backup": str(backup)}
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name=?", (TEMP_TABLE,)
            ).fetchone():
                raise RuntimeError(f"temporary_table_exists:{TEMP_TABLE}")

            initial_integrity = _integrity_errors(conn)
            if initial_integrity:
                raise RuntimeError(f"source_integrity_check_failed:{initial_integrity[:3]}")
            initial_fk = _foreign_key_errors(conn)
            if initial_fk:
                raise RuntimeError(f"source_foreign_key_check_failed:{initial_fk[:3]}")

            schema_objects = [
                str(item[0])
                for item in conn.execute(
                    "SELECT sql FROM sqlite_master "
                    "WHERE type IN ('index','trigger') AND tbl_name='raw_turns' "
                    "AND sql IS NOT NULL ORDER BY CASE type WHEN 'index' THEN 0 ELSE 1 END, name"
                )
            ]
            columns = [
                str(item[1])
                for item in conn.execute("PRAGMA table_xinfo(raw_turns)")
                if int(item[6]) == 0
            ]
            if not columns:
                raise RuntimeError("raw_turns_has_no_copyable_columns")
            quoted_columns = ", ".join(_quote_identifier(column) for column in columns)
            before_count = int(conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0])
            sequence_row = conn.execute(
                "SELECT seq FROM sqlite_sequence WHERE name='raw_turns'"
            ).fetchone()
            sequence_floor = int(sequence_row[0]) if sequence_row else None

            conn.execute(create_sql)
            conn.execute(
                f"INSERT INTO {_quote_identifier(TEMP_TABLE)} ({quoted_columns}) "
                f"SELECT {quoted_columns} FROM raw_turns"
            )
            if fault_injector:
                fault_injector("after_copy", conn)
            conn.execute("DROP TABLE raw_turns")
            conn.execute(
                f"ALTER TABLE {_quote_identifier(TEMP_TABLE)} RENAME TO raw_turns"
            )
            for statement in schema_objects:
                conn.execute(statement)
            if sequence_floor is not None:
                current_row = conn.execute(
                    "SELECT seq FROM sqlite_sequence WHERE name='raw_turns'"
                ).fetchone()
                current = int(current_row[0]) if current_row else 0
                floor = max(sequence_floor, current)
                if current_row:
                    conn.execute(
                        "UPDATE sqlite_sequence SET seq=? WHERE name='raw_turns'", (floor,)
                    )
                else:
                    conn.execute(
                        "INSERT INTO sqlite_sequence(name, seq) VALUES('raw_turns', ?)",
                        (floor,),
                    )
            if fault_injector:
                fault_injector("after_rebuild", conn)

            after_count = int(conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0])
            if after_count != before_count:
                raise RuntimeError(f"raw_turns_count_changed:{before_count}->{after_count}")
            integrity = _integrity_errors(conn)
            if integrity:
                raise RuntimeError(f"integrity_check_failed:{integrity[:3]}")
            fk_errors = _foreign_key_errors(conn)
            if fk_errors:
                raise RuntimeError(f"foreign_key_check_failed:{fk_errors[:3]}")
            if fault_injector:
                fault_injector("before_commit", conn)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    finally:
        conn.close()

    return {
        "status": "migrated",
        "changed": True,
        "rows": after_count,
        "backup": str(backup) if backup is not None else None,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("db", nargs="?", default=str(_default_db()))
    parser.add_argument("--backup", help="explicit backup destination")
    args = parser.parse_args(argv)
    try:
        result = migrate(args.db, backup_path=args.backup)
    except Exception as exc:
        print(f"FAIL {exc}")
        return 1
    if result["changed"]:
        print(f"OK migrated rows={result['rows']} backup={result['backup']}")
    else:
        print("Already migrated (CHECK has A). No-op.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
