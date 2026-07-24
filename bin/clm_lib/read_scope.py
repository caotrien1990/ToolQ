"""Shared read-only zone scope helpers.

The effective zone is the live zone_index assignment when one exists, with the
legacy raw_turns.zone value used only as a compatibility fallback.
"""
from __future__ import annotations

import sqlite3
from typing import Any


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name=?",
        (table,),
    ).fetchone() is not None


def table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    if not table_exists(conn, table):
        return set()
    return {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")}


def normalize_zone(value: Any) -> str | None:
    zone = str(value or "").strip().upper()
    return zone or None


def effective_zone_sql(
    conn: sqlite3.Connection,
    *,
    raw_alias: str = "rt",
    raw_id_sql: str | None = None,
) -> tuple[str, str]:
    """Return SQL expressions for effective zone and subzone.

    Expressions are correlated to ``raw_alias`` unless ``raw_id_sql`` is
    supplied. They never mutate or migrate an older database.
    """
    raw_cols = table_columns(conn, "raw_turns")
    fallback = (
        f"COALESCE(NULLIF(UPPER(TRIM({raw_alias}.zone)),''),'Z3')"
        if "zone" in raw_cols
        else "'Z3'"
    )
    if not table_exists(conn, "zone_index"):
        return fallback, "NULL"
    zi_cols = table_columns(conn, "zone_index")
    if not {"raw_turn_id", "zone"}.issubset(zi_cols):
        return fallback, "NULL"
    raw_id = raw_id_sql or f"{raw_alias}.id"
    order: list[str] = []
    if table_exists(conn, "zones") and "rank" in table_columns(conn, "zones"):
        order.append("COALESCE((SELECT z.rank FROM zones z WHERE z.name=zi.zone),9)")
    if "ingested_at" in zi_cols:
        order.append("zi.ingested_at DESC")
    order.append("zi.rowid DESC")
    order_sql = ", ".join(order)
    zone = (
        "COALESCE((SELECT UPPER(TRIM(zi.zone)) FROM zone_index zi "
        f"WHERE zi.raw_turn_id={raw_id} AND NULLIF(TRIM(zi.zone),'') IS NOT NULL "
        f"ORDER BY {order_sql} LIMIT 1), {fallback})"
    )
    subzone = "NULL"
    if "subzone" in zi_cols:
        subzone = (
            "(SELECT NULLIF(TRIM(zi.subzone),'') FROM zone_index zi "
            f"WHERE zi.raw_turn_id={raw_id} AND NULLIF(TRIM(zi.zone),'') IS NOT NULL "
            f"ORDER BY {order_sql} LIMIT 1)"
        )
    return zone, subzone


def scope_echo(zone: Any = None, subzone: Any = None) -> dict[str, Any]:
    normalized_zone = normalize_zone(zone)
    normalized_subzone = str(subzone or "").strip() or None
    return {
        "zone": normalized_zone,
        "subzone": normalized_subzone,
        "scoped": bool(normalized_zone or normalized_subzone),
        "zone_source": "zone_index_preferred_raw_turns_fallback",
    }
