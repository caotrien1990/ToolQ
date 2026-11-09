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

    Phase 1 (SQ-1): zone and subzone come from the SAME winning zone_index
    line -- both scalar subqueries share one ORDER BY implementing the
    track winner law (track priority main > legacy > draft > pin-candidate
    > quarantine; root-base match; named subzone beats NULL; zone rank;
    ingested_at DESC; rowid DESC) over LIVE lines only (deleted_at IS NULL,
    guarded by column presence). The raw_turns.zone fallback applies only
    when the raw was never indexed at all: a raw whose lines all retired
    yields a NULL zone (not served), never the stale fallback.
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
    live = " AND zi.deleted_at IS NULL" if "deleted_at" in zi_cols else ""
    order: list[str] = []
    zi_from = "zone_index zi"
    if "subzone" in zi_cols:
        order.append(
            "CASE WHEN zi.subzone IS NULL OR TRIM(zi.subzone)='' THEN 0 "
            "WHEN zi.subzone LIKE '%+quarantine' THEN 4 "
            "WHEN zi.subzone LIKE '%+pin-candidate' THEN 3 "
            "WHEN zi.subzone LIKE '%+draft' THEN 2 "
            "WHEN zi.subzone LIKE '%+legacy' THEN 1 ELSE 0 END"
        )
        if table_exists(conn, "watched_folders") and "source_path" in raw_cols:
            wf_cols = table_columns(conn, "watched_folders")
            if {"path", "subzone"}.issubset(wf_cols):
                # The root base joins at the zi level: SQLite rejects a
                # watched_folders subquery nested inside the zi subquery
                # (its reference to the raw row would be two levels up --
                # measured "no such column" on the real engine), while the
                # JOIN ON references the raw row exactly one level up. With
                # nested roots a line counts as base-matching when ANY
                # prefix root's base matches; the Python resolver used by
                # the serving paths keeps exact longest-root semantics.
                zi_from = (
                    "zone_index zi LEFT JOIN watched_folders wf "
                    "ON wf.subzone IS NOT NULL "
                    f"AND substr({raw_alias}.source_path, 1, length(wf.path)) = wf.path"
                )
                order.append(
                    "CASE WHEN zi.subzone IS NULL OR TRIM(zi.subzone)='' THEN 0 "
                    "WHEN wf.subzone IS NULL THEN 0 "
                    "WHEN zi.subzone = wf.subzone THEN 0 "
                    "WHEN substr(zi.subzone, 1, length(wf.subzone) + 1) = wf.subzone || '+' THEN 0 "
                    "ELSE 1 END"
                )
        order.append("CASE WHEN zi.subzone IS NULL OR TRIM(zi.subzone)='' THEN 1 ELSE 0 END")
    if table_exists(conn, "zones") and "rank" in table_columns(conn, "zones"):
        order.append("COALESCE((SELECT z.rank FROM zones z WHERE z.name=zi.zone),9)")
    if "ingested_at" in zi_cols:
        order.append("zi.ingested_at DESC")
    order.append("zi.rowid DESC")
    order_sql = ", ".join(order)
    winner_where = (
        f"zi.raw_turn_id={raw_id} AND NULLIF(TRIM(zi.zone),'') IS NOT NULL{live}"
    )
    zone = (
        f"COALESCE((SELECT UPPER(TRIM(zi.zone)) FROM {zi_from} "
        f"WHERE {winner_where} "
        f"ORDER BY {order_sql} LIMIT 1), "
        f"CASE WHEN EXISTS(SELECT 1 FROM zone_index zi2 WHERE zi2.raw_turn_id={raw_id}) "
        f"THEN NULL ELSE {fallback} END)"
    )
    subzone = "NULL"
    if "subzone" in zi_cols:
        subzone = (
            f"(SELECT NULLIF(TRIM(zi.subzone),'') FROM {zi_from} "
            f"WHERE {winner_where} "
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
