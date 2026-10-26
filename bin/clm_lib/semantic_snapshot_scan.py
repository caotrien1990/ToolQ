"""Bounded metadata scan for API-owned exact snapshots; no DB mutation.

Keep the serving predicate identical to _live_semantic_cursor. The owner checks
one committed semantic epoch before/after every page and before publication.
"""
from __future__ import annotations

from clm_lib.schema import servable_point_sql

_PAGE = 512
_MAX_METADATA_ROWS = 2_000_000


def _read(conn, sql, params, check):
    check()
    cursor = conn.execute(sql, params)
    try:
        rows = cursor.fetchmany(_PAGE)
    finally:
        cursor.close()
    check()
    return rows


def prepare_membership(conn, check, reserve):
    """Return (live chunk IDs with live raw, servable point IDs), or legacy fallback."""
    indexes = {row[1] for row in conn.execute("PRAGMA index_list(rag_chunks)")}
    if "idx_semantic_rag_raw" not in indexes:
        return None
    counts = {}
    for table in ("raw_turns", "distilled_points", "rag_chunks"):
        rows = _read(conn, f"SELECT COUNT(*) FROM (SELECT id FROM {table} "
                     "WHERE deleted_at IS NULL LIMIT ?)", (_MAX_METADATA_ROWS + 1,), check)
        count = int(rows[0][0])
        if count > _MAX_METADATA_ROWS:
            raise MemoryError("membership_row_budget")
        counts[table] = count
    # Python int + hash-table capacity, including temporary and filtered chunk
    # sets. Reserve BEFORE allocating; the owner includes matrix/retired/cache.
    reserve(128 * (counts["raw_turns"] + counts["distilled_points"] + 2 * counts["rag_chunks"]))

    def ids(table, extra=""):
        result = set()
        last = None
        while True:
            page = "" if last is None else " AND id>?"
            params = () if last is None else (last,)
            rows = _read(conn, f"SELECT id FROM {table} WHERE deleted_at IS NULL"
                         + extra + page + " ORDER BY id LIMIT 512", params, check)
            if not rows:
                return result
            result.update(int(row[0]) for row in rows)
            if len(result) > counts[table]:
                raise MemoryError("membership_count_changed")
            last = int(rows[-1][0])

    raw = ids("raw_turns")
    live = ids("rag_chunks")
    columns = [str(row[1]) for row in conn.execute("PRAGMA table_info(distilled_points)")]
    points = ids("distilled_points", servable_point_sql(columns, "distilled_points"))
    chunks = set()
    last = None
    while True:
        page = "" if last is None else " AND (raw_turn_id,id)>(?,?)"
        rows = _read(conn, "SELECT id,raw_turn_id FROM rag_chunks INDEXED BY idx_semantic_rag_raw "
                     "WHERE raw_turn_id IS NOT NULL" + page + " ORDER BY raw_turn_id,id LIMIT 512",
                     () if last is None else last, check)
        if not rows:
            break
        chunks.update(int(row[0]) for row in rows if row[0] in live and row[1] in raw)
        last = (rows[-1][1], rows[-1][0])
    return chunks, points


def snapshot_cursor(conn, model, after_id=None, include_embedding=True):
    """Page compact metadata for delta builds; cold builds retain the BLOB scan."""
    page = "" if after_id is None else " AND vcs.id>?"
    params = (model,) if after_id is None else (model, after_id)
    blob = ",vcs.embedding" if include_embedding else ""
    index = "" if include_embedding else " INDEXED BY idx_semantic_snapshot_meta"
    return conn.execute(
        "SELECT vcs.id AS snapshot_id,vcs.chunk_id,vcs.point_id,"
        "COALESCE((SELECT revision FROM semantic_vector_revision WHERE vector_id=vcs.id),0) AS vector_revision"
        + blob + " FROM vector_chunks_semantic vcs" + index
        + " WHERE vcs.model_version=? AND vcs.deleted_at IS NULL"
        + page + " ORDER BY vcs.id LIMIT 512", params)


def snapshot_changed_rows(conn, model, row_ids):
    """Fetch only the bounded changed/new BLOB set; never open a write connection."""
    if not row_ids:
        return {}
    if len(row_ids) > _PAGE:
        raise ValueError("snapshot_delta_page_budget")
    placeholders = ",".join("?" for _ in row_ids)
    cursor = conn.execute(
        "SELECT id,embedding FROM vector_chunks_semantic "
        f"WHERE model_version=? AND deleted_at IS NULL AND id IN ({placeholders})",
        (model, *row_ids),
    )
    try:
        return {int(row[0]): row[1] for row in cursor.fetchmany(_PAGE)}
    finally:
        cursor.close()
