"""Dynamic cross-file canonical selection, without deleting source provenance."""
from __future__ import annotations

import sqlite3


def candidate_guard(conn: sqlite3.Connection) -> tuple[str, str]:
    """Return a CTE and rt predicate; incomplete legacy schemas retain all rows.

    One grouped hash scan avoids a quadratic correlated full-table text scan.
    Hash matches are only candidates: byte text equality and access scope decide.
    Recompute inside the selection statement, so a deleted canonical cannot strand
    a surviving copy. No persisted 'duplicate' status or destructive merge.
    """
    raw = {r[1] for r in conn.execute("PRAGMA table_info(raw_turns)")}
    zones = {r[1] for r in conn.execute("PRAGMA table_info(zone_index)")}
    if not {"id","writer","zone","project","source_type","source_path","prompt_sha256",
            "response_sha256","user_prompt","assistant_response","deleted_at","status"} <= raw:
        return "", ""
    points = {r[1] for r in conn.execute("PRAGMA table_info(distilled_points)")}
    if not {"raw_turn_id","deleted_at"} <= points:
        return "", ""
    if not {"raw_turn_id","zone","subzone"} <= zones:
        return "", ""
    cte = """
    WITH cross_file_canonical AS MATERIALIZED (
      SELECT r.writer, r.zone, COALESCE(r.project,'') AS project,
             r.prompt_sha256, COALESCE(r.response_sha256,'') AS response_sha256,
             COALESCE(z.subzone,'') AS subzone, MIN(r.id) AS canonical_id
      FROM raw_turns r JOIN zone_index z ON z.raw_turn_id=r.id AND z.zone=r.zone
      WHERE r.source_type='file' AND COALESCE(r.deleted_at,'')=''
        AND (r.status='captured' OR (r.status='distilled' AND EXISTS (
          SELECT 1 FROM distilled_points dp WHERE dp.raw_turn_id=r.id AND COALESCE(dp.deleted_at,'')=''
        ))) AND LENGTH(r.prompt_sha256)=64
        AND NOT EXISTS (SELECT 1 FROM zone_index x WHERE x.raw_turn_id=r.id AND x.zone<>r.zone)
      GROUP BY r.writer,r.zone,COALESCE(r.project,''),r.prompt_sha256,
               COALESCE(r.response_sha256,''),COALESCE(z.subzone,'')
    )
    """
    predicate = """
    AND NOT EXISTS (
      SELECT 1 FROM cross_file_canonical k
      JOIN raw_turns c ON c.id=k.canonical_id
      JOIN zone_index z ON z.raw_turn_id=rt.id AND z.zone=rt.zone
      WHERE rt.source_type='file' AND k.canonical_id<rt.id
        AND k.writer=rt.writer AND k.zone=rt.zone
        AND k.project=COALESCE(rt.project,'')
        AND k.prompt_sha256=rt.prompt_sha256
        AND k.response_sha256=COALESCE(rt.response_sha256,'')
        AND k.subzone=COALESCE(z.subzone,'')
        AND c.source_path<>rt.source_path COLLATE NOCASE
        AND COALESCE(c.user_prompt,'')=COALESCE(rt.user_prompt,'') COLLATE BINARY
        AND COALESCE(c.assistant_response,'')=COALESCE(rt.assistant_response,'') COLLATE BINARY
        AND NOT EXISTS (SELECT 1 FROM zone_index x WHERE x.raw_turn_id=rt.id AND x.zone<>rt.zone)
    )
    """
    return cte, predicate
