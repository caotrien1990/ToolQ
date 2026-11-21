# pyright: reportUndefinedVariable=false, reportArgumentType=false, reportGeneralTypeIssues=false, reportAttributeAccessIssue=false, reportOptionalMemberAccess=false
# Justification: same late-bind architecture as routes_read — handlers bind globals
# (connect, time, clean_space, _upsert_zone_index, norm_actor, ...) from the active
# clm_librarian_api module at runtime via _bind_api_globals(), invisible to static
# analysis. All 228 errors pre-existing (HEAD had same count); pattern c8c9e1e.
"""Mutating route handlers split from clm_librarian_api.

These handlers intentionally late-bind globals from the active clm_librarian_api
module. Q launches clm_librarian_api.py as __main__, so importing that module
inside this split file would create a second copy of module state.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
from clm_lib import handler_health
_HANDLER_RECORD_NOOP = False
try:
    _record_handler_error = handler_health.record
except AttributeError:
    _record_handler_error = lambda *args, **kwargs: None
    print("HANDLER_HEALTH_RECORD_UNAVAILABLE module=routes_write error=record", file=sys.stderr)
    _HANDLER_RECORD_NOOP = True
import tempfile
import threading
import time
from contextlib import closing
from pathlib import Path
from typing import Any

_BIN = Path(__file__).resolve().parents[1]
if str(_BIN) not in sys.path:
    sys.path.insert(0, str(_BIN))
from clm_librarian_capture import redact as _redact_secrets
from clm_lib.schema import soft_delete_subtree
from clm_lib.error_format import err_type_and_tail
from clm_text_integrity import CONTROL_CHARS, SCAN_DEPTH_EXCEEDED, string_leaves


BUILTIN_ZONES = frozenset({"Z1", "Z2", "Z3", "Z4"})


def _active_api_module():
    for name in ("clm_librarian_api", "__main__"):
        mod = sys.modules.get(name)
        if mod is not None and str(getattr(mod, "__file__", "")).replace("\\", "/").endswith("/clm_librarian_api.py"):
            return mod
    for mod in tuple(sys.modules.values()):
        if mod is not None and str(getattr(mod, "__file__", "")).replace("\\", "/").endswith("/clm_librarian_api.py"):
            return mod
    raise RuntimeError("active clm_librarian_api module is not loaded")


_API_BOUND_NAMES: set[str] = set()


def _bind_api_globals():
    mod = _active_api_module()
    namespace = globals()
    # Keep local implementations/identity; refresh only imported API bindings.
    for key, value in dict(vars(mod)).items():
        if key.startswith("__") or (key in namespace and key not in _API_BOUND_NAMES):
            continue
        namespace[key] = value
        _API_BOUND_NAMES.add(key)
    return mod


def _ingest_identity_hash(
    writer: str,
    source_type: str,
    source_path: str,
    prompt_hash: str,
    turn_index: int,
    zone: str,
) -> str:
    """Stable ingest key: retries must not depend on a generated session UUID."""
    source_key = str(source_path or "").strip()
    if source_type == "file":
        source_key = os.path.normcase(os.path.normpath(source_key))
    identity = "\x1f".join([
        str(writer or "").casefold(),
        str(source_type or "").casefold(),
        source_key,
        str(prompt_hash or ""),
        str(int(turn_index)),
        str(zone).upper(),
    ])
    return hashlib.sha256(identity.encode("utf-8", errors="replace")).hexdigest()


def _insert_ingest_chunk(
    conn: Any,
    *,
    writer: str,
    session_id: str,
    project: str,
    source_type: str,
    source_path: str,
    line_start: int,
    line_end: int,
    turn_index: int,
    created_at: str,
    text: str,
    prompt_hash: str,
    zone: str,
    subzone: str | None,
    redacted: int = 0,
) -> tuple[bool, int]:
    """Insert one chunk idempotently, including rows created by the legacy hash."""
    row = conn.execute(
        "SELECT id, deleted_at FROM raw_turns "
        "WHERE writer=? AND COALESCE(source_type,'')=? "
        "AND source_path=? COLLATE NOCASE AND turn_index=? "
        "AND prompt_sha256=? AND COALESCE(zone,'Z3')=? "
        "ORDER BY CASE WHEN COALESCE(deleted_at,'')='' THEN 0 ELSE 1 END, id LIMIT 1",
        (writer, source_type, source_path, int(turn_index), prompt_hash, zone),
    ).fetchone()
    content_hash = _ingest_identity_hash(
        writer, source_type, source_path, prompt_hash, turn_index, zone
    )
    inserted = False
    if row:
        row_id = int(row[0])
        if str(row[1] or ""):
            conn.execute(
                "UPDATE raw_turns SET session_id=?, project=?, source_line_start=?, "
                "source_line_end=?, user_timestamp=?, user_prompt=?, prompt_sha256=?, "
                "content_hash=?, redacted=?, status='captured', deleted_at=NULL, "
                "deleted_by=NULL, deleted_reason=NULL, zone=?, source_type=? WHERE id=?",
                (
                    session_id, project, int(line_start), int(line_end), created_at,
                    text, prompt_hash, content_hash, redacted, zone, source_type, row_id,
                ),
            )
            inserted = True
    else:
        cur = conn.execute(
            "INSERT OR IGNORE INTO raw_turns(writer,session_id,project,source_path,"
            "source_line_start,source_line_end,source_user_id,source_assistant_id,turn_index,"
            "user_timestamp,assistant_timestamp,user_prompt,assistant_response,prompt_sha256,"
            "response_sha256,content_hash,redacted,status,created_at,zone,source_type) "
            "SELECT ?,?,?,?,?,?, '', '', ?, ?, NULL, ?, '', ?, '', ?, ?, 'captured', ?, ?, ? "
            "WHERE NOT EXISTS (SELECT 1 FROM raw_turns WHERE content_hash=?)",
            (
                writer, session_id, project, source_path, int(line_start), int(line_end),
                int(turn_index), created_at, text, prompt_hash, content_hash,
                redacted, created_at, zone, source_type, content_hash,
            ),
        )
        if cur.rowcount:
            row_id = int(cur.lastrowid)
            inserted = True
        else:
            existing = conn.execute(
                "SELECT id, deleted_at FROM raw_turns WHERE content_hash=?",
                (content_hash,),
            ).fetchone()
            if not existing:
                raise RuntimeError("ingest identity conflict without matching row")
            row_id = int(existing[0])
            if str(existing[1] or ""):
                conn.execute(
                    "UPDATE raw_turns SET session_id=?, project=?, user_timestamp=?, "
                    "user_prompt=?, redacted=?, status='captured', deleted_at=NULL, "
                    "deleted_by=NULL, deleted_reason=NULL, zone=?, source_type=? WHERE id=?",
                    (session_id, project, created_at, text, redacted, zone, source_type, row_id),
                )
                inserted = True
    _upsert_zone_index(conn, row_id, zone, subzone, created_at)
    return inserted, row_id



def _retire_stale_file_chunks(
    conn: Any, *, writer: str, source_type: str, source_path: str,
    zone: str, keep_hashes, now: str, keep_ids=None, retire=None,
) -> int:
    """Retire a complete file snapshot within its writer/path/zone transaction.

    Exact ids also remove surplus occurrences of a retained content hash.
    Legacy rows shared across zones lose only the replaced zone membership.
    """
    if source_type != "file":
        return 0
    keep = set(keep_hashes or ())
    ids = None if keep_ids is None else set(keep_ids)
    has_index = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='zone_index'"
    ).fetchone() is not None
    scope = "COALESCE(r.zone,'Z3')=?"
    params = [writer, source_path, zone]
    if has_index:
        scope += " OR EXISTS(SELECT 1 FROM zone_index z WHERE z.raw_turn_id=r.id AND z.zone=?)"
        params.append(zone)
    rows = conn.execute(
        "SELECT r.id,r.prompt_sha256,r.zone FROM raw_turns r "
        "WHERE r.writer=? AND r.source_type='file' AND r.source_path=? COLLATE NOCASE "
        "AND r.deleted_at IS NULL AND (" + scope + ")", params,
    ).fetchall()
    stale = [(int(rid), primary) for rid, digest, primary in rows
             if (int(rid) not in ids if ids is not None else digest not in keep)]
    retire_ids = []
    for rid, primary in stale:
        others = []
        if has_index:
            others = [r[0] for r in conn.execute(
                "SELECT zone FROM zone_index WHERE raw_turn_id=? AND zone<>? ORDER BY zone",
                (rid, zone),
            )]
        if primary and primary != zone and primary not in others:
            others.append(primary)
        if others:
            if has_index:
                conn.execute("DELETE FROM zone_index WHERE raw_turn_id=? AND zone=?", (rid, zone))
            if primary == zone:
                conn.execute("UPDATE raw_turns SET zone=? WHERE id=?", (others[0], rid))
        else:
            retire_ids.append(rid)
    if retire_ids:
        (retire or soft_delete_subtree)(
            conn, raw_turn_ids=retire_ids, actor=writer,
            reason="ingest_path: chunk changed/removed", stamp=now,
        )
    return len(stale)

def handle_filter_delete(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    actor = norm_actor(body.get("actor") or body.get("agent_id"))
    reason = clean_space(body.get("reason") or "")[:500]
    try:
        with closing(connect()) as conn, conn:
            ensure_filter_schema(conn)
            _begin_immediate_with_retry(conn)
            targets, raw_ids, query = resolve_filter_targets(conn, body)
            total = sum(len(v) for v in targets.values())
            if total == 0:
                return {"ok": True, "result": "no_match", "affected": 0, "query": query, "raw_turn_ids": raw_ids}
            now = utc_now()
            event_id = uuid.uuid4().hex
            # utc_now may only have second precision. A unique tombstone owner
            # prevents same-actor, same-second events from undoing each other.
            delete_owner = f"filter:{event_id}"
            zone_snapshot = [list(r) for r in conn.execute(
                "SELECT raw_turn_id,zone,subzone,ingested_at FROM zone_index"
                " WHERE raw_turn_id IN (SELECT value FROM json_each(?))", [json.dumps(raw_ids)])]
            affected: dict[str, list[int]] = {}
            soft_delete_subtree(
                conn, raw_turn_ids=raw_ids, point_ids=targets.get("distilled_points"),
                chunk_ids=targets.get("rag_chunks"), actor=delete_owner, reason=reason,
                stamp=now, affected=affected,
            )
            total = sum(len(ids) for ids in affected.values())
            affected_json = json.dumps(affected, ensure_ascii=False)
            deleted_raw = set(affected.get("raw_turns") or [])
            match_json = json.dumps({"raw_turn_ids": raw_ids, "delete_owner": delete_owner,
                                     "zone_index": [r for r in zone_snapshot if r[0] in deleted_raw]}, ensure_ascii=False)
            conn.execute(
                "INSERT INTO filter_events(event_id, action, actor, reason, query, match_json, "
                "affected_json, affected_count, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (event_id, "delete", actor, reason, query, match_json, affected_json, total, now),
            )
            conn.commit()
        counts = {t: len(v) for t, v in affected.items()}
        log_event({"kind": "filter_delete", "event_id": event_id, "actor": actor, "total": total, "counts": counts})
        return {
            "ok": True,
            "result": "soft_deleted",
            "event_id": event_id,
            "affected": total,
            "counts": counts,
            "query": query,
            "raw_turn_ids": raw_ids,
            "note": "soft-delete only; reversible via /filter_undo with event_id",
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    except Exception as exc:
        log_event({"kind": "filter_delete_error", "error": str(exc)})
        return {"ok": False, "result": "error", "error": str(exc)}

def _restore_deleted_zone_metadata(conn, match, affected, event):
    """Reject newer scope/ownership before restoring a deleted zone in this txn."""
    zone = match["zone_delete"]
    if conn.execute("SELECT 1 FROM zones WHERE name=?", (zone[0],)).fetchone():
        raise RuntimeError("zone undo conflict: zone name is already in use")
    for table, ids in affected.items():
        if table not in ("raw_turns", "distilled_points", "rag_chunks",
                         "vector_chunks", "vector_chunks_v2", "vector_chunks_semantic"):
            raise RuntimeError("zone undo contains an unknown lineage table")
        owned = conn.execute(
            f"SELECT count(*) FROM {quote_ident(table)} WHERE id IN (SELECT value FROM json_each(?)) "
            "AND deleted_at=? AND deleted_by IS ? AND deleted_reason IS ?",
            (json.dumps(ids), event["created_at"], match["delete_owner"], event["reason"]),
        ).fetchone()[0]
        if owned != len(set(ids)):
            raise RuntimeError("zone undo conflict: tombstone ownership changed")
    memberships = json.dumps(match.get("zone_index", []))
    if conn.execute(
            "SELECT 1 FROM json_each(?) m WHERE json_extract(m.value,'$[1]')<>? "
            "AND NOT EXISTS(SELECT 1 FROM zones z WHERE z.name=json_extract(m.value,'$[1]')) LIMIT 1",
            (memberships, zone[0])).fetchone():
        raise RuntimeError("zone undo conflict: another membership zone no longer exists")
    if conn.execute(
            "SELECT 1 FROM json_each(?) m JOIN zone_index z "
            "ON z.raw_turn_id=json_extract(m.value,'$[0]') AND z.zone=json_extract(m.value,'$[1]') LIMIT 1",
            (memberships,)).fetchone():
        raise RuntimeError("zone undo conflict: membership already exists")
    watches = match.get("watched_folders", [])
    if conn.execute(
            "SELECT 1 FROM json_each(?) w JOIN watched_folders f "
            "ON f.path=json_extract(w.value,'$[0]') LIMIT 1", (json.dumps(watches),)).fetchone():
        raise RuntimeError("zone undo conflict: watched path is already in use")
    conn.execute("INSERT INTO zones(name,description,subzones_json,auto_update,rank,created_at)"
                 " VALUES(?,?,?,?,?,?)", zone)
    conn.executemany(
        "INSERT INTO watched_folders(path,db_path,zone,subzone,recursive,"
        "auto_delete_after_hours,added_at,last_scanned_at) VALUES(?,?,?,?,?,?,?,?)", watches)


def handle_filter_undo(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    actor = norm_actor(body.get("actor") or body.get("agent_id"))
    event_id = clean_space(body.get("event_id") or "")
    if not event_id:
        return {"ok": False, "result": "error", "error": "missing required field: event_id"}
    try:
        with closing(connect()) as conn, conn:
            ensure_filter_schema(conn)
            _begin_immediate_with_retry(conn)
            row = conn.execute(
                "SELECT event_id, action, affected_json, undone_at, created_at, actor, reason, match_json FROM filter_events "
                "WHERE event_id=? AND action='delete'",
                (event_id,),
            ).fetchone()
            if not row:
                return {"ok": False, "result": "not_found", "error": f"no delete event {event_id}"}
            if row["undone_at"]:
                return {"ok": False, "result": "already_undone", "event_id": event_id, "undone_at": row["undone_at"]}
            affected = json.loads(row["affected_json"] or "{}")
            match = json.loads(row["match_json"] or "{}")
            delete_owner = match.get("delete_owner")
            if not delete_owner:
                return {"ok": False, "result": "legacy_event_requires_review", "event_id": event_id,
                        "error": "legacy delete event has no reliable tombstone ownership; no rows restored"}
            if match.get("purged_at"):
                return {"ok": False, "result": "already_purged", "event_id": event_id,
                        "error": "this event has been purged; its complete data cannot be restored"}
            restored: dict[str, int] = {}
            restored_ids: dict[str, list[int]] = {}
            # Parent rows must be live before children can re-enter retrieval.
            tables = ("raw_turns", "distilled_points", "rag_chunks",
                      "vector_chunks", "vector_chunks_v2", "vector_chunks_semantic")
            # Covers global/external purge too, without guessing that zero rows
            # restored means success. Partial loss requires explicit review.
            recorded, missing = 0, 0
            for table in tables:
                ids = sorted(set(affected.get(table) or []))
                recorded += len(ids)
                present = conn.execute(
                    f"SELECT count(*) FROM {quote_ident(table)} WHERE id IN (SELECT value FROM json_each(?))",
                    [json.dumps(ids)]).fetchone()[0]
                missing += len(ids) - present
            if missing:
                return {"ok": False, "result": "already_purged" if missing == recorded else "partially_purged",
                        "event_id": event_id, "missing_rows": missing, "total": 0}
            if match.get("zone_delete"):
                _restore_deleted_zone_metadata(conn, match, affected, row)
            for table in tables:
                ids = affected.get(table) or []
                if not ids:
                    continue
                ph = "SELECT value FROM json_each(?)"
                table_sql = quote_ident(table)
                live_parent = ""
                if table == "distilled_points":
                    live_parent = " AND EXISTS(SELECT 1 FROM raw_turns r WHERE r.id=distilled_points.raw_turn_id AND r.deleted_at IS NULL)"
                elif table == "rag_chunks":
                    live_parent = (
                        " AND EXISTS(SELECT 1 FROM raw_turns r WHERE r.id=rag_chunks.raw_turn_id AND r.deleted_at IS NULL)"
                        " AND (point_id IS NULL OR EXISTS(SELECT 1 FROM distilled_points p WHERE p.id=rag_chunks.point_id"
                        " AND p.raw_turn_id=rag_chunks.raw_turn_id AND p.deleted_at IS NULL))")
                elif table.startswith("vector_chunks"):
                    live_parent = (
                        f" AND EXISTS(SELECT 1 FROM rag_chunks c JOIN raw_turns r ON r.id=c.raw_turn_id"
                        f" WHERE c.id={table_sql}.chunk_id AND c.deleted_at IS NULL AND r.deleted_at IS NULL"
                        " AND (c.point_id IS NULL OR EXISTS(SELECT 1 FROM distilled_points p"
                        " WHERE p.id=c.point_id AND p.raw_turn_id=c.raw_turn_id AND p.deleted_at IS NULL)))")
                changed = conn.execute(
                    f"UPDATE {table_sql} SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                    f"WHERE id IN ({ph}) AND deleted_at=? AND deleted_by IS ? AND deleted_reason IS ?"
                    + live_parent + " RETURNING id",
                    [json.dumps(ids), row["created_at"], delete_owner, row["reason"]],
                ).fetchall()
                restored_ids[table] = [int(item[0]) for item in changed]
                restored[table] = len(changed)
            chunk_ids = restored_ids.get("rag_chunks") or []
            if chunk_ids:
                ph = "SELECT value FROM json_each(?)"
                try:
                    conn.execute(f"DELETE FROM rag_chunks_fts WHERE rowid IN ({ph})", [json.dumps(chunk_ids)])
                    conn.execute(
                        "INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags)"
                        " SELECT id,chunk_text,subject,COALESCE(subtopic,''),"
                        " COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') FROM rag_chunks"
                        f" WHERE id IN ({ph}) AND deleted_at IS NULL", [json.dumps(chunk_ids)])
                except sqlite3.OperationalError as exc:
                    if "no such table" not in str(exc).lower():
                        raise
                conn.execute(
                    "UPDATE distilled_points SET rag_indexed=1 WHERE deleted_at IS NULL"
                    f" AND id IN (SELECT point_id FROM rag_chunks WHERE id IN ({ph}) AND deleted_at IS NULL)",
                    [json.dumps(chunk_ids)])
            now = utc_now()
            raw_ids = restored_ids.get("raw_turns") or []
            if raw_ids:
                ph = "SELECT value FROM json_each(?)"
                raw_rows = conn.execute(
                    f"SELECT r.id, r.zone, r.writer, r.created_at "
                    f"FROM raw_turns r LEFT JOIN zones z ON z.name=COALESCE(NULLIF(TRIM(r.zone),''),'Z3') "
                    f"WHERE r.id IN ({ph}) AND COALESCE(r.deleted_at,'')='' "
                    "AND z.name IS NULL",
                    [json.dumps(raw_ids)],
                ).fetchall()
                if raw_rows:
                    invalid = ",".join(str(item[0]) for item in raw_rows)
                    raise RuntimeError(f"cannot restore zone_index: unknown zone for raw_turn_ids {invalid}")
                indexed_rows = conn.execute(
                    f"SELECT r.id, COALESCE(NULLIF(TRIM(r.zone),''),'Z3'), r.writer, r.created_at FROM raw_turns r "
                    f"WHERE r.id IN ({ph}) AND COALESCE(r.deleted_at,'')=''",
                    [json.dumps(raw_ids)],
                ).fetchall()
                for raw_id, zone, writer, created_at in indexed_rows:
                    subzone = writer if zone == "Z1" and writer in {"claude", "codex", "zcode"} else None
                    original = next((r for r in match.get("zone_index", [])
                                     if isinstance(r, list) and len(r) == 4 and r[0] == raw_id and r[1] == zone), None)
                    if original is not None:
                        subzone = original[2]
                    _upsert_zone_index(conn, raw_id, zone, subzone,
                                       (original[3] if original else None) or created_at or now)
            if match.get("zone_delete"):
                for membership in match.get("zone_index", []):
                    # A zone-only deletion may also remove pre-existing tombstone
                    # memberships; restore those only when their raw row exists.
                    conn.execute(
                        "INSERT OR IGNORE INTO zone_index(raw_turn_id,zone,subzone,ingested_at)"
                        " SELECT ?,?,?,? WHERE EXISTS(SELECT 1 FROM raw_turns WHERE id=?)",
                        [*membership, membership[0]])
            conn.execute(
                "UPDATE filter_events SET undone_at=?, undone_by=? WHERE event_id=?",
                (now, actor, event_id),
            )
            conn.execute(
                "INSERT INTO filter_events(event_id, action, actor, reason, query, match_json, "
                "affected_json, affected_count, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (uuid.uuid4().hex, "undo", actor, f"undo {event_id}", "", json.dumps({"undo_of": event_id}),
                 json.dumps(restored_ids), sum(restored.values()), now),
            )
            conn.commit()
        if match.get("zone_delete"):
            invalidate_zone_cache()
        log_event({"kind": "filter_undo", "event_id": event_id, "restored": restored})
        return {
            "ok": True,
            "result": "restored",
            "event_id": event_id,
            "restored": restored,
            "total": sum(restored.values()),
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    except Exception as exc:
        log_event({"kind": "filter_undo_error", "error": str(exc)})
        return {"ok": False, "result": "error", "error": str(exc)}

def handle_filter_purge(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    actor = norm_actor(body.get("actor") or body.get("agent_id"))
    confirm = clean_space(body.get("confirm") or "")
    event_id = clean_space(body.get("event_id") or "")
    if event_id and confirm != "PURGE":
        return {"ok": False, "result": "confirm_required", "error": "event-scoped purge requires confirm='PURGE'"}
    if not event_id and confirm != "PURGE_ALL":
        return {"ok": False, "result": "confirm_required", "error": "global purge requires confirm='PURGE_ALL'"}
    try:
        with closing(connect()) as conn, conn:
            ensure_filter_schema(conn)
            _begin_immediate_with_retry(conn)
            target_ids: dict[str, list[int]] = {}
            row: Any = None
            delete_owner: str | None = None
            delete_match: dict[str, Any] = {}
            if event_id:
                row = conn.execute(
                    "SELECT affected_json, created_at, actor, reason, match_json, undone_at FROM filter_events WHERE event_id=? AND action='delete'",
                    (event_id,),
                ).fetchone()
                if not row:
                    return {"ok": False, "result": "not_found", "error": f"no delete event {event_id}"}
                if row["undone_at"]:
                    return {"ok": False, "result": "already_undone", "event_id": event_id, "total": 0}
                target_ids = json.loads(row["affected_json"] or "{}")
                delete_match = json.loads(row["match_json"] or "{}")
                delete_owner = delete_match.get("delete_owner")
                if not delete_owner:
                    return {"ok": False, "result": "legacy_event_requires_review", "event_id": event_id,
                            "error": "legacy event has no reliable tombstone ownership; no rows purged"}
            purged: dict[str, int] = {}
            purge_detail: dict[str, dict[str, Any]] = {}
            available_tables = {
                str(r[0])
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            # Canonical schema has tombstones on all vector namespaces. Never
            # infer event ownership from chunk_id: chunks can have been revived.
            order = ("vector_chunks_semantic", "vector_chunks_v2", "vector_chunks",
                     "rag_chunks", "distilled_points", "raw_turns")
            for table in order:
                if table not in available_tables:
                    purged[table] = 0
                    purge_detail[table] = {"requested": 0, "purged": 0, "status": "table_missing"}
                    continue
                table_sql = quote_ident(table)
                where, params = "deleted_at IS NOT NULL", []
                requested = None
                if event_id:
                    ids = [int(v) for v in target_ids.get(table, [])]
                    requested = len(ids)
                    where += " AND id IN (SELECT value FROM json_each(?)) AND deleted_at=? AND deleted_by IS ? AND deleted_reason IS ?"
                    params = [json.dumps(ids), row["created_at"], delete_owner, row["reason"]]
                # If a child belongs to another event, retain its parent too.
                # This also prevents orphans when undo/ingestion revived a child.
                if table == "rag_chunks":
                    for child in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic"):
                        if child in available_tables:
                            where += f" AND NOT EXISTS(SELECT 1 FROM {quote_ident(child)} v WHERE v.chunk_id=rag_chunks.id)"
                elif table == "distilled_points":
                    where += " AND NOT EXISTS(SELECT 1 FROM rag_chunks c WHERE c.point_id=distilled_points.id)"
                    for child in ("vector_chunks", "vector_chunks_v2", "vector_chunks_semantic"):
                        if child in available_tables and "point_id" in {r[1] for r in conn.execute(f"PRAGMA table_info({quote_ident(child)})")}:
                            where += f" AND NOT EXISTS(SELECT 1 FROM {quote_ident(child)} v WHERE v.point_id=distilled_points.id)"
                elif table == "raw_turns":
                    where += (
                        " AND NOT EXISTS(SELECT 1 FROM distilled_points p WHERE p.raw_turn_id=raw_turns.id)"
                        " AND NOT EXISTS(SELECT 1 FROM rag_chunks c WHERE c.raw_turn_id=raw_turns.id)")
                    for child in ("vector_chunks", "vector_chunks_v2"):
                        if child in available_tables and "raw_turn_id" in {r[1] for r in conn.execute(f"PRAGMA table_info({quote_ident(child)})")}:
                            where += f" AND NOT EXISTS(SELECT 1 FROM {quote_ident(child)} v WHERE v.raw_turn_id=raw_turns.id)"
                removed = [int(r[0]) for r in conn.execute(
                    f"DELETE FROM {table_sql} WHERE {where} RETURNING id", params).fetchall()]
                if removed and table == "distilled_points" and "memory_tags" in available_tables:
                    conn.execute("DELETE FROM memory_tags WHERE point_id IN (SELECT value FROM json_each(?))", [json.dumps(removed)])
                if removed and table == "raw_turns":
                    conn.execute("DELETE FROM zone_index WHERE raw_turn_id IN (SELECT value FROM json_each(?))", [json.dumps(removed)])
                if removed and table == "rag_chunks" and "rag_chunks_fts" in available_tables:
                    # Keep source and index deletion atomic without a full-index
                    # scan/rebuild while the purge owns SQLite's writer lock.
                    conn.execute(
                        "DELETE FROM rag_chunks_fts WHERE rowid IN (SELECT value FROM json_each(?))",
                        [json.dumps(removed)])
                deleted = len(removed)
                purged[table] = deleted
                purge_detail[table] = {
                    "requested": requested, "purged": deleted,
                    "status": "purged_all_soft_deleted" if not event_id else
                              "purged" if deleted == requested else "partial_or_not_owned",
                }
            now = utc_now()
            if event_id and sum(purged.values()):
                delete_match["purged_at"] = now
                delete_match["purged_count"] = sum(purged.values())
                conn.execute("UPDATE filter_events SET match_json=? WHERE event_id=?",
                             (json.dumps(delete_match), event_id))
            conn.execute(
                "INSERT INTO filter_events(event_id, action, actor, reason, query, match_json, "
                "affected_json, affected_count, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (uuid.uuid4().hex, "purge", actor, f"purge {'event ' + event_id if event_id else 'all soft-deleted'}", "",
                 json.dumps({"purge_of": event_id} if event_id else {"purge_all": True}, ensure_ascii=False),
                 json.dumps(purged, ensure_ascii=False), sum(purged.values()), now),
            )
            conn.commit()
            # Passive checkpoint avoids waiting on unrelated active writers.
            wal_checkpoint = "ok"
            try:
                result = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                if result and result[0]:
                    wal_checkpoint = "busy"
            except Exception as cp_exc:
                wal_checkpoint = f"skipped: {type(cp_exc).__name__}"
                log_event({"kind": "filter_purge_checkpoint_error", "error": err_type_and_tail(cp_exc, 300)})
        log_event({"kind": "filter_purge", "actor": actor, "event_id": event_id, "purged": purged})
        return {
            "ok": True,
            "result": "purged",
            "event_id": event_id,
            "purged": purged,
            "purge_detail": purge_detail,
            "total": sum(purged.values()),
            "fts_rebuilt": True,
            "wal_checkpoint": wal_checkpoint,
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    except Exception as exc:
        log_event({"kind": "filter_purge_error", "error": str(exc)})
        return {"ok": False, "result": "error", "error": str(exc)}

def handle_qwen_feedback(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    try:
        ensure_bin_path()
        import clm_qwen_feedback as qwen_feedback

        point_id = body.get("point_id", body.get("distilled_point_id"))
        if isinstance(point_id, str) and point_id.strip().isascii() and point_id.strip().isdigit():
            point_id = int(point_id.strip())
        if isinstance(point_id, bool) or not isinstance(point_id, int) or not 0 < point_id <= 9223372036854775807:
            return {
                "ok": False,
                "error_name": "BAD_POINT_ID",
                "error": "point_id must be a positive integer",
            }
        feedback_type = clean_space(body.get("feedback_type") or body.get("type") or "")
        rating_value = body.get("rating")
        rating = None if rating_value in (None, "") else int(rating_value)
        agent_session_id = clean_space(
            body.get("agent_session_id")
            or body.get("session_id")
            or body.get("agent_id")
            or "api"
        )
        if not agent_session_id:
            agent_session_id = "api"
        query = clean_space(body.get("query") or body.get("q") or "")
        note = clean_space(body.get("note") or body.get("reason") or "")
        with closing(connect()) as conn, conn:
            conn.row_factory = sqlite3.Row
            return qwen_feedback.record_feedback(
                conn,
                point_id,
                feedback_type,
                agent_session_id,
                rating=rating,
                query=query,
                note=note,
            )
    except Exception as exc:
        log_event(exception_event("qwen_feedback_error", exc, agent_id=body.get("agent_id")))
        return {"ok": False, "error_name": type(exc).__name__, "error": str(exc)}

def handle_librarian_adjudication(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    machine_report: Any = None
    try:
        if not isinstance(body, dict):
            raise ValueError(f"JSON body must be an object, got {type(body).__name__}")
        machine_report = body.get("machine_report")
        local_llm_final = None
        for candidate_key in ("local_llm_final", "qwen_final", "qwen3_final"):
            if candidate_key in body:
                local_llm_final = body.get(candidate_key)
                break
        if not isinstance(machine_report, dict):
            raise ValueError("missing required object: machine_report")
        if not isinstance(local_llm_final, dict):
            raise ValueError("missing required object: local_llm_final/qwen_final")
        ensure_bin_path()
        from clm_librarian_adjudication import adjudicate

        result = adjudicate(machine_report, local_llm_final)
        result["ok"] = True
        result["result"] = "librarian_adjudication"
        result["elapsed_ms"] = int((time.perf_counter() - start) * 1000)
        log_event({"kind": "librarian_adjudication", "agent_id": body.get("agent_id"), "cluster_id": result.get("cluster_id"), "hallucination_risk": result.get("hallucination_risk")})
        return result
    except Exception as exc:
        agent_id = body.get("agent_id") if isinstance(body, dict) else None
        log_event(exception_event("librarian_adjudication_error", exc, agent_id=agent_id, cluster_id=machine_report.get("cluster_id") if isinstance(machine_report, dict) else ""))
        return {
            "ok": False,
            "result": "error",
            "error": str(exc),
            "error_name": type(exc).__name__,
            "candidate_only": True,
            "apply_status": "candidate_only",
            "read_only": True,
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }

# Bound per-request writer work independently of the HTTP byte limit.
MAX_CAPTURE_TURNS = 1000


def handle_capture(body: dict[str, Any]) -> dict[str, Any]:
    """[A] orchestrator memory capture -> raw_turns (writer='A').

    Body: {writer:'A', session_id, project?, turns:[{user_prompt, assistant_response,
    turn_index?, source_user_id?, source_assistant_id?, user_timestamp?, assistant_timestamp?}]}
    Dedup qua content_hash (UNIQUE). source_path sentinel 'A:capture' -> file-scan capturer
    KHONG re-ingest. Async: chi INSERT raw_turns(status='captured'); distill chay rieng.
    """
    _bind_api_globals()
    import hashlib as _hl
    from math import isfinite
    from datetime import datetime as _dt, timezone as _tz

    def _sha(x: str) -> str:
        return _hl.sha256((x or "").encode("utf-8", errors="ignore")).hexdigest()

    writer = str(body.get("writer") or "A")
    if writer != "A":
        return {"ok": False, "result": "error", "error": "endpoint only accepts writer=A", "error_name": "BadWriter"}
    session_id = body.get("session_id", "")
    project = body.get("project")
    for field, value, nullable in (("session_id", session_id, False), ("project", project, True)):
        if not isinstance(value, str) and not (nullable and value is None):
            return {"ok": False, "result": "error", "error_name": "InvalidField",
                    "field": field, "error": f"{field} must be a string" + (" or null" if nullable else "")}
    session_id = session_id.strip()
    if not session_id:
        return {"ok": False, "result": "error", "error": "session_id required", "error_name": "MissingField"}
    turns = body.get("turns")
    if not isinstance(turns, list) or not turns:
        return {"ok": False, "result": "error", "error": "turns[] required", "error_name": "MissingField"}
    if len(turns) > MAX_CAPTURE_TURNS:
        return {"ok": False, "result": "error", "error_name": "TooManyTurns",
                "error": f"turns[] exceeds {MAX_CAPTURE_TURNS}; split capture into smaller batches",
                "max_turns": MAX_CAPTURE_TURNS, "received_turns": len(turns)}

    def _valid_optional_scalar(value: Any) -> bool:
        if value is None or isinstance(value, str):
            return True
        if isinstance(value, bool):
            return False
        if isinstance(value, int):
            return -(2**63) <= value < 2**63
        return isinstance(value, float) and isfinite(value)

    # Normalize the whole batch before opening a writer; invalid input is not a DB failure.
    valid_turns = []
    invalid = []
    skipped_invalid = 0
    for i, t in enumerate(turns):
        reason = ""
        up_raw = ar_raw = ""
        turn_index = i
        optional = {}
        if not isinstance(t, dict):
            reason = "not_object"
        else:
            up_raw = t.get("user_prompt")
            ar_raw = t.get("assistant_response")
            if up_raw is not None and not isinstance(up_raw, str):
                reason = "user_prompt_invalid"
            elif ar_raw is not None and not isinstance(ar_raw, str):
                reason = "assistant_response_invalid"
            elif not (up_raw or "").strip() and not (ar_raw or "").strip():
                reason = "empty_content"
            else:
                value = t.get("turn_index", i)
                # Keep integer strings accepted by the capture API, but never truncate floats
                # or let bool masquerade as int. SQLite INTEGER is signed 64-bit.
                if isinstance(value, bool) or not isinstance(value, (int, str)):
                    reason = "turn_index_not_int"
                else:
                    try:
                        turn_index = int(value)
                    except (ValueError, TypeError, OverflowError):
                        reason = "turn_index_not_int"
                    else:
                        if not -(2**63) <= turn_index < 2**63:
                            reason = "turn_index_not_int"
            if not reason:
                for field in ("user_timestamp", "assistant_timestamp", "source_user_id", "source_assistant_id"):
                    value = t.get(field)
                    if not _valid_optional_scalar(value):
                        reason = f"{field}_invalid"
                        break
                    optional[field] = value
        if reason:
            skipped_invalid += 1
            if len(invalid) < 20:
                invalid.append({"index": i, "reason": reason})
            continue
        # Snapshot only validated scalars; never read the request again while writing.
        valid_turns.append((up_raw or "", ar_raw or "", turn_index,
                            str(optional["source_user_id"] or ""), str(optional["source_assistant_id"] or ""),
                            optional["user_timestamp"], optional["assistant_timestamp"]))
    if not valid_turns:
        return {"ok": False, "result": "error", "error_name": "InvalidTurns",
                "error": "turns[] contains no valid turns", "inserted": 0, "inserted_ids": [],
                "skipped_invalid": skipped_invalid, "invalid": invalid}
    inserted = []
    skipped = 0
    skipped_deleted = 0
    conn = connect()
    try:
        # Schema migrations run once at service startup; capture only inserts.
        for up_raw, ar_raw, turn_index, sid_u, sid_a, user_timestamp, assistant_timestamp in valid_turns:
            # Hash from raw text BEFORE redaction for dedup stability
            ph = _sha(up_raw)
            rh = _sha(ar_raw)
            ch = _sha("|".join([writer, session_id, sid_u, sid_a, ph, rh]))
            # Redact secrets; store redacted text but keep raw hashes for dedup
            up, up_redacted = _redact_secrets(up_raw.strip()) if up_raw else ("", False)
            ar, ar_redacted = _redact_secrets(ar_raw.strip()) if ar_raw else ("", False)
            redacted_flag = 1 if (up_redacted or ar_redacted) else 0
            cur = conn.execute(
                "INSERT OR IGNORE INTO raw_turns(writer,session_id,project,source_path,"
                "source_line_start,source_line_end,source_user_id,source_assistant_id,turn_index,"
                "user_timestamp,assistant_timestamp,user_prompt,assistant_response,prompt_sha256,"
                "response_sha256,content_hash,redacted,status,created_at,zone,source_type) "
                # A filtered SELECT emits no candidate row for an existing hash,
                # so BEFORE INSERT cannot invalidate a snapshot on an IGNORE.
                "SELECT ?,?,?, 'A:capture',0,0, ?,?,?, ?,?, ?,?,?,?,?, ?,'captured',?,'Z2','capture' "
                "WHERE NOT EXISTS (SELECT 1 FROM raw_turns WHERE content_hash=?)",
                (writer, session_id, project, sid_u, sid_a, turn_index,
                 user_timestamp, assistant_timestamp,
                 up, ar, ph, rh, ch, redacted_flag, _dt.now(_tz.utc).isoformat(), ch))
            if cur.rowcount:
                raw_id = int(cur.lastrowid)
                inserted.append(raw_id)
            else:
                existing = conn.execute(
                    "SELECT id, deleted_at FROM raw_turns WHERE content_hash=?",
                    (ch,),
                ).fetchone()
                if not existing:
                    raise RuntimeError("capture identity conflict without matching row")
                if existing[1]:
                    skipped_deleted += 1
                    continue
                raw_id = int(existing[0])
                skipped += 1
            created_at = conn.execute(
                "SELECT created_at FROM raw_turns WHERE id=?",
                (raw_id,),
            ).fetchone()[0]
            _upsert_zone_index(conn, raw_id, "Z2", None, created_at)
        conn.commit()
    finally:
        conn.close()
    return {"ok": True, "result": "capture", "writer": writer, "session_id": session_id,
            "inserted_ids": inserted, "inserted": len(inserted), "skipped_dup": skipped,
            "skipped_deleted": skipped_deleted,
            "skipped_invalid": skipped_invalid, "invalid": invalid}

def handle_ingest_path(body: dict[str, Any]) -> dict[str, Any]:
    from clm_lib.input_contract import contract_enabled
    if not contract_enabled():
        return _handle_ingest_path_legacy(body)
    from clm_lib import input_pipeline
    _bind_api_globals()
    if not DB_PATH.exists():
        return _structured_ingest_error("target database missing", "DBNotFound")
    conn = _connect_db_path(DB_PATH)
    try:
        def consume(payload):
            snapshot = None
            if payload.get("source_type") == "file":
                snapshot = {"ok": True, "content": payload["content"],
                            "source_path": payload["source_path"], "symbol_chunks": payload.get("symbol_chunks")}
            return _handle_ingest_path_legacy(payload, _validated_file=snapshot, _job_conn=conn)
        return input_pipeline.handle(conn, body, consume)
    except (ValueError, RuntimeError, sqlite3.Error) as exc:
        conn.rollback()
        return _structured_ingest_error(str(exc), str(exc).split(":", 1)[0])
    finally:
        conn.close()


def _handle_ingest_path_legacy(body: dict[str, Any], *, _validated_file: dict[str, Any] | None = None,
                               _job_conn: sqlite3.Connection | None = None, _db_target: Path | None = None) -> dict[str, Any]:
    _bind_api_globals()
    db_target = _db_target if _db_target is not None else DB_PATH
    source_type = clean_space(body.get("source_type") or "")
    if source_type not in {"manual_text", "file", "folder"}:
        return _structured_ingest_error("source_type must be manual_text, file, or folder", "InvalidSourceType")
    if source_type in {"file", "folder"}:
        from clm_lib.ingest_paths import (
            IngestPathError, open_contained, open_directory_contained, revalidate_snapshot,
        )
        raw_path = clean_space(body.get("path") or "")
        if not raw_path:
            return _structured_ingest_error("path required", "MissingPath")
        try:
            if _validated_file is not None and source_type == "file":
                revalidate_snapshot(str(_validated_file["source_path"]))
            else:
                opener = open_directory_contained if source_type == "folder" else open_contained
                with opener(raw_path):
                    pass
        except FileNotFoundError:
            return _structured_ingest_error("path not found", "PathNotFound", path=raw_path)
        except (OSError, IngestPathError) as exc:
            return _structured_ingest_error(str(exc), "INGEST_PATH_REJECTED")
    job_id = uuid.uuid4().hex[:12]
    started_at = utc_now()

    zone_value = body.get("zone")
    if zone_value is None or not clean_space(zone_value):
        return _structured_ingest_error("zone required", "MissingZone")
    zone = clean_space(zone_value).upper()
    if not db_target.exists():
        return _structured_ingest_error(
            "librarian.db not found in target folder",
            "DBNotFound",
            db_path=str(db_target),
        )
    _zone_conn = _job_conn if _job_conn is not None else _connect_db_path(db_target)
    try:
        try:
            zone_row = _zone_conn.execute(
                "SELECT 1 FROM zones WHERE name=?", (zone,)
            ).fetchone()
        except sqlite3.OperationalError:
            zone_row = None
        if zone_row is None:
            return _structured_ingest_error(
                f"zone {zone} not found", "ZoneNotFound", zone=zone
            )
        try:
            subzone = normalize_subzone(zone, body.get("subzone"), _zone_conn)
        except InvalidSubzone as exc:
            return _structured_ingest_error(
                str(exc),
                "InvalidSubzone",
                allowed_subzones=list(_known_subzone_values(zone, _zone_conn)),
            )
        if subzone:
            register_subzone(_zone_conn, zone, subzone)
            if _job_conn is None:
                _zone_conn.commit()
    finally:
        if _job_conn is None:
            _zone_conn.close()
    session_id = clean_space(body.get("session_id") or "") or f"ingest-{uuid.uuid4().hex[:12]}"
    options = body.get("options")
    max_file_mb_value = body.get("max_file_mb")
    if max_file_mb_value is None and isinstance(options, dict):
        max_file_mb_value = options.get("max_file_mb")
    max_file_mb = float(max_file_mb_value if max_file_mb_value not in (None, "") else 5.0)
    max_bytes = int(max_file_mb * 1024 * 1024)
    writer = str(body.get("writer") or "A").strip().upper() if _job_conn is not None else "A"
    source_line_start = 0
    source_line_end = 0

    if source_type == "manual_text":
        content = str(body.get("content") or "")
        if not content:
            return _structured_ingest_error("content required", "MissingField")
        from clm_text_integrity import validate_text_integrity
        if not validate_text_integrity(content).ok:
            return _structured_ingest_error("content refused by text-integrity guard", "TEXT_INTEGRITY_REFUSED")
        source_path = clean_space(body.get("source_path") or "manual_text") or "manual_text"
        project = clean_space(body.get("project") or "manual_text") or "manual_text"
        db_path = db_target

        prompt_hash = hashlib.sha256(
            content.encode("utf-8", errors="replace")
        ).hexdigest()
        now = utc_now()
        if not db_path.exists():
            return _structured_ingest_error(
                "librarian.db not found in target folder",
                "DBNotFound",
                db_path=str(db_path),
            )
        conn = _job_conn if _job_conn is not None else _connect_db_path(db_path)
        try:
            tables = {
                str(r[0])
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            if "raw_turns" not in tables:
                return _structured_ingest_error(
                    "raw_turns table not found",
                    "RawTurnsMissing",
                    db_path=str(db_path),
                )
            redacted_text, was_redacted = _redact_secrets(content.strip())
            inserted, row_id = _insert_ingest_chunk(
                conn,
                writer=writer,
                session_id=session_id,
                project=project,
                source_type=source_type,
                source_path=source_path,
                line_start=source_line_start,
                line_end=source_line_end,
                turn_index=0,
                created_at=now,
                text=redacted_text,
                prompt_hash=prompt_hash,
                zone=zone,
                subzone=subzone,
                redacted=1 if was_redacted else 0,
            )
            if _job_conn is None:
                conn.commit()
        finally:
            if _job_conn is None:
                conn.close()
        if _job_conn is None:
            _register_job(job_id, "completed", 100, 1 if inserted else 0, 0 if inserted else 1, 0, source_type, zone)
        return {
            "ok": True,
            "result": "ingest_path",
            "writer": writer,
            "session_id": session_id,
            "source_type": source_type,
            "zone": zone,
            "subzone": subzone,
            "db_path": str(db_path),
            "inserted": 1 if inserted else 0,
            "skipped_dup": 0 if inserted else 1,
            "inserted_id": row_id,
            "job_id": job_id,
            "status": "completed",
            "progress_pct": 100,
            "errors": 0,
        }

    if source_type == "folder":
        raw_path = clean_space(body.get("path") or "")
        if not raw_path:
            return _structured_ingest_error("path required for folder", "MissingPath")
        folder_path = Path(raw_path).expanduser().absolute()
        if not folder_path.is_dir():
            return _structured_ingest_error("folder path is not a directory", "NotADirectory", path=str(folder_path))
        db_path = db_target
        if not db_path.exists():
            return _structured_ingest_error("librarian.db not found in target folder", "DBNotFound", db_path=str(db_path))
        recursive = bool(body.get("recursive", True))
        if isinstance(options, dict):
            recursive = bool(options.get("recursive", recursive))
        conn = _job_conn if _job_conn is not None else _connect_db_path(db_path)
        try:
            tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "raw_turns" not in tables:
                return _structured_ingest_error("raw_turns table not found", "RawTurnsMissing", db_path=str(db_path))
            # Schema migrations run once at service startup, not on ingest requests.
            project = clean_space(body.get("project") or folder_path.name) or folder_path.name
            accepted, walk_skipped = _walk_allowed_files(folder_path, recursive, max_file_mb=max_file_mb)
            skipped: list[dict[str, Any]] = list(walk_skipped)
            inserted_count = 0
            total_chunks = 0
            now = utc_now()
            for fpath in accepted:
                file_check = validate_ingest_file(fpath, max_bytes, max_file_mb=max_file_mb)
                if not file_check.get("ok"):
                    skipped.append(file_check)
                    continue
                content = file_check["content"]
                sp = file_check["source_path"]
                chunks = _chunk_text_for_ingest(content)
                file_now = utc_now()
                keep_hashes, keep_ids = set(), set()
                for idx, chunk in enumerate(chunks):
                    chunk_text = chunk["content"]
                    redacted_chunk, was_redacted = _redact_secrets(chunk_text.strip())
                    chunk_hash = hashlib.sha256(
                        redacted_chunk.encode("utf-8", errors="replace")
                    ).hexdigest()
                    inserted, _row_id = _insert_ingest_chunk(
                        conn,
                        writer=writer,
                        session_id=session_id,
                        project=project,
                        source_type="file",
                        source_path=sp,
                        line_start=chunk["line_start"],
                        line_end=chunk["line_end"],
                        turn_index=idx,
                        created_at=file_now,
                        text=redacted_chunk,
                        prompt_hash=chunk_hash,
                        zone=zone,
                        subzone=subzone,
                        redacted=1 if was_redacted else 0,
                    )
                    keep_hashes.add(chunk_hash)
                    keep_ids.add(_row_id)
                    if inserted:
                        inserted_count += 1
                        total_chunks += 1
                    else:
                        skipped.append({
                            "path": sp,
                            "error": "duplicate",
                            "error_name": "DuplicateContent",
                        })
                _retire_stale_file_chunks(conn, writer=writer, source_type="file",
                                          source_path=sp, zone=zone, keep_hashes=keep_hashes,
                                          keep_ids=keep_ids, now=file_now)
                # One file is one transaction: never expose partial chunks.
                if _job_conn is None:
                    conn.commit()
            now = utc_now()
            # Feature 2: register watched folder for auto-update
            try:
                ttl = body.get("auto_delete_after_hours")
                if ttl is not None:
                    ttl = int(ttl)
                conn.execute(
                    "INSERT OR REPLACE INTO watched_folders(path, db_path, zone, subzone, recursive, auto_delete_after_hours, added_at, last_scanned_at) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (str(folder_path), str(db_path), zone, subzone, 1 if recursive else 0, ttl, now, now),
                )
                if _job_conn is None:
                    conn.commit()
            except sqlite3.OperationalError:
                pass  # watched_folders table may not exist in old per-folder DBs
        finally:
            if _job_conn is None:
                conn.close()
        err_count = sum(1 for s in skipped if s.get("error_name") not in ("FileTypeNotAllowed", "SymlinkSkipped", "DuplicateContent"))
        _register_job(job_id, "completed", 100, inserted_count, len(skipped), err_count, source_type, zone)
        return {
            "ok": True,
            "result": "ingest_path",
            "job_id": job_id,
            "status": "completed",
            "progress_pct": 100,
            "writer": writer,
            "session_id": session_id,
            "source_type": "folder",
            "zone": zone,
            "subzone": subzone,
            "db_path": str(db_path),
            "inserted": inserted_count,
            "skipped": len(skipped),
            "errors": err_count,
            "skipped_errors": skipped,
            "total_files": len(accepted),
            "chunks": total_chunks,
        }

    # source_type == "file"
    raw_path = clean_space(body.get("path") or "")
    if not raw_path:
        return _structured_ingest_error("path required", "MissingPath")
    file_path = Path(raw_path).expanduser().absolute()
    file_check = _validated_file if _validated_file is not None else validate_ingest_file(file_path, max_bytes, max_file_mb=max_file_mb)
    if not file_check.get("ok"):
        return file_check
    content = file_check["content"]
    source_path = file_check["source_path"]
    project = clean_space(body.get("project") or file_path.parent.name) or file_path.parent.name
    db_path = db_target

    symbol_chunks = _validated_file.get("symbol_chunks") if _validated_file else None
    chunks = [{"content": c["text"], "line_start": c["line_start"], "line_end": c["line_end"]}
              for c in symbol_chunks] if symbol_chunks else _chunk_text_for_ingest(content)
    if not db_path.exists():
        return _structured_ingest_error("librarian.db not found in target folder", "DBNotFound", db_path=str(db_path))
    conn = _job_conn if _job_conn is not None else _connect_db_path(db_path)
    try:
        tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "raw_turns" not in tables:
            return _structured_ingest_error("raw_turns table not found", "RawTurnsMissing", db_path=str(db_path))
        # Schema migrations run once at service startup, not on ingest requests.
        inserted_count = 0
        skipped_dup = 0
        last_row_id: int | None = None
        now = utc_now()
        keep_hashes, keep_ids = set(), set()
        for idx, chunk in enumerate(chunks):
            chunk_text = chunk["content"]
            redacted_chunk, was_redacted = _redact_secrets(chunk_text.strip())
            chunk_hash = hashlib.sha256(
                redacted_chunk.encode("utf-8", errors="replace")
            ).hexdigest()
            inserted, row_id = _insert_ingest_chunk(
                conn,
                writer=writer,
                session_id=session_id,
                project=project,
                source_type=source_type,
                source_path=source_path,
                line_start=chunk["line_start"],
                line_end=chunk["line_end"],
                turn_index=idx,
                created_at=now,
                text=redacted_chunk,
                prompt_hash=chunk_hash,
                zone=zone,
                subzone=subzone,
                redacted=1 if was_redacted else 0,
            )
            keep_hashes.add(chunk_hash)
            keep_ids.add(row_id)
            if inserted:
                last_row_id = row_id
                inserted_count += 1
            else:
                skipped_dup += 1
        _retire_stale_file_chunks(conn, writer=writer, source_type="file",
                                  source_path=source_path, zone=zone, keep_hashes=keep_hashes,
                                  keep_ids=keep_ids, now=now)
        if _job_conn is None:
            conn.commit()
    finally:
        if _job_conn is None:
            conn.close()
    if _job_conn is None:
        _register_job(job_id, "completed", 100, inserted_count, skipped_dup, 0, source_type, zone)
    return {
        "ok": True,
        "result": "ingest_path",
        "job_id": job_id,
        "status": "completed",
        "progress_pct": 100,
        "writer": writer,
        "session_id": session_id,
        "source_type": source_type,
        "zone": zone,
        "subzone": subzone,
        "db_path": str(db_path),
        "inserted": inserted_count,
        "skipped_dup": skipped_dup,
        "skipped": skipped_dup,
        "errors": 0,
        "inserted_id": last_row_id,
        "chunks": len(chunks),
    }


def _parse_apply_source_ref(value: Any) -> dict[str, Any] | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, dict):
        kind = str(value.get("kind") or value.get("type") or "").strip().lower()
        aliases = {
            "raw_turn": "raw", "raw_turns": "raw", "raw_turn_id": "raw",
            "distilled_point": "point", "distilled_points": "point", "point_id": "point",
            "rag_chunk": "chunk", "rag_chunks": "chunk", "chunk_id": "chunk",
            "vector_chunk": "vector", "vector_chunks": "vector",
        }
        kind = aliases.get(kind, kind)
        raw_id = value.get("id")
        if raw_id is None:
            if kind == "raw":
                raw_id = value.get("raw_turn_id")
            elif kind == "point":
                raw_id = value.get("point_id")
            elif kind in {"chunk", "vector"}:
                raw_id = value.get("chunk_id")
        if raw_id is None:
            return None
        sid = str(raw_id).strip()
        if not sid:
            return None
        out: dict[str, Any] = {"kind": kind, "id": sid, "untyped": kind not in {"raw", "point", "chunk", "vector"}}
        if value.get("raw_turn_id") not in (None, ""):
            try:
                out["raw_turn_id"] = int(value["raw_turn_id"])
            except (TypeError, ValueError):
                return None
        return out
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not value.is_integer():
            return None
        return {"kind": "", "id": str(int(value)), "untyped": True}
    text = str(value).strip()
    if not text:
        return None
    if text.startswith("{") and text.endswith("}"):
        try:
            loaded = json.loads(text)
        except Exception:
            loaded = None
        if isinstance(loaded, dict):
            return _parse_apply_source_ref(loaded)
    if ":" in text:
        parts = text.split(":")
        head = parts[0].strip().lower()
        aliases = {
            "raw_turn": "raw", "raw_turns": "raw",
            "distilled_point": "point", "rag_chunk": "chunk", "vector_chunk": "vector",
        }
        head = aliases.get(head, head)
        if head in {"raw", "point", "chunk", "vector"} and len(parts) >= 2 and str(parts[1]).strip():
            out = {"kind": head, "id": str(parts[1]).strip(), "untyped": False}
            for extra in parts[2:]:
                if extra.startswith("raw_turn_id="):
                    try:
                        out["raw_turn_id"] = int(extra.split("=", 1)[1])
                    except (TypeError, ValueError):
                        return None
            return out
        if head == "cluster":
            return {"kind": "cluster", "id": text.split(":", 1)[1], "untyped": False}
    if text.isdigit() or (text.startswith("-") and text[1:].isdigit()):
        return {"kind": "", "id": str(int(text)), "untyped": True}
    return None


def _int_ref_id(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _live_raw_id(conn: Any, raw_id: int) -> int | None:
    row = conn.execute(
        "SELECT id FROM raw_turns WHERE id=? AND COALESCE(deleted_at,'')=''",
        (raw_id,),
    ).fetchone()
    return int(row[0]) if row else None


def _resolve_typed_raw_anchor(conn: Any, parsed: dict[str, Any]) -> tuple[int | None, str | None]:
    """Resolve one typed/untyped ref to a live raw_turns.id inside the apply txn.

    Untyped numeric refs are accepted only when they uniquely identify a live raw
    turn and do not collide with a live point/chunk of the same integer id.
    """
    kind = parsed.get("kind") or ""
    sid = _int_ref_id(parsed.get("id"))
    claimed_raw = parsed.get("raw_turn_id")
    if claimed_raw is not None:
        try:
            claimed_raw = int(claimed_raw)
        except (TypeError, ValueError):
            return None, "AMBIGUOUS_SOURCE_REF"

    if kind == "raw":
        if sid is None:
            return None, "AMBIGUOUS_SOURCE_REF"
        live = _live_raw_id(conn, sid)
        if live is None:
            return None, "NO_RAW_ANCHOR"
        if claimed_raw is not None and claimed_raw != live:
            return None, "AMBIGUOUS_SOURCE_REF"
        return live, None

    if kind == "point":
        if sid is None:
            return None, "AMBIGUOUS_SOURCE_REF"
        row = conn.execute(
            "SELECT raw_turn_id FROM distilled_points WHERE id=? AND COALESCE(deleted_at,'')=''",
            (sid,),
        ).fetchone()
        if not row:
            return None, "NO_RAW_ANCHOR"
        parent = int(row[0])
        if claimed_raw is not None and claimed_raw != parent:
            return None, "AMBIGUOUS_SOURCE_REF"
        live = _live_raw_id(conn, parent)
        return (live, None) if live is not None else (None, "NO_RAW_ANCHOR")

    if kind in {"chunk", "vector"}:
        if sid is None:
            return None, "AMBIGUOUS_SOURCE_REF"
        row = conn.execute(
            "SELECT raw_turn_id FROM rag_chunks WHERE id=? AND COALESCE(deleted_at,'')=''",
            (sid,),
        ).fetchone()
        if not row:
            return None, "NO_RAW_ANCHOR"
        parent = int(row[0])
        if claimed_raw is not None and claimed_raw != parent:
            return None, "AMBIGUOUS_SOURCE_REF"
        live = _live_raw_id(conn, parent)
        return (live, None) if live is not None else (None, "NO_RAW_ANCHOR")

    if parsed.get("untyped") and sid is not None:
        live_raw = _live_raw_id(conn, sid)
        point_row = conn.execute(
            "SELECT raw_turn_id FROM distilled_points WHERE id=? AND COALESCE(deleted_at,'')=''",
            (sid,),
        ).fetchone()
        chunk_row = conn.execute(
            "SELECT raw_turn_id FROM rag_chunks WHERE id=? AND COALESCE(deleted_at,'')=''",
            (sid,),
        ).fetchone()
        foreign = False
        if point_row is not None and int(point_row[0]) != sid:
            foreign = True
        if chunk_row is not None and int(chunk_row[0]) != sid:
            foreign = True
        if live_raw is not None and foreign:
            return None, "AMBIGUOUS_SOURCE_REF"
        if live_raw is not None:
            return live_raw, None
        if point_row is not None or chunk_row is not None:
            return None, "AMBIGUOUS_SOURCE_REF"
        return None, "NO_RAW_ANCHOR"
    return None, "AMBIGUOUS_SOURCE_REF"


def _resolve_apply_anchor(conn: Any, refs: Any) -> tuple[int | None, str | None]:
    if not isinstance(refs, list) or not refs:
        return None, "NO_RAW_ANCHOR"
    last_err = "NO_RAW_ANCHOR"
    for raw in refs:
        parsed = _parse_apply_source_ref(raw)
        if parsed is None:
            last_err = "AMBIGUOUS_SOURCE_REF"
            continue
        if parsed.get("kind") == "cluster":
            last_err = "AMBIGUOUS_SOURCE_REF"
            continue
        anchor, err = _resolve_typed_raw_anchor(conn, parsed)
        if anchor is not None:
            return anchor, None
        last_err = err or last_err
    return None, last_err
def handle_review_ingest(body: dict[str, Any]) -> dict[str, Any]:
    """Import only new/changed publications; receipts and candidates commit together."""
    _bind_api_globals()
    from clm_lib.review_ingest import ingest_queue

    requested = body.get("queue_dir")
    try:
        root = os.path.normcase(os.path.realpath(str(HOME)))
        if requested is not None and (not isinstance(requested, str) or not requested.strip()):
            raise ValueError("queue_dir must be a nonempty path")
        qdir = os.path.realpath(requested if requested is not None else _default_queue_dir())
        if os.path.commonpath([root, os.path.normcase(qdir)]) != root:
            raise ValueError("queue_dir must stay inside HOME")
        if requested is not None and not os.path.isdir(qdir):
            raise ValueError("queue_dir does not exist")
    except (OSError, ValueError, TypeError) as exc:
        return {"ok": False, "error_name": "INVALID_QUEUE_DIR", "error": str(exc)}
    from clm_lib.review_outcomes import OutcomeStore, execute_ingest
    return execute_ingest(
        OutcomeStore(HOME), body.get("client_key"), {"queue_dir": os.path.normcase(qdir)},
        lambda: ingest_queue(qdir, root, connect, connect_readonly,
                             _ensure_review_table, _begin_immediate_with_retry))

def _begin_immediate_with_retry(conn: Any) -> None:
    """Acquire once; the connection owns the busy/admission wait budget.

    Propagate refusal to the caller without replaying a human-gated operation
    or multiplying the connection's timeout. No candidate has been claimed.
    """
    conn.execute("BEGIN IMMEDIATE")



def _leaf_byte_failure(value: Any) -> tuple[str, tuple[Any, ...]] | None:
    """First byte-check failure in a parsed value's string leaves, else None.

    Same precedence as S7's single-slot rule: a definite corruption code wins
    over depth exceedance (the sentinel reports scan-incompleteness, not
    content). Returns (code, leaf path) for the deciding leaf.
    """
    seen_control: tuple[Any, ...] | None = None
    for path, leaf in string_leaves(value):
        if leaf is SCAN_DEPTH_EXCEEDED:
            if seen_control is not None:
                return ("control_char_present", seen_control)
            return ("scan_depth_exceeded", path)
        if "\x00" in leaf:
            return ("nul_byte_present", path)
        if seen_control is None and any(ch in CONTROL_CHARS for ch in leaf):
            seen_control = path
    if seen_control is not None:
        return ("control_char_present", seen_control)
    return None


def _check_payload_bytes(payload: dict[str, Any]) -> None:
    """Byte-check a parsed apply payload (S8 gate b). Raises ValueError with
    the DEC-B22 code-leading message on the first failure."""
    failure = _leaf_byte_failure(payload)
    if failure is not None:
        code, leaf_path = failure
        detail = ".".join(str(part) for part in leaf_path)[:120]
        raise ValueError(f"{code}:{detail}")


def _invalid_payload_exit(
    conn: sqlite3.Connection, qid: str, message: str
) -> dict[str, Any]:
    """Shared INVALID_PAYLOAD exit (DEC-D9, built by S8, adopted by S15).

    NO ROLLBACK before the terminal UPDATE: the claim's decided_* values are
    kept (status-only UPDATE, guarded by status='applying'). Rowcount 0 means
    the row left 'applying' under us -> ROLLBACK + NON-TERMINAL return.
    """
    cur = conn.execute(
        "UPDATE review_queue SET status='rejected' WHERE queue_id=? AND status='applying'",
        (qid,),
    )
    if cur.rowcount == 0:
        conn.rollback()
        return {"ok": False, "result": "error", "error_name": "INVALID_PAYLOAD", "error": message}
    conn.commit()
    return {"ok": False, "result": "error", "error_name": "INVALID_PAYLOAD",
            "error": message, "terminal": True, "status": "rejected"}


def handle_review_apply(body: dict[str, Any]) -> dict[str, Any]:
    """P2 APPLY (human-gated): duyet 1 candidate -> INSERT distilled_point (verify_status='human_approved').
    FK-safe: raw_turn_id = source_ref dau tien ton tai trong raw_turns (khong thi tu choi). Reversible.
    candidate_only invariant giu: CHI human goi endpoint nay moi ghi."""
    _bind_api_globals()
    qid = str(body.get("queue_id") or "") if isinstance(body, dict) else ""
    actor = str((body.get("actor") if isinstance(body, dict) else None) or "human")
    if not qid:
        return {"ok": False, "result": "error", "error_name": "MISSING_ARG", "error": "queue_id required"}
    conn = connect()
    try:
        _ensure_review_table(conn)
        _begin_immediate_with_retry(conn)
        row = conn.execute(
            "SELECT queue_id,cluster_id,candidate_type,payload_json,source_refs_json,status "
            "FROM review_queue WHERE queue_id=?", (qid,)).fetchone()
        if not row:
            return {"ok": False, "result": "error", "error_name": "NOT_FOUND", "error": "queue_id not found"}
        if row[5] != "pending":
            if row[5] == "applied":
                applied = conn.execute("SELECT applied_point_id FROM review_queue WHERE queue_id=?", (qid,)).fetchone()
                return {"ok": True, "result": "review_apply", "queue_id": qid,
                        "applied_point_id": applied[0] if applied else None,
                        "replayed": True, "status": "applied"}
            return {"ok": False, "result": "error", "error_name": "ALREADY_DECIDED", "status": row[5]}
        for key, actual in (("expected_candidate_type", row[2]),
                            ("expected_payload_json", row[3]),
                            ("expected_source_refs_json", row[4])):
            if key in body and body[key] != actual:
                return {"ok": False, "result": "error", "error_name": "CANDIDATE_CHANGED",
                        "error": "candidate changed after selection/scoring; retry from current snapshot"}
        # VERIFY-FIX (race): atomic claim pending->applying; chi 1 caller di tiep
        _now = datetime.now(timezone.utc).isoformat()
        claim = conn.execute(
            "UPDATE review_queue SET status='applying', decided_at=?, decided_by=? "
            "WHERE queue_id=? AND status='pending'", (_now, actor, qid))
        if claim.rowcount == 0:
            conn.commit()
            return {"ok": False, "result": "error", "error_name": "ALREADY_DECIDED",
                    "status": "claimed_by_another"}
        try:
            import math
            payload = json.loads(row[3] or "{}")
            if not isinstance(payload, dict):
                raise ValueError("candidate payload must be an object")
            try:
                _check_payload_bytes(payload)
            except ValueError as exc:
                if row[2] == "metadata_enrich":
                    return _invalid_payload_exit(conn, qid, str(exc))
                code = str(exc).split(":", 1)[0]
                conn.execute("UPDATE review_queue SET status='quarantined', decided_at=?, decided_by=? WHERE queue_id=?",
                             (datetime.now(timezone.utc).isoformat(), actor, qid))
                conn.commit()
                _apply_log("QUARANTINED %s %s" % (qid, code))
                return {"ok": False, "result": "error", "error_name": code,
                        "error": str(exc), "terminal": True, "status": "quarantined"}
            for key in ("confidence", "suggested_confidence"):
                value = payload.get(key)
                if value is not None:
                    if isinstance(value, bool):
                        raise ValueError(key + " must be a number in [0,1]")
                    number = float(value)
                    if not math.isfinite(number) or not 0 <= number <= 1:
                        raise ValueError(key + " must be a number in [0,1]")
                    payload[key] = number
            for key in ("suggested_subjects", "suggested_tags", "suggested_aliases"):
                value = payload.get(key)
                if value is not None and (not isinstance(value, list) or any(not isinstance(v, str) for v in value)):
                    raise ValueError(key + " must be a list of strings")
            if row[2] == "dedup_merge":
                for key in ("survivor_id", "merged_observation_count"):
                    value = payload.get(key)
                    if key == "merged_observation_count" and value is None:
                        continue
                    if isinstance(value, str) and value.isascii() and value.isdigit():
                        value = int(value)
                    if isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= 9223372036854775807:
                        raise ValueError(key + " must be a positive integer")
                    payload[key] = value
                values = payload.get("duplicate_ids")
                if not isinstance(values, list):
                    raise ValueError("duplicate_ids must be a list")
                normalized = set()
                for value in values:
                    if isinstance(value, str) and value.isascii() and value.isdigit():
                        value = int(value)
                    if isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= 9223372036854775807:
                        raise ValueError("duplicate_ids must contain positive integers")
                    normalized.add(value)
                payload["duplicate_ids"] = sorted(normalized - {payload["survivor_id"]})
            elif row[2] in {"metadata_enrich", "purge_candidate"}:
                value = payload.get("target_id")
                if isinstance(value, str) and value.isascii() and value.isdigit():
                    value = int(value)
                if isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= 9223372036854775807:
                    raise ValueError("target_id must be a positive integer")
                payload["target_id"] = value
        except (TypeError, ValueError, OverflowError) as exc:
            # S15 (SC-1): deterministic validation failures terminate via the
            # shared exit (DEC-D9); no rollback before the terminal UPDATE.
            return _invalid_payload_exit(conn, qid, str(exc)[:200])
        # --- P1 metadata_enrich: UPDATE existing point + propagate rag_chunks + FTS (bypass raw-turn anchor) ---
        if row[2] == "metadata_enrich":
            tid = payload.get("target_id")
            subs = payload.get("suggested_subjects") or []
            tags = payload.get("suggested_tags") or []
            aliases = [
                str(value).strip()[:160]
                for value in (payload.get("suggested_aliases") or [])
                if str(value).strip()
            ][:24]
            conf = payload.get("suggested_confidence")
            ok_target = bool(tid) and conn.execute(
                "SELECT 1 FROM distilled_points WHERE id=? AND COALESCE(deleted_at,'')=''", (tid,)).fetchone()
            if not ok_target:
                conn.execute('UPDATE review_queue SET status=? WHERE queue_id=?', ('rejected', qid))
                conn.commit()
                return {'ok': False, 'result': 'error', 'error_name': 'TARGET_NOT_FOUND',
                        'error': 'metadata target_id missing/deleted', 'terminal': True,
                        'status': 'rejected'}
            # S25 (Phase A, D-S25-1): a quarantine-stamped live point must
            # NOT be applied-over. Terminal refusal, TARGET_NOT_FOUND shape.
            _stamp = conn.execute(
                "SELECT verify_status FROM distilled_points WHERE id=?", (tid,)).fetchone()
            if _stamp is not None and _stamp[0] == "quarantine":
                conn.execute('UPDATE review_queue SET status=? WHERE queue_id=?', ('rejected', qid))
                conn.commit()
                return {'ok': False, 'result': 'error', 'error_name': 'POINT_QUARANTINED',
                        'error': 'metadata target_id quarantined', 'terminal': True,
                        'status': 'rejected'}
            required = {"distilled_points": {"suggested_subjects", "aliases"},
                        "rag_chunks": {"aliases_json"}}
            if any(not columns.issubset({r[1] for r in conn.execute(f"PRAGMA table_info({table})")})
                   for table, columns in required.items()):
                conn.rollback()
                return {"ok": False, "result": "error", "error_name": "SCHEMA_OUTDATED",
                        "error": "required metadata columns are missing",
                        "schema_outdated": True}
            new_subject = str(subs[0]) if subs else None
            tags_js = json.dumps(tags, ensure_ascii=False) if tags else None
            aliases_js = json.dumps(aliases, ensure_ascii=False) if aliases else None
            sets, params = [], []
            if new_subject:
                sets.append("subject=?"); params.append(new_subject)
                sets.append("suggested_subjects=?"); params.append(json.dumps(subs, ensure_ascii=False))
            if tags_js:
                sets.append("tags=?"); params.append(tags_js)
            if aliases_js:
                sets.append("aliases=?"); params.append(aliases_js)
            if conf is not None:
                sets.append("confidence=?"); params.append(float(conf))
            sets.append("verify_status=?"); params.append("metadata_reviewed")
            params.append(tid)
            conn.execute("UPDATE distilled_points SET " + ", ".join(sets) + " WHERE id=?", params)
            rag_ids = [int(rr[0]) for rr in conn.execute(
                "SELECT id FROM rag_chunks WHERE point_id=? AND deleted_at IS NULL", (tid,)).fetchall()]
            for rcid in rag_ids:
                rsets, rparams = [], []
                if new_subject:
                    rsets.append("subject=?"); rparams.append(new_subject)
                if tags_js:
                    rsets.append("tags_json=?"); rparams.append(tags_js)
                if aliases_js:
                    rsets.append("aliases_json=?"); rparams.append(aliases_js)
                if rsets:
                    rparams.append(rcid)
                    conn.execute("UPDATE rag_chunks SET " + ", ".join(rsets) + " WHERE id=?", rparams)
                conn.execute("DELETE FROM rag_chunks_fts WHERE rowid=?", (rcid,))
                conn.execute(
                    "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
                    "SELECT id, COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), "
                    "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
                    "FROM rag_chunks WHERE id=? AND deleted_at IS NULL", (rcid,))
            conn.execute("UPDATE review_queue SET status='applied', applied_point_id=? WHERE queue_id=?", (tid, qid))
            conn.commit()
            return {"ok": True, "result": "review_apply", "queue_id": qid, "applied_point_id": tid,
                    "mode": "metadata_enrich", "rag_chunks_updated": len(rag_ids),
                    "aliases_indexed": len(aliases),
                    "verify_status": "metadata_reviewed"}
        if row[2] == "dedup_merge":
            sid = payload.get("survivor_id")
            dups = [int(r[0]) for r in conn.execute(
                "SELECT p.id FROM distilled_points p JOIN raw_turns r ON r.id=p.raw_turn_id"
                " WHERE p.id IN (SELECT value FROM json_each(?)) AND p.deleted_at IS NULL AND r.deleted_at IS NULL",
                [json.dumps(payload["duplicate_ids"])])]
            merged_oc = payload.get("merged_observation_count")
            ok_sur = bool(sid) and conn.execute(
                "SELECT 1 FROM distilled_points WHERE id=? AND COALESCE(deleted_at,'')=''", (sid,)).fetchone()
            if not ok_sur or not dups:
                conn.execute('UPDATE review_queue SET status=? WHERE queue_id=?', ('rejected', qid))
                conn.commit()
                return {'ok': False, 'result': 'error', 'error_name': 'DEDUP_TARGET_INVALID',
                        'error': 'survivor missing/deleted or no duplicates', 'terminal': True,
                        'status': 'rejected'}
            rag_ids = [int(rr[0]) for rr in conn.execute(
                "SELECT id FROM rag_chunks WHERE point_id IN (SELECT value FROM json_each(?)) AND deleted_at IS NULL",
                [json.dumps(dups)]).fetchall()]
            soft_delete_subtree(conn, point_ids=dups, actor=actor, reason="dedup_parent_removed")
            if merged_oc is not None:
                conn.execute("UPDATE distilled_points SET observation_count=? WHERE id=?", (int(merged_oc), sid))
            conn.execute("UPDATE review_queue SET status='applied', applied_point_id=? WHERE queue_id=?", (sid, qid))
            conn.commit()
            return {"ok": True, "result": "review_apply", "queue_id": qid, "applied_point_id": sid,
                    "mode": "dedup_merge", "duplicates_removed": len(dups), "rag_chunks_removed": len(rag_ids)}
        if row[2] == "purge_candidate":
            tid = payload.get("target_id")
            ok_t = bool(tid) and conn.execute(
                "SELECT 1 FROM distilled_points WHERE id=? AND COALESCE(deleted_at,'')=''", (tid,)).fetchone()
            if not ok_t:
                conn.execute('UPDATE review_queue SET status=? WHERE queue_id=?', ('rejected', qid))
                conn.commit()
                return {'ok': False, 'result': 'error', 'error_name': 'PURGE_TARGET_INVALID',
                        'error': 'target missing/already deleted', 'terminal': True,
                        'status': 'rejected'}
            _reason = str(payload.get("reason") or payload.get("kind") or "purge")[:200]
            rag_ids = [int(rr[0]) for rr in conn.execute(
                "SELECT id FROM rag_chunks WHERE point_id=? AND deleted_at IS NULL", (tid,)).fetchall()]
            soft_delete_subtree(conn, point_ids=[tid], actor=actor, reason=_reason)
            conn.execute("UPDATE review_queue SET status='applied', applied_point_id=? WHERE queue_id=?", (tid, qid))
            conn.commit()
            return {"ok": True, "result": "review_apply", "queue_id": qid, "applied_point_id": tid,
                    "mode": "purge_candidate", "rag_chunks_removed": len(rag_ids),
                    "reversible": "set deleted_at=NULL to restore"}
        refs = json.loads(row[4] or "[]")
        anchor, resolve_err = _resolve_apply_anchor(conn, refs)
        if anchor is None:
            err_name = resolve_err or "NO_RAW_ANCHOR"
            conn.execute("UPDATE review_queue SET status='pending', decided_at=NULL, decided_by=NULL "
                         "WHERE queue_id=?", (qid,))
            conn.commit()
            return {"ok": False, "result": "error", "error_name": err_name,
                    "error": "no source_ref maps to an existing raw_turns.id"}
        point = str(payload.get("point") or payload.get("evidence_excerpt")
                    or payload.get("suggested_action") or "(redistill candidate)").strip()
        existing_point = conn.execute(
            "SELECT id, deleted_at FROM distilled_points WHERE raw_turn_id=? AND point=? LIMIT 1",
            (anchor, str(point)[:2000]),
        ).fetchone()
        if existing_point:
            if existing_point[1]:
                conn.rollback()
                return {"ok": False, "result": "error", "error_name": "TARGET_TOMBSTONED",
                        "error": "use the original delete event to restore this point explicitly"}
            pid = int(existing_point[0])
            conn.execute(
                "UPDATE distilled_points SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                "WHERE id=?", (pid,))
            live_chunk = conn.execute(
                "SELECT id FROM rag_chunks WHERE point_id=? AND deleted_at IS NULL LIMIT 1",
                (pid,),
            ).fetchone()
            if not live_chunk:
                _rc = conn.execute(
                    "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,project,subject,"
                    "subtopic,chunk_text,tags_json,aliases_json,source_path,source_line_start,"
                    "source_line_end,token_estimate,created_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (pid, anchor, "qsleep", "", "", str(row[2] or "redistill"), "",
                     str(point)[:2000], "[]", "[]", "", 0, 0, max(1, len(str(point)) // 4),
                     datetime.now(timezone.utc).isoformat()))
                _rcid = int(_rc.lastrowid)
                conn.execute(
                    "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
                    "SELECT id, COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), "
                    "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
                    "FROM rag_chunks WHERE id=?", (_rcid,))
            else:
                conn.execute(
                    "UPDATE rag_chunks SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                    "WHERE point_id=? AND deleted_at IS NULL", (pid,))
                conn.execute(
                    "INSERT OR REPLACE INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                    "SELECT id,COALESCE(chunk_text,''),COALESCE(subject,''),COALESCE(subtopic,''),"
                    "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
                    "FROM rag_chunks WHERE point_id=? AND deleted_at IS NULL", (pid,))
            conn.execute("UPDATE distilled_points SET rag_indexed=1 WHERE id=?", (pid,))
            conn.execute("UPDATE review_queue SET status='applied', applied_point_id=? WHERE queue_id=?",
                         (pid, qid))
            conn.commit()
            return {"ok": True, "result": "review_apply", "queue_id": qid,
                    "applied_point_id": pid, "anchor_raw_turn_id": anchor,
                    "mode": "already_applied", "idempotent": True}
        # Legacy queue records omitted point/point_type. Preserve the historical
        # corrective fallback, but never coerce an explicit unknown type.
        raw_point_type = payload.get("point_type")
        _ptype = "corrective" if raw_point_type in (None, "") else str(raw_point_type).strip()
        if _ptype not in {"extractive", "abstractive", "corrective"}:
            conn.execute("UPDATE review_queue SET status='quarantined', decided_at=?, decided_by=? WHERE queue_id=?",
                         (datetime.now(timezone.utc).isoformat(), actor, qid))
            conn.commit()
            return {"ok": False, "result": "error", "error_name": "UNKNOWN_POINT_TYPE",
                    "point_type": _ptype, "terminal": True, "status": "quarantined"}
        _actor = str((body.get("actor") if isinstance(body, dict) else "") or "")
        _vstatus = "auto_approved" if _actor.startswith(("auto", "self")) else "human_approved"
        _vsource = "qsleep_repair" if _vstatus == "auto_approved" else "human_override"
        dp_cols = _table_columns(conn, "distilled_points")
        qwen_cols = {"qwen_verify_status", "vector_eligible", "verify_source", "qwen_score", "qwen_scored_at", "migration_batch_id"}
        try:
            if qwen_cols.issubset(dp_cols):
                cur = conn.execute(
                    "INSERT INTO distilled_points(raw_turn_id,subject,subtopic,point,point_type,confidence,"
                    "evidence_snippet,verify_status,rag_indexed,created_at,"
                    "qwen_verify_status,vector_eligible,verify_source,qwen_score,qwen_scored_at,migration_batch_id) "
                    "VALUES(?,?,?,?,?, ?, ?, ?, 0, ?, NULL, 1, ?, NULL, NULL, 'predevine_v0')",
                    (anchor, str(row[2] or "redistill"), str(row[1] or ""), str(point)[:2000], _ptype,
                     (0.5 if payload.get("confidence") is None else payload["confidence"]), str(payload.get("evidence_excerpt") or "")[:1000],
                     _vstatus, datetime.now(timezone.utc).isoformat(), _vsource))
            else:
                cur = conn.execute(
                    "INSERT INTO distilled_points(raw_turn_id,subject,subtopic,point,point_type,confidence,"
                    "evidence_snippet,verify_status,rag_indexed,created_at) "
                    "VALUES(?,?,?,?,?, ?, ?, ?, 0, ?)",
                    (anchor, str(row[2] or "redistill"), str(row[1] or ""), str(point)[:2000], _ptype,
                     (0.5 if payload.get("confidence") is None else payload["confidence"]), str(payload.get("evidence_excerpt") or "")[:1000],
                     _vstatus, datetime.now(timezone.utc).isoformat()))
            pid = int(cur.lastrowid)
            reuse = False
        except sqlite3.IntegrityError as exc:
            constraint = str(exc).casefold()
            if "distilled_points" not in constraint and "idx_distilled_points_unique" not in constraint:
                raise
            raced = conn.execute(
                "SELECT id, deleted_at FROM distilled_points WHERE raw_turn_id=? AND point=? LIMIT 1",
                (anchor, str(point)[:2000]),
            ).fetchone()
            if not raced or raced[1]:
                raise
            pid = int(raced[0])
            reuse = True
        conn.execute(
            "UPDATE distilled_points SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
            "WHERE id=?", (pid,))
        live_chunk = conn.execute(
            "SELECT id FROM rag_chunks WHERE point_id=? AND deleted_at IS NULL LIMIT 1",
            (pid,),
        ).fetchone()
        if not live_chunk:
            _rc = conn.execute(
                "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,project,subject,"
                "subtopic,chunk_text,tags_json,aliases_json,source_path,source_line_start,"
                "source_line_end,token_estimate,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (pid, anchor, "qsleep", "", "", str(row[2] or "redistill"), "",
                 str(point)[:2000], "[]", "[]", "", 0, 0, max(1, len(str(point)) // 4),
                 datetime.now(timezone.utc).isoformat()))
            _rcid = int(_rc.lastrowid)
            conn.execute(
                "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
                "SELECT id, COALESCE(chunk_text,''), COALESCE(subject,''), COALESCE(subtopic,''), "
                "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
                "FROM rag_chunks WHERE id=?", (_rcid,))
        else:
            _rcid = int(live_chunk[0])
            conn.execute(
                "UPDATE rag_chunks SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                "WHERE point_id=? AND deleted_at IS NULL", (pid,))
            conn.execute(
                "INSERT OR REPLACE INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                "SELECT id,COALESCE(chunk_text,''),COALESCE(subject,''),COALESCE(subtopic,''),"
                "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') "
                "FROM rag_chunks WHERE point_id=? AND deleted_at IS NULL", (pid,))
        conn.execute("UPDATE distilled_points SET rag_indexed=1 WHERE id=?", (pid,))
        conn.execute(
            "UPDATE review_queue SET status='applied', applied_point_id=? WHERE queue_id=?",
            (pid, qid))
        conn.commit()
        if reuse:
            return {"ok": True, "result": "review_apply", "queue_id": qid,
                    "applied_point_id": pid, "anchor_raw_turn_id": anchor,
                    "mode": "already_applied", "idempotent": True, "race_recovered": True}
        return {"ok": True, "result": "review_apply", "queue_id": qid, "applied_point_id": pid,
                "anchor_raw_turn_id": anchor, "rag_chunk_id": _rcid,
                "verify_status": _vstatus, "point_type": _ptype,
                "vector_pending": True,
                "lineage": {"raw_turn_id": anchor, "point_id": pid, "rag_chunk_id": _rcid}}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def handle_review_reject(body: dict[str, Any]) -> dict[str, Any]:
    """P2 reject: mark a review_queue item rejected (no memory write)."""
    _bind_api_globals()
    qid = str(body.get("queue_id") or "") if isinstance(body, dict) else ""
    actor = str((body.get("actor") if isinstance(body, dict) else None) or "human")
    if not qid:
        return {"ok": False, "result": "error", "error_name": "MISSING_ARG", "error": "queue_id required"}
    conn = connect()
    try:
        _ensure_review_table(conn)
        cur = conn.execute(
            "UPDATE review_queue SET status='rejected', decided_at=?, decided_by=? WHERE queue_id=? AND status='pending'",
            (datetime.now(timezone.utc).isoformat(), actor, qid))
        conn.commit()
        return {"ok": cur.rowcount > 0, "result": "review_reject", "queue_id": qid, "changed": cur.rowcount}
    finally:
        conn.close()

def _write_qnight_pause(source: str, *, preserve_existing: bool = False) -> bool:
    """Publish the pause before teardown; preserve an earlier owner when asked."""
    temp_path = None
    try:
        p = HOME / "qsleep" / "ledger" / "qnight_pause.json"
        payload = json.dumps({"paused_at": datetime.now(timezone.utc).isoformat(),
                              "source": source})
        p.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n",
                                         dir=p.parent, prefix=".qnight_pause.", suffix=".tmp",
                                         delete=False) as handle:
            temp_path = Path(handle.name)
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        if preserve_existing:
            try:
                os.link(temp_path, p)  # complete file, exclusive publish
            except FileExistsError:
                return p.is_file()
        else:
            os.replace(temp_path, p)
        return True
    except Exception:
        return False
    finally:
        if temp_path is not None:
            try:
                temp_path.unlink(missing_ok=True)
            except OSError:
                pass


def _clear_qnight_pause() -> bool:
    try:
        p = HOME / "qsleep" / "ledger" / "qnight_pause.json"
        if p.exists():
            p.unlink()
            return True
        return False
    except Exception:
        return False


def handle_ops_qsleep(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    resumed = _clear_qnight_pause()  # user chu dong chay QSleep = resume QNight
    out = _run_ops_bat("QSleep.bat")
    if isinstance(out, dict):
        out["qnight_pause_cleared"] = resumed
    return out

def handle_ops_qwake(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    # Establish the durable latch before detached QWake can stop the model.
    # Never replace a pause that already belongs to Anh or another source.
    paused = _write_qnight_pause("ops_qwake", preserve_existing=True)
    if not paused:
        return {"ok": False, "result": "error", "error_name": "QPAUSE_WRITE_FAILED",
                "error": "QWake was not launched because the QNight pause signal is unavailable",
                "qnight_pause_requested": False, "resident_stopped": None,
                "teardown_complete": False}
    try:
        out = _run_ops_bat("QWake.bat")
    except Exception as exc:
        out = {"ok": False, "result": "error", "error_name": "LAUNCH_FAILED",
               "error": err_type_and_tail(exc, 160)}
    if not isinstance(out, dict):
        out = {"ok": False, "result": "error", "error_name": "LAUNCH_RESULT_INVALID"}
    out["qnight_paused"] = True  # Compatibility: this is a signal, not an ACK.
    out["qnight_pause_requested"] = True
    out["pause_semantics"] = "signal_only"
    out["resident_stopped"] = None
    out["teardown_complete"] = False
    return out

def handle_ops_set_mode(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    mode = str(body.get("mode") or "").strip().lower() if isinstance(body, dict) else ""
    try:
        ensure_bin_path()
        import mode_manager as _mm
        if mode != "low":
            return {"ok": False, "result": "error", "error_name": "MODE_LOCKED_LOW_ONLY",
                    "error": "ToolQ only permits low mode; mid/full are disabled"}
        return _mm.set_mode(mode, source="manual", wait_health=25)
    except Exception as exc:
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 160)}

def _local_model_required_error(mm) -> dict | None:
    """Return a structured readiness error; Loading is never collapsed into down."""
    service = mm.llama_status()
    state = str(service.get("state") or "unknown")
    if state == "ready":
        return None
    names = {
        "loading": "MODEL_LOADING",
        "foreign": "PORT_FOREIGN_OWNER",
        "unknown": "OWNER_UNKNOWN",
        "down": "NO_MODEL",
    }
    messages = {
        "loading": "local model is still loading; retry after readiness",
        "foreign": ":8088 is owned by another process/model",
        "unknown": ":8088 ownership could not be verified",
        "down": "local model is not running; choose GPU mode first or use api/cli",
    }
    return {"ok": False, "result": "error", "error_name": names.get(state, "MODEL_UNAVAILABLE"),
            "error": messages.get(state, "local model is unavailable"),
            "llama_state": state, "loading": state == "loading",
            "retryable": state == "loading", "service": service}


_QSLEEP_MODULES: dict[tuple[str, str], Any] = {}
_QSLEEP_MODULE_LOCK = threading.Lock()
_CODE_ROOT = Path(__file__).resolve().parents[2]


def _load_qsleep_module(rel: str, name: str) -> Any:
    """Load installed code once without leaking its import paths into the API."""
    import importlib.util

    key = (rel, name)
    with _QSLEEP_MODULE_LOCK:
        if key in _QSLEEP_MODULES:
            return _QSLEEP_MODULES[key]
        path = Path(__file__).resolve().parents[2] / rel
        if not path.is_file():
            raise ImportError(f"Cannot load QSleep module: {rel}")
        spec = importlib.util.spec_from_file_location(name, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load QSleep module: {rel}")
        module = importlib.util.module_from_spec(spec)
        previous_path = list(sys.path)
        try:
            try:
                spec.loader.exec_module(module)
            except Exception as exc:
                exc._qsave_exec_phase = True
                raise
        finally:
            sys.path[:] = previous_path
        _QSLEEP_MODULES[key] = module
        return module


def _writer_launch_conflict(mm: Any, job: str) -> dict[str, Any] | None:
    """Ask the same admission predicates as the worker before detached launch."""
    def refuse(error_name: str, error: str, **extra: Any) -> dict[str, Any]:
        # The ops UI renders ``error`` verbatim (TQ.api.err); a refusal without
        # it shows "[object Object]", so the text is a required argument here.
        return {"ok": False, "result": "error", "error_name": error_name,
                "error": error, **extra}

    wait = "doi xong roi chay lai (tranh DB lock contention)"
    if mm.job_running():
        return refuse("JOB_RUNNING", f"mot QSleep/BM25 job dang chay — {wait}")

    ledger = HOME / "qsleep" / "ledger"
    state_path = ledger / "qnight_state.json"
    try:
        try:
            state_path.stat()
        except FileNotFoundError:
            state_present = False
        else:
            state_present = True
        if state_present:
            state_io = _load_qsleep_module("qsleep/state_io.py", "_qn_state_io")
            state = state_io.read_json(state_path)
            if state is None:
                raise ValueError("QNight state is unreadable")
            derived = state_io.apply_derived(state)
            if derived["running"]:
                current = derived.get("current") or derived.get("phase")
                return refuse("QNIGHT_RUNNING",
                              f"QNight pass dang chay ({current or 'p-job'}) — {wait}",
                              current=current)
    except Exception as exc:
        from clm_lib.error_format import err_type_and_tail
        return refuse("QNIGHT_STATE_UNAVAILABLE", err_type_and_tail(exc, 160))

    try:
        common = _load_qsleep_module("qsleep/bin/clm_qnight_common.py", "_qn_common_api")
        busy = common.other_job_running(job, ledger=ledger, lock_dir=HOME / "locks")
        if busy:
            return refuse("JOB_RUNNING", f"writer '{busy}' dang chay — {wait}", busy_job=busy)
    except Exception as exc:
        from clm_lib.error_format import err_type_and_tail
        return refuse("WRITER_STATE_UNAVAILABLE", err_type_and_tail(exc, 160))
    return None


def handle_ops_bm25(body: dict[str, Any]) -> dict[str, Any]:
    """Run BM25-assist scorer (standalone, ngoai QSleep) detached; set bm25.running flag (watcher skip)."""
    _bind_api_globals()
    import subprocess as _sp
    try:
        ensure_bin_path()
        import mode_manager as _mm
        conflict = _writer_launch_conflict(_mm, "bm25")
        if conflict is not None:
            return conflict
        _be, _env, _need_llama = _qnight_spawn_env()
        if _need_llama:
            _gate = _local_model_required_error(_mm)
            if _gate is not None:
                return _gate
        limit = 200
        if isinstance(body, dict):
            try:
                limit = max(1, min(5000, int(body.get("limit", 200))))
            except Exception:
                limit = 200
        import sys as _sys
        scorer = _CODE_ROOT / "qsleep" / "bin" / "clm_assist_rerank.py"
        cmd = [_sys.executable, str(scorer), "--limit", str(limit), "--db", str(DB_PATH)]
        if isinstance(body, dict) and body.get("release_after"):
            cmd.append("--release-after")
        _sp.Popen(cmd, cwd=str(_CODE_ROOT / "qsleep" / "bin"), env=_env,
                  stdin=_sp.DEVNULL, stdout=_sp.DEVNULL, stderr=_sp.DEVNULL,
                  creationflags=getattr(_sp, "CREATE_NO_WINDOW", 0))
        return {"ok": True, "result": "bm25", "started": True, "limit": limit,
                "release_after": bool(isinstance(body, dict) and body.get("release_after")),
                "note": "chay nen; xem panel Model activity"}
    except Exception as exc:
        from clm_lib.backend_guard import CloudNotAllowedForPipeline, ERROR_NAME
        if isinstance(exc, CloudNotAllowedForPipeline):
            return {"ok": False, "result": "error", "error_name": ERROR_NAME,
                    "error": err_type_and_tail(exc, 160), **exc.as_dict()}
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 160)}

def _load_quiescence_gate(home: Path):
    """Load installed drain code; HOME only selects the ledger passed to it."""
    return _load_qsleep_module(
        "qsleep/controller/qwake.py", "_qwake_api",
    )._wait_for_quiescence


def _load_lease_manager():
    """Use installed lease code and the same cached file loader as the drain."""
    return _load_qsleep_module(
        "qsleep/ledger/lease_manager.py", "_qpause_lease_manager",
    ).LeaseManager

def _state_io():
    """Load the qsleep state_io module via the cached file loader."""
    # M8: provider-used state_io functions never import clm_lib.runlock.
    return _load_qsleep_module("qsleep/state_io.py", "_qn_state_io")

def handle_ops_qpause(body: dict[str, Any]) -> dict[str, Any]:
    """Pause writers, stop the model, then rollback only proven lease owners."""
    _bind_api_globals()
    try:
        ensure_bin_path()
        import mode_manager as _mm
        ledger = HOME / "qsleep" / "ledger"
        # A durable pause must exist before the model is stopped. Replacing a
        # session-owned pause also prevents that session from releasing it.
        if not _write_qnight_pause("ops_qpause"):
            return {"ok": False, "result": "qpause", "error_name": "QPAUSE_WRITE_FAILED",
                    "error": "QNight pause could not be published; model was not stopped",
                    "pause_applied": False, "qnight_paused": False,
                    "model_killed": False, "rolled_back": [], "rollback_failed_count": 0}
        # Resolve the drain gate BEFORE the model stop: a gate that cannot load
        # would otherwise cost the model and still skip every rollback.
        try:
            gate = _load_quiescence_gate(HOME)
        except Exception as exc:
            return {"ok": False, "result": "qpause", "error_name": "QUIESCENCE_GATE_UNAVAILABLE",
                    "error": err_type_and_tail(exc, 200), "pause_applied": True, "qnight_paused": True,
                    "model_killed": False, "rolled_back": [], "rollback_failed_count": 0}
        try:
            LeaseManager = _load_lease_manager()
        except Exception as exc:
            return {"ok": False, "result": "qpause", "error_name": "LEASE_MANAGER_UNAVAILABLE",
                    "error": err_type_and_tail(exc, 200), "pause_applied": True, "qnight_paused": True,
                    "model_killed": False, "rolled_back": [], "rollback_failed_count": 0}
        kill_result = _mm.kill_llama_checked()
        if not isinstance(kill_result, dict):
            kill_result = {"ok": False, "error_name": "LLAMA_STOP_RESULT_INVALID",
                           "error": "model stop returned no status"}
        result = {"ok": False, "result": "qpause",
                  "model_killed": bool(kill_result.get("stopped")), "kill": kill_result,
                  "rolled_back": [], "rollback_failed": [], "rollback_failed_count": 0,
                  "qnight_paused": True, "pause_applied": True}
        stop_confirmed = (kill_result.get("ok") is True and
                          (kill_result.get("stopped") is True or
                           (kill_result.get("result") == "not_running" and kill_result.get("stopped") is False)))
        if not stop_confirmed:
            result["error_name"] = kill_result.get("error_name") or "LLAMA_STOP_REFUSED"
            result["error"] = kill_result.get("error") or "model stop not confirmed"
            result["rollback_skipped"] = True
            return result
        try:
            if gate(ledger, timeout_seconds=15.0) is not None:
                raise RuntimeError("writer drain returned an invalid acknowledgement")
        except Exception as exc:
            result["error_name"] = "WRITER_NOT_QUIESCENT"
            result["error"] = err_type_and_tail(exc, 200)
            result["rollback_skipped"] = True
            result["retryable"] = True
            return result
        leases = ledger / "cluster_leases"
        if leases.exists() and not leases.is_dir():
            result["error_name"] = "LEASE_DIR_INVALID"
            result["error"] = "cluster_leases exists but is not a directory"
            return result
        try:
            entries = sorted((f for f in leases.iterdir() if f.suffix == ".lease"),
                             key=lambda f: f.name) if leases.is_dir() else []
        except OSError as exc:
            result["error_name"] = "LEASE_SCAN_FAILED"
            result["error"] = err_type_and_tail(exc, 200)
            return result
        if entries:
            ledger_text = str(ledger)
            try:
                mgr = LeaseManager(ledger_text)
            except Exception as exc:
                result["error_name"] = "LEASE_MANAGER_UNAVAILABLE"
                result["error"] = err_type_and_tail(exc, 200)
                return result
            failures = []
            for path in entries:
                cid = path.stem
                try:
                    lease = mgr._read_lease_unsafe(cid)
                    run_id = lease.get("run_id") if isinstance(lease, dict) else None
                    if not run_id:
                        failures.append({"cluster_id": cid, "error_name": "LEASE_OWNER_UNKNOWN"})
                    elif mgr.rollback_pending(cid, run_id=run_id):
                        result["rolled_back"].append(cid)
                    else:
                        failures.append({"cluster_id": cid, "error_name": "ROLLBACK_REFUSED"})
                except Exception as exc:
                    failures.append({"cluster_id": cid, "error_name": type(exc).__name__,
                                     "error": err_type_and_tail(exc, 120)})
            result["rollback_failed_count"] = len(failures)
            result["rollback_failed"] = failures[:25]
            if failures:
                result["error_name"] = "LEASE_ROLLBACK_FAILED"
                result["error"] = f"{len(failures)} lease rollback(s) failed or owner changed"
                return result
        result["ok"] = True
        result["note"] = "QNight pause active; writers drained; leases rolled back"
        return result
    except Exception as exc:
        return {"ok": False, "result": "error", "error_name": type(exc).__name__,
                "error": err_type_and_tail(exc, 160)}


def handle_qjobs_run(body):
    """Launch 1 P-job generator detached. body: {job, mode?, llm?, release_after?}"""
    _bind_api_globals()
    import subprocess as _sp, sys as _sys
    job = str(body.get("job") or "").strip().lower() if isinstance(body, dict) else ""
    scripts = {"metadata": "clm_qtask_metadata.py", "dedup": "clm_qtask_dedup.py",
               "rerank": "clm_qtask_rerank.py", "purge": "clm_qtask_purge.py"}
    if job not in scripts:
        return {"ok": False, "result": "error", "error_name": "BAD_JOB", "error": "job=metadata|dedup|rerank|purge"}
    needs_model = job in ("metadata", "rerank")
    try:
        ensure_bin_path()
        import mode_manager as _mm
        # §4b guard (2026-08-18): refuse to launch a manual p-job while a QSleep
        # job OR a QNight pass is already running. Two writers on the single
        # librarian.db writer lock is exactly the contention that made metadata
        # fail with "database is locked". job_running() covers qsleep.lock (pid-
        # alive) + cluster leases + bm25; qnight_state.running covers an in-flight
        # qnight pass (p1..p5) whose embedded qsleep may not have set qsleep.lock.
        conflict = _writer_launch_conflict(_mm, job)
        if conflict:
            return conflict
        _be, _env, _need_llama = _qnight_spawn_env()
        if needs_model and _need_llama:
            _gate = _local_model_required_error(_mm)
            if _gate is not None:
                return _gate
        binp = _CODE_ROOT / "qsleep" / "bin"
        cmd = [_sys.executable, str(binp / scripts[job])]
        if job == "purge":
            cmd += ["--mode", str((body.get("mode") if isinstance(body, dict) else None) or "report")]
        if job == "dedup" and not (isinstance(body, dict) and body.get("llm")):
            cmd += ["--no-llm"]
        if isinstance(body, dict) and body.get("release_after"):
            cmd += ["--release-after"]
        _sp.Popen(cmd, cwd=str(binp), env=_env, stdin=_sp.DEVNULL, stdout=_sp.DEVNULL, stderr=_sp.DEVNULL,
                  creationflags=getattr(_sp, "CREATE_NO_WINDOW", 0))
        return {"ok": True, "result": "qjobs_run", "job": job, "started": True}
    except Exception as exc:
        from clm_lib.backend_guard import CloudNotAllowedForPipeline, ERROR_NAME
        if isinstance(exc, CloudNotAllowedForPipeline):
            return {"ok": False, "result": "error", "error_name": ERROR_NAME,
                    "error": err_type_and_tail(exc, 160), **exc.as_dict()}
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 160)}

def handle_qjobs_run_qnight(body):
    _bind_api_globals()
    try:
        ensure_bin_path()
        resumed = _clear_qnight_pause()
        _be, _env, _need_llama = _qnight_spawn_env()
        from clm_lib.qnight_control import launch_runner
        launched = launch_runner(HOME, _CODE_ROOT, _env,
                                 skip_qsleep=bool(isinstance(body, dict) and body.get("skip_qsleep")))
        return {**launched, "result": "qnight", "qnight_pause_cleared": resumed}
    except Exception as exc:
        from clm_lib.backend_guard import CloudNotAllowedForPipeline, ERROR_NAME
        if isinstance(exc, CloudNotAllowedForPipeline):
            return {"ok": False, "result": "error", "error_name": ERROR_NAME,
                    "error": err_type_and_tail(exc, 160), **exc.as_dict()}
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 160)}

def handle_qjobs_pause(body):
    """Require allowlisted source. Empty/default qjobs_pause used to latch
    forever (12:50 2026-09-05). InteractiveHold never writes this file.
    a_council_auto does not overwrite a manual/ops source."""
    _bind_api_globals()
    try:
        raw_src = ""
        if isinstance(body, dict) and body.get("source") is not None:
            raw_src = str(body.get("source")).strip()[:40]
        if not raw_src:
            return {"ok": False, "result": "error", "error_name": "SOURCE_REQUIRED",
                    "error": "POST /qjobs/pause requires source in {ui_pause,a_council_auto}"}
        if raw_src in {"qjobs_pause", "ask", "query", "pre_search"}:
            return {"ok": False, "result": "error", "error_name": "SOURCE_NOT_ALLOWED",
                    "error": f"source={raw_src} is not an allowed pause latch writer"}
        if raw_src not in {"ui_pause", "a_council_auto"}:
            return {"ok": False, "result": "error", "error_name": "SOURCE_NOT_ALLOWED",
                    "error": f"source={raw_src} not in allowlist ui_pause|a_council_auto"}
        src = raw_src
        p = HOME / "qsleep" / "ledger" / "qnight_pause.json"
        # One latch writer for every source (_write_qnight_pause): the file is
        # published complete, and a_council_auto publishes exclusively. The old
        # read-then-write_text let a ui_pause/ops_qpause landing between the read
        # and the write be replaced by a_council_auto, which auto-resume
        # (only_source=a_council_auto) then deleted: a manual pause silently cleared.
        auto = src == "a_council_auto"
        if not _write_qnight_pause(src, preserve_existing=auto):
            return {"ok": False, "result": "error", "error_name": "PAUSE_WRITE_FAILED",
                    "error": "qnight_pause.json was not published"}
        if auto:
            try:
                cur = json.loads(p.read_text(encoding="utf-8")).get("source", "")
            except Exception:
                cur = ""  # unreadable stays as-is; only a manual resume clears it
            if cur != "a_council_auto":
                return {"ok": True, "result": "qpause_signal", "paused": True,
                        "kept_source": cur or "unreadable",
                        "note": "pause nguon khac dang co - giu nguyen"}
        return {"ok": True, "result": "qpause_signal", "paused": True, "source": src}
    except Exception as exc:
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 160)}

def handle_qjobs_resume(body):
    """Combo-3: nhan optional 'only_source' â€” chi xoa pause neu source khop (de [A]
    auto-resume khong xoa nham pause tay cua Anh). Khong only_source = xoa nhu cu."""
    _bind_api_globals()
    try:
        only = ""
        if isinstance(body, dict) and body.get("only_source"):
            only = str(body.get("only_source")).strip()
        p = HOME / "qsleep" / "ledger" / "qnight_pause.json"
        existed = p.exists()
        if only and not existed:
            return {"ok": True, "result": "qwake_signal", "resumed": False,
                    "wake_queued": False}
        if existed and only:
            try:
                cur = json.loads(p.read_text(encoding="utf-8")).get("source", "")
            except Exception:
                cur = ""
            if cur != only:
                return {"ok": True, "result": "qwake_signal", "resumed": False,
                        "kept_source": cur, "note": "pause thuoc nguon khac â€” khong xoa"}
        if existed:
            p.unlink()
        from clm_lib.qnight_control import request_resume, ensure_resident
        token = request_resume(HOME)
        _be, _env, _need_llama = _qnight_spawn_env()
        launched = ensure_resident(HOME, _CODE_ROOT, _env)
        return {**launched, "result": "qwake_signal", "resumed": existed,
                "wake_queued": True, "resume_token": token}
    except Exception as exc:
        from clm_lib.backend_guard import CloudNotAllowedForPipeline
        if isinstance(exc, CloudNotAllowedForPipeline):
            return {"ok": False, "result": "error", **exc.as_dict(), "error": str(exc)}
        return {"ok": False, "result": "error", "error": err_type_and_tail(exc, 160)}

def _qnight_pause_path():
    home = globals().get("HOME") or os.environ.get("CLAUDE_MEM_HOME")
    if not home or not Path(home).is_absolute():
        raise RuntimeError("absolute ToolQ HOME is required for pause checks")
    return Path(home) / "qsleep" / "ledger" / "qnight_pause.json"


def _qpause_requested():
    """True when qnight_pause.json exists (any source, including a_council_auto)."""
    try:
        return _qnight_pause_path().exists()
    except Exception:
        return True  # Unreadable pause state must never authorize an apply.


def live_server_generation():
    """Process-local generation fence. Tests may monkeypatch this."""
    live = globals().get("SERVER_GENERATION")
    if live not in (None, ""):
        return str(live)
    return str(os.getpid())


def _apply_all_generation_mismatch(body):
    if not isinstance(body, dict):
        return None
    offered = body.get("generation", body.get("server_generation"))
    if offered in (None, ""):
        live = live_server_generation()
        return {
            "ok": False,
            "result": "error",
            "error_name": "GENERATION_MISSING",
            "skipped": "generation_missing",
            "generation": str(live),
            "applied": 0,
            "rejected": 0,
            "gated_out": 0,
            "failed": 0,
            "schema_outdated": 0,
            "total": 0,
            "error": "apply_all requires generation (or server_generation)",
        }
    live = live_server_generation()
    if str(offered) == str(live):
        return None
    return {
        "ok": False,
        "result": "error",
        "error_name": "GENERATION_MISMATCH",
        "skipped": "generation_mismatch",
        "generation": str(live),
        "offered_generation": str(offered),
            "applied": 0,
            "rejected": 0,
            "gated_out": 0,
            "failed": 0,
            "schema_outdated": 0,
            "total": 0,
        "error": "body/server generation does not match live generation",
    }


def handle_qjobs_apply_all(body):
    """Bulk-apply pending candidates of one type via handle_review_apply (reversible,
    logged). Deterministic types (metadata_enrich|dedup_merge|purge_candidate) apply
    directly. redistill_candidate is CLOSED-LOOP self-adjudicated first: Q reranks the
    distilled content against its raw evidence and only auto-approves the faithful,
    grounded, confident ones (no human). Fail-closed if the scorer is unavailable.

    Deadlock-safe: the scoring reads and the auto-reject writes each finish and CLOSE
    their connection BEFORE any handle_review_apply write runs, so two write
    connections to the SQLite file are never open at the same time."""
    _bind_api_globals()
    if _qpause_requested():
        return {
            "ok": False,
            "result": "skipped",
            "skipped": "paused",
            "error_name": "QNIGHT_PAUSED",
            "applied": 0,
            "rejected": 0,
            "gated_out": 0,
            "failed": 0,
            "schema_outdated": 0,
            "total": 0,
            "error": "qnight_pause.json present; apply_all refused",
        }
    gen_block = _apply_all_generation_mismatch(body)
    if gen_block is not None:
        return gen_block
    ct = str(body.get("candidate_type") or "").strip() if isinstance(body, dict) else ""
    if ct not in ("metadata_enrich", "dedup_merge", "purge_candidate", "redistill_candidate"):
        return {"ok": False, "result": "error", "error_name": "BAD_TYPE",
                "error": "candidate_type=metadata_enrich|dedup_merge|purge_candidate|redistill_candidate"}
    try:
        limit = max(1, min(5000, int(body.get("limit", 2000))))
    except Exception:
        limit = 2000
    gated = ct == "redistill_candidate"
    total = applied = rejected = gated_out = failed = schema_outdated = 0

    def busy_exception(exc):
        import sqlite3
        code = getattr(exc, "sqlite_errorcode", None)
        return (isinstance(exc, sqlite3.OperationalError) and isinstance(code, int)
                and (code & 0xff) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED))

    def defer(reason):
        _apply_log('apply_all DEFER type=%s applied=%d failed=%d reason=%s'
                   % (ct, applied, failed, reason))
        return {"ok": False, "result": "apply_all", "candidate_type": ct,
                "deferred": True, "retryable": True, "incomplete": True, "drained": False,
                "error_name": "WRITER_BUSY", "reason": str(reason),
                "applied": applied, "rejected": rejected, "gated_out": gated_out,
                "failed": failed, "total": total}

    conn = None
    try:
        conn = connect()
        _ensure_review_table(conn)
        rows = conn.execute(
            "SELECT queue_id, payload_json, source_refs_json FROM review_queue "
            "WHERE candidate_type=? AND status='pending' ORDER BY ingested_at LIMIT ?",
            (ct, limit)).fetchall()
    except Exception as exc:
        if busy_exception(exc):
            return defer(str(exc))
        raise
    finally:
        if conn is not None:
            conn.close()
    total = len(rows)
    gated_out = 0
    scoring_failed = 0
    snapshots = {row[0]: row for row in rows}
    if gated:
        _scorer = None
        try:
            from clm_lib.auto_adjudicate import score_redistill_candidate as _scorer
        except Exception:
            _scorer = None
        if not callable(_scorer):
            return {"ok": False, "result": "error", "error_name": "SCORER_UNAVAILABLE",
                    "applied": 0, "rejected": 0, "gated_out": 0, "failed": total, "total": total}
        to_apply = []
        rejects = []
        sconn = None
        try:
            sconn = connect()
            for row in rows:
                qid = row[0]
                try:
                    pl = json.loads(row[1] or "{}")
                except (TypeError, ValueError):
                    pl = None
                if not isinstance(pl, dict):
                    scoring_failed += 1
                    continue
                # DS-04: score the canonical point that apply will write, not excerpt.
                content = pl.get("point") or pl.get("evidence_excerpt") or ""
                sids = pl.get("source_ids")
                if not sids:
                    try:
                        sids = json.loads(row[2] or "[]")
                    except Exception:
                        sids = []
                try:
                    verdict = _scorer(sconn, content, sids, pl.get("confidence", 0), None)
                except Exception as _ge:
                    if busy_exception(_ge):
                        raise
                    verdict = {"approve": False, "retryable": True, "reason": "gate_error:%s" % type(_ge).__name__}
                if (not isinstance(verdict, dict) or not isinstance(verdict.get("approve"), bool)
                        or verdict.get("retryable") is True
                        or str(verdict.get("reason") or "") in ("no_reranker", "reranker_unavailable", "invalid_reranker_response")
                        or str(verdict.get("reason") or "").startswith("gate_error:")):
                    scoring_failed += 1
                    continue
                if verdict["approve"] is True:
                    to_apply.append(qid)
                else:
                    rejects.append((qid, "%s/faith=%s" % (verdict.get("reason"), verdict.get("faithfulness"))))
        except Exception as exc:
            if busy_exception(exc):
                failed = scoring_failed
                return defer(str(exc))
            raise
        finally:
            if sconn is not None:
                sconn.close()
        gated_out = 0
        if rejects:
            if _qpause_requested():
                return {
                    'ok': False,
                    'result': 'skipped',
                    'skipped': 'paused',
                    'error_name': 'QNIGHT_PAUSED',
                    'applied': 0,
                    'rejected': 0,
                    'gated_out': 0,
                    'failed': 0,
                    'schema_outdated': 0,
                    'total': total,
                    'error': 'qnight_pause.json present before auto_reject write; rejects left pending',
                }
            gen_rej = _apply_all_generation_mismatch(body)
            if gen_rej is not None:
                gen_rej['applied'] = 0
                gen_rej['rejected'] = 0
                gen_rej['gated_out'] = 0
                gen_rej['failed'] = 0
                gen_rej['schema_outdated'] = 0
                gen_rej['total'] = total
                return gen_rej
            rconn = None
            try:
                rconn = connect()
                _begin_immediate_with_retry(rconn)
                for qid, reason in rejects:
                    original = snapshots[qid]
                    updated = rconn.execute(
                        "UPDATE review_queue SET status='auto_rejected', decided_at=?, "
                        "decided_by='self_adjudicate' WHERE queue_id=? AND status='pending' "
                        "AND candidate_type=? AND payload_json IS ? AND source_refs_json IS ?",
                        (datetime.now(timezone.utc).isoformat(), qid, ct, original[1], original[2]))
                    if updated.rowcount == 1:
                        gated_out += 1
                        _apply_log('GATED_OUT %s %s' % (qid, reason))
                    else:
                        scoring_failed += 1
                rconn.commit()
            except Exception as exc:
                if rconn is not None:
                    rconn.rollback()
                if busy_exception(exc):
                    gated_out = 0  # The rejected batch was rolled back, not landed.
                    failed = scoring_failed
                    return defer(str(exc))
                raise
            finally:
                if rconn is not None:
                    rconn.close()
    else:
        to_apply = [row[0] for row in rows]
    applied = rejected = schema_outdated = 0
    failed = scoring_failed
    _apply_log('apply_all START type=%s total=%d gated_out=%d to_apply=%d'
               % (ct, total, gated_out, len(to_apply)))
    _actor = 'self_adjudicate' if gated else 'apply_all'
    for qid in to_apply:
        if _qpause_requested():
            return {
                'ok': False,
                'result': 'skipped',
                'skipped': 'paused',
                'error_name': 'QNIGHT_PAUSED',
                'applied': applied,
                'rejected': rejected,
                'gated_out': gated_out,
                'failed': failed,
                'schema_outdated': schema_outdated,
                'total': total,
                'error': 'qnight_pause.json present mid-batch; remaining not applied',
            }
        gen_mid = _apply_all_generation_mismatch(body)
        if gen_mid is not None:
            gen_mid['applied'] = applied
            gen_mid['rejected'] = rejected
            gen_mid['gated_out'] = gated_out
            gen_mid['failed'] = failed
            gen_mid['schema_outdated'] = schema_outdated
            gen_mid['total'] = total
            return gen_mid
        original = snapshots[qid]
        try:
            res = handle_review_apply({'queue_id': qid, 'actor': _actor,
                                      'expected_candidate_type': ct,
                                      'expected_payload_json': original[1],
                                      'expected_source_refs_json': original[2]})
        except Exception as exc:
            if busy_exception(exc):
                return defer(str(exc))
            res = {'ok': False, 'error_name': type(exc).__name__}
        if not isinstance(res, dict):
            res = {'ok': False, 'error_name': 'INVALID_APPLY_RESPONSE'}
        # S15 (DEC-B28/C43): additive schema-outdated signal; the counting
        # chain below is unchanged.
        if res.get('schema_outdated'):
            schema_outdated += 1
            _apply_log('SCHEMA_OUTDATED %s' % qid)
        if res.get('ok') is False and res.get('error_name') in (
                'WRITER_BUSY', 'WriterBusy', 'QNightApplyActive', 'SQLITE_BUSY', 'SQLITE_LOCKED'):
            return defer(res.get('reason') or res.get('error') or res['error_name'])
        if res.get('ok') is True:
            applied += 1
            _apply_log('APPLIED %s point=%s mode=%s' % (qid, res.get('applied_point_id'), res.get('mode')))
        elif res.get('terminal') and res.get('status') == 'rejected':
            rejected += 1
            _apply_log('REJECTED %s %s' % (qid, res.get('error_name')))
        else:
            failed += 1
            _apply_log('FAIL %s %s' % (qid, res.get('error_name')))
    ok = failed == 0
    _apply_log('apply_all DONE type=%s applied=%d rejected=%d gated_out=%d failed=%d'
               % (ct, applied, rejected, gated_out, failed))
    result = {'ok': ok, 'result': 'apply_all', 'candidate_type': ct,
              'applied': applied, 'rejected': rejected, 'gated_out': gated_out,
              'failed': failed, 'total': total, 'schema_outdated': schema_outdated}
    if failed:
        result.update({'error_name': 'APPLY_ALL_FAILED',
                       'error': 'one or more candidates remain retryable failures'})
    return result
def handle_zone_create(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    name = clean_space(body.get("name") or "").upper()
    if not name or _re_zone_name.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", name) is None:
        return {
            "ok": False,
            "error_name": "InvalidZoneName",
            "error": "invalid zone name (must match ^[A-Za-z][A-Za-z0-9_]*$)",
        }
    description = clean_space(body.get("description") or "") or None
    raw_subzones = body.get("subzones") or []
    if not isinstance(raw_subzones, list) or not all(isinstance(s, str) for s in raw_subzones):
        return {"ok": False, "error_name": "InvalidSubzones", "error": "subzones must be a list of strings"}
    subzones = []
    try:
        for raw_subzone in raw_subzones:
            subzone = normalize_subzone(name, raw_subzone)
            if subzone and subzone not in subzones:
                subzones.append(subzone)
    except InvalidSubzone as exc:
        return {"ok": False, "error_name": "InvalidSubzone", "error": str(exc)}
    try:
        rank = int(body.get("rank") if body.get("rank") not in (None, "") else 9)
    except (TypeError, ValueError):
        return {"ok": False, "error_name": "InvalidRank", "error": "rank must be an integer"}
    auto_update = 1 if body.get("auto_update") else 0
    force = bool(body.get("force"))
    if name in BUILTIN_ZONES and not force:
        return {"ok": False, "error_name": "BuiltinZoneProtected", "error": f"cannot modify built-in zone {name} without force=true"}
    conn = connect()
    try:
        conn.execute("BEGIN")
        existing = conn.execute("SELECT 1 FROM zones WHERE name=?", (name,)).fetchone()
        if existing:
            conn.rollback()
            return {"ok": False, "error": f"zone {name} already exists"}
        try:
            conn.execute(
                "INSERT INTO zones(name, description, subzones_json, auto_update, rank, created_at) VALUES(?,?,?,?,?,?)",
                (name, description, json.dumps(subzones), auto_update, rank, utc_now()),
            )
        except sqlite3.IntegrityError:
            conn.rollback()
            return {"ok": False, "error": f"zone {name} already exists", "idempotent": True, "race_recovered": True}
        conn.commit()
        result = {"ok": True, "zone": name, "subzones": subzones, "auto_update": bool(auto_update), "rank": rank}
        try:
            invalidate_zone_cache()
            from clm_lib.dashboard_publisher import get_publisher
            get_publisher(HOME, DB_PATH).request_refresh_async()
        except Exception:
            pass
        return result
    except Exception as exc:
        try: conn.rollback()
        except Exception: pass
        return {"ok": False, "error": str(exc)}
    finally:
        conn.close()

def handle_zone_delete(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    name = clean_space(body.get("name") or "").upper()
    if not name:
        return {"ok": False, "error": "name required", "error_name": "MissingField"}
    for field in ("purge_data", "force"):
        if not isinstance(body.get(field, False), bool):
            return {"ok": False, "error_name": "InvalidBoolean", "error": f"{field} must be a boolean"}
    purge_data = body.get("purge_data", False)
    force = body.get("force", False)
    if name in BUILTIN_ZONES and not force:
        return {"ok": False, "error_name": "BuiltinZoneProtected", "error": f"cannot delete built-in zone {name} without force=true"}
    conn = connect()
    try:
        ensure_filter_schema(conn)
        _begin_immediate_with_retry(conn)
        existing = conn.execute(
            "SELECT name,description,subzones_json,auto_update,rank,created_at FROM zones WHERE name=?",
            (name,)).fetchone()
        if not existing:
            conn.rollback()
            return {"ok": False, "error": f"zone {name} not found", "error_name": "ZoneNotFound"}

        tables = {
            str(r[0])
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        raw_refs = int(conn.execute(
            "SELECT COUNT(*) FROM raw_turns "
            "WHERE zone=? AND COALESCE(deleted_at, '') = ''",
            (name,),
        ).fetchone()[0])
        index_refs = (
            int(conn.execute(
                "SELECT COUNT(*) FROM zone_index WHERE zone=?", (name,)
            ).fetchone()[0])
            if "zone_index" in tables else 0
        )
        watch_refs = (
            int(conn.execute(
                "SELECT COUNT(*) FROM watched_folders WHERE zone=?", (name,)
            ).fetchone()[0])
            if "watched_folders" in tables else 0
        )
        references = {
            "active_raw_turns": raw_refs,
            "zone_index": index_refs,
            "watched_folders": watch_refs,
        }
        if not purge_data and any(references.values()):
            conn.rollback()
            return {
                "ok": False,
                "result": "zone_in_use",
                "error_name": "ZoneInUse",
                "error": f"zone {name} still has data/watch references; set purge_data=true",
                "references": references,
            }

        now, event_id = utc_now(), uuid.uuid4().hex
        delete_owner, reason = f"filter:{event_id}", f"zone {name} deleted"
        affected: dict[str, list[int]] = {}
        zone_snapshot = []
        watch_snapshot = [list(r) for r in conn.execute(
            "SELECT path,db_path,zone,subzone,recursive,auto_delete_after_hours,added_at,last_scanned_at "
            "FROM watched_folders WHERE zone=?", (name,))] if "watched_folders" in tables else []
        purged = 0
        if purge_data:
            rt_ids = [
                int(r[0])
                for r in conn.execute(
                    "SELECT DISTINCT rt.id FROM raw_turns rt "
                    "LEFT JOIN zone_index zi ON zi.raw_turn_id=rt.id "
                    "WHERE (rt.zone=? OR zi.zone=?) "
                    "AND COALESCE(rt.deleted_at, '') = ''",
                    (name, name),
                ).fetchall()
            ]
            if "zone_index" in tables:
                zone_snapshot = [list(r) for r in conn.execute(
                    "SELECT raw_turn_id,zone,subzone,ingested_at FROM zone_index "
                    "WHERE zone=? OR raw_turn_id IN (SELECT value FROM json_each(?))",
                    (name, json.dumps(rt_ids)))]
            if rt_ids:
                for offset in range(0, len(rt_ids), 500):
                    batch = rt_ids[offset:offset + 500]
                    soft_delete_subtree(conn, raw_turn_ids=batch, actor=delete_owner,
                                        reason=reason, stamp=now, affected=affected)
                purged = len(rt_ids)
            if "zone_index" in tables:
                conn.execute("DELETE FROM zone_index WHERE zone=?", (name,))
            if "watched_folders" in tables:
                conn.execute("DELETE FROM watched_folders WHERE zone=?", (name,))

        conn.execute(
            "INSERT INTO filter_events(event_id,action,actor,reason,query,match_json,"
            "affected_json,affected_count,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (event_id, "delete", "zone_delete", reason, "", json.dumps({
                "delete_owner": delete_owner, "zone_delete": list(existing),
                "zone_index": zone_snapshot, "watched_folders": watch_snapshot,
            }), json.dumps(affected), sum(len(ids) for ids in affected.values()), now),
        )
        conn.execute("DELETE FROM zones WHERE name=?", (name,))
        conn.commit()
        result = {
            "ok": True,
            "result": "zone_deleted",
            "zone": name,
            "purged_raw_turns": purged,
            "removed_references": references if purge_data else {},
            "event_id": event_id,
        }
        try:
            invalidate_zone_cache()
            from clm_lib.dashboard_publisher import get_publisher
            get_publisher(HOME, DB_PATH).request_refresh_async()
        except Exception:
            pass
        return result
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        return {"ok": False, "error": str(exc), "error_name": type(exc).__name__}
    finally:
        conn.close()

def handle_zone_watch(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    name = clean_space(body.get("name") or "").upper()
    path = clean_space(body.get("path") or "")
    if not name or not path:
        return {"ok": False, "error": "name and path required"}
    path = os.path.abspath(path)
    from clm_lib.ingest_paths import IngestPathError, open_directory_contained
    try:
        with open_directory_contained(path):
            pass
    except (OSError, IngestPathError) as exc:
        return {"ok": False, "error": str(exc), "error_name": "INGEST_PATH_REJECTED"}
    recursive = 1 if body.get("recursive", True) else 0
    ttl = body.get("auto_delete_after_hours")
    if ttl is not None:
        ttl = int(ttl)
    try:
        subzone = normalize_subzone(name, body.get("subzone"))
    except InvalidSubzone as exc:
        return {"ok": False, "error": str(exc)}
    conn = None
    try:
        conn = connect(timeout=5.0)
        conn.execute("BEGIN")
        # verify zone exists
        z = conn.execute("SELECT 1 FROM zones WHERE name=?", (name,)).fetchone()
        if not z:
            conn.rollback()
            return {"ok": False, "error": f"zone {name} not found; create it first via /zone/create"}
        # F020 fix (2026-07-11): per-folder DB files were never created and the
        # watcher silently fell back to the main DB; nothing in the query layer
        # reads per-folder DBs, so single-DB is the committed design.
        db_path = str(DB_PATH)
        conn.execute(
            "INSERT OR REPLACE INTO watched_folders(path, db_path, zone, subzone, recursive, auto_delete_after_hours, added_at, last_scanned_at) VALUES(?,?,?,?,?,?,?,?)",
            (path, db_path, name, subzone, recursive, ttl, utc_now(), None),
        )
        # enable auto_update on the zone + register free-form subzone
        conn.execute("UPDATE zones SET auto_update=1 WHERE name=?", (name,))
        register_subzone(conn, name, subzone)
        conn.commit()
        result = {"ok": True, "zone": name, "path": path, "recursive": bool(recursive),
                "auto_delete_after_hours": ttl, "auto_update": True}
        try:
            invalidate_zone_cache()
            from clm_lib.dashboard_publisher import get_publisher
            get_publisher(HOME, DB_PATH).request_refresh_async()
        except Exception:
            pass
        return result
    except sqlite3.OperationalError as exc:
        try: conn.rollback()
        except Exception: pass
        if "locked" in str(exc).casefold() or "busy" in str(exc).casefold():
            return {"ok": False, "error_name": "WATCH_DB_BUSY", "error": "database busy — retry shortly"}
        return {"ok": False, "error": str(exc)}
    except Exception as exc:
        try: conn.rollback()
        except Exception: pass
        return {"ok": False, "error": str(exc)}
    finally:
        if conn is not None:
            conn.close()

def handle_zone_unwatch(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    name = clean_space(body.get("name") or "").upper()
    if not name:
        return {"ok": False, "error": "name required"}
    conn = connect()
    try:
        conn.execute("BEGIN")
        existing = conn.execute("SELECT 1 FROM zones WHERE name=?", (name,)).fetchone()
        if not existing:
            conn.rollback()
            return {"ok": False, "error": f"zone {name} not found"}
        cur = conn.execute("DELETE FROM watched_folders WHERE zone=?", (name,))
        removed = cur.rowcount
        conn.execute("UPDATE zones SET auto_update=0 WHERE name=?", (name,))
        conn.commit()
        result = {"ok": True, "zone": name, "removed": removed, "auto_update": False}
        try:
            invalidate_zone_cache()
            from clm_lib.dashboard_publisher import get_publisher
            get_publisher(HOME, DB_PATH).request_refresh_async()
        except Exception:
            pass
        return result
    except Exception as exc:
        try: conn.rollback()
        except Exception: pass
        return {"ok": False, "error": str(exc)}
    finally:
        conn.close()


def handle_clear_zone(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    import math

    zone = clean_space(body.get("zone") or "").upper()
    if not zone:
        return {"ok": False, "error": "zone required"}
    purge = body.get("purge", False)
    if not isinstance(purge, bool):
        return {"ok": False, "error_name": "InvalidBoolean", "error": "purge must be a boolean"}
    if purge and body.get("confirm") != f"PURGE_ZONE:{zone}":
        return {"ok": False, "error_name": "ConfirmationRequired",
                "error": f"Hard purge requires confirm=PURGE_ZONE:{zone}"}
    older_than_hours = body.get("older_than_hours")
    older_cond = ""
    params: list = [zone]
    if older_than_hours is not None:
        try:
            if isinstance(older_than_hours, bool):
                raise ValueError
            hours = float(older_than_hours)
            if not math.isfinite(hours) or hours < 0:
                raise ValueError
        except (TypeError, ValueError, OverflowError):
            return {"ok": False, "error_name": "InvalidAge", "error": "older_than_hours must be a finite nonnegative number"}
        # TEXT affinity also stores legacy epoch values as strings. Normalize
        # both those values and ISO timestamps before comparing; malformed dates
        # become NULL and cannot accidentally select a row for deletion.
        older_cond = (
            " AND (CASE WHEN typeof(created_at) IN ('integer','real')"
            " OR (length(created_at) >= 10 AND created_at NOT GLOB '*[^0-9]*')"
            " THEN julianday(CAST(created_at AS REAL) /"
            " CASE WHEN abs(CAST(created_at AS REAL)) >= 100000000000 THEN 1000.0 ELSE 1.0 END, 'unixepoch')"
            " ELSE julianday(created_at) END) < julianday('now') - ? / 24.0"
        )
        params.append(hours)
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        rt_ids = [r[0] for r in conn.execute(
            f"SELECT id FROM raw_turns WHERE zone=? AND deleted_at IS NULL{older_cond}", params).fetchall()]
        if not rt_ids:
            conn.commit()
            return {"ok": True, "zone": zone, "cleared": 0, "message": "no matching rows"}
        reason = f"zone {zone} cleared"
        soft_delete_subtree(conn, raw_turn_ids=rt_ids, actor="clear_zone", reason=reason)
        cleared = len(rt_ids)
        if purge:
            # Keep the explicit selected root set, using one bound JSON parameter
            # so large zones stay within SQLite's variable limit.
            ph = "SELECT value FROM json_each(?)"
            root_ids = json.dumps(rt_ids)
            point_ids = json.dumps([r[0] for r in conn.execute(
                f"SELECT id FROM distilled_points WHERE raw_turn_id IN ({ph})", (root_ids,))])
            chunk_ids = json.dumps([r[0] for r in conn.execute(
                f"SELECT id FROM rag_chunks WHERE raw_turn_id IN ({ph}) OR point_id IN ({ph})",
                (root_ids, point_ids))])
            conn.execute(f"DELETE FROM vector_chunks_semantic WHERE chunk_id IN ({ph}) OR point_id IN ({ph})",
                         (chunk_ids, point_ids))
            for table in ("vector_chunks", "vector_chunks_v2"):
                columns = {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})")}
                clauses, values = [], []
                for column, ids in (("raw_turn_id", root_ids), ("point_id", point_ids), ("chunk_id", chunk_ids)):
                    if column in columns:
                        clauses.append(f"{column} IN ({ph})")
                        values.append(ids)
                if clauses:
                    conn.execute(f"DELETE FROM {table} WHERE " + " OR ".join(clauses), values)
            conn.execute(f"DELETE FROM memory_tags WHERE raw_turn_id IN ({ph}) OR point_id IN ({ph})", (root_ids, point_ids))
            conn.execute(f"DELETE FROM rag_chunks WHERE id IN ({ph})", (chunk_ids,))
            conn.execute(f"DELETE FROM distilled_points WHERE id IN ({ph})", (point_ids,))
            conn.execute(f"DELETE FROM raw_turns WHERE id IN ({ph})", (root_ids,))
        conn.commit()
        # Checkpoint is maintenance after the durable commit, never inside the
        # write transaction. Its failure must not turn a committed purge into an
        # apparent failure that a caller might retry.
        result = {"ok": True, "zone": zone, "cleared": cleared, "purged": purge}
        if purge:
            try:
                conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            except sqlite3.Error as exc:
                result["checkpoint_warning"] = type(exc).__name__
        return result
    except Exception as exc:
        try: conn.rollback()
        except Exception: pass
        return {"ok": False, "error": str(exc)}
    finally:
        conn.close()

# â”€â”€â”€ Q Agent proxy (2026-07-17): UI same-origin -> q_agent 8092 loopback â”€â”€â”€â”€â”€
# Key Ä‘i 2 hop loopback trong RAM (browser->8082->8092), khÃ´ng ghi log/echo.

def _qagent_forward(method: str, path: str, payload=None, timeout: float = 180.0):
    import json as _json
    import urllib.error as _ue
    import urllib.request as _ur
    url = "http://127.0.0.1:8092" + path
    data = _json.dumps(payload or {}).encode("utf-8") if method != "GET" else None
    req = _ur.Request(url, data=data,
                      headers={"Content-Type": "application/json"}, method=method)
    try:
        with _ur.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
        try:
            reply = _json.loads(raw.decode("utf-8"))
        except (ValueError, RuntimeError):
            return {"ok": False, "error_name": "QAGENT_BAD_RESPONSE",
                    "error": "Provider returned a body that could not be decoded"}
    except _ue.HTTPError as exc:
        try:
            return _qagent_envelope(_json.loads(exc.read().decode("utf-8", "replace")))
        except Exception:
            return {"ok": False, "error": f"q_agent HTTP {exc.code}",
                    "error_name": "QAGENT_HTTP_ERROR"}
        finally:
            exc.close()
    except Exception as exc:
        return {"ok": False, "error_name": "QAGENT_DOWN",
                "error": f"Q Agent (127.0.0.1:8092) khong chay: {type(exc).__name__}",
                "hint": "Chay qsleep/bin/start_qagent.bat (hoac Q_S.bat) roi thu lai."}
    return _qagent_envelope(reply)


def _qagent_envelope(reply):
    if not isinstance(reply, dict):
        return {"ok": False, "error_name": "QAGENT_BAD_RESPONSE", "error": "Provider returned a non-object response"}
    if reply.get("ok") is False:
        error = reply.get("error")
        if isinstance(error, dict) and isinstance(error.get("code"), str):
            reply.setdefault("error_name", error["code"])
            details = error.get("details")
            if isinstance(details, dict) and isinstance(details.get("suffix_matches"), list):
                reply.setdefault("suffix_matches", details["suffix_matches"])
    return reply


def _dormant_provider_state(home):
    state_io = _state_io()
    state = home / "q_agent" / "state"
    files = [(home / "qsleep" / "ledger" / "qsleep_backend.json", ("model", "backend")),
             (state / "config.qsleep.json", ("model", "base_url")),
             (state / "ltnai.qsleep.secret.meta.json", ("fingerprint",))]
    present = unreadable = False
    for path, fields in files:
        try:
            with state_io._open_json_reader(path) as stream:
                item = json.load(stream)
            if not isinstance(item, dict):
                raise ValueError("invalid saved config")
            present |= any(bool(str(item.get(k) or "").strip()) for k in fields
                           if k != "backend" or item.get(k) not in ("local", ""))
        except FileNotFoundError:
            continue
        except (OSError, ValueError, RecursionError):
            unreadable = True
    return {"has_dormant_saved_config": present or unreadable, "dormant_unreadable": unreadable}


def handle_qagent_status(body):
    reply = _qagent_forward("GET", "/api/v2/status")
    if isinstance(reply, dict):
        if reply.get("ok"):
            try:
                _bind_api_globals()
                reply.update(_dormant_provider_state(HOME))
            except Exception as exc:
                _record_handler_error("/qagent_status", type(exc).__name__, degraded=True)
                reply["dormant_state_unknown"] = True
        reply["control"] = {"kill_switch": _control_disabled()}
    return reply


def handle_qagent_models(body):
    return _qagent_forward("GET", "/api/v2/provider/models")


_control_capability: str | None = None
_control_lock = threading.RLock()


def initialize_qagent_control() -> None:
    """Mint before the HTTP socket is bound, or abort startup."""
    import secrets
    global _control_capability
    with _control_lock:
        fresh = secrets.token_urlsafe(32)
        if not fresh:
            raise RuntimeError("empty provider control capability")
        _control_capability = fresh


def qagent_control_token() -> str:
    with _control_lock:
        if not _control_capability:
            raise RuntimeError("provider control was not initialized")
        return _control_capability


def _control_disabled() -> bool:
    # An in-process writer of this switch would also have to rotate the token.
    return os.environ.get("CLM_QAGENT_CONTROL_ENABLED", "").strip() == "0"


def _qagent_control_refusal(control_token: str = "") -> dict[str, Any] | None:
    """Only a header capability authorizes mutation. Body and peer claims do not."""
    import hmac
    if _control_disabled():
        return {"ok": False, "result": "error", "error_name": "QAGENT_CONTROL_DISABLED",
                "error": "Provider control is disabled by the operator."}
    if isinstance(control_token, str) and 0 < len(control_token) <= 4096:
        supplied = control_token.encode("utf-8", "surrogatepass")
        with _control_lock:
            if _control_capability and hmac.compare_digest(supplied, _control_capability.encode()):
                return None
        expected = os.environ.get("CLM_QAGENT_CONTROL_TOKEN", "")
        if (os.environ.get("CLM_QAGENT_CONTROL_ENABLED", "").strip() == "1"
                and len(expected) >= 32 and hmac.compare_digest(supplied, expected.encode())):
            return None
    return {"ok": False, "result": "error", "error_name": "QAGENT_CONTROL_UNAUTHORIZED",
            "error": "A valid X-ToolQ-Control-Token header is required."}


def lock_qagent_control(control_token: str) -> dict:
    with _control_lock:
        refusal = _qagent_control_refusal(control_token)
        if refusal is not None:
            return refusal
        initialize_qagent_control()
        return {"ok": True}


_provider_settings_lock = threading.RLock()


class _ProviderMarkerError(ValueError):
    def __init__(self, path, committed=False):
        super().__init__(path.name)
        self.committed = committed

    def packet(self):
        return {"ok": False, "error_name": "PROVIDER_MARKER_ERROR", "file": str(self),
                "store_committed": self.committed,
                "error": f"Could not update {self}. " + ("Provider was saved. Retry to synchronize."
                         if self.committed else "Provider was not changed.")}


def _read_provider_marker(path):
    try:
        state_io = _state_io()
        with state_io._open_json_reader(path) as stream:
            value = json.load(stream)
        if not isinstance(value, dict):
            raise ValueError("expected a JSON object")
        return value
    except FileNotFoundError as exc:
        if getattr(exc, "_qsave_exec_phase", False) == True: raise
        return {}
    except (OSError, ValueError, RecursionError, ImportError) as exc:
        if getattr(exc, "_qsave_exec_phase", False) == True: raise
        raise _ProviderMarkerError(path) from exc


def _provider_markers(ledger, target):
    names = [_QSLEEP_BACKEND_FILE] if target == "qsleep" else [_QNIGHT_BACKEND_FILE, _QGEN_BACKEND_FILE]
    return {ledger / name: _read_provider_marker(ledger / name) for name in names}


def _publish_provider_markers(markers, fields, *, store_committed):
    # The provider trial may take minutes. Preserve fields published during that wait.
    try:
        latest = {path: _read_provider_marker(path) for path in markers}
    except _ProviderMarkerError as exc:
        exc.committed = store_committed
        raise
    for path, current in latest.items():
        effective = dict(fields)
        # CHECK-4: never publish model:"" - an empty incoming model preserves the
        # stored one (the Save path's `if model:` guard, moved to the choke point).
        if "model" in effective and not str(effective["model"] or "").strip():
            stored = str(current.get("model") or "").strip()
            if stored:
                effective["model"] = stored
            else:
                effective.pop("model")  # never write a blank model
        if all(current.get(k) == v for k, v in effective.items()):
            continue
        if "updated_at" in effective:
            # A no-op SET keeps marker bytes; only a missing/blank stamp is healed.
            meaningful = {k: v for k, v in effective.items() if k != "updated_at"}
            if (all(current.get(k) == v for k, v in meaningful.items())
                    and str(current.get("updated_at") or "").strip()):
                continue
        try:
            _write_pipeline_marker(path, {**current, **effective})
        except (OSError, ValueError, RuntimeError, ImportError) as exc:
            if getattr(exc, "_qsave_exec_phase", False) == True: raise
            raise _ProviderMarkerError(path, store_committed) from exc


def _provider_put(target, base, model, key):
    payload = {"target": target, "base_url": base, "model": model}
    if key and str(key).strip():
        payload["key"] = str(key).strip()
    return _qagent_forward("PUT", "/api/v2/provider/config", payload, timeout=240)


def handle_qagent_save(body, *, control_token=""):
    refusal = _qagent_control_refusal(control_token)
    if refusal is not None:
        return refusal
    target = str(body.get("target") or "qnight").strip().lower()
    if target not in ("qnight", "qsleep"):
        return {"ok": False, "error_name": "WRONG_ARGUMENTS", "error": "Unknown provider target"}
    model = str(body.get("model") or "").strip()
    base = str(body.get("base_url") or "").strip()
    _bind_api_globals()
    with _provider_settings_lock:
        # A queued Save can outlive a manual lock/rotation in another tab.
        refusal = _qagent_control_refusal(control_token)
        if refusal is not None:
            return refusal
        try:
            markers = _provider_markers(HOME / "qsleep" / "ledger", target)
            saved = _provider_put(target, base, model, body.get("key"))
            if saved.get("ok"):
                if model:
                    _publish_provider_markers(markers, {"model": model}, store_committed=True)
                saved["target"] = target
            return saved
        except _ProviderMarkerError as exc:
            _record_handler_error("/qagent_save", "PROVIDER_MARKER_ERROR", degraded=exc.committed, committed=exc.committed)
            return exc.packet()


def handle_qagent_probe(body, *, control_token=""):
    refusal = _qagent_control_refusal(control_token)
    if refusal is not None:
        return refusal
    payload = {}
    if isinstance(body, dict):
        target = str(body.get('target') or 'qnight').strip().lower() or 'qnight'
        if target not in ('qnight', 'qsleep'):
            return {"ok": False, "error_name": "WRONG_ARGUMENTS", "error": "Unknown provider target"}
        payload['target'] = target
        for field in ('base_url', 'model', 'key'):
            val = str(body.get(field) or '').strip()
            if val:
                payload[field] = val
    reply = _qagent_forward('POST', '/api/v2/provider/probe', payload, timeout=240)
    if isinstance(reply, dict):
        reply["target"] = payload.get("target", "qnight")
    return reply


def handle_qagent_mode(body, *, control_token=""):
    refusal = _qagent_control_refusal(control_token)
    if refusal is not None:
        return refusal
    _bind_api_globals()
    mode = str(body.get("mode") or "").strip().lower()
    if mode == "cloud":
        try:
            ensure_bin_path()
            import mode_manager as _mm
            stopped = _mm.kill_llama_checked()
        except Exception as exc:
            return {"ok": False, "result": "error", "error_name": type(exc).__name__,
                    "error": err_type_and_tail(exc, 160)}
        if not stopped.get("ok"):
            return {"ok": False, "result": "error",
                    "error_name": stopped.get("error_name") or "LLAMA_STOP_REFUSED",
                    "error": stopped.get("error") or "local model could not be stopped safely",
                    "llama": stopped, "ca_next_action": "inspect_8088_owner_before_cloud_switch"}
        out = _qagent_forward("POST", "/api/v2/gateway/start", {}, timeout=120)
        if out.get("ok"):
            out["hint"] = "Cloud ON: moi call site :8088 gio di qua gateway len LTNAI."
        return out
    if mode == "local":
        # Q3-1: in the cloud-only build this was a foot-gun. Stopping the gateway takes
        # :8088 (query), :8090 (generation) and :8092 (staging) down together - they are
        # one q_agent process - and the hint told the operator to start a local Qwen that
        # no longer exists. Retrieval simply lost its gateway with no replacement. Guard
        # it behind the same cloud marker Q_S.bat uses, so a genuine local build can
        # still switch by removing that flag.
        try:
            _cloud_only = (HOME / "qsleep" / "ledger" / "qbackend_cloud.flag").exists()
        except Exception as exc:
            return {"ok": False, "error_name": "MODE_GUARD_UNAVAILABLE", "error": err_type_and_tail(exc, 160)}
        if _cloud_only:
            return {
                "ok": False,
                "error": ("ToolQ is running cloud-only: :8088/:8090/:8092 are one q_agent "
                          "process and there is no local Qwen to fall back to. Delete "
                          "qsleep/ledger/qbackend_cloud.flag first if you really want a "
                          "local build."),
                "error_name": "MODE_CLOUD_ONLY",
                "ca_next_action": "keep_cloud_gateway_running",
            }
        out = _qagent_forward("POST", "/api/v2/gateway/stop", {}, timeout=120)
        if out.get("ok"):
            out["hint"] = ("Cloud OFF. Bat lai Qwen local bang nut GPU mode (mid/full) "
                           "hoac start_qwen.bat khi can.")
        return out
    return {"ok": False, "error": "mode phai la 'cloud' hoac 'local'",
            "error_name": "WRONG_ARGUMENTS"}

# --- QNight/QSleep backend selectors: independent local / api / cli ----------
_QNIGHT_BACKEND_FILE = "qnight_backend.json"
_QSLEEP_BACKEND_FILE = "qsleep_backend.json"
_QGEN_BACKEND_FILE = "qgen_backend.json"  # Ask/heartbeat/gateway fallback; dong bo theo qnight
_GEN_GATEWAY_URL = "http://127.0.0.1:8090/v1/chat/completions"
_LOCAL_QWEN_URL = "http://127.0.0.1:8088/v1/chat/completions"

def _write_pipeline_marker(path, payload):
    state_io = _state_io()
    state_io.atomic_write_json(path, payload)


def now_iso() -> str:
    """CHECK-4: real UTC ISO-8601 stamp for SET publishes.

    The old `now_iso() if "now_iso" in globals() else ""` never bound now_iso
    server-side (0 definitions in api/routes_write), so every SET stamped "".
    A local definition keeps the stamp real even when _bind_api_globals is a
    fixture no-op; equivalent to the bound module's utc_now (api.py:250),
    normalised to the runner's Z format.
    """
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _probe_local_model() -> str:
    """CHECK-4: resolve the served model from local llama.cpp :8088 (runner pattern)."""
    try:
        import urllib.request as _ur
        url = _LOCAL_QWEN_URL.rsplit("/chat/completions", 1)[0] + "/models"
        with _ur.urlopen(url, timeout=3) as resp:
            data = json.loads(resp.read(65536).decode("utf-8"))
        entries = data.get("data") or data.get("models") or []
        if entries and isinstance(entries[0], dict):
            first = entries[0]
            meta = first.get("meta") if isinstance(first.get("meta"), dict) else {}
            return str(first.get("model") or first.get("name") or first.get("id")
                       or meta.get("model") or "").strip()
    except Exception:
        pass
    return ""


def _read_pipeline_config(target: str) -> dict:
    """Read independent QNight or QSleep config, with migration-safe fallbacks."""
    import json as _j
    led = HOME / "qsleep" / "ledger"
    name = _QSLEEP_BACKEND_FILE if target == "qsleep" else _QNIGHT_BACKEND_FILE
    try:
        data = _j.loads((led / name).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            data = {}
    except Exception:
        data = {}
    backend = str(data.get("backend") or "").strip().lower()
    model = str(data.get("model") or "").strip()
    if backend not in ("local", "api", "cli"):
        backend = ""
    backend_source = name if backend else "_fallback"
    model_source = name if model else None
    # Migrate old installs: backend lived in qnight_backend, model in qgen_backend.
    # Q3-3 (write side): same cloud-only guard as routes_read. A missing or corrupt
    # backend file used to resolve to "local", pointing QNight/QSleep generation at the
    # query gateway on a build that has no local Qwen at all.
    try:
        _cloud_only = (HOME / "qsleep" / "ledger" / "qbackend_cloud.flag").exists()
    except Exception:
        _cloud_only = False
    _fallback = "api" if _cloud_only else "local"
    if not backend and target == "qsleep":
        try:
            old = _j.loads((led / _QNIGHT_BACKEND_FILE).read_text(encoding="utf-8"))
            inherited = str(old.get("backend") or "").strip().lower()
            if inherited in ("local", "api", "cli"):
                backend, backend_source = inherited, _QNIGHT_BACKEND_FILE
        except Exception:
            backend = _fallback
    if not backend:
        backend = _fallback
    if not model and backend in ("api", "cli"):
        try:
            old = _j.loads((led / _QGEN_BACKEND_FILE).read_text(encoding="utf-8"))
            model = str(old.get("model") or "").strip()
            if model:
                model_source = _QGEN_BACKEND_FILE
        except Exception:
            pass
    return {"backend": backend, "model": model, "backend_source": backend_source, "model_source": model_source}


def _read_qgen_model(default: str = "") -> str:
    """Backward-compatible QNight model accessor."""
    return _read_pipeline_config("qnight").get("model") or default


def _qnight_spawn_env() -> tuple:
    """Return QNight P1-P5 env only; QSleep resolves its own config at phase start.

    Pipeline spawn is fail-closed: a cloud resolve raises CloudNotAllowedForPipeline
    (error_name CLOUD_NOT_ALLOWED_FOR_PIPELINE) instead of exporting :8090.
    """
    import os as _os
    from clm_lib.backend_guard import resolve_backend
    cfg = _read_pipeline_config("qnight")
    decision = resolve_backend(
        "qnight",
        target="qnight",
        backend_override=cfg.get("backend") or "",
        model_override=cfg.get("model") or "",
    )
    backend, model = decision["backend"], decision["model"]
    env = dict(_os.environ)
    env["QNIGHT_BACKEND"] = backend
    env["QNIGHT_MODEL"] = model
    env["QNIGHT_MODEL_URL"] = decision["url"]
    env["QSLEEP_MODEL_URL"] = decision["url"]
    env.pop("QSLEEP_DISTILL_BACKEND", None)
    env.pop("QSLEEP_DISTILL_MODEL", None)
    env.pop("QSLEEP_AUDIT_MODEL", None)
    return backend, env, backend == "local"


def handle_qnight_backend(body, *, control_token=""):
    """Get/set independent backend config. target=qnight (P1-P5) or qsleep."""
    _bind_api_globals()
    # Each marker is published atomically. Readers can use the last complete
    # marker while a competing Save waits for its upstream provider trial.
    if not isinstance(body, dict) or not body.get("backend"):
        return _pipeline_backend(body, control_token)
    with _provider_settings_lock:
        try:
            return _pipeline_backend(body, control_token)
        except _ProviderMarkerError as exc:
            _record_handler_error("/qnight_backend", "PROVIDER_MARKER_ERROR", degraded=exc.committed, committed=exc.committed)
            return exc.packet()


def _pipeline_backend(body, control_token):
    led = HOME / "qsleep" / "ledger"
    target = str((body or {}).get("target") or "qnight").strip().lower() if isinstance(body, dict) else "qnight"
    if target not in ("qnight", "qsleep"):
        return {"ok": False, "result": "error", "error_name": "WRONG_ARGUMENTS",
                "error": "target phai la qnight|qsleep"}
    if isinstance(body, dict) and body.get("backend"):
        backend = str(body.get("backend")).strip().lower()
        if backend not in ("local", "api", "cli"):
            return {"ok": False, "result": "error", "error_name": "WRONG_ARGUMENTS",
                    "error": "backend phai la local|api|cli"}
        # CHECK-4 section 4.2: local SETs mutate markers too - gate them like api.
        # cli stays token-free (test-pinned: test_provider_ui_markers.py:86,
        # test_round10_audit_regressions.py:134); the UI setBe toggle only
        # switches api<->cli and always sends the token.
        if backend in ("api", "local"):
            refusal = _qagent_control_refusal(control_token)
            if refusal is not None:
                return refusal
        model = str(body.get("model_id") or body.get("cc_model") or "").strip()
        if not model and backend in ("api", "cli"):
            resolved = _read_pipeline_config(target)
            model = resolved["model"]
            model_source = resolved["model_source"]
        else:
            model_source = "request" if model else None
        if backend in ("api", "cli") and not model:
            return {"ok": False, "error_name": "MODEL_ID_REQUIRED", "error": "model_id is required for api/cli"}
        markers = _provider_markers(led, target)
        if backend == "local" and not model:
            # CHECK-4: a model-less local SET uses the stored marker model; with
            # none stored, probe :8088; never fall through to a blank publish.
            for path, current in markers.items():
                stored = str(current.get("model") or "").strip()
                if stored:
                    model, model_source = stored, path.name
                    break
            if not model:
                model = _probe_local_model()
                model_source = "local_probe" if model else None
            if not model:
                return {"ok": False, "error_name": "MODEL_ID_REQUIRED",
                        "error": "model_id is required: no stored model and the local probe is unresolved"}
        if backend == "api":
            refusal = _qagent_control_refusal(control_token)
            if refusal is not None:
                return refusal
            provider_status = _qagent_forward("GET", "/api/v2/provider/config?target=" + target)
            if not provider_status.get("ok"):
                return provider_status
            provider = provider_status.get("provider") or {}
            base = str(body.get("base_url") or provider.get("base_url") or "").strip()
            if not base:
                return {"ok": False, "error_name": "BASE_URL_REQUIRED", "error": "Provider base URL is required"}
            saved = _provider_put(target, base, model, body.get("api_key"))
            if not saved.get("ok"):
                return saved
        stamp = now_iso()
        _publish_provider_markers(markers, {"backend": backend, "model": model, "updated_at": stamp},
                                  store_committed=backend == "api")
        note = {"local": "Qwen local :8088",
                "api": "API %s via :8090" % model,
                "cli": "CommandCode %s via :8090" % model}[backend]
        return {"ok": True, "result": "pipeline_backend", "target": target,
                "backend": backend, "model_id": model or None,
                "cc_model": model if backend == "cli" else None,
                "model_url": _GEN_GATEWAY_URL if backend in ("api", "cli") else _LOCAL_QWEN_URL,
                "note": note, "model_source": model_source, "backend_source": "request"}
    cfg = _read_pipeline_config(target)
    backend, model = cfg["backend"], cfg["model"]
    provider_cfg = {}
    if backend == "api":
        provider = _qagent_forward("GET", "/api/v2/provider/config?target=" + target)
        provider_cfg = provider.get("provider") if isinstance(provider, dict) else {}
        if not isinstance(provider_cfg, dict):
            provider_cfg = {}
    gw_ok = False
    try:
        import urllib.request as _ur
        _ur.urlopen("http://127.0.0.1:8090/health", timeout=3).read()
        gw_ok = True
    except Exception:
        pass
    return {"ok": True, "result": "pipeline_backend", "target": target,
            "backend": backend, "model_id": model or None,
            "cc_model": model if backend == "cli" else None,
            "model_source": cfg["model_source"], "backend_source": cfg["backend_source"],
            "api_base_url": provider_cfg.get("base_url", ""),
            "api_key_configured": bool((provider_cfg.get("secret") or {}).get("configured")),
             "gen_gateway_8090_up": gw_ok, "options": ["local", "api", "cli"]}


_ASK_PREF_LOCK = threading.RLock()


def handle_ask_pref(body):
    """Get/set Ask models under the singleton server's shared thread lock."""
    _bind_api_globals()
    import json as _j
    from clm_lib.ask_prefs import AskPrefInvalid, publish_bytes, read_ask_pref
    from clm_lib.error_format import err_type_and_tail

    pf = HOME / "qsleep" / "ledger" / "ask_pref.json"
    with _ASK_PREF_LOCK:
        try:
            previous, saved = read_ask_pref(pf)
        except AskPrefInvalid as exc:
            return {"ok": False, "result": "error", "error_name": "ASK_PREF_INVALID",
                    "error": err_type_and_tail(exc, 160)}
        cur = {"api_model": "", "cli_model": "", "last_backend": "auto"}
        cur.update({key: saved[key] for key in cur if key in saved})
        if not isinstance(body, dict) or not any(key in body for key in cur):
            return {"ok": True, "result": "ask_pref", **cur}
        for key in ("api_model", "cli_model"):
            if key in body:
                cur[key] = str(body[key] or "").strip()
        if body.get("last_backend") in ("auto", "local", "api", "cli"):
            cur["last_backend"] = body["last_backend"]
        try:
            pf.parent.mkdir(parents=True, exist_ok=True)
            content = _j.dumps(cur, ensure_ascii=False).encode("utf-8")
            if previous is not None:
                publish_bytes(pf.with_suffix(".json.bak"), previous)
            publish_bytes(pf, content)
        except Exception as exc:
            return {"ok": False, "result": "error", "error_name": type(exc).__name__,
                    "file": pf.name, "error": err_type_and_tail(exc, 160)}
        return {"ok": True, "result": "ask_pref_saved", **cur}
