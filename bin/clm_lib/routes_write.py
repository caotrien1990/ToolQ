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
import os
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

_BIN = Path(__file__).resolve().parents[1]
if str(_BIN) not in sys.path:
    sys.path.insert(0, str(_BIN))
from clm_librarian_capture import redact as _redact_secrets
from clm_lib.schema import soft_delete_subtree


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


def _bind_api_globals():
    mod = _active_api_module()
    for key, value in vars(mod).items():
        if key not in {"__name__", "__loader__", "__package__", "__spec__"}:
            globals()[key] = value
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
            "VALUES(?,?,?,?,?,?, '', '', ?, ?, NULL, ?, '', ?, '', ?, ?, 'captured', ?, ?, ?)",
            (
                writer, session_id, project, source_path, int(line_start), int(line_end),
                int(turn_index), created_at, text, prompt_hash, content_hash,
                redacted, created_at, zone, source_type,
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



def handle_filter_delete(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    actor = norm_actor(body.get("actor") or body.get("agent_id"))
    reason = clean_space(body.get("reason") or "")[:500]
    try:
        with connect() as conn:
            ensure_filter_schema(conn)
            targets, raw_ids, query = resolve_filter_targets(conn, body)
            total = sum(len(v) for v in targets.values())
            if total == 0:
                return {"ok": True, "result": "no_match", "affected": 0, "query": query, "raw_turn_ids": raw_ids}
            now = utc_now()
            soft_delete_subtree(conn, raw_turn_ids=raw_ids, point_ids=targets.get("distilled_points"), actor=actor, reason=reason)
            for table, ids in targets.items():
                if not ids:
                    continue
                ph = ",".join("?" * len(ids))
                table_sql = quote_ident(table)
                conn.execute(
                    f"UPDATE {table_sql} SET deleted_at=?, deleted_by=?, deleted_reason=? "
                    f"WHERE id IN ({ph}) AND deleted_at IS NULL",
                    (now, actor, reason, *ids),
                )
            if raw_ids:
                ph = ",".join("?" * len(raw_ids))
                conn.execute(
                    f"DELETE FROM zone_index WHERE raw_turn_id IN ({ph})",
                    raw_ids,
                )
            event_id = uuid.uuid4().hex
            affected_json = json.dumps(targets, ensure_ascii=False)
            match_json = json.dumps({"raw_turn_ids": raw_ids}, ensure_ascii=False)
            conn.execute(
                "INSERT INTO filter_events(event_id, action, actor, reason, query, match_json, "
                "affected_json, affected_count, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (event_id, "delete", actor, reason, query, match_json, affected_json, total, now),
            )
            conn.commit()
        counts = {t: len(v) for t, v in targets.items()}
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

def handle_filter_undo(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    actor = norm_actor(body.get("actor") or body.get("agent_id"))
    event_id = clean_space(body.get("event_id") or "")
    if not event_id:
        return {"ok": False, "result": "error", "error": "missing required field: event_id"}
    try:
        with connect() as conn:
            ensure_filter_schema(conn)
            row = conn.execute(
                "SELECT event_id, action, affected_json, undone_at FROM filter_events "
                "WHERE event_id=? AND action='delete'",
                (event_id,),
            ).fetchone()
            if not row:
                return {"ok": False, "result": "not_found", "error": f"no delete event {event_id}"}
            if row["undone_at"]:
                return {"ok": False, "result": "already_undone", "event_id": event_id, "undone_at": row["undone_at"]}
            affected = json.loads(row["affected_json"] or "{}")
            restored: dict[str, int] = {}
            for table, ids in affected.items():
                if table not in FILTER_TABLES or not ids:
                    continue
                ph = ",".join("?" * len(ids))
                table_sql = quote_ident(table)
                cur = conn.execute(
                    f"UPDATE {table_sql} SET deleted_at=NULL, deleted_by=NULL, deleted_reason=NULL "
                    f"WHERE id IN ({ph})",
                    list(ids),
                )
                restored[table] = cur.rowcount
            now = utc_now()
            raw_ids = [int(value) for value in affected.get("raw_turns", [])]
            if raw_ids:
                ph = ",".join("?" * len(raw_ids))
                raw_rows = conn.execute(
                    f"SELECT r.id, r.zone, r.writer, r.created_at "
                    f"FROM raw_turns r LEFT JOIN zones z ON z.name=r.zone "
                    f"WHERE r.id IN ({ph}) AND COALESCE(r.deleted_at,'')='' "
                    "AND z.name IS NULL",
                    raw_ids,
                ).fetchall()
                if raw_rows:
                    invalid = ",".join(str(item[0]) for item in raw_rows)
                    raise RuntimeError(f"cannot restore zone_index: unknown zone for raw_turn_ids {invalid}")
                indexed_rows = conn.execute(
                    f"SELECT r.id, r.zone, r.writer, r.created_at FROM raw_turns r "
                    f"WHERE r.id IN ({ph}) AND COALESCE(r.deleted_at,'')=''",
                    raw_ids,
                ).fetchall()
                for raw_id, zone, writer, created_at in indexed_rows:
                    subzone = writer if zone == "Z1" and writer in {"claude", "codex", "zcode"} else None
                    _upsert_zone_index(conn, raw_id, zone, subzone, created_at or now)
            conn.execute(
                "UPDATE filter_events SET undone_at=?, undone_by=? WHERE event_id=?",
                (now, actor, event_id),
            )
            conn.execute(
                "INSERT INTO filter_events(event_id, action, actor, reason, query, match_json, "
                "affected_json, affected_count, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (uuid.uuid4().hex, "undo", actor, f"undo {event_id}", "", json.dumps({"undo_of": event_id}),
                 row["affected_json"], sum(restored.values()), now),
            )
            conn.commit()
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
        with connect() as conn:
            ensure_filter_schema(conn)
            target_ids: dict[str, list[int]] = {}
            if event_id:
                row = conn.execute(
                    "SELECT affected_json FROM filter_events WHERE event_id=? AND action='delete'",
                    (event_id,),
                ).fetchone()
                if not row:
                    return {"ok": False, "result": "not_found", "error": f"no delete event {event_id}"}
                target_ids = json.loads(row["affected_json"] or "{}")
            purged: dict[str, int] = {}
            purge_detail: dict[str, dict[str, Any]] = {}
            available_tables = {
                str(r[0])
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            if event_id:
                chunk_ids = [int(v) for v in target_ids.get("rag_chunks", [])]
            else:
                chunk_ids = [
                    int(r[0])
                    for r in conn.execute(
                        "SELECT id FROM rag_chunks WHERE deleted_at IS NOT NULL"
                    ).fetchall()
                ]

            # These vector namespaces reference rag_chunks by chunk_id but do
            # not have soft-delete columns. Remove them before parent chunks.
            for table in ("vector_chunks_v2", "vector_chunks_semantic"):
                if table not in available_tables:
                    purged[table] = 0
                    purge_detail[table] = {
                        "requested": 0,
                        "purged": 0,
                        "status": "table_missing",
                    }
                    continue
                deleted = 0
                for offset in range(0, len(chunk_ids), 500):
                    batch = chunk_ids[offset:offset + 500]
                    ph = ",".join("?" * len(batch))
                    deleted += conn.execute(
                        f"DELETE FROM {quote_ident(table)} "
                        f"WHERE chunk_id IN ({ph})",
                        batch,
                    ).rowcount
                purged[table] = deleted
                purge_detail[table] = {
                    "requested": len(chunk_ids),
                    "purged": deleted,
                    "status": "purged" if deleted else "no_targets_or_missing",
                }

            # Child-to-parent order keeps FK-enabled connections valid.
            for table in ("vector_chunks", "rag_chunks", "distilled_points", "raw_turns"):
                if event_id:
                    ids = [int(v) for v in target_ids.get(table, [])]
                    requested = len(ids)
                    if not ids:
                        purged[table] = 0
                        purge_detail[table] = {
                            "requested": 0,
                            "purged": 0,
                            "status": "no_targets",
                        }
                        continue
                    deleted = 0
                    for offset in range(0, len(ids), 500):
                        batch = ids[offset:offset + 500]
                        ph = ",".join("?" * len(batch))
                        deleted += conn.execute(
                            f"DELETE FROM {quote_ident(table)} "
                            f"WHERE deleted_at IS NOT NULL AND id IN ({ph})",
                            batch,
                        ).rowcount
                    purged[table] = deleted
                    status = (
                        "purged" if deleted == requested
                        else "already_purged_or_missing" if deleted == 0
                        else "partial"
                    )
                    purge_detail[table] = {
                        "requested": requested,
                        "purged": deleted,
                        "status": status,
                    }
                else:
                    cur = conn.execute(
                        f"DELETE FROM {quote_ident(table)} "
                        f"WHERE deleted_at IS NOT NULL"
                    )
                    purged[table] = cur.rowcount
                    purge_detail[table] = {
                        "requested": None,
                        "purged": cur.rowcount,
                        "status": "purged_all_soft_deleted",
                    }
            _rebuild_rag_fts(conn)
            now = utc_now()
            conn.execute(
                "INSERT INTO filter_events(event_id, action, actor, reason, query, match_json, "
                "affected_json, affected_count, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (uuid.uuid4().hex, "purge", actor, f"purge {'event ' + event_id if event_id else 'all soft-deleted'}", "",
                 json.dumps({"purge_of": event_id} if event_id else {"purge_all": True}, ensure_ascii=False),
                 json.dumps(purged, ensure_ascii=False), sum(purged.values()), now),
            )
            conn.commit()
            # STT-7: explicit WAL checkpoint after destructive purge so freed
            # pages are reclaimed promptly; failure must not break the response.
            wal_checkpoint = "ok"
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except Exception as cp_exc:
                wal_checkpoint = f"skipped: {type(cp_exc).__name__}"
                log_event({"kind": "filter_purge_checkpoint_error", "error": str(cp_exc)[:300]})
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

        point_id = int(body.get("point_id") or body.get("distilled_point_id") or 0)
        if point_id <= 0:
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
        with connect() as conn:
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

def handle_capture(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    """[A] orchestrator memory capture -> raw_turns (writer='A').

    Body: {writer:'A', session_id, project?, turns:[{user_prompt, assistant_response,
    turn_index?, source_user_id?, source_assistant_id?, user_timestamp?, assistant_timestamp?}]}
    Dedup qua content_hash (UNIQUE). source_path sentinel 'A:capture' -> file-scan capturer
    KHONG re-ingest. Async: chi INSERT raw_turns(status='captured'); distill chay rieng.
    """
    import hashlib as _hl
    from datetime import datetime as _dt, timezone as _tz

    def _sha(x: str) -> str:
        return _hl.sha256((x or "").encode("utf-8", errors="ignore")).hexdigest()

    writer = str(body.get("writer") or "A")
    if writer != "A":
        return {"ok": False, "result": "error", "error": "endpoint only accepts writer=A", "error_name": "BadWriter"}
    session_id = str(body.get("session_id") or "").strip()
    if not session_id:
        return {"ok": False, "result": "error", "error": "session_id required", "error_name": "MissingField"}
    turns = body.get("turns")
    if not isinstance(turns, list) or not turns:
        return {"ok": False, "result": "error", "error": "turns[] required", "error_name": "MissingField"}
    project = body.get("project")
    inserted = []
    skipped = 0
    conn = connect()
    try:
        # Schema migrations run once at service startup; capture only inserts.
        for i, t in enumerate(turns):
            if not isinstance(t, dict):
                continue
            up_raw = str(t.get("user_prompt") or "")
            ar_raw = str(t.get("assistant_response") or "")
            if not up_raw and not ar_raw:
                continue
            sid_u = str(t.get("source_user_id") or "")
            sid_a = str(t.get("source_assistant_id") or "")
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
                "VALUES(?,?,?, 'A:capture',0,0, ?,?,?, ?,?, ?,?,?,?,?, ?,'captured',?,'Z2','capture')",
                (writer, session_id, project, sid_u, sid_a, int(t.get("turn_index", i)),
                 t.get("user_timestamp"), t.get("assistant_timestamp"),
                 up, ar, ph, rh, ch, redacted_flag, _dt.now(_tz.utc).isoformat()))
            if cur.rowcount:
                raw_id = int(cur.lastrowid)
                inserted.append(raw_id)
            else:
                existing = conn.execute(
                    "SELECT id FROM raw_turns WHERE content_hash=? "
                    "AND COALESCE(deleted_at,'')=''",
                    (ch,),
                ).fetchone()
                if not existing:
                    raise RuntimeError("capture identity conflict without active row")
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
            "inserted_ids": inserted, "inserted": len(inserted), "skipped_dup": skipped}

def handle_ingest_path(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    source_type = clean_space(body.get("source_type") or "")
    if source_type not in {"manual_text", "file", "folder"}:
        return _structured_ingest_error("source_type must be manual_text, file, or folder", "InvalidSourceType")
    job_id = uuid.uuid4().hex[:12]
    started_at = utc_now()

    zone_value = body.get("zone")
    if zone_value is None or not clean_space(zone_value):
        return _structured_ingest_error("zone required", "MissingZone")
    zone = clean_space(zone_value).upper()
    if not DB_PATH.exists():
        return _structured_ingest_error(
            "librarian.db not found in target folder",
            "DBNotFound",
            db_path=str(DB_PATH),
        )
    _zone_conn = _connect_db_path(DB_PATH)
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
            _zone_conn.commit()
    finally:
        _zone_conn.close()
    session_id = clean_space(body.get("session_id") or "") or f"ingest-{uuid.uuid4().hex[:12]}"
    options = body.get("options")
    max_file_mb_value = body.get("max_file_mb")
    if max_file_mb_value is None and isinstance(options, dict):
        max_file_mb_value = options.get("max_file_mb")
    max_file_mb = float(max_file_mb_value if max_file_mb_value not in (None, "") else 5.0)
    max_bytes = int(max_file_mb * 1024 * 1024)
    writer = "A"
    source_line_start = 0
    source_line_end = 0

    if source_type == "manual_text":
        content = str(body.get("content") or "")
        if not content:
            return _structured_ingest_error("content required", "MissingField")
        source_path = clean_space(body.get("source_path") or "manual_text") or "manual_text"
        project = clean_space(body.get("project") or "manual_text") or "manual_text"
        db_path = DB_PATH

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
        conn = _connect_db_path(db_path)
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
            conn.commit()
        finally:
            conn.close()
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
        folder_path = Path(raw_path).expanduser().resolve()
        if not folder_path.is_dir():
            return _structured_ingest_error("folder path is not a directory", "NotADirectory", path=str(folder_path))
        db_path = DB_PATH
        if not db_path.exists():
            return _structured_ingest_error("librarian.db not found in target folder", "DBNotFound", db_path=str(db_path))
        recursive = bool(body.get("recursive", True))
        if isinstance(options, dict):
            recursive = bool(options.get("recursive", recursive))
        conn = _connect_db_path(db_path)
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
                    if inserted:
                        inserted_count += 1
                        total_chunks += 1
                    else:
                        skipped.append({
                            "path": sp,
                            "error": "duplicate",
                            "error_name": "DuplicateContent",
                        })
                # One file is one transaction: never expose partial chunks.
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
                conn.commit()
            except sqlite3.OperationalError:
                pass  # watched_folders table may not exist in old per-folder DBs
        finally:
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
    file_path = Path(raw_path).expanduser().resolve()
    file_check = validate_ingest_file(file_path, max_bytes, max_file_mb=max_file_mb)
    if not file_check.get("ok"):
        return file_check
    content = file_check["content"]
    source_path = file_check["source_path"]
    project = clean_space(body.get("project") or file_path.parent.name) or file_path.parent.name
    db_path = DB_PATH

    chunks = _chunk_text_for_ingest(content)
    if not db_path.exists():
        return _structured_ingest_error("librarian.db not found in target folder", "DBNotFound", db_path=str(db_path))
    conn = _connect_db_path(db_path)
    try:
        tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "raw_turns" not in tables:
            return _structured_ingest_error("raw_turns table not found", "RawTurnsMissing", db_path=str(db_path))
        # Schema migrations run once at service startup, not on ingest requests.
        inserted_count = 0
        skipped_dup = 0
        last_row_id: int | None = None
        now = utc_now()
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
            if inserted:
                last_row_id = row_id
                inserted_count += 1
            else:
                skipped_dup += 1
        conn.commit()
    finally:
        conn.close()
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

def handle_review_ingest(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    """P3b bridge: nap qsleep/queue/*.jsonl (candidate-queue.1) -> review_queue (pending).
    Dedup queue_id. Doc tu file + ghi review_queue; KHONG dung distilled_points."""
    import glob as _glob
    qdir = _default_queue_dir()
    _req = (body.get("queue_dir") if isinstance(body, dict) else None)
    if _req:
        # VERIFY-FIX (path-traversal): chi nhan queue_dir nam duoi HOME
        _abs = os.path.abspath(str(_req))
        if _abs == os.path.abspath(str(HOME)) or _abs.startswith(os.path.abspath(str(HOME)) + os.sep):
            qdir = _abs
    ingested = 0
    skipped = 0
    files = 0
    conn = connect()
    try:
        _ensure_review_table(conn)
        for fp in _glob.glob(os.path.join(qdir, "*.jsonl")):
            files += 1
            try:
                for line in open(fp, encoding="utf-8"):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        it = json.loads(line)
                    except Exception:
                        continue
                    qid = str(it.get("queue_id") or "")
                    if not qid:
                        continue
                    cur = conn.execute(
                        "INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                        "payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?, 'pending', ?)",
                        (qid, str(it.get("cluster_id") or ""), str(it.get("candidate_type") or ""),
                         json.dumps(it.get("payload"), ensure_ascii=False),
                         json.dumps(it.get("source_refs"), ensure_ascii=False),
                         datetime.now(timezone.utc).isoformat()))
                    if cur.rowcount:
                        ingested += 1
                    else:
                        skipped += 1
            except Exception:
                continue
        conn.commit()
    finally:
        conn.close()
    return {"ok": True, "result": "review_ingest", "queue_dir": qdir, "files": files,
            "ingested": ingested, "skipped_dup": skipped}

def _begin_immediate_with_retry(conn: Any, attempts: int = 3) -> None:
    """Acquire SQLite's single-writer slot before mutation, with bounded backoff."""
    for attempt in range(attempts):
        try:
            conn.execute("BEGIN IMMEDIATE")
            return
        except sqlite3.OperationalError as exc:
            conn.rollback()
            if "locked" not in str(exc).casefold() or attempt + 1 >= attempts:
                raise
            time.sleep(0.05 * (attempt + 1))


def handle_review_apply(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    """P2 APPLY (human-gated): duyet 1 candidate -> INSERT distilled_point (verify_status='human_approved').
    FK-safe: raw_turn_id = source_ref dau tien ton tai trong raw_turns (khong thi tu choi). Reversible.
    candidate_only invariant giu: CHI human goi endpoint nay moi ghi."""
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
        # VERIFY-FIX (race): atomic claim pending->applying; chi 1 caller di tiep
        _now = datetime.now(timezone.utc).isoformat()
        claim = conn.execute(
            "UPDATE review_queue SET status='applying', decided_at=?, decided_by=? "
            "WHERE queue_id=? AND status='pending'", (_now, actor, qid))
        if claim.rowcount == 0:
            conn.commit()
            return {"ok": False, "result": "error", "error_name": "ALREADY_DECIDED",
                    "status": "claimed_by_another"}
        payload = json.loads(row[3] or "{}")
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
            try:
                conn.execute("ALTER TABLE distilled_points ADD COLUMN suggested_subjects TEXT")
            except Exception:
                pass
            try:
                conn.execute("ALTER TABLE distilled_points ADD COLUMN aliases TEXT NOT NULL DEFAULT '[]'")
            except Exception:
                pass
            try:
                conn.execute("ALTER TABLE rag_chunks ADD COLUMN aliases_json TEXT NOT NULL DEFAULT '[]'")
            except Exception:
                pass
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
            dups = [int(x) for x in (payload.get("duplicate_ids") or [])]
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
                "SELECT id FROM rag_chunks WHERE point_id IN (%s) AND deleted_at IS NULL" %
                ",".join("?" * len(dups)), dups).fetchall()]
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
        anchor = None
        for r in (refs if isinstance(refs, list) else []):
            try:
                rid = int(r)
            except Exception:
                continue
            if conn.execute("SELECT 1 FROM raw_turns WHERE id=?", (rid,)).fetchone():
                anchor = rid
                break
        if anchor is None:
            conn.execute("UPDATE review_queue SET status='pending', decided_at=NULL, decided_by=NULL "
                         "WHERE queue_id=?", (qid,))
            conn.commit()
            return {"ok": False, "result": "error", "error_name": "NO_RAW_ANCHOR",
                    "error": "no source_ref maps to an existing raw_turns.id"}
        point = str(payload.get("point") or payload.get("evidence_excerpt")
                    or payload.get("suggested_action") or "(redistill candidate)").strip()
        existing_point = conn.execute(
            "SELECT id FROM distilled_points WHERE raw_turn_id=? AND point=? LIMIT 1",
            (anchor, str(point)[:2000]),
        ).fetchone()
        if existing_point:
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
                    "WHERE point_id=?", (pid,))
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
                     float(payload.get("confidence") or 0.5), str(payload.get("evidence_excerpt") or "")[:1000],
                     _vstatus, datetime.now(timezone.utc).isoformat(), _vsource))
            else:
                cur = conn.execute(
                    "INSERT INTO distilled_points(raw_turn_id,subject,subtopic,point,point_type,confidence,"
                    "evidence_snippet,verify_status,rag_indexed,created_at) "
                    "VALUES(?,?,?,?,?, ?, ?, ?, 0, ?)",
                    (anchor, str(row[2] or "redistill"), str(row[1] or ""), str(point)[:2000], _ptype,
                     float(payload.get("confidence") or 0.5), str(payload.get("evidence_excerpt") or "")[:1000],
                     _vstatus, datetime.now(timezone.utc).isoformat()))
            pid = int(cur.lastrowid)
            reuse = False
        except sqlite3.IntegrityError as exc:
            constraint = str(exc).casefold()
            if "distilled_points" not in constraint and "idx_distilled_points_unique" not in constraint:
                raise
            raced = conn.execute(
                "SELECT id FROM distilled_points WHERE raw_turn_id=? AND point=? LIMIT 1",
                (anchor, str(point)[:2000]),
            ).fetchone()
            if not raced:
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
                "WHERE point_id=?", (pid,))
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
    _bind_api_globals()
    """P2 reject: mark a review_queue item rejected (no memory write)."""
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

def _write_qnight_pause(source: str) -> bool:
    """C-A fix 12-07: qpause/qwake phai dung ca QNight resident/runner. Ghi pause-signal
    ma clm_qnight_common.qpause_requested() doc; thieu no thi resident (poll 90s)
    coi 'qpause xong' la resume va relaunch model vua bi kill (instability goc).
    Resume = /qjobs/resume | /ops_qsleep | /qjobs/run_qnight (deu xoa file nay)."""
    try:
        p = HOME / "qsleep" / "ledger" / "qnight_pause.json"
        p.write_text(json.dumps({"paused_at": datetime.now(timezone.utc).isoformat(),
                                 "source": source}), encoding="utf-8")
        return True
    except Exception:
        return False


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
    out = _run_ops_bat("QWake.bat")
    paused = _write_qnight_pause("ops_qwake")  # C-A: resident khong tu chay lai sau qwake
    if isinstance(out, dict):
        out["qnight_paused"] = paused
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
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": str(exc)[:160]}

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


def handle_ops_bm25(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    """Run BM25-assist scorer (standalone, ngoai QSleep) detached; set bm25.running flag (watcher skip)."""
    import subprocess as _sp
    try:
        ensure_bin_path()
        import mode_manager as _mm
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
        scorer = HOME / "qsleep" / "bin" / "clm_assist_rerank.py"
        cmd = [_sys.executable, str(scorer), "--limit", str(limit), "--db", str(DB_PATH)]
        if isinstance(body, dict) and body.get("release_after"):
            cmd.append("--release-after")
        _sp.Popen(cmd, cwd=str(HOME / "qsleep" / "bin"), env=_env,
                  stdin=_sp.DEVNULL, stdout=_sp.DEVNULL, stderr=_sp.DEVNULL,
                  creationflags=getattr(_sp, "CREATE_NO_WINDOW", 0))
        return {"ok": True, "result": "bm25", "started": True, "limit": limit,
                "release_after": bool(isinstance(body, dict) and body.get("release_after")),
                "note": "chay nen; xem panel Model activity"}
    except Exception as exc:
        from clm_lib.backend_guard import CloudNotAllowedForPipeline, ERROR_NAME
        if isinstance(exc, CloudNotAllowedForPipeline):
            return {"ok": False, "result": "error", "error_name": ERROR_NAME,
                    "error": str(exc)[:160], **exc.as_dict()}
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": str(exc)[:160]}

def handle_ops_qpause(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    """QPause: kill model + rollback in-flight lease -> pending (resume-able). KHONG ghi shutdown state."""
    import sys as _sys
    try:
        ensure_bin_path()
        import mode_manager as _mm
        ledger = HOME / "qsleep" / "ledger"
        kill_result = _mm.kill_llama_checked()
        killed = bool(kill_result.get("stopped"))
        rolled = []
        leases = ledger / "cluster_leases"
        if leases.is_dir():
            _ld = str(ledger)
            if _ld not in _sys.path:
                _sys.path.insert(0, _ld)
            try:
                from lease_manager import LeaseManager
                mgr = LeaseManager(_ld)
                for f in leases.iterdir():
                    if f.suffix == ".lease":
                        mgr.rollback_pending(f.stem)
                        rolled.append(f.stem)
            except Exception:
                pass
        paused = _write_qnight_pause("ops_qpause")
        result = {"ok": bool(kill_result.get("ok")), "result": "qpause",
                  "model_killed": killed, "kill": kill_result, "rolled_back": rolled,
                  "qnight_paused": paused, "pause_applied": True,
                  "note": "QNight resident paused; resume with POST /qjobs/resume or run QSleep/QNight"}
        if not kill_result.get("ok"):
            result["error_name"] = kill_result.get("error_name") or "LLAMA_STOP_REFUSED"
            result["warning"] = kill_result.get("error") or "model was not stopped"
        return result
    except Exception as exc:
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": str(exc)[:160]}

def handle_qjobs_run(body):
    _bind_api_globals()
    """Launch 1 P-job generator detached. body: {job, mode?, llm?, release_after?}"""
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
        if _mm.job_running():
            return {"ok": False, "result": "error", "error_name": "JOB_RUNNING",
                    "error": "mot QSleep/BM25 job dang chay — doi xong roi chay lai (tranh DB lock contention)"}
        try:
            import importlib.util as _ilu
            _sio_p = HOME / "qsleep" / "state_io.py"
            _spec = _ilu.spec_from_file_location("_qn_state_io", _sio_p)
            _sio = _ilu.module_from_spec(_spec)
            assert _spec is not None and _spec.loader is not None
            _spec.loader.exec_module(_sio)
            _qn = _sio.apply_derived(_sio.read_json(HOME / "qsleep" / "ledger" / "qnight_state.json"))
            _qn_running = bool(_qn.get("running"))
            _qn_current = str(_qn.get("current") or _qn.get("phase") or "")
        except Exception:
            _qn_running, _qn_current = False, ""
        if _qn_running:
            return {"ok": False, "result": "error", "error_name": "QNIGHT_RUNNING",
                    "error": f"QNight pass dang chay ({_qn_current or 'p-job'}) — doi xong roi chay lai (tranh DB lock contention)"}
        _be, _env, _need_llama = _qnight_spawn_env()
        if needs_model and _need_llama:
            _gate = _local_model_required_error(_mm)
            if _gate is not None:
                return _gate
        binp = HOME / "qsleep" / "bin"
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
                    "error": str(exc)[:160], **exc.as_dict()}
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": str(exc)[:160]}

def handle_qjobs_run_qnight(body):
    _bind_api_globals()
    import subprocess as _sp, sys as _sys
    try:
        ensure_bin_path()
        resumed = _clear_qnight_pause()  # user chu dong chay QNight = resume
        binp = HOME / "qsleep" / "bin"
        cmd = [_sys.executable, str(binp / "clm_qnight_runner.py")]
        if isinstance(body, dict) and body.get("skip_qsleep"):
            cmd.append("--skip-qsleep")
        _be, _env, _need_llama = _qnight_spawn_env()
        _sp.Popen(cmd, cwd=str(binp), env=_env, stdin=_sp.DEVNULL, stdout=_sp.DEVNULL, stderr=_sp.DEVNULL,
                  creationflags=getattr(_sp, "CREATE_NO_WINDOW", 0))
        return {"ok": True, "result": "qnight", "started": True, "qnight_pause_cleared": resumed}
    except Exception as exc:
        from clm_lib.backend_guard import CloudNotAllowedForPipeline, ERROR_NAME
        if isinstance(exc, CloudNotAllowedForPipeline):
            return {"ok": False, "result": "error", "error_name": ERROR_NAME,
                    "error": str(exc)[:160], **exc.as_dict()}
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": str(exc)[:160]}

def handle_qjobs_pause(body):
    _bind_api_globals()
    """Combo-3: nhan optional 'source'. Auto-pause tu [A] (a_council_auto) KHONG ghi de
    pause dang co cua nguon khac â€” manual pause phai thang auto. Manual (khong source)
    van ghi de nhu cu."""
    try:
        src = "qjobs_pause"
        if isinstance(body, dict) and body.get("source"):
            src = str(body.get("source")).strip()[:40] or "qjobs_pause"
        p = HOME / "qsleep" / "ledger" / "qnight_pause.json"
        if src == "a_council_auto" and p.exists():
            try:
                cur = json.loads(p.read_text(encoding="utf-8")).get("source", "")
            except Exception:
                cur = ""
            if cur and cur != "a_council_auto":
                return {"ok": True, "result": "qpause_signal", "paused": True,
                        "kept_source": cur, "note": "pause nguon khac dang co â€” giu nguyen"}
        p.write_text(json.dumps({"paused_at": datetime.now(timezone.utc).isoformat(),
                                 "source": src}), encoding="utf-8")
        return {"ok": True, "result": "qpause_signal", "paused": True, "source": src}
    except Exception as exc:
        return {"ok": False, "result": "error", "error": str(exc)[:160]}

def handle_qjobs_resume(body):
    _bind_api_globals()
    """Combo-3: nhan optional 'only_source' â€” chi xoa pause neu source khop (de [A]
    auto-resume khong xoa nham pause tay cua Anh). Khong only_source = xoa nhu cu."""
    try:
        only = ""
        if isinstance(body, dict) and body.get("only_source"):
            only = str(body.get("only_source")).strip()
        p = HOME / "qsleep" / "ledger" / "qnight_pause.json"
        existed = p.exists()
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
        return {"ok": True, "result": "qwake_signal", "resumed": existed}
    except Exception as exc:
        return {"ok": False, "result": "error", "error": str(exc)[:160]}

def handle_qjobs_apply_all(body):
    _bind_api_globals()
    """Bulk-apply pending candidates of one type via handle_review_apply (reversible,
    logged). Deterministic types (metadata_enrich|dedup_merge|purge_candidate) apply
    directly. redistill_candidate is CLOSED-LOOP self-adjudicated first: Q reranks the
    distilled content against its raw evidence and only auto-approves the faithful,
    grounded, confident ones (no human). Fail-closed if the scorer is unavailable.

    Deadlock-safe: the scoring reads and the auto-reject writes each finish and CLOSE
    their connection BEFORE any handle_review_apply write runs, so two write
    connections to the SQLite file are never open at the same time."""
    ct = str(body.get("candidate_type") or "").strip() if isinstance(body, dict) else ""
    if ct not in ("metadata_enrich", "dedup_merge", "purge_candidate", "redistill_candidate"):
        return {"ok": False, "result": "error", "error_name": "BAD_TYPE",
                "error": "candidate_type=metadata_enrich|dedup_merge|purge_candidate|redistill_candidate"}
    try:
        limit = max(1, min(5000, int(body.get("limit", 2000))))
    except Exception:
        limit = 2000
    gated = ct == "redistill_candidate"
    conn = connect()
    try:
        _ensure_review_table(conn)
        rows = conn.execute(
            "SELECT queue_id, payload_json, source_refs_json FROM review_queue "
            "WHERE candidate_type=? AND status='pending' ORDER BY ingested_at LIMIT ?",
            (ct, limit)).fetchall()
    finally:
        conn.close()
    total = len(rows)
    gated_out = 0
    if gated:
        _scorer = None
        try:
            from clm_lib.auto_adjudicate import score_redistill_candidate as _scorer
        except Exception:
            _scorer = None
        to_apply = []
        rejects = []
        sconn = connect()
        try:
            for row in rows:
                qid = row[0]
                if _scorer is None:
                    rejects.append((qid, "no_scorer"))
                    continue
                try:
                    pl = json.loads(row[1] or "{}")
                except Exception:
                    pl = {}
                content = pl.get("evidence_excerpt") or pl.get("point") or ""
                sids = pl.get("source_ids")
                if not sids:
                    try:
                        sids = json.loads(row[2] or "[]")
                    except Exception:
                        sids = []
                try:
                    verdict = _scorer(sconn, content, sids, pl.get("confidence", 0), None)
                except Exception as _ge:
                    verdict = {"approve": False, "reason": "gate_error:%s" % type(_ge).__name__}
                if verdict.get("approve"):
                    to_apply.append(qid)
                else:
                    rejects.append((qid, "%s/faith=%s" % (verdict.get("reason"), verdict.get("faithfulness"))))
        finally:
            sconn.close()
        gated_out = len(rejects)
        if rejects:
            rconn = connect()
            try:
                _begin_immediate_with_retry(rconn)
                for qid, reason in rejects:
                    rconn.execute(
                        "UPDATE review_queue SET status='auto_rejected', decided_at=?, "
                        "decided_by='self_adjudicate' WHERE queue_id=? AND status='pending'",
                        (datetime.now(timezone.utc).isoformat(), qid))
                    _apply_log('GATED_OUT %s %s' % (qid, reason))
                rconn.commit()
            except Exception:
                rconn.rollback()
                raise
            finally:
                rconn.close()
    else:
        to_apply = [row[0] for row in rows]
    applied = rejected = failed = 0
    _apply_log('apply_all START type=%s total=%d gated_out=%d to_apply=%d'
               % (ct, total, gated_out, len(to_apply)))
    _actor = 'self_adjudicate' if gated else 'apply_all'
    for qid in to_apply:
        res = handle_review_apply({'queue_id': qid, 'actor': _actor})
        if res.get('ok'):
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
              'failed': failed, 'total': total}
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
        invalidate_zone_cache()
        return {"ok": True, "zone": name, "subzones": subzones, "auto_update": bool(auto_update), "rank": rank}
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
    purge_data = bool(body.get("purge_data"))
    force = bool(body.get("force"))
    if name in BUILTIN_ZONES and not force:
        return {"ok": False, "error_name": "BuiltinZoneProtected", "error": f"cannot delete built-in zone {name} without force=true"}
    conn = connect()
    try:
        conn.execute("BEGIN")
        existing = conn.execute("SELECT 1 FROM zones WHERE name=?", (name,)).fetchone()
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
            if rt_ids:
                for offset in range(0, len(rt_ids), 500):
                    batch = rt_ids[offset:offset + 500]
                    soft_delete_subtree(conn, raw_turn_ids=batch, actor="zone_delete", reason=f"zone {name} deleted")
                purged = len(rt_ids)
            if "zone_index" in tables:
                conn.execute("DELETE FROM zone_index WHERE zone=?", (name,))
            if "watched_folders" in tables:
                conn.execute("DELETE FROM watched_folders WHERE zone=?", (name,))

        conn.execute("DELETE FROM zones WHERE name=?", (name,))
        conn.commit()
        invalidate_zone_cache()
        return {
            "ok": True,
            "result": "zone_deleted",
            "zone": name,
            "purged_raw_turns": purged,
            "removed_references": references if purge_data else {},
        }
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
    if not os.path.isdir(path):
        return {"ok": False, "error": f"path not a directory: {path}"}
    recursive = 1 if body.get("recursive", True) else 0
    ttl = body.get("auto_delete_after_hours")
    if ttl is not None:
        ttl = int(ttl)
    try:
        subzone = normalize_subzone(name, body.get("subzone"))
    except InvalidSubzone as exc:
        return {"ok": False, "error": str(exc)}
    conn = connect()
    try:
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
        invalidate_zone_cache()
        return {"ok": True, "zone": name, "path": path, "recursive": bool(recursive),
                "auto_delete_after_hours": ttl, "auto_update": True}
    except Exception as exc:
        try: conn.rollback()
        except Exception: pass
        return {"ok": False, "error": str(exc)}
    finally:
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
        invalidate_zone_cache()
        return {"ok": True, "zone": name, "removed": removed, "auto_update": False}
    except Exception as exc:
        try: conn.rollback()
        except Exception: pass
        return {"ok": False, "error": str(exc)}
    finally:
        conn.close()


def handle_clear_zone(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    zone = clean_space(body.get("zone") or "").upper()
    if not zone:
        return {"ok": False, "error": "zone required"}
    purge = bool(body.get("purge"))
    older_than_hours = body.get("older_than_hours")
    older_cond = ""
    params: list = [zone]
    if older_than_hours is not None:
        # handle both ISO-format and epoch-ms-int created_at (legacy rows use epoch ms)
        older_cond = (
            f" AND (created_at < datetime('now', '-{int(older_than_hours)} hours') "
            f"OR (typeof(created_at)='integer' AND created_at < (strftime('%s','now') - {int(older_than_hours)*3600}) * 1000))"
        )
    conn = connect()
    try:
        conn.execute("BEGIN")
        rt_ids = [r[0] for r in conn.execute(
            f"SELECT id FROM raw_turns WHERE zone=? AND deleted_at IS NULL{older_cond}", params).fetchall()]
        if not rt_ids:
            conn.commit()
            return {"ok": True, "zone": zone, "cleared": 0, "message": "no matching rows"}
        placeholders = ",".join("?" * len(rt_ids))
        reason = f"zone {zone} cleared"
        soft_delete_subtree(conn, raw_turn_ids=rt_ids, actor="clear_zone", reason=reason)
        cleared = len(rt_ids)
        if purge:
            # hard-delete the soft-deleted rows we just created.
            # 2026-07-11 fix: vector tables MUST be purged before their parents
            # (rag_chunks/distilled_points/raw_turns) â€” the old order left
            # orphan vector rows behind (96 in vector_chunks, 24 in v2 found
            # during the Q scan) and breaks once PRAGMA foreign_keys=ON.
            conn.execute(f"DELETE FROM vector_chunks_semantic WHERE chunk_id IN (SELECT id FROM rag_chunks WHERE raw_turn_id IN ({placeholders}))", rt_ids)
            for vc_tbl in ("vector_chunks", "vector_chunks_v2"):
                conn.execute(f"DELETE FROM {vc_tbl} WHERE raw_turn_id IN ({placeholders})", rt_ids)
            conn.execute(f"DELETE FROM rag_chunks WHERE raw_turn_id IN ({placeholders}) AND deleted_at IS NOT NULL", rt_ids)
            conn.execute(f"DELETE FROM distilled_points WHERE raw_turn_id IN ({placeholders}) AND deleted_at IS NOT NULL", rt_ids)
            conn.execute(f"DELETE FROM raw_turns WHERE id IN ({placeholders})", rt_ids)
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.commit()
        return {"ok": True, "zone": zone, "cleared": cleared, "purged": purge}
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
            return _json.loads(resp.read().decode("utf-8"))
    except _ue.HTTPError as exc:
        try:
            return _json.loads(exc.read().decode("utf-8", "replace"))
        except Exception:
            return {"ok": False, "error": f"q_agent HTTP {exc.code}",
                    "error_name": "QAGENT_HTTP_ERROR"}
    except Exception as exc:
        return {"ok": False, "error_name": "QAGENT_DOWN",
                "error": f"Q Agent (127.0.0.1:8092) khong chay: {type(exc).__name__}",
                "hint": "Chay qsleep/bin/start_qagent.bat (hoac Q_S.bat) roi thu lai."}


def handle_qagent_status(body):
    return _qagent_forward("GET", "/api/v2/status")


def handle_qagent_models(body):
    return _qagent_forward("GET", "/api/v2/provider/models")


def handle_qagent_save(body):
    payload = {"base_url": (body.get("base_url") or "").strip(),
               "model": (body.get("model") or "").strip()}
    key = (body.get("key") or "").strip()
    if key:
        payload["key"] = key  # bo trong = giu key cu (write-only)
    target = (body.get("target") or "").strip().lower()
    if target:
        payload["target"] = target
    return _qagent_forward("PUT", "/api/v2/provider/config", payload, timeout=240)


def handle_qagent_probe(body):
    payload = {}
    if isinstance(body, dict):
        target = str(body.get('target') or '').strip().lower()
        if target in ('qnight', 'qsleep'):
            payload['target'] = target
        for field in ('base_url', 'model', 'key'):
            val = str(body.get(field) or '').strip()
            if val:
                payload[field] = val
    return _qagent_forward('POST', '/api/v2/provider/probe', payload, timeout=240)


def handle_qagent_mode(body):
    mode = (body.get("mode") or "").strip().lower()
    if mode == "cloud":
        try:
            ensure_bin_path()
            import mode_manager as _mm
            stopped = _mm.kill_llama_checked()
        except Exception as exc:
            return {"ok": False, "result": "error", "error_name": type(exc).__name__,
                    "error": str(exc)[:160]}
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
        except Exception:
            _cloud_only = False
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
    import json as _j
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(_j.dumps(payload, ensure_ascii=False), encoding='utf-8')
    os.replace(tmp, path)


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
            backend = str(old.get("backend") or _fallback).strip().lower()
        except Exception:
            backend = _fallback
    if not backend:
        backend = _fallback
    if not model and backend in ("api", "cli"):
        try:
            old = _j.loads((led / _QGEN_BACKEND_FILE).read_text(encoding="utf-8"))
            model = str(old.get("model") or "").strip()
        except Exception:
            pass
    return {"backend": backend, "model": model}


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


def handle_qnight_backend(body):
    """Get/set independent backend config. target=qnight (P1-P5) or qsleep."""
    _bind_api_globals()
    import json as _j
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
        model = str(body.get("model_id") or body.get("cc_model") or "").strip()
        if backend in ("api", "cli") and not model:
            return {"ok": False, "result": "error", "error_name": "MODEL_ID_REQUIRED",
                    "error": "model_id is required for api/cli"}
        if backend == "api":
            provider_status = _qagent_forward(
                'GET', '/api/v2/provider/config?target=' + target)
            provider = provider_status.get('provider') if isinstance(provider_status, dict) else {}
            if not isinstance(provider, dict):
                provider = {}
            base_url = str(body.get('base_url') or provider.get('base_url') or '').strip()
            if not base_url:
                return {"ok": False, "result": "error", "error_name": "BASE_URL_REQUIRED",
                        "error": "LTNAI provider base URL is not configured"}
            save_body = {"base_url": base_url, "model": model, "target": target}
            api_key = str(body.get("api_key") or "").strip()
            if api_key:
                save_body["key"] = api_key
            saved = handle_qagent_save(save_body)
            if not saved.get("ok"):
                return saved
        led.mkdir(parents=True, exist_ok=True)
        stamp = now_iso() if "now_iso" in globals() else ""
        filename = _QSLEEP_BACKEND_FILE if target == "qsleep" else _QNIGHT_BACKEND_FILE
        marker = {'backend': backend, 'model': model, 'updated_at': stamp}
        _write_pipeline_marker(led / filename, marker)
        if target == 'qnight':
            # qgen owns Ask/heartbeat/gateway fallback and follows qnight only.
            _write_pipeline_marker(led / _QGEN_BACKEND_FILE, dict(marker))
        note = {"local": "Qwen local :8088",
                "api": "API %s via :8090" % model,
                "cli": "CommandCode %s via :8090" % model}[backend]
        return {"ok": True, "result": "pipeline_backend", "target": target,
                "backend": backend, "model_id": model or None,
                "cc_model": model if backend == "cli" else None,
                "model_url": _GEN_GATEWAY_URL if backend in ("api", "cli") else _LOCAL_QWEN_URL,
                "note": note}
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
            "api_base_url": provider_cfg.get("base_url", ""),
            "api_key_configured": bool((provider_cfg.get("secret") or {}).get("configured")),
             "gen_gateway_8090_up": gw_ok, "options": ["local", "api", "cli"]}


def handle_ask_pref(body):
    """Get/set model-id da luu cho Ask/query (api_model, cli_model, last_backend).
    UI nap model -> POST vao day -> ghi ledger; CA/query doc chung file nay."""
    _bind_api_globals()
    import json as _j
    led = HOME / "qsleep" / "ledger"
    pf = led / "ask_pref.json"
    cur = {"api_model": "", "cli_model": "", "last_backend": "auto"}
    try:
        _d = _j.loads(pf.read_text(encoding="utf-8"))
        if isinstance(_d, dict):
            cur.update({k: _d.get(k, cur[k]) for k in cur})
    except Exception:
        pass
    if isinstance(body, dict) and any(k in body for k in ("api_model", "cli_model", "last_backend")):
        if "api_model" in body:
            cur["api_model"] = str(body.get("api_model") or "").strip()
        if "cli_model" in body:
            cur["cli_model"] = str(body.get("cli_model") or "").strip()
        if body.get("last_backend") in ("auto", "local", "api", "cli"):
            cur["last_backend"] = body["last_backend"]
        try:
            led.mkdir(parents=True, exist_ok=True)
            tmp = pf.with_suffix(".json.tmp")
            tmp.write_text(_j.dumps(cur, ensure_ascii=False), encoding="utf-8")
            tmp.replace(pf)
        except Exception as exc:
            return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": str(exc)[:160]}
        return {"ok": True, "result": "ask_pref_saved", **cur}
    return {"ok": True, "result": "ask_pref", **cur}
