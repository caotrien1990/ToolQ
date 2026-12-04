"""Flagged durable ingress on a pre-provisioned database; never migrates at runtime."""
from __future__ import annotations
import hashlib
import json
import math
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Callable
from .input_contract import detect_encoding_and_language, resolve_capability
from .error_format import err_type_and_tail
from clm_text_integrity import CONTROL_CHARS

# Design: input_requests has no partial UNIQUE active-identity index.
# BEGIN IMMEDIATE serializes producers; stream_key selects the latest revision.
# A -> B -> A requires distinct jobs even when the last A repeats an older hash.
# This is separate from the legacy ingest_jobs index in input_contract.py.
# Provision only on a clone; never add/drop a UNIQUE index on the live corpus.
SCHEMA = """
CREATE TABLE IF NOT EXISTS input_requests(
 job_id TEXT PRIMARY KEY, identity TEXT NOT NULL, stream_key TEXT NOT NULL, state TEXT NOT NULL,
 body_json TEXT NOT NULL, source_sha256 TEXT, source_path TEXT NOT NULL,
 zone TEXT NOT NULL, owner TEXT, attempt INTEGER NOT NULL DEFAULT 0,
 created_at REAL NOT NULL, updated_at REAL NOT NULL,
 error TEXT, receipt_json TEXT
);
CREATE INDEX IF NOT EXISTS input_requests_identity ON input_requests(identity);
CREATE INDEX IF NOT EXISTS input_requests_stream ON input_requests(stream_key);
CREATE INDEX IF NOT EXISTS input_requests_pending ON input_requests(state,created_at);
-- FW v15 §7: reaper scan (state,updated_at) + collapse rebuild bound; clone provision only.
CREATE INDEX IF NOT EXISTS idx_input_requests_state_updated_at ON input_requests(state,updated_at);
"""
MAX_BYTES = 5 * 1024 * 1024
MAX_FILES = 1000
MAX_FOLDER_BYTES = 32 * 1024 * 1024
RECOVERY_GRACE_SECONDS = 300.0

def apply_schema(conn: sqlite3.Connection) -> None:
    """Explicit clone provisioning only; callers must never call this on ingest."""
    conn.executescript(SCHEMA)

def require_schema(conn: sqlite3.Connection) -> None:
    try:
        conn.execute("SELECT job_id,identity,stream_key,state,body_json,source_sha256,source_path,zone,owner,attempt,created_at,updated_at,error,receipt_json FROM input_requests WHERE 0")
    except sqlite3.Error as exc:
        raise RuntimeError("INPUT_CONTRACT_SCHEMA_REQUIRED: provision clone before enabling") from exc

def normalize(body: dict[str, Any], snapshot: bytes | None = None) -> dict[str, Any]:
    kind = str(body.get("source_type") or "").lower()
    if kind not in {"manual_text","clipboard","url","chat","code","file","pdf","image"}:
        raise ValueError("INPUT_SOURCE_UNSUPPORTED")
    zone = str(body.get("zone") or "").strip().upper()
    if not zone:
        raise ValueError("INPUT_ZONE_REQUIRED")
    result = dict(body)
    result["zone"] = zone
    source_path = str(body.get("path") or body.get("source_path") or kind)
    if kind in {"file","pdf","image"}:
        candidate = Path(source_path).expanduser()
        if candidate.is_symlink():
            raise ValueError("INPUT_SYMLINK_REJECTED")
        path = candidate.absolute()
        source_path = str(path)
        capability = resolve_capability(str(path))
        if capability is None:
            raise ValueError("INPUT_EXTENSION_UNSUPPORTED")
        if path.is_symlink() or not path.is_file():
            raise ValueError("INPUT_FILE_UNAVAILABLE")
        from .ingest_paths import capture_contained, open_contained
        if snapshot is None:
            snapshot, source_path = capture_contained(path, MAX_BYTES)
            path = Path(source_path)
        else:
            # An internal snapshot still cannot grant a filesystem root.
            with open_contained(path):
                pass
        if len(snapshot)>MAX_BYTES:
            raise ValueError("INPUT_TOO_LARGE")
        if capability.kind in {"image","pdf"} or path.suffix.lower() in {".pdf",".png",".jpg",".jpeg",".gif",".webp",".bmp"}:
            raise ValueError("INPUT_LOCAL_PARSER_UNAVAILABLE: PDF/OCR parser required; no fabricated text")
        detected = detect_encoding_and_language(snapshot)
        if detected.refused or detected.replaced or "\x00" in detected.text:
            raise ValueError("INPUT_DECODE_REJECTED")
        result.update(source_type="file", path=str(path), content=detected.text,
                      encoding=detected.encoding, language=detected.language,
                      source_path=str(path), original_source_type=kind)
        raw = snapshot
    else:
        content = body.get("content")
        if not isinstance(content,str) or not content.strip():
            raise ValueError("INPUT_CONTENT_REQUIRED: URL/chat/clipboard require captured text")
        if kind == "url":
            from urllib.parse import urlsplit
            parsed = urlsplit(str(body.get("url") or source_path))
            if parsed.scheme not in {"http","https"} or not parsed.hostname:
                raise ValueError("INPUT_URL_INVALID")
            source_path = parsed.geturl()
        raw = content.encode("utf-8")
        if len(raw)>MAX_BYTES:
            raise ValueError("INPUT_TOO_LARGE")
        result.update(source_type="manual_text", source_path=source_path, original_source_type=kind)
    result["source_sha256"] = hashlib.sha256(raw).hexdigest()
    result["writer"] = str(body.get("writer") or "A").strip().upper()
    from .ingest_content_policy import is_operational_heartbeat_source, strip_operational_heartbeats
    if result["source_type"] == "file" and is_operational_heartbeat_source(source_path, result["writer"]):
        from clm_librarian_distill import detect_subject
        original = result["content"]
        result["content"] = strip_operational_heartbeats(
            source_path, original, writer=result["writer"], subject=detect_subject(original))
        if result["content"] != original and not result["content"].strip():
            raise ValueError("INPUT_OPERATIONAL_HEARTBEAT")
    from clm_librarian_capture import redact
    result["content"], result["redacted"] = redact(result["content"])
    if any(ch in CONTROL_CHARS for ch in result["content"]):
        raise ValueError("INPUT_DECODE_REJECTED")
    result["content_sha256"] = hashlib.sha256(result["content"].encode("utf-8")).hexdigest()
    if Path(source_path).suffix.lower() in {".py", ".js", ".jsx", ".ts", ".tsx"} or kind == "code":
        from .symbol_chunker import symbol_chunk_enabled, chunk_source
        from .code_graph import code_graph_enabled, extract_python
        if symbol_chunk_enabled():
            result["symbol_chunks"] = [c.as_dict() for c in chunk_source(result["content"], path=source_path)]
        if code_graph_enabled():
            if Path(source_path).suffix.lower() != ".py":
                raise ValueError("INPUT_CODE_GRAPH_LANGUAGE_UNSUPPORTED")
            symbols, edges = extract_python(result["content"], file_path=source_path)
            result["code_graph"] = {"symbols": [s.as_dict() for s in symbols], "edges": [e.as_dict() for e in edges]}
    # Persist only known ingress fields, excluding action/owner/job controls.
    allowed={"source_type","original_source_type","source_path","path","content","zone","subzone",
             "project","session_id","source_sha256","encoding","language","redacted","symbol_chunks","code_graph","writer","content_sha256",
             # FW v15 §5/§7: per-inventory-pass stamp; survives normalize so the
             # collapse enumeration (json_extract(body_json,'$.pass_id')) can see it.
             "pass_id"}
    return {k:v for k,v in result.items() if k in allowed}

def status(conn: sqlite3.Connection, job_id: str) -> dict[str, Any]:
    require_schema(conn)
    row=conn.execute("SELECT job_id,state,source_path,zone,owner,attempt,error,receipt_json,updated_at FROM input_requests WHERE job_id=?",(job_id,)).fetchone()
    if row is None:
        raise ValueError("INPUT_JOB_NOT_FOUND")
    return {"ok":row[1] not in {"failed","rejected"},"job_id":row[0],"state":row[1],"source_path":row[2],
            "zone":row[3],"owner":row[4],"attempt":row[5],"error":row[6],
            "receipt":json.loads(row[7]) if row[7] else None,"updated_at":row[8]}

def submit(conn: sqlite3.Connection, body: dict[str, Any], *, snapshot: bytes | None = None) -> dict[str, Any]:
    require_schema(conn)
    error=None
    try:
        payload=normalize(body,snapshot)
    except (ValueError, OSError) as exc:
        error=str(exc)
        payload={"source_type":str(body.get("source_type") or ""),
                 "source_path":str(body.get("path") or body.get("source_path") or ""),
                 "zone":str(body.get("zone") or "").strip().upper()}
    raw=json.dumps(payload,sort_keys=True,separators=(",",":"),ensure_ascii=False)
    identity_fields = {k:payload.get(k) for k in ("source_type","source_path","source_sha256","zone","subzone","writer","project","content_sha256","symbol_chunks","code_graph")}
    identity=hashlib.sha256(json.dumps(identity_fields,sort_keys=True).encode()).hexdigest()
    stream_fields={k:payload.get(k) for k in ("source_type","source_path","writer","zone","subzone")}
    stream_key=hashlib.sha256(json.dumps(stream_fields,sort_keys=True).encode()).hexdigest() if payload.get("source_type")=="file" else identity
    # Serialize latest-version comparison and enqueue across independent producers.
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    existing=conn.execute("SELECT job_id,identity,state FROM input_requests WHERE stream_key=? AND state!='rejected' ORDER BY rowid DESC LIMIT 1",(stream_key,)).fetchone()
    if existing and existing[1]==identity and existing[2] in {"queued","running","done"} and error is None:
        return {**status(conn,existing[0]),"duplicate":True}
    job_id=uuid.uuid4().hex
    now=time.time()
    conn.execute("INSERT INTO input_requests(job_id,identity,stream_key,state,body_json,source_sha256,source_path,zone,created_at,updated_at,error) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                 (job_id,identity,stream_key,"rejected" if error else "queued",raw,payload.get("source_sha256"),
                  payload.get("source_path",""),payload["zone"],now,now,error))
    return status(conn,job_id)

def transition(conn: sqlite3.Connection, job_id: str, action: str) -> dict[str, Any]:
    require_schema(conn)
    mapping={"cancel":("queued","cancelled"),"retry":("failed","queued")}
    if action not in mapping:
        raise ValueError("INPUT_ACTION_INVALID")
    before,after=mapping[action]
    if conn.execute("UPDATE input_requests SET state=?,owner=NULL,error=NULL,updated_at=? WHERE job_id=? AND state=?",
                    (after,time.time(),job_id,before)).rowcount!=1:
        raise ValueError("INPUT_STATE_CONFLICT")
    return status(conn,job_id)

def run_job(conn: sqlite3.Connection, job_id: str,
            consume: Callable[[dict[str, Any]], dict[str, Any]]) -> dict[str, Any]:
    require_schema(conn)
    if conn.in_transaction:
        raise RuntimeError("INPUT_COMMIT_QUEUED_BEFORE_RUN")
    owner=uuid.uuid4().hex
    row=conn.execute("UPDATE input_requests SET state='running',owner=?,attempt=attempt+1,updated_at=? WHERE job_id=? AND state='queued' RETURNING body_json",
                     (owner,time.time(),job_id)).fetchone()
    conn.commit()
    if row is None:
        return status(conn,job_id)
    try:
        # Consumer writes and receipt share a transaction; recovery takes the same lock.
        conn.execute("BEGIN IMMEDIATE")
        current=conn.execute("SELECT state,owner FROM input_requests WHERE job_id=?",(job_id,)).fetchone()
        if current is None or tuple(current)!=("running",owner):
            raise RuntimeError("INPUT_OWNER_LOST")
        later=conn.execute("SELECT 1 FROM input_requests newer JOIN input_requests current ON newer.stream_key=current.stream_key WHERE current.job_id=? AND newer.rowid>current.rowid AND newer.state NOT IN ('rejected','cancelled') LIMIT 1",(job_id,)).fetchone()
        if later:
            raise ValueError("INPUT_SUPERSEDED")
        payload=json.loads(row[0])
        if payload.get("source_type") == "file":
            from .ingest_paths import revalidate_snapshot
            revalidate_snapshot(payload["source_path"])
        payload["session_id"]="input-"+job_id
        receipt=consume(payload)
        if not conn.in_transaction:
            raise RuntimeError("INPUT_CONSUMER_COMMITTED_OUTSIDE_RECEIPT")
        if not isinstance(receipt,dict) or receipt.get("ok") is not True or receipt.get("errors"):
            raise ValueError("INPUT_CONSUMER_FAILED:"+json.dumps(receipt,ensure_ascii=False)[:1000])
        encoded=json.dumps(receipt,ensure_ascii=False,allow_nan=False)
        if conn.execute("UPDATE input_requests SET state='done',receipt_json=?,updated_at=? WHERE job_id=? AND state='running' AND owner=?",
                        (encoded,time.time(),job_id,owner)).rowcount!=1:
            raise RuntimeError("INPUT_OWNER_LOST")
        conn.commit()
    except Exception as exc:
        conn.rollback()
        error_text = str(exc)
        if not (type(exc) in (ValueError, RuntimeError) and error_text.startswith("INPUT_")):
            error_text = err_type_and_tail(exc, 1200)
        conn.execute("UPDATE input_requests SET state='failed',error=?,updated_at=? WHERE job_id=? AND state='running' AND owner=?",
                     (error_text[:1200],time.time(),job_id,owner))
        conn.commit()
    return status(conn,job_id)

def recover_job(conn: sqlite3.Connection, job_id: str, owner: str, *,
                now: float | None = None) -> dict[str, Any]:
    """Fence an expired claim under the same writer lock used by its consumer.

    Working consumers retain this lock. If one finishes while recovery waits,
    the state/owner predicate fails. Paused claimants recheck ownership before
    consuming, so neither PID reuse nor an old timestamp permits concurrent work.
    """
    require_schema(conn)
    if conn.in_transaction:
        raise RuntimeError("INPUT_RECOVERY_REQUIRES_IDLE_CONNECTION")
    if not owner:
        raise ValueError("INPUT_OWNER_REQUIRED")
    stamp=time.time() if now is None else now
    if not math.isfinite(stamp):
        raise ValueError("INPUT_TIME_INVALID")
    try:
        conn.execute("BEGIN IMMEDIATE")
        row=conn.execute("SELECT updated_at FROM input_requests WHERE job_id=? AND state='running' AND owner=?",
                         (job_id,owner)).fetchone()
        if row is None or stamp-float(row[0])<RECOVERY_GRACE_SECONDS:
            raise ValueError("INPUT_RECOVERY_CONFLICT")
        conn.execute("UPDATE input_requests SET state='failed',error='INPUT_OWNER_ABANDONED',updated_at=? WHERE job_id=? AND state='running' AND owner=?",
                     (stamp,job_id,owner))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return status(conn,job_id)


def submit_folder(conn: sqlite3.Connection, body: dict[str, Any]) -> dict[str, Any]:
    require_schema(conn)
    root = Path(str(body.get("path") or "")).expanduser()
    from .ingest_paths import open_directory_contained
    with open_directory_contained(root):
        pass
    from .ingest_paths import walk_contained
    filtered = []
    paths = (Path(directory) / name
             for directory, _, names in walk_contained(root, recursive=body.get("recursive", True), onfiltered=filtered.append)
             for name in names)
    jobs=[]
    captured_bytes=0
    for path in paths:
        if path.is_symlink() or not path.is_file():
            continue
        if len(jobs)>=MAX_FILES:
            raise ValueError("INPUT_FOLDER_LIMIT")
        size=path.stat().st_size
        captured_bytes+=min(size,MAX_BYTES+1)
        if captured_bytes>MAX_FOLDER_BYTES:
            raise ValueError("INPUT_FOLDER_BYTES_LIMIT")
        jobs.append(submit(conn,{**body,"source_type":"file","path":str(path)}))
    return {"ok":all(j["ok"] for j in jobs),"state":"queued","jobs":jobs,
            "rejected":sum(j["state"]=="rejected" for j in jobs),"filtered":[str(p) for p in filtered]}

def handle(conn: sqlite3.Connection, body: dict[str, Any],
           consume: Callable[[dict[str, Any]],dict[str, Any]]) -> dict[str, Any]:
    require_schema(conn)
    action=str(body.get("action") or "submit")
    job_id=str(body.get("job_id") or "")
    if action=="status":
        return status(conn,job_id)
    if action in {"cancel","retry"}:
        result=transition(conn,job_id,action)
        conn.commit()
        return result
    if action=="recover":
        return recover_job(conn,job_id,str(body.get("owner") or ""))
    if action=="run":
        return run_job(conn,job_id,consume)
    if action!="submit":
        raise ValueError("INPUT_ACTION_INVALID")
    result=submit_folder(conn,body) if body.get("source_type")=="folder" else submit(conn,body)
    conn.commit()
    return result
