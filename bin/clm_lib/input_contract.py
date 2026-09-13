"""Phase 1 Unified Input Contract (PLAN V17 1.1-1.10).

Shared capability registry for API ingest and folder_watcher.
Durable ingest_jobs DDL lives here but is NEVER applied to live librarian.db
from this module. Call apply_schema(conn) only on an isolated connection.
Flag CLM_INPUT_CONTRACT=0 (default): helpers are import-safe no-ops for
callers that check contract_enabled().
"""
from __future__ import annotations

import hashlib
import os
import sqlite3
import unicodedata
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

PARSER_VERSION = "input_contract_v1"
ACTIVE_STATES = ("queued", "claimed", "running")

# Watcher already accepts these; API historically rejected pdf/image.
# This registry is the single source both ingresses must consult.
_CAPABILITIES: tuple[tuple[str, str, str, str, str], ...] = (
    (".txt", "text", "text/plain", "text", "Z3"),
    (".md", "markdown", "text/markdown", "text", "Z3"),
    (".markdown", "markdown", "text/markdown", "text", "Z3"),
    (".json", "json", "application/json", "text", "Z3"),
    (".jsonl", "jsonl", "application/jsonl", "text", "Z3"),
    (".yaml", "yaml", "text/yaml", "text", "Z3"),
    (".yml", "yaml", "text/yaml", "text", "Z3"),
    (".csv", "csv", "text/csv", "text", "Z3"),
    (".log", "text", "text/plain", "text", "Z3"),
    (".py", "python", "text/x-python", "code", "Z1"),
    (".js", "javascript", "text/javascript", "code", "Z1"),
    (".ts", "typescript", "text/typescript", "code", "Z1"),
    (".tsx", "typescript", "text/tsx", "code", "Z1"),
    (".jsx", "javascript", "text/jsx", "code", "Z1"),
    (".html", "html", "text/html", "text", "Z3"),
    (".css", "css", "text/css", "text", "Z3"),
    (".xml", "xml", "application/xml", "text", "Z3"),
    (".toml", "toml", "application/toml", "text", "Z3"),
    (".ini", "ini", "text/plain", "text", "Z3"),
    (".cfg", "ini", "text/plain", "text", "Z3"),
    (".ps1", "powershell", "text/x-powershell", "code", "Z1"),
    (".bat", "batch", "text/x-bat", "code", "Z1"),
    (".sh", "shell", "text/x-sh", "code", "Z1"),
    (".sql", "sql", "application/sql", "code", "Z1"),
    (".pdf", "pdf", "application/pdf", "document", "Z3"),
    (".png", "image", "image/png", "image", "Z3"),
    (".jpg", "image", "image/jpeg", "image", "Z3"),
    (".jpeg", "image", "image/jpeg", "image", "Z3"),
    (".gif", "image", "image/gif", "image", "Z3"),
    (".bmp", "image", "image/bmp", "image", "Z3"),
    (".webp", "image", "image/webp", "image", "Z3"),
    (".docx", "docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "document", "Z3"),
    (".xlsx", "xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "document", "Z3"),
    (".pptx", "pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation", "document", "Z3"),
    (".epub", "epub", "application/epub+zip", "document", "Z3"),
)

INGEST_JOBS_SQL = """
CREATE TABLE IF NOT EXISTS ingest_jobs(
    job_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    reason TEXT,
    ts TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    source_path TEXT NOT NULL DEFAULT '',
    force INTEGER NOT NULL DEFAULT 0,
    source_type TEXT NOT NULL DEFAULT '',
    zone TEXT NOT NULL DEFAULT 'Z3',
    parser TEXT NOT NULL DEFAULT '',
    mime TEXT NOT NULL DEFAULT '',
    language TEXT,
    encoding TEXT,
    parser_version TEXT NOT NULL DEFAULT '',
    claimed_at TEXT,
    finished_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ingest_jobs_active_hash_path
    ON ingest_jobs(payload_hash, source_path)
    WHERE state IN ('queued','claimed','running');
CREATE INDEX IF NOT EXISTS idx_ingest_jobs_state ON ingest_jobs(state);
"""

SOURCE_COLUMNS_SQL = {
    "raw_turns": {
        "language": "TEXT",
        "encoding": "TEXT",
        "parser_version": "TEXT",
    }
}


@dataclass(frozen=True)
class Capability:
    ext: str
    parser: str
    mime: str
    kind: str
    default_zone: str

    def as_dict(self) -> dict[str, str]:
        return asdict(self)


@dataclass(frozen=True)
class DetectedText:
    encoding: str
    language: str
    text: str
    bom: bool
    replaced: bool


class IngestConflict(Exception):
    def __init__(self, job_id: str, state: str):
        super().__init__(f"active ingest job {job_id} state={state}")
        self.job_id = job_id
        self.state = state
        self.http_status = 409


def contract_enabled() -> bool:
    return os.environ.get("CLM_INPUT_CONTRACT", "0").strip() == "1"


def capability_registry() -> dict[str, Capability]:
    return {
        ext: Capability(ext, parser, mime, kind, zone)
        for ext, parser, mime, kind, zone in _CAPABILITIES
    }


def resolve_capability(path: str) -> Capability | None:
    ext = os.path.splitext(str(path or ""))[1].lower()
    return capability_registry().get(ext)


def api_accepts(path: str) -> bool:
    """True when the unified registry accepts this path (pdf/image included)."""
    return resolve_capability(path) is not None


def watcher_accepts(path: str) -> bool:
    return api_accepts(path)


def ingress_aligned(path: str) -> bool:
    return api_accepts(path) == watcher_accepts(path)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def detect_encoding_and_language(raw: bytes) -> DetectedText:
    """Detect encoding + BCP-47 without silent errors='replace' as success.

    Order: BOM, utf-8 strict, utf-16, cp1258, latin-1 last-resort flagged.
    """
    bom = False
    if raw.startswith(b"\xff\xfe") or raw.startswith(b"\xfe\xff"):
        enc = "utf-16"
        bom = True
        text = raw.decode("utf-16")
        return DetectedText(enc, _guess_bcp47(text), text, bom, False)
    if raw.startswith(b"\xef\xbb\xbf"):
        bom = True
        text = raw.decode("utf-8-sig")
        return DetectedText("utf-8", _guess_bcp47(text), text, bom, False)
    for enc in ("utf-8", "utf-16", "cp1258"):
        try:
            text = raw.decode(enc)
            return DetectedText(enc, _guess_bcp47(text), text, False, False)
        except UnicodeDecodeError:
            continue
    text = raw.decode("latin-1")
    return DetectedText("latin-1", _guess_bcp47(text), text, False, True)


def _guess_bcp47(text: str) -> str:
    sample = text[:4000]
    if any("一" <= ch <= "鿿" for ch in sample):
        return "zh"
    if any("぀" <= ch <= "ヿ" for ch in sample):
        return "ja"
    if any("가" <= ch <= "힯" for ch in sample):
        return "ko"
    viet = set("ăâêôơưđàáảãạ")
    if any(ch.lower() in viet for ch in sample):
        return "vi"
    letters = [ch for ch in sample if ch.isalpha()]
    if letters and sum(ch.isascii() for ch in letters) / len(letters) > 0.85:
        return "en"
    return "und"


def payload_hash(raw: bytes, source_path: str = "") -> str:
    h = hashlib.sha256()
    h.update(raw)
    h.update(b"\x1f")
    h.update(unicodedata.normalize("NFC", str(source_path or "")).encode("utf-8"))
    return h.hexdigest()


def apply_schema(conn: sqlite3.Connection) -> None:
    """Isolated-DB only. Do not call against live librarian.db while P5 writes."""
    conn.executescript(INGEST_JOBS_SQL)
    from .input_pipeline import apply_schema as apply_request_schema
    apply_request_schema(conn)


def enqueue_job(
    conn: sqlite3.Connection,
    *,
    payload: bytes,
    source_path: str = "",
    force: bool = False,
    zone: str | None = None,
) -> dict[str, Any]:
    path = str(source_path or "")  # NEVER NULL — UNIQUE treats NULL as distinct
    cap = resolve_capability(path) if path else None
    digest = payload_hash(payload, path)
    row = conn.execute(
        "SELECT job_id, state FROM ingest_jobs "
        "WHERE payload_hash=? AND source_path=? AND state IN (?,?,?)",
        (digest, path, *ACTIVE_STATES),
    ).fetchone()
    if row is not None:
        raise IngestConflict(str(row[0]), str(row[1]))
    if not force:
        done = conn.execute(
            "SELECT job_id, state FROM ingest_jobs "
            "WHERE payload_hash=? AND source_path=? AND state='done'",
            (digest, path),
        ).fetchone()
        if done is not None:
            return {
                "ok": True,
                "duplicate": True,
                "job_id": str(done[0]),
                "reason": "duplicate",
                "state": str(done[1]),
            }
    job_id = hashlib.sha256(f"{digest}|{path}|{_now()}|{force}".encode()).hexdigest()[:16]
    try:
        conn.execute(
            "INSERT INTO ingest_jobs("
            "job_id,state,reason,ts,payload_hash,source_path,force,"
            "source_type,zone,parser,mime,parser_version) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                job_id,
                "queued",
                "forced re-ingest" if force else None,
                _now(),
                digest,
                path,
                1 if force else 0,
                cap.kind if cap else "manual",
                zone or (cap.default_zone if cap else "Z3"),
                cap.parser if cap else "",
                cap.mime if cap else "",
                PARSER_VERSION,
            ),
        )
    except sqlite3.IntegrityError:
        raced = conn.execute(
            "SELECT job_id, state FROM ingest_jobs "
            "WHERE payload_hash=? AND source_path=? AND state IN (?,?,?)",
            (digest, path, *ACTIVE_STATES),
        ).fetchone()
        if raced is not None:
            raise IngestConflict(str(raced[0]), str(raced[1])) from None
        raise
    return {
        "ok": True,
        "duplicate": False,
        "job_id": job_id,
        "state": "queued",
        "payload_hash": digest,
        "forced": bool(force),
    }


def claim_next(conn: sqlite3.Connection) -> dict[str, Any] | None:
    row = conn.execute(
        "UPDATE ingest_jobs SET state='claimed', claimed_at=? "
        "WHERE job_id = ("
        "  SELECT job_id FROM ingest_jobs WHERE state='queued' "
        "  ORDER BY ts ASC LIMIT 1"
        ") AND state='queued' "
        "RETURNING job_id, payload_hash, source_path",
        (_now(),),
    ).fetchone()
    if row is None:
        return None
    return {"job_id": row[0], "payload_hash": row[1], "source_path": row[2], "state": "claimed"}
