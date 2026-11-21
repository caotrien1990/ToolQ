"""Semantic embedding index for librarian.db using bge-m3 via HTTP embedding server.

Stores float32 embeddings in vector_chunks_semantic table. Uses dot product
for cosine similarity (embeddings are L2-normalized by the server).
"""

# pyright: reportArgumentType=false, reportOptionalMemberAccess=false, reportInvalidTypeForm=false, reportUndefinedVariable=false, reportReturnType=false, reportOperatorIssue=false, reportCallIssue=false, reportGeneralTypeIssues=false
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from clm_lib.schema import NON_SERVABLE_POINT_STATUSES, ensure_schema, servable_point_sql

try:
    import numpy as np
except ModuleNotFoundError as exc:  # Pure helpers (for example RRF) stay usable.
    np = None
    _NUMPY_IMPORT_ERROR: Exception | None = exc
else:
    _NUMPY_IMPORT_ERROR = None


def _require_numpy():
    if np is None:
        raise RuntimeError(
            "numpy is required for semantic vector operations; "
            "install numpy in the Python environment running ToolQ"
        ) from _NUMPY_IMPORT_ERROR
    return np

DEFAULT_MODEL_URL = "http://127.0.0.1:8089/v1/embeddings"

_EMBED_STATS_LOCK = threading.Lock()
_EMBED_STARTED_MONO = time.monotonic()
_EMBED_STATS = {"requests": 0, "segments": 0, "errors": 0, "latency_ms_total": 0.0,
                "started_at": time.time(), "last_at": None}


def _record_embed_stats(segments: int, latency_ms: float, is_error: bool) -> None:
    with _EMBED_STATS_LOCK:
        _EMBED_STATS["requests"] += 1
        if is_error:
            _EMBED_STATS["errors"] += 1
        else:
            _EMBED_STATS["segments"] += max(0, int(segments))
            _EMBED_STATS["latency_ms_total"] += max(0.0, float(latency_ms))
        _EMBED_STATS["last_at"] = time.time()


def embed_stats_snapshot() -> dict[str, Any]:
    with _EMBED_STATS_LOCK:
        snap = dict(_EMBED_STATS)
    ok = snap["requests"] - snap["errors"]
    snap["avg_latency_ms"] = (snap["latency_ms_total"] / ok) if ok > 0 else None
    snap["uptime_s"] = time.monotonic() - _EMBED_STARTED_MONO
    return snap
MODEL_VERSION = "bge-m3-q8"
DIM = 1024
DEFAULT_DB = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1]) / "librarian.db"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# 1. Table creation
# ---------------------------------------------------------------------------

def ensure_table(conn: sqlite3.Connection, *, attempts: int = 6) -> None:
    """ensure_schema + commit, chiu duoc 'database is locked'.

    Fix-E 2026-08-20: P5 embed chet ngay dong dau (rc=1,
    'embed_invalid_json_or_schema') vi ensure_schema() ghi
    schema_versions/model_registry trong khi P1 metadata dang INSERT review_queue.
    Writer hien tai dung busy_timeout=60000 (60s); lock van co the vuot budget.
    Su co cu het busy timeout -> sqlite3.OperationalError
    thoat ngay, ca phase p5 mat trang du 19163 chunk dang cho embed. Nay retry co
    backoff (~2+4+6+8+10 = 30s nua) roi moi bo cuoc; DDL la idempotent nen retry
    an toan. Loi khong phai 'locked' van raise nguyen ven."""
    for attempt in range(attempts):
        try:
            ensure_schema(conn)
            conn.commit()
            return
        except sqlite3.OperationalError as exc:
            try:
                rb_delay = 0.25
                for _rb_i in range(4):
                    try:
                        conn.rollback()
                        break
                    except Exception as rb_exc:
                        if not _is_sqlite_busy(rb_exc) or _rb_i == 3:
                            break
                        _yield_if_interactive_hold()
                        time.sleep(rb_delay)
                        rb_delay = min(2.0, rb_delay * 2)
            except Exception:
                pass
            if "locked" not in str(exc).casefold() or attempt == attempts - 1:
                raise
            time.sleep(2.0 * (attempt + 1))


def _embed_commit_every() -> int:
    """Rows per mid-index commit. Default 200; tests may lower via env."""
    try:
        n = int(os.environ.get("CLM_EMBED_COMMIT_EVERY") or "200")
    except (TypeError, ValueError):
        n = 200
    return max(1, n)


def _is_sqlite_busy(exc: BaseException) -> bool:
    msg = str(exc).casefold()
    return "locked" in msg or "busy" in msg


def _exec_busy(conn: sqlite3.Connection, sql: str, params: object = ()) -> sqlite3.Cursor:
    delay = 0.25
    for i in range(4):
        try:
            return conn.execute(sql, params)
        except Exception as exc:
            if not _is_sqlite_busy(exc) or i == 3:
                raise
            # A row's claim cannot acknowledge idle until its transaction ends.
            # Keep retries bounded here; park only after the row's finally cleanup.
            if not conn.in_transaction and not getattr(conn, "admission_owned", False):
                _yield_if_interactive_hold()
            time.sleep(delay)
            delay = min(2.0, delay * 2)
    raise RuntimeError("unreachable")


def _yield_if_interactive_hold() -> float:
    from clm_lib.interactive_hold import wait_clear
    # Central wait tracing survives callers that only need the yield side effect.
    # An unreadable gate is an error, never permission to carry on silently.
    return wait_clear(max_wait=1.0)


def _park_if_interactive_hold(conn: sqlite3.Connection, stats: dict[str, object], apply: bool) -> bool:
    """Release transaction/admission before acknowledging a yield or parking."""
    from clm_lib.interactive_hold import active, wait_clear
    if not active():
        return False
    if apply:
        try:
            delay = 0.25
            for i in range(4):
                try:
                    conn.commit()
                    break
                except Exception as exc:
                    if not _is_sqlite_busy(exc) or i == 3:
                        raise
                    # Waiting on readers while holding the writer would deadlock.
                    time.sleep(delay)
                    delay = min(2.0, delay * 2)
        except Exception:
            rb_delay = 0.25
            for rb_i in range(4):
                try:
                    conn.rollback()
                    break
                except Exception as exc:
                    if not _is_sqlite_busy(exc) or rb_i == 3:
                        raise
                    time.sleep(rb_delay)
                    rb_delay = min(2.0, rb_delay * 2)
            stats["commit_failures"] = int(stats.get("commit_failures") or 0) + 1
    # A failed/no-op cleanup must not turn a retained lock into a false idle ack.
    if conn.in_transaction or getattr(conn, "admission_owned", False):
        raise RuntimeError("EMBED_WRITER_RELEASE_INCOMPLETE")
    waited = wait_clear(max_wait=1.0)
    stats["interactive_wait_seconds"] = float(str(stats.get("interactive_wait_seconds") or 0)) + waited
    return True


def _commit_index_batch(conn: sqlite3.Connection, stats: dict[str, object]) -> None:
    """Persist a 200-row slice. A locked commit is not success.

    2026-09-03: if InteractiveHold is already up, commit once to drop the WAL
    lock, ack, then wait. Do not start a new write while Ask is live.
    """
    if _park_if_interactive_hold(conn, stats, apply=True):
        return
    attempts = 4
    delay = 0.25
    last_exc: BaseException | None = None
    for i in range(attempts):
        try:
            conn.commit()
            return
        except sqlite3.OperationalError as exc:
            last_exc = exc
            if not _is_sqlite_busy(exc) or i == attempts - 1:
                break
            _yield_if_interactive_hold()
            time.sleep(delay)
            delay = min(2.0, delay * 2)
    stats["commit_failures"] = int(stats.get("commit_failures") or 0) + 1
    print(f"[WARN] index commit locked: {last_exc}", file=sys.stderr)
    rb_delay = 0.25
    for _rb_i in range(4):
        try:
            conn.rollback()
            break
        except Exception as rb_exc:
            if not _is_sqlite_busy(rb_exc) or _rb_i == 3:
                break
            _yield_if_interactive_hold()
            time.sleep(rb_delay)
            rb_delay = min(2.0, rb_delay * 2)
def _connect_embed_db(db_path: str | Path) -> sqlite3.Connection:
    """CLI/file writer PRAGMAs. Do not import dirty clm_lib.store."""
    from clm_lib.writer_admission import connect_writer
    conn = connect_writer(str(db_path), timeout=60.0, writer="semantic_embed")
    try:
        conn.row_factory = sqlite3.Row
        _exec_busy(conn, "PRAGMA busy_timeout=60000")
        _exec_busy(conn, "PRAGMA journal_mode=WAL")
        _exec_busy(conn, "PRAGMA synchronous=NORMAL")
        _exec_busy(conn, "PRAGMA foreign_keys=ON")
        return conn
    except BaseException:
        conn.close()
        raise


# ---------------------------------------------------------------------------
# 2. Embed text via HTTP
# ---------------------------------------------------------------------------

# bge-m3 server enforces a physical batch size of 512 tokens. Long chunk_text
# (esp. Vietnamese, ~2.1 chars/token) exceeds that and the server replies
# HTTP 500 "input ... too large". Split on a char budget safely under the cap,
# embed each segment, then mean-pool + L2-normalize so the stored vector stays
# a single 1024-d unit vector compatible with dot-product cosine.
# NOTE: 500 chars is safe for code/regex content where escape sequences (\\s,
# \\d, \\w) tokenize denser than natural language â€” 1000 chars of regex can
# exceed the 512-token cap even though 1000 chars of prose fits.
_MAX_EMBED_CHARS = 500  # ~238 tokens Vietnamese / ~250 English / safe for regex-dense code


class _EmbeddingInputTooLong(RuntimeError):
    """The server explicitly rejected input size; only this permits re-splitting."""


def _embed_segment(text: str, model_url: str) -> np.ndarray:
    _require_numpy()
    payload = json.dumps({"input": text, "model": "bge-m3"}).encode("utf-8")
    req = urllib.request.Request(model_url, data=payload, headers={"Content-Type": "application/json"})
    try:
        timeout = float(os.environ.get("CLM_EMBED_TIMEOUT_SEC") or 8.0)
    except (TypeError, ValueError, OverflowError):
        timeout = 8.0
    timeout = max(1.0, min(60.0, timeout)) if math.isfinite(timeout) else 8.0
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read(1024 * 1024 + 1)
            if len(raw) > 1024 * 1024:
                raise RuntimeError("embedding response exceeds 1 MiB")
            data = json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            detail = exc.read(4096).decode("utf-8", errors="replace").casefold()
        finally:
            exc.close()
        if exc.code == 413 or (exc.code in (400, 422, 500) and
                ("too large" in detail or "too many tokens" in detail or
                 ("exceed" in detail and ("token" in detail or "context" in detail)))):
            raise _EmbeddingInputTooLong("embedding input exceeds server limit") from exc
        raise
    rows = data.get("data") if isinstance(data, dict) else None
    embedding = rows[0].get("embedding") if isinstance(rows, list) and rows and isinstance(rows[0], dict) else None
    if (not isinstance(embedding, list) or len(embedding) != DIM or
            any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in embedding)):
        raise RuntimeError("invalid embedding response: expected a numeric 1024-D vector")
    vec = _as_unit_vec(embedding)
    if vec is None or vec.shape != (DIM,):
        raise RuntimeError("invalid embedding response: non-finite, zero, or wrong dimension")
    return vec

def embed_text(text: str, model_url: str = DEFAULT_MODEL_URL) -> np.ndarray:
    _require_numpy()
    if not isinstance(text, str) or not text.strip():
        raise ValueError("embedding text must be nonempty")
    # Split over-long text
    # Split on sentence/clause boundaries when possible to keep semantic units.
    if len(text) <= _MAX_EMBED_CHARS:
        segments = [text]
    else:
        segments: list[str] = []
        buf = ""
        for clause in text.replace("\n", " ").split(". "):
            clause = clause.strip()
            if not clause:
                continue
            if len(buf) + len(clause) + 2 <= _MAX_EMBED_CHARS:
                buf = f"{buf}. {clause}" if buf else clause
            else:
                if buf:
                    segments.append(buf)
                if len(clause) <= _MAX_EMBED_CHARS:
                    buf = clause
                else:
                    # Hard-wrap an oversized clause on word boundaries.
                    words = clause.split(" ")
                    buf = ""
                    for w in words:
                        if len(buf) + len(w) + 1 <= _MAX_EMBED_CHARS:
                            buf = f"{buf} {w}" if buf else w
                        else:
                            if buf:
                                segments.append(buf)
                            buf = w
                    if not buf:
                        buf = clause[:_MAX_EMBED_CHARS]
        if buf:
            segments.append(buf)

    # Word-boundary splitting may leave a single very long code token.
    segments = [seg[i:i + _MAX_EMBED_CHARS] for seg in segments
                for i in range(0, len(seg), _MAX_EMBED_CHARS)]
    last_err: Exception | None = None
    nseg = len(segments)
    t0 = time.perf_counter()
    for attempt in range(2):
        try:
            vecs = [_embed_segment(seg, model_url) for seg in segments]
            if len(vecs) == 1:
                _record_embed_stats(nseg, (time.perf_counter() - t0) * 1000.0, False)
                return vecs[0]
            pooled = _as_unit_vec(np.mean(np.stack(vecs), axis=0))
            if pooled is None:
                raise RuntimeError("pooled embedding has zero or non-finite norm")
            _record_embed_stats(nseg, (time.perf_counter() - t0) * 1000.0, False)
            return pooled
        except Exception as exc:
            last_err = exc
            if attempt == 0 and isinstance(exc, (_EmbeddingInputTooLong, OSError)):
                if isinstance(exc, _EmbeddingInputTooLong):
                    segments = [seg[i:i + 300] for seg in segments for i in range(0, len(seg), 300)]
                # Transport failures retry the same semantic units.
                continue
            _record_embed_stats(nseg, (time.perf_counter() - t0) * 1000.0, True)
            raise RuntimeError(f"embed_text failed after retry: {last_err}") from last_err
    raise RuntimeError(f"embed_text unreachable: {last_err}")  # pragma: no cover


# ---------------------------------------------------------------------------
# 2b. Near-duplicate helpers (FixA2507 Q-7)
# ---------------------------------------------------------------------------

NEAR_DUP_THRESHOLD = 0.93  # cosine similarity cutoff for semantic dedup-merge

# ---------------------------------------------------------------------------
# 2c. Suspected-contradiction helpers (FixA2507 Q-9)
# ---------------------------------------------------------------------------
#
# Q-9 closes the "two opposite facts stored as one" gap. Distillation is
# single-pass and the existing `verify_status` column records *review* state
# but never flags when a brand-new point lands in the same topic-band as an
# existing LIVE point WITHOUT being a near-duplicate. A brain that silently
# stores two opposite facts and returns whichever is retrieved first is worse
# than one that says "I have conflicting records".
#
# This module adds a DETERMINISTIC, topic-overlap band check:
#   - cosine in [SIM_LOW, SIM_HIGH) = SUSPECTED conflict (same topic, not
#     same wording). Both the new point and each suspect are marked with
#     verify_status='needs_adjudication' so the QSleep auditor can resolve.
#   - cosine >= NEAR_DUP_THRESHOLD  = near-duplicate -> Q-7 merge, NOT a flag
#   - cosine <  SIM_LOW             = unrelated, no action
#
# NOTE (deferred to QSleep): this is a SUSPECTED-CONFLICT flag by topic
# overlap only. TRUE semantic contradiction (one fact negating the other)
# requires an LLM judge and is QSleep's job. This module is intentionally a
# pure similarity filter, NOT a semantic judge.

SIM_LOW = 0.85   # below this = unrelated, no action
SIM_HIGH = 0.93  # >= this = Q-7 near-duplicate merge; we stop below this


def detect_potential_contradiction(
    new_vec: Any,
    candidate_vecs: Iterable[tuple[int, Any]],
    sim_low: float = SIM_LOW,
    sim_high: float = SIM_HIGH,
) -> list[int]:
    """Return point_ids whose cosine similarity with *new_vec* is in
    [sim_low, sim_high) -- the SUSPECTED-CONFLICT band.

    Same topic as the new point but NOT a near-duplicate, so Q-7 will not
    merge them. Caller is expected to mark both sides with
    verify_status='needs_adjudication' (see ``flag_for_adjudication``).

    Pure helper, NO database access, NO network. Mirrors the design of
    ``find_near_duplicate`` (numpy / list / bytes accepted, zero-norm skipped)
    so unit tests can drive it with synthetic embeddings.

    Band semantics (defaults tuned for BGE-M3 on Vietnamese+English mixed
    corpora, see Q-9 FIX_REPORT.md):

      * cos <  sim_low           : unrelated. No flag.
      * sim_low <= cos < sim_high: SUSPECTED conflict. Flag.
      * cos >= sim_high (0.93)   : near-duplicate, owned by Q-7 (merge path).

    Returns a list of point_ids (preserving caller-supplied order, deduped
    to be safe) for any candidate that lands in the band. Empty list when no
    suspect is found -- caller treats that as "no action".
    """
    _require_numpy()
    a = _as_unit_vec(new_vec)
    if a is None:
        print("[WARN] detect_potential_contradiction: new_vec has zero norm; skipping", file=sys.stderr)
        return []
    out: list[int] = []
    seen: set[int] = set()
    for point_id, cand in candidate_vecs:
        b = _as_unit_vec(cand)
        if b is None or b.shape != a.shape:
            continue
        score = float(np.dot(a, b))
        if sim_low <= score < sim_high:
            pid = int(point_id)
            if pid not in seen:
                seen.add(pid)
                out.append(pid)
    return out


def flag_for_adjudication(
    conn: sqlite3.Connection,
    point_ids: Iterable[int],
    *,
    actor: str = "q9_contradiction_flag",
) -> dict[str, int | list[int]]:
    """Set ``verify_status='needs_adjudication'`` on each LIVE point in
    *point_ids*. Reuses the existing ``distilled_points.verify_status`` column
    the schema owner controls (see clm_lib/schema.py:14, default 'pending',
    already in active use by Q-7 + the reviewed dedup-merge path).

    Non-fatal:
      * Tombstoned (deleted_at IS NOT NULL) points are skipped.
      * Missing point_ids are skipped.
      * If *point_ids* is empty, this is a no-op returning
        ``{"flagged": 0, "skipped": 0, "ids": []}``.

    Returns ``{"flagged": N, "skipped": M, "ids": [...live ids actually
    updated...]}``. Caller is responsible for the transaction / commit; this
    function only issues UPDATEs.
    """
    ids: list[int] = sorted({int(p) for p in point_ids if p is not None})
    if not ids:
        return {"flagged": 0, "skipped": 0, "ids": []}
    ph = ",".join("?" for _ in ids)
    live_rows = _exec_busy(
        conn,
        f"SELECT id FROM distilled_points "
        f"WHERE id IN ({ph}) AND COALESCE(deleted_at,'') = ''",
        ids,
    ).fetchall()
    live_ids = [int(r[0]) for r in live_rows]
    if not live_ids:
        return {"flagged": 0, "skipped": len(ids), "ids": []}
    ph2 = ",".join("?" for _ in live_ids)
    now = utc_now()
    _exec_busy(
        conn,
        f"UPDATE distilled_points "
        f"SET verify_status='needs_adjudication' "
        f"WHERE id IN ({ph2}) AND COALESCE(deleted_at,'') = ''",
        (*live_ids,),
    )
    skipped = len(ids) - len(live_ids)
    return {"flagged": len(live_ids), "skipped": skipped, "ids": live_ids, "actor": actor, "marked_at": now}


def find_near_duplicate(
    new_vec: Any,
    candidate_vecs: Iterable[tuple[int, Any]],
    threshold: float = NEAR_DUP_THRESHOLD,
) -> int | None:
    """Return the point_id of the first candidate whose cosine similarity with
    *new_vec* is >= *threshold*, else None.

    Pure helper, NO database access, NO network. Designed for testability:
    callers (production index() loop, unit tests) inject synthetic numpy /
    list-of-floats vectors. Cosine is computed on L2-normalized vectors via
    the standard formula: cos(a, b) = dot(a, b) / (||a|| * ||b||). For
    pre-normalized unit vectors the denominator collapses to 1 and the call
    degenerates to a plain dot product (the production BGE-M3 server returns
    L2-normalized 1024-d unit vectors, so this is the common case).

    *candidate_vecs* is an iterable of (point_id, vec) tuples; the first match
    wins (order is caller-defined). Empty norm on either side is treated as a
    no-match and logged to stderr, never raised — Q-7 must NEVER fail the
    caller because of malformed embedding input.
    """
    _require_numpy()
    a = _as_unit_vec(new_vec)
    if a is None:
        print("[WARN] find_near_duplicate: new_vec has zero norm; skipping", file=sys.stderr)
        return None
    for point_id, cand in candidate_vecs:
        b = _as_unit_vec(cand)
        if b is None or b.shape != a.shape:
            continue
        score = float(np.dot(a, b))
        if score >= threshold:
            return int(point_id)
    return None

def _as_unit_vec(v: Any) -> np.ndarray | None:
    """Return a finite, nonzero 1-D float32 unit vector, or None for bad data."""
    _require_numpy()
    if v is None:
        return None
    try:
        if isinstance(v, (bytes, bytearray, memoryview)):
            arr = np.frombuffer(bytes(v), dtype=np.float32)
        else:
            arr = np.asarray(v, dtype=np.float32)
    except (TypeError, ValueError, OverflowError):
        return None
    if arr.ndim != 1 or arr.size == 0 or not np.isfinite(arr).all():
        return None
    # Accumulate norm in float64 so large finite float32 values cannot overflow.
    norm = float(np.linalg.norm(arr.astype(np.float64)))
    if not math.isfinite(norm) or norm <= 0:
        return None
    return (arr / norm).astype(np.float32)

def merge_into_existing(
    conn: sqlite3.Connection,
    point_id: int,
    *,
    actor: str = "q7_near_dup_merge",
) -> dict[str, int | str]:
    """Increment observation_count + stamp last_seen on a live distilled_point.

    Reuses the same observation_count column the reviewed dedup-merge path
    already writes to (see clm_lib/routes_write.py:1048); no new schema.
    Returns the resulting observation_count. No-op if the point is tombstoned
    or missing — the call site then falls back to a normal insert.

    Atomicity: the UPDATE itself is a single statement (SQLite auto-commits
    within an explicit transaction when the caller is in one, which index()
    is — see clm_librarian_distill.distill() which wraps the batch in a
    single conn.commit() at the end of the run).
    """
    now = utc_now()
    row = _exec_busy(
        conn,
        "SELECT observation_count, deleted_at FROM distilled_points WHERE id=?",
        (int(point_id),),
    ).fetchone()
    if not row:
        return {"point_id": int(point_id), "merged": False, "reason": "missing"}
    if row["deleted_at"]:
        return {"point_id": int(point_id), "merged": False, "reason": "tombstoned"}
    updated = _exec_busy(
        conn,
        "UPDATE distilled_points "
        "SET observation_count = COALESCE(observation_count, 1) + 1, last_seen = ? "
        "WHERE id = ? AND COALESCE(deleted_at, '') = ''",
        (now, int(point_id)),
    )
    if updated.rowcount != 1:
        return {"point_id": int(point_id), "merged": False, "reason": "changed"}
    new_oc = int(
        _exec_busy(
            conn,
            "SELECT observation_count FROM distilled_points WHERE id=?",
            (int(point_id),),
        ).fetchone()[0]
    )
    return {"point_id": int(point_id), "merged": True, "observation_count": new_oc, "actor": actor}


def select_live_point_vectors(
    conn: sqlite3.Connection,
    point_ids: Iterable[int] | None = None,
    model_version: str = MODEL_VERSION,
) -> list[sqlite3.Row]:
    """Return trusted maintenance vectors used for duplicate/contradiction work.

    Retrieval coverage can include a broader non-rejected corpus, but only
    ``vector_eligible`` points may influence canonical merge/adjudication.
    Honors the same live-chain guard as select_live_semantic_rows.
    """
    ids: list[int] = [int(p) for p in (point_ids or []) if p is not None]
    if point_ids is not None and not ids:
        return []
    where_extra = ""
    params: list[Any] = [model_version]
    point_columns = {
        str(row[1]) for row in _exec_busy(conn, "PRAGMA table_info(distilled_points)")
    }
    maintenance_filter = (
        "AND COALESCE(dp.vector_eligible, 0) = 1"
        if "vector_eligible" in point_columns else ""
    )
    maintenance_filter += servable_point_sql(point_columns)
    if ids:
        ph = ",".join("?" for _ in ids)
        where_extra = f" AND dp.id IN ({ph})"
        params.extend(ids)
    return _exec_busy(
        conn,
        f"""
        SELECT vcs.point_id AS point_id, vcs.embedding AS embedding
        FROM vector_chunks_semantic vcs
        JOIN rag_chunks rc ON rc.id = vcs.chunk_id
        JOIN distilled_points dp ON dp.id = vcs.point_id
        JOIN raw_turns rt ON rt.id = rc.raw_turn_id
        WHERE vcs.model_version = ?
          AND vcs.deleted_at IS NULL
          AND rc.deleted_at IS NULL
          AND dp.deleted_at IS NULL
          AND rt.deleted_at IS NULL
          {maintenance_filter}
          {where_extra}
        """,
        params,
    ).fetchall()


# ---------------------------------------------------------------------------
# 3. Select pending chunks
# ---------------------------------------------------------------------------

def select_pending(conn: sqlite3.Connection, model_version: str = MODEL_VERSION) -> list[sqlite3.Row]:
    point_columns = {
        str(row[1]) for row in _exec_busy(conn, "PRAGMA table_info(distilled_points)")
    }
    eligible_expr = (
        "COALESCE(dp.vector_eligible, 0)"
        if "vector_eligible" in point_columns else "1"
    )
    trust_filter = servable_point_sql(point_columns)
    sql = f"""
        SELECT r.id AS chunk_id, r.point_id, r.chunk_text,
               {eligible_expr} AS vector_eligible
        FROM rag_chunks r
        JOIN distilled_points dp ON dp.id = r.point_id
        JOIN raw_turns rt ON rt.id = r.raw_turn_id
        LEFT JOIN vector_chunks_semantic v
            ON v.chunk_id = r.id AND v.model_version = ? AND v.deleted_at IS NULL
        WHERE r.deleted_at IS NULL
          AND dp.deleted_at IS NULL
          AND rt.deleted_at IS NULL
          {trust_filter}
          AND LENGTH(TRIM(COALESCE(r.chunk_text, ''))) > 0
          AND v.id IS NULL
          -- 2026-08-13: a near-duplicate chunk gets embedded then TOMBSTONED
          -- (deleted_reason 'near_duplicate_of:*') and merged into the kept point.
          -- That vector is not live (deleted_at set), so the v.id IS NULL guard
          -- above re-selected it every pass -> it was re-embedded + re-tombstoned
          -- forever and `remaining` never drained (the 191 poison items). Exclude
          -- chunks already resolved as near-duplicate merges.
          AND NOT EXISTS (
              SELECT 1 FROM vector_chunks_semantic v2
              WHERE v2.chunk_id = r.id AND v2.model_version = ?
                AND v2.deleted_reason LIKE 'near_duplicate%'
          )
        ORDER BY r.id ASC
    """
    return _exec_busy(conn, sql, (model_version, model_version)).fetchall()


# ---------------------------------------------------------------------------
# 4. Index
# ---------------------------------------------------------------------------


def _refresh_embed_heartbeat_from_env():
    try:
        raw = str(os.environ.get("CLM_EMBED_HEARTBEAT_FLAG") or "")
    except AttributeError:
        return False
    return _refresh_embed_heartbeat(Path(raw)) if raw else False


def _finish_embed_writer_claim(conn: sqlite3.Connection, *, savepoint_open: bool = False) -> None:
    """Release the owned transaction/slot on every exit, including cancellation.

    Failed rollback stays loud; a reader can only proceed after the actual
    SQLite transaction and OS admission have both been released.
    """
    if savepoint_open:
        try:
            _exec_busy(conn, "ROLLBACK TO SAVEPOINT semantic_index_row")
            _exec_busy(conn, "RELEASE SAVEPOINT semantic_index_row")
        except Exception:
            # If savepoint cleanup fails, settle the whole transaction below.
            # Never acknowledge idle until SQLite and admission are both clear.
            pass
    if conn.in_transaction or getattr(conn, "admission_owned", False):
        delay = 0.25
        for attempt in range(4):
            try:
                conn.rollback()
                break
            except Exception as exc:
                if not _is_sqlite_busy(exc) or attempt == 3:
                    raise
                # Never park while holding the very claim a reader is waiting on.
                time.sleep(delay)
                delay = min(2.0, delay * 2)
    if conn.in_transaction or getattr(conn, "admission_owned", False):
        raise RuntimeError("EMBED_WRITER_RELEASE_INCOMPLETE")


def index(
    conn: sqlite3.Connection,
    apply: bool = False,
    limit: int = 2000,
    model_url: str = DEFAULT_MODEL_URL,
    model_version: str = MODEL_VERSION,
    max_seconds: float = 0.0,
) -> dict[str, object]:
    from clm_lib.writer_admission import WriterBusy

    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
        raise ValueError("limit must be a nonnegative integer")
    if isinstance(max_seconds, bool) or not math.isfinite(max_seconds) or max_seconds < 0:
        raise ValueError("max_seconds must be finite and nonnegative")
    if apply:
        ensure_table(conn)
    all_pending = select_pending(conn, model_version)
    pending_total = len(all_pending)
    pending = all_pending[:limit] if limit else all_pending

    stats: dict[str, object] = {
        "pending": len(pending),
        "pending_total": pending_total,
        "selected": len(pending),
        "attempted": 0,
        "encoded": 0,
        "inserted": 0,
        "retrieval_only_indexed": 0,
        "merged": 0,
        "errors": 0,
        "hold_deferred": 0,
        "contradictions_flagged": 0,
        "commit_failures": 0,
        "dry_run": not apply,
    }

    # Load LIVE candidates once, then extend it after every successful insert.
    live_point_rows = select_live_point_vectors(conn, model_version=model_version)
    candidate_vecs: list[tuple[int, bytes]] = [
        (int(r["point_id"]), bytes(r["embedding"])) for r in live_point_rows
    ]

    # Fix-N 2026-08-21: ngan sach thoi gian. Ket thuc CHU DONG thi cong da lam duoc
    # commit va JSON duoc in ra; bi subprocess timeout kill thi khong. Ca hai deu
    # "chay chua xong", nhung chi mot cai bao duoc cho operator biet no den dau.
    _deadline = (time.monotonic() + max_seconds) if max_seconds and max_seconds > 0 else None
    for row in pending:
        # Refresh once per embed iteration, including HTTP/park/error iterations.
        _refresh_embed_heartbeat_from_env()
        if _deadline is not None and time.monotonic() >= _deadline:
            stats["stopped_on_budget"] = True
            break
        if _park_if_interactive_hold(conn, stats, apply):
            try:
                from clm_lib.interactive_hold import active
                if active():
                    continue
            except Exception:
                pass
        stats["attempted"] = int(stats["attempted"]) + 1
        writer_claimed = False
        savepoint_open = False
        row_busy = False
        try:
            vec = embed_text(row["chunk_text"], model_url)
            blob = vec.tobytes()
            if len(blob) != DIM * 4:
                raise RuntimeError(f"blob size mismatch: {len(blob)}")
            stats["encoded"] = int(stats["encoded"]) + 1
            if apply:
                # Corpus-wide CPU work must not hold the writer slot/transaction.
                # The source and every target used for a mutation are rechecked
                # below after SAVEPOINT acquires admission.
                maintenance_eligible = bool(int(row["vector_eligible"] or 0))
                dup_pid = None
                suspect_ids = []
                scored_candidates = set()
                decision_ids = []
                if maintenance_eligible:
                    others = [(pid, data) for pid, data in candidate_vecs if pid != int(row["point_id"])]
                    dup_pid = find_near_duplicate(vec, others)
                    if dup_pid is None:
                        suspect_ids = [int(s) for s in detect_potential_contradiction(vec, others)
                                       if int(s) != int(row["point_id"])]
                    chosen = {dup_pid} if dup_pid is not None else set(suspect_ids)
                    decision_ids = sorted(chosen)
                    scored_candidates = {(pid, data) for pid, data in others if pid in chosen}
                if _park_if_interactive_hold(conn, stats, apply):
                    try:
                        from clm_lib.interactive_hold import active
                        if active():
                            continue
                    except Exception:
                        pass  # Preserve the existing fail-open park policy.
                if _deadline is not None and time.monotonic() >= _deadline:
                    stats["stopped_on_budget"] = True
                    break
                try:
                    from clm_lib.interactive_hold import active
                    if active():
                        stats["hold_deferred"] = int(stats["hold_deferred"]) + 1
                        continue
                    writer_claimed = True
                except Exception as exc:
                    stats["errors"] = int(stats["errors"]) + 1
                    stats["error_name"] = "WRITER_GATE_UNAVAILABLE"
                    stats["error"] = f"WRITER_GATE_UNAVAILABLE: {type(exc).__name__}: {exc}"
                    print(f"[WARN] {stats['error']}", file=sys.stderr)
                    break
                savepoint_delay = 0.25
                for _sp_i in range(4):
                    try:
                        conn.execute("SAVEPOINT semantic_index_row")
                        savepoint_open = True
                        break
                    except Exception as exc:
                        if isinstance(exc, WriterBusy) or not _is_sqlite_busy(exc) or _sp_i == 3:
                            raise
                        time.sleep(savepoint_delay)
                        savepoint_delay = min(2.0, savepoint_delay * 2)
                # HTTP runs outside the write transaction. Recheck the selected
                # source and live chain after it, before any maintenance effect.
                fresh = _exec_busy(
                    conn,
                    """SELECT rc.point_id, rc.chunk_text, dp.vector_eligible,
                              dp.verify_status, dp.qwen_verify_status
                       FROM rag_chunks rc JOIN distilled_points dp ON dp.id=rc.point_id
                       JOIN raw_turns rt ON rt.id=rc.raw_turn_id
                       WHERE rc.id=? AND rc.deleted_at IS NULL
                         AND dp.deleted_at IS NULL AND rt.deleted_at IS NULL""",
                    (row["chunk_id"],),
                ).fetchone()
                resolved = _exec_busy(
                    conn,
                    """SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=? AND model_version=?
                       AND (deleted_at IS NULL OR deleted_reason LIKE 'near_duplicate%')""",
                    (row["chunk_id"], model_version),
                ).fetchone()
                if (fresh is None or resolved or fresh["point_id"] != row["point_id"]
                        or fresh["chunk_text"] != row["chunk_text"]
                        or bool(int(fresh["vector_eligible"] or 0)) != maintenance_eligible
                        or fresh["verify_status"] in NON_SERVABLE_POINT_STATUSES
                        or fresh["qwen_verify_status"] in NON_SERVABLE_POINT_STATUSES):
                    _exec_busy(conn, "RELEASE SAVEPOINT semantic_index_row")
                    savepoint_open = False
                    stats["stale_skipped"] = int(stats.get("stale_skipped", 0)) + 1
                    continue
                # Revalidate only decision targets under admission. Scoring used
                # an immutable cache; changed/tombstoned vectors cannot authorize
                # a merge or adjudication after the unlocked compute window.
                current_candidates = set()
                for offset in range(0, len(decision_ids), 400):
                    current_candidates.update(
                        (int(r["point_id"]), bytes(r["embedding"]))
                        for r in select_live_point_vectors(
                            conn, decision_ids[offset:offset + 400], model_version))
                if current_candidates != scored_candidates:
                    _exec_busy(conn, "RELEASE SAVEPOINT semantic_index_row")
                    savepoint_open = False
                    stats["stale_skipped"] = int(stats.get("stale_skipped", 0)) + 1
                    continue
                row_delta = {"inserted": 0, "retrieval_only_indexed": 0, "contradictions_flagged": 0}
                if maintenance_eligible:
                    if dup_pid is not None:
                        disposed_at = utc_now()
                        cur = _exec_busy(
                            conn,
                            """
                            INSERT INTO vector_chunks_semantic
                                (chunk_id, point_id, embedding, dim, model_version, created_at,
                                 deleted_at, deleted_by, deleted_reason)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(chunk_id, model_version) DO UPDATE SET
                                point_id=excluded.point_id, embedding=excluded.embedding,
                                dim=excluded.dim, created_at=excluded.created_at,
                                deleted_at=excluded.deleted_at, deleted_by=excluded.deleted_by,
                                deleted_reason=excluded.deleted_reason
                            WHERE vector_chunks_semantic.deleted_at IS NOT NULL
                              AND COALESCE(vector_chunks_semantic.deleted_reason, '') NOT LIKE 'near_duplicate%'
                            """,
                            (row["chunk_id"], row["point_id"], blob, DIM, model_version,
                             disposed_at, disposed_at, "q7_near_dup_merge",
                             "near_duplicate_of:%s" % int(dup_pid)),
                        )
                        merged_now = int(cur.rowcount > 0)
                        if merged_now and not merge_into_existing(conn, int(dup_pid), actor="q7_near_dup_merge").get("merged"):
                            raise RuntimeError("near-duplicate survivor changed")
                        _exec_busy(conn, "RELEASE SAVEPOINT semantic_index_row")
                        savepoint_open = False
                        stats["merged"] = int(stats["merged"]) + merged_now
                        invalidate_live_rows_cache()
                        continue

                    # Suspect scores were prepared without holding writer admission.
                    if suspect_ids:
                        all_ids = sorted(set(suspect_ids + [int(row["point_id"])]))
                        flagged = flag_for_adjudication(conn, all_ids, actor="q9_contradiction_flag")
                        row_delta["contradictions_flagged"] = int(flagged["flagged"])
                cur = _exec_busy(
                    conn,
                    """
                    INSERT INTO vector_chunks_semantic
                        (chunk_id, point_id, embedding, dim, model_version, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(chunk_id, model_version) DO UPDATE SET
                        embedding = excluded.embedding,
                        dim = excluded.dim,
                        point_id = excluded.point_id,
                        created_at = excluded.created_at,
                        deleted_at = NULL,
                        deleted_by = NULL,
                        deleted_reason = NULL
                    """,
                    (row["chunk_id"], row["point_id"], blob, DIM, model_version, utc_now()),
                )
                inserted_now = int(cur.rowcount > 0)
                row_delta["inserted"] = inserted_now
                if inserted_now and not maintenance_eligible:
                    row_delta["retrieval_only_indexed"] = 1
                _exec_busy(conn, "RELEASE SAVEPOINT semantic_index_row")
                savepoint_open = False
                for key, value in row_delta.items():
                    stats[key] = int(stats[key]) + value
                if inserted_now and maintenance_eligible:
                    candidate_vecs.append((int(row["point_id"]), blob))
                invalidate_live_rows_cache()
        except Exception as exc:
            row_busy = isinstance(exc, WriterBusy) or _is_sqlite_busy(exc)
            if row_busy:
                stats.update(deferred=int(stats["errors"]) == 0, retryable=True,
                             error_name="WRITER_BUSY", reason=str(exc))
                break  # Finally rolls back this row; prior row commits remain resumable.
            stats["errors"] = int(stats["errors"]) + 1
            print(f"[WARN] chunk_id={row['chunk_id']} error: {exc}", file=sys.stderr)
            continue
        finally:
            if writer_claimed:
                _finish_embed_writer_claim(conn, savepoint_open=savepoint_open)
            if row_busy:
                # Cleanup precedes waiting: readers need our transaction/slot
                # released before this writer waits for those readers to exit.
                _yield_if_interactive_hold()
                time.sleep(0.35)

        # Releasing the outer row savepoint commits that row immediately.
        # Keep periodic/final commit checks for caller compatibility; do not
        # introduce an outer transaction that holds a write lock across HTTP.
        if apply and int(stats['attempted']) % _embed_commit_every() == 0:
            _commit_index_batch(conn, stats)

    if apply:
        _commit_index_batch(conn, stats)
        remaining = len(select_pending(conn, model_version))
    else:
        remaining = pending_total
    stats["remaining"] = remaining
    commit_fail = int(stats.get("commit_failures") or 0)
    stats["drained"] = (remaining == 0 and int(stats["errors"]) == 0
                        and commit_fail == 0 and not stats.get("deferred"))
    stats["incomplete"] = not bool(stats["drained"])
    stats["ok"] = int(stats["errors"]) == 0 and commit_fail == 0 and not stats.get("deferred")
    return stats


# ---------------------------------------------------------------------------
# 5. Semantic search
# ---------------------------------------------------------------------------

# Q-PERF (2026-08-25): in-process TTL cache for the live semantic-row scan.
# select_live_semantic_rows pulls ~110MB of embeddings from librarian.db on
# EVERY pre_search/ask; on a busy HDD each scan takes tens of seconds and
# concurrent requests pile up. Rows only change on ingest/delete, so a short
# TTL collapses request bursts into at most one scan per window.
_LIVE_ROWS_CACHE: dict = {"key": None, "ts": 0.0, "rows": (), "snapshot": None}
_LIVE_ROWS_LOCK = threading.Lock()
_LIVE_ROWS_EPOCH = 0
# Per-call snapshot handoff; captured locally before any callback/network work.
_LIVE_ROWS_TLS = threading.local()

# Vectorized scoring matrix keyed by immutable rows snapshot identity.
# per-row Python loop (_as_unit_vec + np.dot over every live row) costs ~13s
# per query at 501k rows x 1024d on this machine; one pre-normalized
# (N, DIM) float32 matrix turns scoring into a single BLAS matvec (~0.1-0.5s).
# Bounded by CLM_SEM_MATRIX_MAX_ROWS (default 800_000; above that the row loop
# stands in). RAM at the bound: ~3.2 GB float32.
_SEM_MATRIX_CACHE: dict = {"key": None, "ids": None, "pids": None, "mat": None}
_SEM_MATRIX_LOCK = threading.Lock()


def _sem_matrix_max_rows() -> int:
    try:
        return max(0, int(os.environ.get("CLM_SEM_MATRIX_MAX_ROWS", "800000")))
    except (TypeError, ValueError):
        return 800000


def _build_sem_matrix(rows):
    """Bulk-build a unit-normalized (N, DIM) float32 matrix from raw blobs.

    Malformed rows (wrong blob size, non-finite or zero norm) are skipped,
    matching _as_unit_vec semantics. Returns (ids, pids, mat, skipped).
    """
    _require_numpy()
    expect = DIM * 4
    ids = []
    pids = []
    blobs = []
    skipped = 0
    for row in rows:
        try:
            b = bytes(row["embedding"])
        except (TypeError, ValueError):
            skipped += 1
            continue
        if len(b) != expect:
            skipped += 1
            continue
        ids.append(row["chunk_id"])
        pids.append(row["point_id"])
        blobs.append(b)
    if not blobs:
        return None, None, None, skipped
    # Allocate the final matrix once. Whole-corpus join/copy/float64 norm
    # temporaries used several extra GB and evicted the read cache under load.
    mat = np.empty((len(blobs), DIM), dtype=np.float32)
    kept = 0
    for offset in range(0, len(blobs), 1024):
        batch = np.frombuffer(b"".join(blobs[offset:offset + 1024]),
                              dtype=np.float32).reshape(-1, DIM)
        norms = np.linalg.norm(batch.astype(np.float64), axis=1)
        good = np.isfinite(batch).all(axis=1) & np.isfinite(norms) & (norms > 0)
        for relative in np.flatnonzero(good):
            source = offset + int(relative)
            ids[kept] = ids[source]
            pids[kept] = pids[source]
            kept += 1
        count = int(good.sum())
        start = kept - count
        mat[start:kept] = batch[good] / norms[good, None].astype(np.float32)
        skipped += len(batch) - count
    if kept == 0:
        return None, None, None, skipped
    del ids[kept:]
    del pids[kept:]
    mat = mat[:kept]
    mat.setflags(write=False)
    return tuple(ids), tuple(pids), mat, skipped


def invalidate_live_rows_cache() -> None:
    """Bump generation so a tombstoned chain cannot be served from TTL cache."""
    global _LIVE_ROWS_EPOCH
    with _LIVE_ROWS_LOCK:
        _LIVE_ROWS_EPOCH += 1
        _LIVE_ROWS_CACHE["key"] = None
        _LIVE_ROWS_CACHE["ts"] = 0.0
        _LIVE_ROWS_CACHE["rows"] = ()
        _LIVE_ROWS_CACHE["snapshot"] = None
    # Free the matrix with its rows. In-flight readers retain local references.
    with _SEM_MATRIX_LOCK:
        _SEM_MATRIX_CACHE["key"] = None
        _SEM_MATRIX_CACHE["ids"] = None
        _SEM_MATRIX_CACHE["pids"] = None
        _SEM_MATRIX_CACHE["mat"] = None
    # Do not import optional ANN on the default-OFF path. Invalidation also
    # prevents a worker from publishing an index for an obsolete generation.
    ann_module = sys.modules.get("clm_lib.semantic_ann")
    ann_cache = getattr(ann_module, "CACHE", None)
    if ann_cache is not None:
        try:
            ann_cache.invalidate()
        except Exception as exc:
            # Optional acceleration cannot make a writer/cache invalidation fail.
            # Snapshot identity still prevents reuse of the retired generation.
            import logging
            logging.getLogger(__name__).warning(
                "ANN invalidation unavailable: %s", type(exc).__name__)


def _live_rows_ttl_sec() -> int:
    try:
        return max(0, int(os.environ.get("CLM_SEMANTIC_ROWS_TTL", "120")))
    except (TypeError, ValueError):
        return 120


def _live_rows_db_identity(conn: sqlite3.Connection) -> str:
    """Stable per-file identity so two DBs cannot share one in-process cache."""
    try:
        row = _exec_busy(conn, "PRAGMA database_list").fetchone()
    except sqlite3.Error:
        return ":unknown:"
    if row is None:
        return ":unknown:"
    file_path = ""
    try:
        file_path = str(row["file"] or "")
    except (IndexError, KeyError, TypeError):
        try:
            file_path = str(row[2] or "")
        except (IndexError, TypeError):
            file_path = ""
    if file_path:
        try:
            return str(Path(file_path).resolve())
        except OSError:
            return file_path
    return ":memory:%d" % id(conn)


def _live_rows_data_version(conn: sqlite3.Connection) -> tuple[int, int]:
    """SQLite change counters — bump on any write, including another process."""
    try:
        data_version = int(_exec_busy(conn, "PRAGMA data_version").fetchone()[0])
    except (sqlite3.Error, TypeError, ValueError, IndexError):
        data_version = -1
    try:
        schema_cookie = int(_exec_busy(conn, "PRAGMA schema_version").fetchone()[0])
    except (sqlite3.Error, TypeError, ValueError, IndexError):
        schema_cookie = -1
    return data_version, schema_cookie



# One observer per module, not one per request. It holds no read transaction.
_LIVE_ROWS_OBSERVER_LOCK = threading.Lock()
_LIVE_ROWS_OBSERVER = {"identity": None, "conn": None, "generation": 0}


def _close_live_rows_observer():
    with _LIVE_ROWS_OBSERVER_LOCK:
        observer = _LIVE_ROWS_OBSERVER.get("conn")
        if observer is not None:
            observer.close()
        _LIVE_ROWS_OBSERVER.update(identity=None, conn=None)


def _live_rows_revision(db_id):
    """data_version is comparable only on the SAME observer connection."""
    if db_id.startswith(":"):
        return None  # Private/unknown databases cannot share request caches.
    with _LIVE_ROWS_OBSERVER_LOCK:
        try:
            stat = os.stat(db_id)
            identity = (db_id, stat.st_dev, stat.st_ino,
                        getattr(stat, "st_birthtime_ns", None))
            if _LIVE_ROWS_OBSERVER["identity"] != identity:
                old = _LIVE_ROWS_OBSERVER["conn"]
                if old is not None:
                    old.close()
                _LIVE_ROWS_OBSERVER.update(identity=None, conn=None)
                observer = sqlite3.connect(Path(db_id).as_uri() + "?mode=ro",
                                           uri=True, timeout=0.05, check_same_thread=False)
                _LIVE_ROWS_OBSERVER.update(identity=identity, conn=observer,
                    generation=_LIVE_ROWS_OBSERVER["generation"] + 1)
            observer = _LIVE_ROWS_OBSERVER["conn"]
            data, schema = _live_rows_data_version(observer)
            if data < 0 or schema < 0:
                return None
            return (_LIVE_ROWS_OBSERVER["generation"], data, schema)
        except (OSError, sqlite3.Error, ValueError):
            return None


def _semantic_rows_digest(rows):
    import hashlib
    digest = hashlib.sha256()
    for row in rows:
        metadata = repr((row["chunk_id"], row["point_id"])).encode()
        try:
            blob = bytes(row["embedding"])
        except (ValueError, TypeError):
            blob = repr(row["embedding"]).encode()
        digest.update(len(metadata).to_bytes(8, "little"))
        digest.update(metadata)
        digest.update(len(blob).to_bytes(8, "little"))
        digest.update(blob)
    return digest.digest()


import atexit as _cache_atexit
_cache_atexit.register(_close_live_rows_observer)

def _guard_cold_semantic_read(conn, model_version: str, deadline: float) -> None:
    """Budget a cold BLOB scan before it starts; warm, revision-checked rows bypass this.

    A bounded count rejects an oversized cold read without counting the entire
    corpus or fetching BLOBs. 32 MiB/s is a configurable admission estimate,
    not a latency guarantee; the owning hard wall remains.
    The HDD probe took >75s before fetchall completed; BLAS was never reached.
    Offline callers without a deadline retain the unrestricted exact search.
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("semantic_cold_budget: deadline_exhausted")
    try:
        read_mibs = float(os.environ.get("CLM_SEM_COLD_READ_MIB_PER_SEC", "32"))
        if not 0 < read_mibs <= 1024:
            raise ValueError("invalid cold-read estimate")
    except ValueError:
        read_mibs = 32.
    # An exact corpus count is wasted work once a cold read cannot fit.
    # Stop at the first count proving rejection; do not fetch embedding BLOBs.
    row_limit = max(1, int(max(0., remaining - 6.) * read_mibs * 1024 * 1024
                           / (DIM * 4)) + 1)
    count = int(_exec_busy(conn, "SELECT COUNT(*) FROM (SELECT 1 FROM vector_chunks_semantic "
                          "WHERE model_version = ? AND deleted_at IS NULL LIMIT ?)",
                          (model_version, row_limit)).fetchone()[0])
    # Reserve the existing 6s minimum for model I/O, normalization and scoring.
    estimate = count * DIM * 4 / (read_mibs * 1024 * 1024) + 6.
    remaining = deadline - time.monotonic()
    if count and estimate > remaining:
        raise TimeoutError(f"semantic_cold_budget: rows_at_least={count}, estimated_s={estimate:.3f}, "
                           f"remaining_s={max(0., remaining):.3f}")


def select_live_semantic_rows(
    conn: sqlite3.Connection,
    model_version: str = MODEL_VERSION,
    force_refresh: bool = False,
    *,
    cold_deadline: float | None = None,
) -> list[sqlite3.Row]:
    """Return semantic-vector rows whose entire live chain is intact.

    Q-3 (FixA2507): defense-in-depth — a cascade miss in soft_delete_subtree must
    never let a tombstoned chunk/point/turn surface in retrieval. This is the
    single source of truth for liveness on the vector read path.

    A persistent read-only observer supplies comparable commit generations
    across request connections. Transactional reads remain private. Refetched
    rows reuse their matrix only when their content digest and epoch agree.
    A search scores the rows selected at its read boundary; commits concurrent
    with scoring become visible on the next read, not midway through scoring.
    """
    if force_refresh:
        invalidate_live_rows_cache()
    # Transactions retain SQLite snapshot semantics and never publish TTL rows.
    ttl = 0 if conn.in_transaction else _live_rows_ttl_sec()
    own_changes = conn.total_changes
    now = time.monotonic()
    db_id = _live_rows_db_identity(conn)
    data_ver, schema_ver = _live_rows_data_version(conn)
    epoch = _LIVE_ROWS_EPOCH
    revision = _live_rows_revision(db_id) if ttl > 0 else None
    cache_key = (model_version, db_id, revision, schema_ver, epoch)
    if data_ver < 0 or schema_ver < 0 or revision is None:
        ttl = 0  # Unknown provenance cannot authorize a cache hit or publication.
    _LIVE_ROWS_TLS.last_key = None
    if ttl > 0:
        with _LIVE_ROWS_LOCK:
            cached_key = _LIVE_ROWS_CACHE["key"]
            if cached_key == cache_key and (now - _LIVE_ROWS_CACHE["ts"]) < ttl:
                _LIVE_ROWS_TLS.last_key = _LIVE_ROWS_CACHE["snapshot"]
                return list(_LIVE_ROWS_CACHE["rows"])
    if cold_deadline is not None:
        _guard_cold_semantic_read(conn, model_version, cold_deadline)
    rows = _live_semantic_cursor(conn, model_version).fetchall()
    if ttl > 0:
        post_data, post_schema = _live_rows_data_version(conn)
        post_revision = _live_rows_revision(db_id)
        row_key = (model_version, db_id, epoch, _semantic_rows_digest(rows))
        with _LIVE_ROWS_LOCK:
            if (
                _LIVE_ROWS_EPOCH == epoch
                and post_revision == revision
                and post_data == data_ver
                and post_schema == schema_ver
                and conn.total_changes == own_changes
                and not conn.in_transaction
            ):
                snapshot = (_LIVE_ROWS_CACHE.get("snapshot")
                            if _LIVE_ROWS_CACHE.get("row_key") == row_key else object())
                _LIVE_ROWS_CACHE.update(
                    key=cache_key, ts=time.monotonic(), rows=tuple(rows),
                    snapshot=snapshot, row_key=row_key)
                _LIVE_ROWS_TLS.last_key = snapshot
    return rows


def _live_semantic_cursor(conn: sqlite3.Connection, model_version: str, *,
                          after_id: int | None = None, limit: int | None = None) -> sqlite3.Cursor:
    """One live-chain/F4 predicate; optional keyset pages bound snapshot reads."""
    servable_filter = servable_point_sql(
        str(row[1]) for row in _exec_busy(conn, "PRAGMA table_info(distilled_points)"))
    page = ""
    extra = ""
    params: tuple = (model_version,)
    if limit is not None:
        if not 1 <= limit <= 512:
            raise ValueError("invalid semantic page")
        extra = ", vcs.id AS snapshot_id"
        if after_id is not None:
            page = " AND vcs.id > ?"
            params += (after_id,)
        page += " ORDER BY vcs.id LIMIT ?"
        params += (limit,)
    elif after_id is not None:
        raise ValueError("semantic page cursor requires a limit")
    else:
        # Streaming tie-breaks follow SQL order, just like keyset snapshot pages.
        page = " ORDER BY vcs.id"
    return _exec_busy(conn, f"""
        SELECT vcs.chunk_id, vcs.point_id, vcs.embedding{extra}
        FROM vector_chunks_semantic vcs
        JOIN rag_chunks rc ON rc.id = vcs.chunk_id
        JOIN distilled_points dp ON dp.id = vcs.point_id
        JOIN raw_turns rt ON rt.id = rc.raw_turn_id
        WHERE vcs.model_version = ?
          AND vcs.deleted_at IS NULL
          AND rc.deleted_at IS NULL
          AND dp.deleted_at IS NULL
          AND rt.deleted_at IS NULL{servable_filter}{page}
        """, params)


def _semantic_timed_call(diagnostics, stage, fn, *args, **kwargs):
    """Measure actual work, including failure; never infer compute from total latency."""
    if diagnostics is None:
        return fn(*args, **kwargs)
    started = time.perf_counter()
    try:
        return fn(*args, **kwargs)
    finally:
        diagnostics[stage] = round(diagnostics.get(stage, 0.) +
                                   (time.perf_counter() - started) * 1000, 3)


class _SemanticResults(list):
    """List-compatible evidence with explicit incomplete-corpus provenance."""
    partial_reason: str | None = None


def _stream_semantic_search(conn, query, top_k, model_url, model_version, deadline, diagnostics=None):
    """Score bounded batches; the process hard wall still owns uncooperative I/O.

    Cold admission estimates full materialization, not whether a useful prefix
    can be searched. Streaming avoids a multi-GB allocation and returns the best
    scores observed so far with explicit partial provenance if time expires.
    No partial matrix/rows enter the complete-corpus cache or ANN.
    """
    import heapq

    result = _SemanticResults()
    if diagnostics is not None:
        diagnostics.update(path="stream", rows_read=0, rows_scored=0, complete=False)
    stop = deadline - 1.0  # Preserve route enrichment/postprocessing time.
    if time.monotonic() >= stop:
        result.partial_reason = "semantic_partial: deadline; rows_scored=0"
        return result
    qvec = _as_unit_vec(_semantic_timed_call(diagnostics, "embedding_ms", embed_text, query, model_url))
    if qvec is None or qvec.shape != (DIM,):
        raise RuntimeError("invalid query embedding")
    best = []
    scored = 0
    complete = False
    cursor = None
    try:
        if time.monotonic() < stop:
            cursor = _semantic_timed_call(diagnostics, "db_read_ms", _live_semantic_cursor, conn, model_version)
        while cursor is not None and time.monotonic() < stop:
            batch = _semantic_timed_call(diagnostics, "db_read_ms", cursor.fetchmany, 1024)
            if diagnostics is not None:
                diagnostics["rows_read"] += len(batch)
            if not batch:
                complete = True
                break
            ids, pids, matrix, _ = _semantic_timed_call(diagnostics, "matrix_ms", _build_sem_matrix, batch)
            if matrix is None or ids is None or pids is None:
                continue
            scores = _semantic_timed_call(diagnostics, "score_ms", np.matmul, matrix, qvec.astype(np.float32))
            np.clip(scores, -1.0, 1.0, out=scores)
            # At most top_k candidates per batch; stable ties follow the SQL stream.
            for i in np.argsort(-scores, kind="stable")[:top_k]:
                item = (float(scores[i]), -(scored + int(i)), int(ids[i]), int(pids[i]))
                if len(best) < top_k:
                    heapq.heappush(best, item)
                elif item > best[0]:
                    heapq.heapreplace(best, item)
            scored += len(ids)
    except sqlite3.OperationalError as exc:
        if getattr(exc, "sqlite_errorcode", None) != sqlite3.SQLITE_INTERRUPT:
            raise
        # The enclosing channel guard may interrupt a slow fetch. Keep earlier batches.
    finally:
        if cursor is not None:
            cursor.close()
    result.extend({"id": cid, "chunk_id": cid, "point_id": pid, "score": round(score, 4)}
                  for score, _, cid, pid in sorted(best, reverse=True))
    if diagnostics is not None:
        diagnostics.update(rows_scored=scored, complete=complete)
    if not complete:
        result.partial_reason = f"semantic_partial: deadline; rows_scored={scored}"
    return result


def semantic_search(
    conn: sqlite3.Connection,
    query: str,
    top_k: int = 5,
    model_url: str = DEFAULT_MODEL_URL,
    model_version: str = MODEL_VERSION,
    *,
    use_ann: bool = False,
    cold_deadline: float | None = None,
    diagnostics: dict | None = None,
) -> list[dict[str, object]]:
    _require_numpy()
    if diagnostics is not None:
        diagnostics.clear()
        diagnostics.update(path="materialized", rows_read=None, rows_scored=0, complete=False)
    if isinstance(top_k, bool) or not isinstance(top_k, int) or top_k < 0:
        raise ValueError("top_k must be a nonnegative integer")
    if top_k == 0:
        return []
    # API-owned snapshot survives per-request worker reaping and TTL=0.
    # Epoch proof rejects stale/F4-invalidated mappings before any score is used.
    from clm_lib.semantic_snapshot import score_offer
    snapshot_hits = score_offer(
        conn, model_version, query, top_k, lambda text: embed_text(text, model_url),
        _as_unit_vec, _semantic_timed_call, diagnostics)
    if snapshot_hits is not None:
        return snapshot_hits
    try:
        options = {"cold_deadline": cold_deadline} if cold_deadline is not None else {}
        rows = _semantic_timed_call(diagnostics, "selection_ms", select_live_semantic_rows,
                                    conn, model_version, **options)
    except TimeoutError as exc:
        if cold_deadline is None or not str(exc).startswith("semantic_cold_budget:"):
            raise
        # A full BLOB materialization may not fit; useful bounded scoring can.
        # Never warm the complete-corpus cache from this partial read.
        return _stream_semantic_search(conn, query, top_k, model_url, model_version, cold_deadline, diagnostics)
    # Capture before embed_text: a nested search can replace thread-local state.
    _mat_key = getattr(_LIVE_ROWS_TLS, "last_key", None)
    if diagnostics is not None:
        diagnostics["rows_returned"] = len(rows)
    if not rows:
        if diagnostics is not None:
            diagnostics["complete"] = True
        return []
    qvec = _as_unit_vec(_semantic_timed_call(diagnostics, "embedding_ms", embed_text, query, model_url))
    if qvec is None or qvec.shape != (DIM,):
        raise RuntimeError("invalid query embedding")
    # FIX277-A2: matrix fast path. Only when the rows came from (or were just
    # stored in) the shared TTL cache — a request-private fresh fetch under
    # contention has no stable key, and the row loop below remains the
    # fallback for oversized corpora (CLM_SEM_MATRIX_MAX_ROWS) or numpy-less
    # environments.
    if _mat_key is not None and np is not None and 0 < len(rows) <= _sem_matrix_max_rows():
        with _SEM_MATRIX_LOCK:
            if (
                _SEM_MATRIX_CACHE["key"] is _mat_key
                and _SEM_MATRIX_CACHE["mat"] is not None
            ):
                _ids = _SEM_MATRIX_CACHE["ids"]
                _pids = _SEM_MATRIX_CACHE["pids"]
                _mat = _SEM_MATRIX_CACHE["mat"]
            else:
                _ids, _pids, _mat, _mskip = _semantic_timed_call(diagnostics, "matrix_ms", _build_sem_matrix, rows)
                # Build belongs to this request's rows. Publish only if that
                # snapshot is still current; invalidation may occur during build.
                with _LIVE_ROWS_LOCK:
                    if _LIVE_ROWS_CACHE.get("snapshot") is _mat_key:
                        _SEM_MATRIX_CACHE.update(
                            key=_mat_key, ids=_ids, pids=_pids, mat=_mat)
                if _mskip:
                    print(f"[WARN] semantic matrix skipped {_mskip} malformed vectors", file=sys.stderr)
        if _mat is not None and _ids is not None and _mat.shape[0] == len(_ids):
            if use_ann:
                # Bind immutable request data before any optional backend work.
                # The builder receives no conn/rows closure and performs no DB IO.
                try:
                    from clm_lib.semantic_ann import CACHE, Snapshot
                    snapshot = Snapshot(_mat_key, _ids, _pids, _mat)

                    def still_current():
                        with _LIVE_ROWS_LOCK:
                            return _LIVE_ROWS_CACHE.get("snapshot") is _mat_key

                    ready = CACHE.acquire(snapshot, still_current)
                    if ready is not None:
                        try:
                            hits = _semantic_timed_call(diagnostics, "score_ms", ready._ann_search, qvec, top_k)
                            if diagnostics is not None:
                                diagnostics.update(path="ann", rows_scored=None, index_rows=len(_ids), complete=True)
                            return hits
                        except Exception:
                            CACHE.reject(snapshot)
                            raise
                except Exception as exc:
                    # Same qvec and matrix: never embed twice or return empty
                    # results solely because the optional accelerator failed.
                    import logging
                    logging.getLogger(__name__).warning(
                        "ANN search unavailable; exact fallback: %s",
                        type(exc).__name__)
            scores = _semantic_timed_call(diagnostics, "score_ms", np.matmul, _mat, qvec.astype(np.float32))
            if diagnostics is not None:
                diagnostics.update(rows_scored=len(_ids), complete=True)
            np.clip(scores, -1.0, 1.0, out=scores)
            n_take = min(len(_ids), max(int(top_k), 1))
            if len(_ids) > n_take:
                part = np.argpartition(-scores, n_take - 1)[:n_take]
            else:
                part = np.arange(len(_ids))
            order = part[np.argsort(-scores[part], kind="stable")]
            return [
                {"id": _ids[i], "chunk_id": _ids[i], "point_id": _pids[i],  # type: ignore[index]
                 "score": round(float(scores[i]), 4)}
                for i in order[:top_k]
            ]  # type: ignore[index]
    results: list[dict[str, object]] = []
    skipped = 0
    score_start = time.perf_counter()
    for row in rows:
        stored = _as_unit_vec(row["embedding"])
        if stored is None or stored.shape != qvec.shape:
            skipped += 1
            continue
        score = max(-1.0, min(1.0, float(np.dot(qvec, stored))))
        results.append({"id": row["chunk_id"], "chunk_id": row["chunk_id"],
                        "point_id": row["point_id"], "score": round(score, 4)})
    if skipped:
        print(f"[WARN] semantic_search skipped {skipped} malformed vectors", file=sys.stderr)
    if diagnostics is not None:
        diagnostics.update(path="row_loop", rows_scored=len(results), complete=True,
                           score_ms=round((time.perf_counter() - score_start) * 1000, 3))
    results.sort(key=lambda r: r["score"], reverse=True)
    return results[:top_k]



# ---------------------------------------------------------------------------
# 5b. RRF (Reciprocal Rank Fusion) helper
# ---------------------------------------------------------------------------

def _askfix_s07_enabled() -> bool:
    return str(os.environ.get("CLM_ASKFIX_S07", "0") or "").strip().lower() in (
        "1",
        "true",
        "on",
        "yes",
    )


def _s07_presence_cmp_value(raw: object) -> float:
    """S07: presence-aware comparison value for the :1615 tie-replacement.

    Present = raw score is a finite int/float (bool excluded) -> float(raw).
    Absent (missing key, None, non-numeric, NaN/inf) -> -inf, lower than any
    present value including negative present scores.
    """
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return float("-inf")
    if not math.isfinite(raw):
        return float("-inf")
    return float(raw)


def rrf_fuse(
    *hit_lists: list[dict[str, object]],
    k: int = 60,
    top_k: int = 5,
    weights: list[float] | tuple[float, ...] | None = None,
    labels: list[str] | tuple[str, ...] | None = None,
) -> list[dict[str, object]]:
    """Reciprocal Rank Fusion across multiple hit lists.

    Each hit must have an ``id`` (chunk_id) and ``score`` field.
    Returns fused list sorted by RRF score, capped at *top_k*.

    ``weights`` lets a high-precision raw-query branch outrank a noisier query
    expansion branch without discarding the latter's recall. ``labels`` are
    surfaced in ``channel_ranks`` and ``rrf_contributions`` so production
    traces can explain why a memory reached the final list.

    P0 surface (2026-07-14): RRF raw values (~1/(k+rank) â‰ˆ 0.016) used to
    overwrite lexical/vector scores and trip WEAK_HIT_SCORE_THRESHOLD (0.35)
    even for usable dialog. Keep RRF for *ordering* only; surface the best
    original list score as ``score`` so /query gate matches /pre_search scale.
    """
    if weights is None:
        weights = tuple(1.0 for _ in hit_lists)
    if labels is None:
        labels = tuple(f"channel_{idx + 1}" for idx in range(len(hit_lists)))
    if len(weights) != len(hit_lists) or len(labels) != len(hit_lists):
        raise ValueError("weights and labels must match the number of hit lists")

    rrf_scores: dict[int, float] = {}
    best_orig: dict[int, float] = {}
    hit_lookup: dict[int, dict[str, object]] = {}
    channel_ranks: dict[int, dict[str, int]] = {}
    contributions: dict[int, dict[str, float]] = {}
    for list_idx, hits in enumerate(hit_lists):
        weight = max(0.0, float(weights[list_idx]))
        label = str(labels[list_idx])
        if _askfix_s07_enabled():
            ranked = sorted(
                hits,
                key=lambda h: (-float(h.get("score", 0)), int(h["id"])),
            )
        else:
            ranked = sorted(hits, key=lambda h: float(h.get("score", 0)), reverse=True)
        for rank, hit in enumerate(ranked, start=1):
            hid = int(hit["id"])
            orig = float(hit.get("score") or 0.0)
            contribution = weight / (k + rank)
            rrf_scores[hid] = rrf_scores.get(hid, 0.0) + contribution
            channel_ranks.setdefault(hid, {})[label] = rank
            contributions.setdefault(hid, {})[label] = round(contribution, 8)
            if hid not in best_orig or orig > best_orig[hid]:
                best_orig[hid] = orig
            prev = hit_lookup.get(hid)
            if _askfix_s07_enabled():
                # S07: presence-aware strict-greater replacement. The
                # collapsed `orig` erases the present/absent distinction,
                # so compare the RAW score values: absent sorts below every
                # present value (including negative present scores) and
                # equal values keep the FIRST occurrence.
                _cur_cmp = _s07_presence_cmp_value(hit.get("score"))
                _prev_cmp = _s07_presence_cmp_value(
                    prev.get("score") if prev is not None else None
                )
                if prev is None or _cur_cmp > _prev_cmp:
                    hit_lookup[hid] = hit
            elif prev is None or orig >= float(prev.get("score") or 0.0):
                hit_lookup[hid] = hit
    fused = []
    if _askfix_s07_enabled():
        _fused_order = sorted(rrf_scores.items(), key=lambda x: (-x[1], x[0]))
    else:
        _fused_order = sorted(rrf_scores.items(), key=lambda x: x[1], reverse=True)
    for hid, rrf_score in _fused_order:
        h = dict(hit_lookup[hid])
        h["rrf_score"] = round(rrf_score, 6)
        h["channel_ranks"] = channel_ranks.get(hid, {})
        h["rrf_contributions"] = contributions.get(hid, {})
        # Prefer original quality score for hit_gate / UI; fall back to scaled RRF.
        orig = best_orig.get(hid, 0.0)
        if orig > 0:
            h["score"] = round(orig, 4)
        else:
            # Scale lone-RRF into ~[0,1] so gate is not stuck at 0.016 forever.
            h["score"] = round(min(1.0, rrf_score * (k + 1)), 4)
        fused.append(h)
    return fused[:top_k]


# ---------------------------------------------------------------------------
# 6. CLI
# ---------------------------------------------------------------------------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Semantic embedding index for librarian.db")
    p.add_argument("--db", type=str, default=str(DEFAULT_DB))
    p.add_argument("--index", action="store_true", help="Index pending chunks")
    p.add_argument("--apply", action="store_true", help="Write to DB (default dry-run)")
    p.add_argument("--limit", type=int, default=2000)
    # Fix-N 2026-08-21: --limit MOT MINH khong dieu khien duoc thoi luong. Do duoc
    # tren may nay: 200 chunk / 290s = 1.45 s/chunk (bge-m3 :8089 tranh CPU voi Qwen
    # 35B --cpu-moe), nen --limit 10000 can ~4 gio trong khi _embed_pending() dat
    # subprocess timeout 3600s => BI KILL CHAC CHAN, khong phai may rui. Do la vi sao
    # qnight_state.json ghi 'embed timeout' o MOI pass. --max-seconds cho vong lap tu
    # dung dung han va IN JSON day du, thay vi bi kill giua duong khong bao gi.
    p.add_argument("--max-seconds", type=float, default=0.0,
                   help="Dung vong index khi vuot ngan sach giay (0 = khong gioi han)")
    p.add_argument("--search", type=str, default="", help="Semantic search query")
    p.add_argument("--model-url", type=str, default=DEFAULT_MODEL_URL)
    # Fix-L 2026-08-20: --force de p5_embed trong chuoi seq bo qua guard (no da la
    # phase cuoi, khong con ai chay cung). Nguoi goi tay KHONG duoc dung --force.
    p.add_argument("--force", action="store_true",
                   help="Bo qua guard tuan tu (chi danh cho p5_embed trong chuoi qnight)")
    return p.parse_args(argv)


# Fix-L 2026-08-20: GUARD TUAN TU. Thiet ke qnight la tuan tu - seq trong
# clm_qnight_runner.main() chay p1_metadata -> p2_dedup -> p3_rerank -> p4_purge ->
# maintenance -> qsleep -> p5_embed, tung phase tung cum, xong cai nay moi sang cai
# khac. Nhung file NAY truoc day khong co guard nao ca: khong flag, khong lock, khong
# hoi other_job_running. Chay tay mot cai la co ngay writer thu hai.
#
# Su co that 2026-08-20: hai pass embed duoc goi tay bang nohup (11:25 --limit 20000,
# 12:35 --limit 12000) trong khi job metadata pid 112632 dang chay => 3 tien trinh cung
# ghi librarian.db va cung goi model local. Ket qua do duoc: 64/1133 chunk that bai
# "embed_text failed after retry: timed out" + 1 "database is locked". Server 8089 luc
# do do truc tiep chi 4-26ms, tuc KHONG phai server yeu - la tranh CPU voi Qwen 35B
# chay --cpu-moe. Embed va metadata deu can model local, nen chung KHONG duoc dung chung.
#
# Nay: truoc khi index, hoi other_job_running(). Co phase khac giu ledger -> YIELD:
# in ly do va thoat 0 (khong phai loi - la nhuong luot dung thiet ke), KHONG ghi gi.
# Fix-L: nap clm_qnight_common bang importlib theo duong dan tuyet doi. Khong dung
# "import clm_qnight_common" tinh vi module nam ngoai bin/ (o qsleep/bin/) nen moi
# static analyzer - ke ca [A] write_fix - deu bao Import not found.
def _load_qnight_common():
    import importlib.util
    _p = Path(__file__).resolve().parent.parent / "qsleep" / "bin" / "clm_qnight_common.py"
    _spec = importlib.util.spec_from_file_location("clm_qnight_common", str(_p))
    if _spec is None or _spec.loader is None:
        raise ImportError("clm_qnight_common khong nap duoc tu %s" % _p)
    _mod = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(_mod)
    return _mod


def _refresh_embed_heartbeat(flag):
    """Refresh only our live slot; atomic replace avoids torn JSON reads."""
    if flag is None:
        return False
    tmp = None
    try:
        current = json.loads(flag.read_text(encoding="utf-8"))
        if not isinstance(current, dict) or current.get("pid") != os.getpid():
            return False
        current["heartbeat_at"] = time.time()
        tmp = flag.with_name(".%s.%s.heartbeat" % (flag.name, os.getpid()))
        tmp.write_text(json.dumps(current, ensure_ascii=True), encoding="utf-8")
        # Recheck ownership immediately before replacement. A successor must win.
        latest = json.loads(flag.read_text(encoding="utf-8"))
        if not isinstance(latest, dict) or latest.get("pid") != os.getpid():
            tmp.unlink(missing_ok=True)
            return False
        os.replace(tmp, flag)
        return True
    except (OSError, ValueError, TypeError):
        # tmp stays None when the flag read fails first. Binding it up front keeps
        # this path typed; catching UnboundLocalError here would hide real bugs.
        if tmp is not None:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
        return False


def _acquire_embed_slot(force: bool = False):
    """Tra (flag_path, reason). flag_path None = khong duoc chay.

    FAIL-CLOSED 2026-08-29 (Codo P2A residual #5): import fail / cannot
    exclusive-create the flag => refuse to index. Never run as an unmarked
    writer. force=True (qnight seq only, also requires CLM_EMBED_SEQ=1)
    skips other_job_running() but STILL exclusive-creates embed.running.
    Two callers cannot both win, --force or not.
    """
    try:
        _qc = _load_qnight_common()
    except Exception as exc:
        return None, "fail_closed: qnight_common import failed: %s" % exc
    flag = Path(_qc.LEDGER) / "embed.running"
    if not force:
        busy = _qc.other_job_running("embed")
        if busy:
            return None, busy
    # Fix-O 2026-08-21: ke ngoai HE KHOA JOB_FLAGS. other_job_running() chi quet
    # qsleep/ledger/*.running, nen no KHONG BAO GIO thay clm_folder_watcher.py -
    # do la scheduled task rieng (ClaudeMemLibrarianFolderWatch, moi 10 phut) giu
    # lock runlock "folder_watcher". Hai ben deu tin minh doc quyen writer =>
    # p5_embed pass 20260821T00:34 an errors=15 'database is locked'.
    #
    # Chieu nhuong da xu ly ben watcher (no thay qnight va thoat sach). Con lai
    # dung mot ke: watcher vao TRUOC, p5 vao sau. O day p5 KHONG nhuong - nhuong
    # thi p5 bi bo doi, vi watcher chay lai moi 10 phut con p5 la phase cuoi va
    # von da hiem khi den luot. Thay vao do CHO CO HAN roi chay tiep: cho la tuan
    # tu, con bo cuoc la mat luot. Het han thi van chay - busy_timeout=60s cua
    # SQLite lo phan con lai, va moi chunk co savepoint rieng nen mot dong loi
    # khong lam do ca lo.
    _wait = float(os.environ.get("CLM_EMBED_YIELD_WAIT_SEC") or 120)
    if _wait > 0:
        try:
            sys.path.insert(0, str(Path(__file__).resolve().parent))
            from clm_lib.runlock import foreign_writer_running
        except ImportError:
            foreign_writer_running = None  # type: ignore[assignment]
        if foreign_writer_running is not None:
            _end = time.monotonic() + _wait
            while time.monotonic() < _end:
                if foreign_writer_running("embed") is None:
                    break
                time.sleep(5)
    try:
        flag.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        return None, "fail_closed: khong tao ledger dir: %s" % exc
    # E-M4: exclusive-create FIRST. Unlink-then-O_EXCL can delete a
    # successor writer that replaced a dead flag in the gap.
    # Empty / unreadable / PID-less / live PID => fail-closed.
    # Known-dead PID: unlink only after our O_EXCL failed and the pid
    # is still the same dead owner, then retry O_EXCL once.
    try:
        fd = os.open(str(flag), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        _fo = None
        try:
            _fo = getattr(_qc, "_flag_owner", None)
            owner, rec = _fo(flag) if _fo else (_qc._flag_pid(flag), {})
        except Exception:
            owner, rec = None, {}
        _owner_alive = getattr(_qc, "_embed_owner_alive", _qc._proc_alive)
        if owner is None or (_owner_alive(owner) and not getattr(
            _qc, "_birth_gone", lambda *a, **k: False
        )(owner, rec.get("create_time"), rec.get("started"))):
            return None, "fail_closed: embed.running already exists (exclusive create)"
        dead_owner = owner
        try:
            owner2, rec2 = _fo(flag) if _fo else (_qc._flag_pid(flag), {})
        except Exception:
            owner2, rec2 = None, {}
        if owner2 != dead_owner or owner2 is None or (_owner_alive(owner2) and not getattr(
            _qc, "_birth_gone", lambda *a, **k: False
        )(owner2, rec2.get("create_time"), rec2.get("started"))):
            return None, "fail_closed: embed.running already exists (exclusive create)"
        try:
            flag.unlink()
        except FileNotFoundError:
            return None, "fail_closed: embed.running already exists (exclusive create)"
        except OSError as exc:
            return None, "fail_closed: khong exclusive-create embed.running: %s" % exc
        try:
            fd = os.open(str(flag), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            return None, "fail_closed: embed.running already exists (exclusive create)"
        except OSError as exc:
            return None, "fail_closed: khong exclusive-create embed.running: %s" % exc
    except OSError as exc:
        return None, "fail_closed: khong exclusive-create embed.running: %s" % exc
    try:
        _now = time.time()
        os.write(fd, json.dumps({"pid": os.getpid(), "job": "embed",
                                 "started": _now, "heartbeat_at": _now}).encode("utf-8"))
    except OSError as exc:
        try:
            os.close(fd)
        except OSError:
            pass
        try:
            # Only unlink if we still own the just-created empty file.
            if flag.exists() and _qc._flag_pid(flag) is None:
                flag.unlink(missing_ok=True)
        except OSError:
            pass
        return None, "fail_closed: khong ghi duoc embed.running: %s" % exc
    try:
        os.close(fd)
    except OSError:
        pass
    return flag, ""


def _release_embed_slot(flag):
    """Chi don flag NEU minh la chu - cung khuon Fix-I cleanup()."""
    if flag is None:
        return
    try:
        _qc = _load_qnight_common()
        owner = _qc._flag_pid(flag) if flag.exists() else None
        # Fail-closed: missing/unreadable PID means someone else may own it.
        if owner is None or owner != os.getpid():
            return
    except Exception:
        return
    try:
        flag.unlink(missing_ok=True)
    except OSError:
        pass


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    # --search chi DOC, khong ghi va khong goi model sinh -> khong can guard.
    slot = None
    if args.index:
        seq = os.environ.get("CLM_EMBED_SEQ", "") == "1"
        # Public --force alone does NOT skip other_job_running. QNight seq
        # must set CLM_EMBED_SEQ=1 AND pass --force.
        slot, reason = _acquire_embed_slot(force=bool(args.force and seq))
        if slot is not None:
            os.environ["CLM_EMBED_HEARTBEAT_FLAG"] = str(slot)
        if slot is None:
            fail_closed = str(reason or "").startswith("fail_closed")
            payload = {
                "ok": not fail_closed,
                "yielded": not fail_closed,
                "blocked_by": reason,
                "encoded": 0, "errors": 0, "pending_total": 0,
                "remaining": None, "incomplete": True, "drained": False,
                "info": ("fail-closed: refuse unmarked writer" if fail_closed
                         else "phase khac dang chay - nhuong luot theo thiet ke tuan tu"),
            }
            print(json.dumps(payload, ensure_ascii=False))
            # RC-B 2026-09-03: Hidden Start-Process swallows stdout. Mirror the
            # same JSON to ledger so a 4s public-spawn death is diagnosable.
            try:
                _qc = _load_qnight_common()
                block = Path(_qc.LEDGER) / "embed_last_block.json"
                tmp = block.with_suffix(".json.tmp")
                payload["pid"] = os.getpid()
                payload["written_at"] = time.time()
                tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
                tmp.replace(block)
            except Exception:
                pass
            return 1 if fail_closed else 0
    # Fix-S + E-M3: WAL/FK/sync NORMAL - khong scoop dirty store.py.
    conn = None
    exit_code = 0
    try:
        if args.index and args.apply and not args.search:
            conn = _connect_embed_db(args.db)
        else:
            conn = sqlite3.connect(Path(args.db).resolve().as_uri() + "?mode=ro", uri=True)
            conn.row_factory = sqlite3.Row
        if args.search:
            results = semantic_search(conn, args.search, model_url=args.model_url)
            print(json.dumps(results, ensure_ascii=False, indent=2))
        elif args.index:
            stats = index(conn, apply=args.apply, limit=args.limit,
                          model_url=args.model_url,
                          max_seconds=args.max_seconds)
            print(json.dumps(stats, ensure_ascii=False, indent=2))
            if stats.get("ok") is not True:
                exit_code = 75 if stats.get("deferred") and not stats.get("errors") else 1
        else:
            print(json.dumps({"info": "use --index or --search", "db": args.db}))
    except Exception as exc:
        from clm_lib.writer_admission import WriterBusy
        if args.index and args.apply and (isinstance(exc, WriterBusy) or _is_sqlite_busy(exc)):
            print(json.dumps({"ok": False, "deferred": True, "retryable": True,
                              "error_name": "WRITER_BUSY", "reason": str(exc),
                              "errors": 0, "pending_total": None, "remaining": None,
                              "incomplete": True, "drained": False}))
            exit_code = 75
        else:
            print(json.dumps({"ok": False, "error": "SEMANTIC_EMBED_FAILED", "detail": str(exc)}))
            exit_code = 1
    finally:
        try:
            if conn is not None:
                conn.close()
        finally:
            _release_embed_slot(slot)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
