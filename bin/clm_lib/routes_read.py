# pyright: reportUndefinedVariable=false, reportArgumentType=false, reportGeneralTypeIssues=false, reportAttributeAccessIssue=false, reportReturnType=false
# Justification: this module intentionally late-binds globals from the active
# clm_librarian_api module via _bind_api_globals() at runtime, so symbols such
# as clamp_int / DEFAULT_TOP_K / log_event / connect_readonly / HOME / connect /
# ensure_bin_path are NOT visible to static analysis. Their absence cascades:
# unknown names become Unknown/object, which then trips reportArgumentType on
# int(x)/float(x) coercions and reportGeneralTypeIssues on member access. All
# three rules are therefore disabled only for THIS file (HEAD had 145+14 such
# errors before any 2026-08-07 edit). KEEP the pragma: re-enabling
# reportUndefinedVariable floods 145+ late-bind errors. Other files remain
# fully type-checked under the repo's standard mode; this commit changes
# zero runtime behaviour.
"""Read-only route handlers split from clm_librarian_api.

These handlers intentionally late-bind globals from the active clm_librarian_api
module. Q launches clm_librarian_api.py as __main__, so importing that module
inside this split file would create a second copy of module state.
"""
from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
from typing import Any, cast
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
_HANDLER_SNAPSHOT_FAILURES = 0
_HANDLER_SNAPSHOT_FAILURES_LOCK = threading.Lock()
from clm_lib.error_format import err_type_and_tail
from clm_lib.retrieval_contract import QUERY_KEYS, query_text


def _hint_of(hit: Any) -> dict[str, Any]:
    if not isinstance(hit, dict):
        return {"id": None, "score": None, "subject": None, "source": None, "mood": None}
    return {
        "id": hit.get("id"),
        "score": hit.get("score"),
        "subject": hit.get("subject"),
        "source": hit.get("source"),
        "mood": hit.get("mood"),
    }


def _env_flag(name: str, default: bool = False) -> bool:
    raw = str(os.environ.get(name, "1" if default else "0") or "").strip().lower()
    if raw in ("1", "true", "on", "yes"):
        return True
    if raw in ("0", "false", "off", "no", ""):
        return False
    return default


# S06 (RC-5): truncation instruction for both /ask sys_prompts. Text is verbatim
# from docs/q_agent/score_contract.md slot (10); S25 unifies the '-'/'—' dash
# difference between the two sites — do not unify here.
_S06_TRUNCATION_INSTRUCTION = "Một số trích dẫn trong CONTEXT đã bị cắt ngắn tại ranh giới câu hoặc chunk và mang dấu '…' ở cuối. Đoạn trích mang dấu '…' là chưa đầy đủ: không trích dẫn hay suy luận nội dung nằm sau dấu cắt, và nếu phần bị cắt là cần thiết cho câu trả lời thì nói thẳng là không đủ dữ liệu."


def _bench_hit_id(hit: Any) -> int | None:
    try:
        return int(hit["id"])
    except Exception:
        return None


_FEEDBACK_POOL = None
_FEEDBACK_POOL_LOCK = threading.Lock()
_FEEDBACK_MAX_PENDING = 32
_FEEDBACK_PENDING = threading.BoundedSemaphore(_FEEDBACK_MAX_PENDING)


def _feedback_pool():
    global _FEEDBACK_POOL
    if _FEEDBACK_POOL is None:
        with _FEEDBACK_POOL_LOCK:
            if _FEEDBACK_POOL is None:
                _FEEDBACK_POOL = ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix="retrieval-feedback"
                )
    return _FEEDBACK_POOL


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
    _local = set(globals())
    for key, value in vars(mod).items():
        if key.startswith("__") or key in _local:
            continue
        globals()[key] = value
    return mod


def _feedback_busy_timeout_ms() -> int:
    try:
        return max(200, min(8000, int(str(os.environ.get("CLM_FEEDBACK_BUSY_MS") or "").strip() or 1500)))
    except (TypeError, ValueError):
        return 1500


def _is_sqlite_busy(exc: BaseException) -> bool:
    import sqlite3 as _sq
    if not isinstance(exc, _sq.OperationalError):
        return False
    msg = str(exc).casefold()
    return "locked" in msg or "busy" in msg


def _live_deleted_at(alias: str = "") -> str:
    """SQL fragment: row is live (deleted_at IS NULL). Cache + semantic share this."""
    prefix = (alias + ".") if alias else ""
    return "%sdeleted_at IS NULL" % prefix


def _retrieve_lock_fail_open(exc: BaseException, *, start: float, extra: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """Ask/pre_search/query: do not sit on SQLITE_BUSY. Empty hits, ok=true."""
    if not _is_sqlite_busy(exc):
        return None
    out: dict[str, Any] = {
        "ok": True,
        "result": "degraded",
        "reason": "database_locked",
        "error_name": "DATABASE_LOCKED",
        "hits": [],
        "memory_ids": [],
        "degraded": True,
        "elapsed_ms": int((time.perf_counter() - start) * 1000),
    }
    if extra:
        out.update(extra)
    return out


def run_channel_bounded(conn: Any, leftover: float, stage_key: str, fn, *args, events=None):
    """Cooperative SQLite guard inside the process wall at the public route."""
    events = events if events is not None else []
    if leftover < 0.15:
        events.append({"stage": stage_key, "action": "skipped",
                       "event": "budget_skipped_channel",
                       "budget_left_ms": round(leftover * 1000, 1)})
        return [], "deadline_skipped"
    done = threading.Event()
    timed_out = threading.Event()
    lock = threading.Lock()

    def _watchdog():
        if done.wait(timeout=leftover):
            return
        with lock:
            if done.is_set():
                return
            timed_out.set()
            try:
                conn.interrupt()
            except Exception:
                pass

    worker = threading.Thread(target=_watchdog, name=f"hyb-{stage_key}", daemon=True)
    worker.start()
    from clm_lib.retrieval_deadline import ChannelPartial, _CHANNEL_DEADLINE, _WORKER_DEADLINE
    limits = [time.monotonic() + leftover, _CHANNEL_DEADLINE.get(), _WORKER_DEADLINE]
    deadline_token = _CHANNEL_DEADLINE.set(min(value for value in limits if value is not None))
    try:
        value = fn(*args)
    except ChannelPartial as exc:
        value = exc.value
        timed_out.set()
    except Exception:
        if not timed_out.is_set():
            raise
        value = []
    finally:
        with lock:
            done.set()
        worker.join(timeout=0.05)
        _CHANNEL_DEADLINE.reset(deadline_token)
    if timed_out.is_set():
        # Sprint 5: preserve partial hits if fn completed before watchdog fired.
        # Race: fn returns valid hits at t=3.9s, watchdog fires at t=4.0s before done.set().
        # Old behavior discarded valid hits; new behavior returns them with partial flag.
        if value:
            events.append({"stage": stage_key, "action": "interrupted_partial",
                           "event": "budget_partial_channel", "budget_left_ms": 0.0,
                           "partial": True, "hit_count": len(value) if hasattr(value, "__len__") else 0})
            return value, "deadline_interrupted_partial"
        events.append({"stage": stage_key, "action": "interrupted",
                       "event": "budget_skipped_channel", "budget_left_ms": 0.0})
        return [], "deadline_interrupted"
    return value, None


def _record_retrieval_feedback(hits: list[dict[str, Any]], query: str) -> None:
    """Q-5 (2026-07-25): cheap, non-fatal retrieval-feedback log.

    For every hit returned by the retrieval path, append a row to retrieval_log
    AND bump distilled_points.retrieval_hits / last_retrieved_at. The point_id
    resolution is best-effort: a hit may carry a chunk_id; we look up the
    owning distilled_point via rag_chunks. Any exception is swallowed — a
    logging failure must NEVER break retrieval.

    2026-09-01: RW connect used 30s busy_timeout and ran on the request thread.
    Under P5 embed that blocked /pre_search+/query past the council client
    (~15-20s) and made P5 print [WARN] chunk_id=... database is locked.
    Connect now uses a short busy_timeout so a contended writer fails open
    instead of holding the request or fighting P5 for 30s.
    """
    if not hits:
        return
    try:
        from datetime import datetime as _dt, timezone as _tz
        from .store import connect as _connect_rw
        _ts = _dt.now(_tz.utc).isoformat()
        _q = (query or "")[:1024]
        _rows: list[tuple[int, int, str, int, int, str]] = []
        _chunk_ids: list[int] = []
        _seen_chunk: set[int] = set()
        for _h in hits:
            try:
                _cid = int(_h.get("id") or 0)
            except (TypeError, ValueError):
                continue
            if not _cid or _cid in _seen_chunk:
                continue
            try:
                _rank = int(_h.get("rank") or 0)
            except (TypeError, ValueError):
                _rank = 0
            if not _rank:
                _rank = len(_seen_chunk) + 1
            _seen_chunk.add(_cid)
            _chunk_ids.append(_cid)
            _used = 1 if _h.get("used") else 0
            _rows.append((0, _cid, _q, _rank, _used, _ts))  # point_id=0 placeholder
        if not _chunk_ids:
            return
        _conn = _connect_rw()
        try:
            try:
                _conn.execute("PRAGMA busy_timeout=%d" % _feedback_busy_timeout_ms())
            except Exception:
                pass
            # P1-#7 / R1-g: one IMMEDIATE txn so SELECT+INSERT+UPDATE+recompute
            # cannot interleave with another writer. Request thread never waits
            # (job is off-thread); busy → retrieval_feedback_busy + drop.
            _conn.execute("BEGIN IMMEDIATE")
            try:
                _ph = ",".join("?" * len(_chunk_ids))
                _mapping = {
                    int(r[0]): int(r[1])
                    for r in _conn.execute(
                        f"SELECT id, point_id FROM rag_chunks WHERE id IN ({_ph}) AND deleted_at IS NULL",
                        _chunk_ids,
                    ).fetchall()
                }
                _final_rows: list[tuple[int, str, int, int, str]] = []
                _point_ids: set[int] = set()
                for _i, _cid in enumerate(_chunk_ids):
                    _pid = _mapping.get(_cid)
                    if not _pid:
                        continue
                    _point_ids.add(_pid)
                    _rank, _used, _ts2 = _rows[_i][3], _rows[_i][4], _rows[_i][5]
                    _final_rows.append((_pid, _q, _rank, _used, _ts2))
                if _final_rows:
                    _conn.executemany(
                        "INSERT INTO retrieval_log(point_id, query, rank, used, ts) VALUES(?,?,?,?,?)",
                        _final_rows,
                    )
                if _point_ids:
                    _pph = ",".join("?" * len(_point_ids))
                    _conn.execute(
                        f"UPDATE distilled_points SET retrieval_hits = COALESCE(retrieval_hits,0)+1, "
                        f"last_retrieved_at = ? WHERE id IN ({_pph}) AND deleted_at IS NULL",
                        [_ts, *sorted(_point_ids)],
                    )
                    # Q-8 (2026-07-25): refresh posterior confidence for every
                    # point that was just served by retrieval. The base stays
                    # whatever the extractor assigned; this only nudges the
                    # score using observation/retrieval/authority/age signals.
                    try:
                        from .posterior import recompute_confidence
                        recompute_confidence(_conn, sorted(_point_ids), now_iso=_ts)
                    except Exception:
                        pass
                _conn.commit()
            except Exception:
                try:
                    _conn.rollback()
                except Exception:
                    pass
                raise
        finally:
            _conn.close()
    except Exception as exc:
        try:
            _log = globals().get("log_event")
            kind = "retrieval_feedback_busy" if _is_sqlite_busy(exc) else "retrieval_feedback_error"
            if callable(_log):
                _log({"kind": kind, "error": repr(exc)[:300]})
        except Exception:
            pass
        return


def _schedule_retrieval_feedback(hits: list[dict[str, Any]], query: str) -> None:
    """Queue Q-5 logging off the request thread. Drop if the pool is busy.

    Handlers must not wait on the RW connect: P5 holds the WAL write-lock for
    tens of seconds on HDD. Tests that patch store.connect still drive
    _record_retrieval_feedback directly (sync, deterministic).
    """
    if not hits:
        return
    acquired = False
    try:
        snapshot = [dict(_h) for _h in hits]
        qcopy = str(query or "")
        if not _FEEDBACK_PENDING.acquire(blocking=False):
            return
        acquired = True

        def _job() -> None:
            try:
                _record_retrieval_feedback(snapshot, qcopy)
            finally:
                _FEEDBACK_PENDING.release()

        def _submit() -> None:
            try:
                _feedback_pool().submit(_job)
            except Exception:
                _FEEDBACK_PENDING.release()

        from .interactive_hold import after_reader_release
        after_reader_release(_submit)
        acquired = False
    except Exception:
        if acquired:
            try:
                _FEEDBACK_PENDING.release()
            except Exception:
                pass
        return


def _scoped_candidate_limit(
    conn: Any,
    top_k: int,
    zones: list[str],
    subzones: list[str] | None,
    track_scope: dict[str, Any] | None = None,
) -> int:
    """Return an exact candidate bound before applying a zone filter.

    Retrieval helpers apply LIMIT before zone metadata is filtered. For scoped
    searches, using the live chunk count prevents a rare/old zone from being
    starved by globally higher-ranked rows. Unscoped searches deliberately use
    a wider pool than the final result count: cutting every channel at top_k
    made a relevant rank-12 memory impossible for RRF/rerank to recover.
    """
    try:
        configured = int(os.environ.get("CLM_QUERY_CANDIDATE_K", "50"))
    except (TypeError, ValueError):
        configured = 50
    base_k = max(top_k, min(200, max(10, configured)))
    # P2-#7: scoped uses the same cap as unscoped. Zone starve is handled
    # by filtering fused hits before the rerank-pool cut (P2-#1).
    if _env_flag("CLM_CAND_DEPTH", False):
        base_k = min(200, base_k * 2)
    # SQ-2 oversampling: a track-scoped request is filtered AFTER candidate
    # generation, so widen its pool through this same seam (hard cap 200)
    # to keep the served page from starving.
    if track_scope and (track_scope.get("tracks") or track_scope.get("corpus_view")):
        base_k = min(200, base_k * 2)
    return base_k


def _read_rerank_cache(
    conn: Any,
    query: str,
    cand_ids: set[int],
    min_hits: int,
    ttl_hours: float = 24.0,
) -> tuple[dict[int, int], str]:
    """Read P3 rerank_cache rows for *query* that are still valid for *cand_ids*.

    Cache key = sha256(query) using the exact P3 writer convention (utf-8, no
    normalization) so live reads match the rows clm_qtask_rerank.py writes.
    A row is valid only when (a) created_at >= now - ttl_hours, (b) the chunk
    still exists in rag_chunks with deleted_at IS NULL, and (c) the chunk is
    inside the current candidate pool. Rank semantics: lower = better (1-based).

    Returns (cached_ranks, source_tag) where cached_ranks maps chunk_id -> rank
    and source_tag is one of "cache_full", "cache_partial", "cache_miss". A
    "cache_full" tag means we have at least *min_hits* valid rows inside the
    pool, so the caller can skip the online reranker entirely.
    """
    import hashlib as _hl
    from datetime import datetime as _dt, timezone as _tz
    try:
        qid = _hl.sha256(query.encode("utf-8")).hexdigest()
        cutoff = _dt.now(_tz.utc).timestamp() - ttl_hours * 3600.0
        rows = conn.execute(
            "SELECT c.chunk_id, c.rank, c.created_at FROM rerank_cache c "
            "JOIN rag_chunks r ON r.id = c.chunk_id AND " + _live_deleted_at("r") + " "
            "WHERE c.query_sha256 = ?",
            (qid,),
        ).fetchall()
        valid: dict[int, int] = {}
        for chunk_id, rank, created_at in rows:
            try:
                cid = int(chunk_id)
                if cid not in cand_ids:
                    continue
                # created_at is ISO-8601; naive values are treated as UTC
                # so TTL compare matches P3 writer (datetime.now(timezone.utc)).
                _created = _dt.fromisoformat(str(created_at).replace("Z", "+00:00"))
                if _created.tzinfo is None:
                    _created = _created.replace(tzinfo=_tz.utc)
                ts = _created.timestamp()
                if ts < cutoff:
                    continue
                valid[cid] = int(rank)
            except Exception:
                continue
        if len(valid) >= min_hits:
            return valid, "cache_full"
        if valid:
            return valid, "cache_partial"
        return valid, "cache_miss"
    except Exception:
        return {}, "cache_miss"


class _RerankDisabled(Exception):
    """Internal signal: the reranker kill-switch (CLM_RERANK_DISABLED) is on.

    Raised and caught within _hybrid_retrieve so the reranker network call is
    skipped while the rest of the pipeline (zone/class filter, finalize) runs
    unchanged. Never propagates to a caller.
    """


def _track_api_fn(name: str):
    """Resolve a serving-resolver function from the api module.

    routes_read late-binds api globals via _bind_api_globals (the
    filter_hits_by_zone precedent), so the resolver normally already sits
    in this module's globals; fall back to the active api module so direct
    callers of _hybrid_retrieve work too.
    """
    fn = globals().get(name)
    if callable(fn):
        return fn
    try:
        return getattr(_active_api_module(), name)
    except Exception:
        return None


def _track_scope_active(scope: dict[str, Any] | None) -> bool:
    return bool(scope and (scope.get("tracks") or scope.get("corpus_view")))


def _track_resolve(
    conn: Any, raw_ids: list[int], scope: dict[str, Any] | None,
) -> dict[int, str | None]:
    """raw_id -> serving track (None = not served) via the api resolver."""
    fn = _track_api_fn("resolve_serving_tracks")
    if fn is None:
        # Resolver unavailable (routes module loaded without the api
        # module): default requests keep today's behaviour, but an
        # explicit track scope fails loud instead of serving wrongly.
        if _track_scope_active(scope):
            raise RuntimeError("track resolver unavailable for explicit track scope")
        return {int(r): "main" for r in raw_ids}
    return fn(
        conn, list(raw_ids),
        tracks=(scope or {}).get("tracks") or [],
        corpus_view=(scope or {}).get("corpus_view"),
    )


def _track_filter_hits(
    conn: Any, hits: list[dict[str, Any]], scope: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Eligibility filter (SQ-2): keep hits whose raw is served in scope."""
    if not hits:
        return hits
    raw_ids = sorted({int(h.get("raw_turn_id") or 0) for h in hits if h.get("raw_turn_id")})
    if not raw_ids:
        return hits
    serving = _track_resolve(conn, raw_ids, scope)
    return [
        h for h in hits
        if not h.get("raw_turn_id")
        or serving.get(int(h.get("raw_turn_id") or 0)) is not None
    ]


def _track_draft_ids(
    conn: Any, hits: list[dict[str, Any]], scope: dict[str, Any] | None,
) -> set[int]:
    """Raw ids in this hit list whose SERVING track is draft."""
    raw_ids = sorted({int(h.get("raw_turn_id") or 0) for h in hits if h.get("raw_turn_id")})
    if not raw_ids:
        return set()
    serving = _track_resolve(conn, raw_ids, scope)
    return {rid for rid, track in serving.items() if track == "draft"}


def _hit_source_path(hit: dict[str, Any]) -> str:
    path = hit.get("source_path")
    if path:
        return str(path)
    ref = str(hit.get("source_ref") or "")
    return ref.rsplit(":", 1)[0] if ":" in ref else ref


def _cap_draft_hits(
    hits: list[dict[str, Any]], draft_raw_ids: set[int], cap: int,
) -> list[dict[str, Any]]:
    """Keep at most `cap` draft hits; the excess drops from the tail."""
    if cap < 0:
        return hits
    kept: list[dict[str, Any]] = []
    draft_kept = 0
    for hit in hits:
        if int(hit.get("raw_turn_id") or 0) in draft_raw_ids:
            if draft_kept >= cap:
                continue
            draft_kept += 1
        kept.append(hit)
    return kept


def _demote_draft_after_main(
    hits: list[dict[str, Any]], draft_raw_ids: set[int],
) -> list[dict[str, Any]]:
    """Draft hits rank after the main hit of the same source_path (SQ-2).

    Stable: a draft that already follows its main version keeps its place;
    a draft ranked before it is moved to just after that main hit.
    """
    main_paths = {
        _hit_source_path(h) for h in hits
        if int(h.get("raw_turn_id") or 0) not in draft_raw_ids
    }
    out: list[dict[str, Any]] = []
    pending: dict[str, list[dict[str, Any]]] = {}
    seen_main: set[str] = set()
    for hit in hits:
        rid = int(hit.get("raw_turn_id") or 0)
        path = _hit_source_path(hit)
        if rid in draft_raw_ids and path and path in main_paths and path not in seen_main:
            pending.setdefault(path, []).append(hit)
            continue
        out.append(hit)
        if rid not in draft_raw_ids and path:
            seen_main.add(path)
            if path in pending:
                out.extend(pending.pop(path))
    for path in list(pending):
        out.extend(pending.pop(path))
    return out


def _track_final_page(
    conn: Any,
    hits: list[dict[str, Any]],
    top_k: int,
    scope: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Final-page track rules (SQ-2): demote draft after the same-path
    main hit, then cap draft at floor(top_k/3) with no backfill. A bench
    corpus_view disables both rules (it measures; it does not serve)."""
    if not hits or not scope or scope.get("corpus_view"):
        return hits
    if "draft" not in (scope.get("tracks") or []):
        return hits
    draft_ids = _track_draft_ids(conn, hits, scope)
    if not draft_ids:
        return hits
    hits = _demote_draft_after_main(hits, draft_ids)
    return _cap_draft_hits(hits, draft_ids, int(top_k) // 3)


def _cache_minmax_normalize(values: list[float]) -> tuple[list[float], dict]:
    """Min-max normalize cache-path scores to [0,1] (contract section 1.4).

    The population is the EMITTED cache list (observed values), never the
    theoretical [1, _total] range: the branch filter can drop entries.
    A degenerate list (min == max, including a 1-item list) maps every
    value to 0.5. An empty list returns no values and a diagnostic 0.0
    in the info dict -- a run-record diagnostic, NOT a score; it must
    never flow into the gate and never fabricate a hit. Lists shorter
    than 3 items carry an instability warning: the normalized scale is
    exact but coarse. Full precision is returned; the caller rounds once
    at assignment. A cache score means rank position mapped to [0,1],
    not channel evidence (bounded exception, cache path only).
    """
    n = len(values)
    if n == 0:
        return [], {
            "n": 0,
            "min": None,
            "max": None,
            "degenerate": False,
            "instability_warning": False,
            "empty": True,
            "diagnostic": 0.0,
        }
    lo = min(values)
    hi = max(values)
    degenerate = hi == lo
    if degenerate:
        normalized = [0.5 for _ in values]
    else:
        normalized = [(v - lo) / (hi - lo) for v in values]
    return normalized, {
        "n": n,
        "min": lo,
        "max": hi,
        "degenerate": degenerate,
        "instability_warning": n < 3,
        "empty": False,
        "diagnostic": None,
    }


def _hybrid_retrieve(
    conn: Any,
    query: str,
    top_k: int,
    zones: list[str],
    subzones: list[str] | None,
    candidate_k: int,
    trace: dict[str, Any] | None = None,
    track_scope: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Shared hybrid-retrieval core for /query and /pre_search.

    Multi-branch (raw + expansion) search across schema/fts/hash-vector plus the
    live-chain semantic channel, fused with weighted RRF, then the P3 rerank
    cache, zone filter, and final ranking. Both endpoints call this so
    /pre_search and /query never disagree for the same question. When *trace*
    is provided it is filled in place with per-branch/channel timing and counts.
    """
    if trace is None:
        trace = {}
    trace.setdefault("candidate_k", candidate_k)
    trace.setdefault("final_top_k", top_k)
    trace.setdefault("channels", {})
    trace.setdefault("stage_ms", {})
    trace.setdefault("semantic_errors", [])
    trace.setdefault("sparse_errors", [])
    trace.setdefault("bench", None)
    # FixQ-2612 (ISSUE-10): a whole-query wall-clock budget. Callers were seeing
    # 35 s hangs while /health stayed green, because each stage had its own
    # generous timeout and nothing bounded their sum. The reranker (the dominant
    # cost) now only gets whatever is left of this budget, and the deadline event
    # is recorded in the trace so a slow query is diagnosable instead of silent.
    _query_start = time.perf_counter()
    trace.setdefault("deadline_events", [])
    # A3 quality policy is shared with the owning worker. The legacy P3 LLM
    # stage flag cannot silently shorten /query or /pre_search to 15 seconds.
    from clm_lib.retrieval_deadline import budget_seconds, split_budget
    _query_budget_s = budget_seconds()
    _budget_ms = round(_query_budget_s * 1000)
    _policy = split_budget(_query_budget_s)
    trace["query_budget_ms"] = _budget_ms
    trace["retrieval_budget"] = _policy

    def _budget_left() -> float:
        from clm_lib.retrieval_deadline import _WORKER_DEADLINE
        local_left = _query_budget_s - (time.perf_counter() - _query_start)
        return min(local_left, _WORKER_DEADLINE - time.monotonic()) if _WORKER_DEADLINE else local_left

    from clm_lib.retrieval_post_budget import exhausted, partial_hits

    def _post_exhausted(stage):
        return exhausted(_query_start, trace, stage)

    safe_partial_hits = []

    def _partial(lists):
        # SQ-2 rider: degraded returns receive the SAME track eligibility
        # as the fused path -- a timeout must never leak quarantine/draft
        # hits. (safe_partial_hits already passed it via _checkpoint_fts.)
        if safe_partial_hits:
            return safe_partial_hits
        return _track_filter_hits(conn, partial_hits(
            lists, top_k, zones=zones, subzones=subzones,
            class_filter=_env_flag("CODE_MEMORY_FILTER_ENABLED", False),
        ), track_scope)

    def _retrieval_left() -> float:
        # Every retrieval channel/checkpoint shares the same slice. Time spent
        # before entering this function also counts against the owning worker.
        return max(0.0, min(
            _policy["retrieval_s"] - (time.perf_counter() - _query_start),
            _budget_left() - _policy["rerank_s"] - _policy["assembly_s"],
        ))

    def _semantic_budget() -> float:
        return _retrieval_left()

    def _run_channel_bounded(stage_key: str, fn, *args):
        from clm_lib.retrieval_deadline import checkpoint
        leftover = _retrieval_left()
        # The small hash corpus must not consume the entire shared slice on
        # slow I/O. Keep independent semantic work and all rerank reserves.
        quota = min(4.0, leftover * 0.4) if stage_key.endswith(".fts") else leftover
        if stage_key.endswith(".hash_vector"):
            # Never manufacture a sub-admission quota when the shared slice
            # can still afford the channel's 150ms minimum.
            quota = min(leftover, 4.0, max(0.15, leftover * 0.4))
        events = trace.setdefault("deadline_events", [])
        checkpoint(stage_key, trace)
        event_start = len(events)
        value, deadline = run_channel_bounded(
            conn, quota, stage_key, fn, *args, events=events,
        )
        if deadline and quota < leftover:
            for event in events[event_start:]:
                event.update(reason="channel_quota_exceeded", quota_ms=round(quota * 1000, 1),
                             request_budget_left_ms=round(max(0.0, _budget_left()) * 1000, 1))
        return value, deadline
    if os.environ.get("CLM_BENCH_TRACE", "0") == "1":
        trace["bench"] = {
            "channel_candidates": {}, "rrf_fused": [],
            "rerank_input": [], "rerank_output": [],
            "pre_rerank_top5": [], "post_rerank_top5": [],
        }
    # Expansion ON by default. A/B on 70 golden queries: expansion was neutral-to-
    # slightly-helpful (+1.4pt @5 vs raw-only), so the audit's "expansion hurts" did
    # not generalize here. Set CLM_QUERY_EXPAND=0 to force the raw query only.
    branches = [("raw", query, 1.0)]
    if _env_flag("CLM_QUERY_EXPAND", True):
        try:
            from clm_query_expand import build_search_branches
            branches = build_search_branches(query) or branches
        except Exception:
            pass
    trace["mode"] = "hybrid_rrf"
    trace["branches"] = [
        {"name": name, "weight": weight, "expanded": name != "raw"}
        for name, _branch_query, weight in branches
    ]

    hit_lists: list[list[dict[str, Any]]] = []
    weights: list[float] = []
    labels: list[str] = []
    channel_weights = {
        "schema": 1.15,
        "fts": 1.0,
        "hash_vector": 0.9,
        "semantic": 1.0,
        "sparse": 0.9,
    }
    raw_branch_s = 0.0
    for branch_name, branch_query, branch_weight in branches:
        # Expansion shares the retrieval slice, including its observed raw
        # cost and one second of margin; rerank/assembly reserves stay intact.
        minimum_branch_s = max(1.0, raw_branch_s + 1.0)
        if branch_name != "raw" and _retrieval_left() < minimum_branch_s:
            trace.setdefault("deadline_events", []).append({
                "stage": f"{branch_name}.*",
                "event": "budget_skipped_branch",
                "reason": "branch_estimate_exceeds_budget",
                "estimated_branch_ms": round(raw_branch_s * 1000, 1),
                "budget_left_ms": round(_retrieval_left() * 1000, 1),
            })
            continue
        branch_start = time.perf_counter()
        branch_channels = (
            ("schema", schema_hint_fast_path)
            if branch_name == "raw"
            else None
        )
        call_specs: list[tuple[str, Any]] = []
        if branch_channels is not None:
            call_specs.append(branch_channels)
        call_specs.extend([
            ("fts", fts_query),
            ("hash_vector", vector_query),
        ])
        for channel_name, search_fn in call_specs:
            stage_start = time.perf_counter()
            stage_key = f"{branch_name}.{channel_name}"
            channel_hits, ch_deadline = _run_channel_bounded(
                stage_key, search_fn, conn, branch_query, candidate_k,
            )
            # Sprint 5: only discard on full interrupt; keep partial hits.
            if ch_deadline == "deadline_interrupted":
                channel_hits = []
            trace["stage_ms"][stage_key] = round(
                (time.perf_counter() - stage_start) * 1000, 3
            )
            trace["channels"][stage_key] = len(channel_hits)
            channel_post_exhausted = _post_exhausted(stage_key + ".post")
            if not channel_post_exhausted and channel_hits and (
                channel_name == "fts" or (channel_name == "hash_vector" and not safe_partial_hits)
            ):
                verified, _ = _run_channel_bounded(
                    stage_key + ".checkpoint",
                    lambda: _checkpoint_fts(
                        conn, channel_hits, zones, subzones, top_k, stage_key, trace,
                        query=query, track_scope=track_scope,
                    ),
                )
                if verified:
                    safe_partial_hits = verified
            if trace["bench"] is not None:
                trace["bench"]["channel_candidates"][stage_key] = [
                    {"id": _bid, "score": h.get("score")}
                    for h in channel_hits
                    if (_bid := _bench_hit_id(h)) is not None
                ]
            hit_lists.append(channel_hits)
            weights.append(branch_weight * channel_weights[channel_name])
            labels.append(stage_key)
            if channel_post_exhausted or _post_exhausted(stage_key + ".post"):
                return _partial(hit_lists)
            # A channel quota is not a request deadline: keep independent channels.

        stage_start = time.perf_counter()
        stage_key = f"{branch_name}.semantic"
        semantic_budget = _semantic_budget()
        from clm_lib.retrieval_deadline import ProgressDiagnostics
        diagnostics = ProgressDiagnostics(stage_key, trace)
        trace.setdefault("semantic_diagnostics", {})[branch_name] = diagnostics
        if semantic_budget < 1.15:
            # Cold streaming keeps 1s for enrichment and can score a useful
            # prefix in the remaining >=150ms; warm search may finish outright.
            # The old 6s full-materialization floor starved both paths. Keep the
            # channel deadline and postprocessing reserve, not that obsolete floor.
            trace.setdefault("deadline_events", []).append({
                "stage": stage_key,
                "event": "budget_skipped_semantic",
                "budget_left_ms": round(_budget_left() * 1000, 1),
            })
            semantic_hits, semantic_error = [], "budget_skipped_semantic"
        else:
            sem_out, sem_deadline = _run_channel_bounded(
                stage_key, _semantic_hits, conn, branch_query, candidate_k,
                time.monotonic() + semantic_budget, diagnostics,
            )
            # Sprint 5: only discard on full interrupt; keep partial hits.
            if sem_deadline in ("deadline_interrupted", "deadline_skipped"):
                semantic_hits, semantic_error = [], sem_deadline
            else:
                semantic_hits, semantic_error = sem_out
        trace["stage_ms"][stage_key] = round(
            (time.perf_counter() - stage_start) * 1000, 3
        )
        trace["channels"][stage_key] = len(semantic_hits)
        if trace["bench"] is not None:
            trace["bench"]["channel_candidates"][stage_key] = [
                {"id": _bid, "score": h.get("score")}
                for h in semantic_hits
                if (_bid := _bench_hit_id(h)) is not None
            ]
        if semantic_error:
            trace["semantic_errors"].append({
                "branch": branch_name,
                "error": semantic_error,
            })
        diagnostics.publish(force=True)
        hit_lists.append(semantic_hits)
        weights.append(branch_weight * channel_weights["semantic"])
        labels.append(stage_key)
        if _post_exhausted(stage_key + ".post"):
            return _partial(hit_lists)

        if _env_flag("CLM_SPARSE", True):
            stage_start = time.perf_counter()
            stage_key = f"{branch_name}.sparse"
            sp_out = None
            if _retrieval_left() < 0.5:
                # Optional work shares the retrieval slice; it cannot borrow
                # the reserved rerank/response time.
                trace.setdefault("deadline_events", []).append({
                    "stage": stage_key,
                    "event": "budget_skipped_sparse",
                    "budget_left_ms": round(_retrieval_left() * 1000, 1),
                })
                sp_deadline = "budget_skipped_sparse"
            else:
                sp_out, sp_deadline = _run_channel_bounded(
                    stage_key, sparse_query, conn, branch_query, candidate_k, trace,
                )
            # A skipped channel has no payload; completed partial results do.
            if sp_deadline in ("deadline_interrupted", "deadline_skipped", "budget_skipped_sparse"):
                sparse_hits, sparse_error = [], sp_deadline
            else:
                sparse_hits, sparse_error = sp_out
            trace["stage_ms"][stage_key] = round(
                (time.perf_counter() - stage_start) * 1000, 3
            )
            trace["channels"][stage_key] = len(sparse_hits)
            if trace["bench"] is not None:
                trace["bench"]["channel_candidates"][stage_key] = [
                    {"id": _bid, "score": h.get("score")}
                    for h in sparse_hits
                    if (_bid := _bench_hit_id(h)) is not None
                ]
            if sparse_error:
                trace["sparse_errors"].append({
                    "branch": branch_name,
                    "error": sparse_error,
                })
            hit_lists.append(sparse_hits)
            weights.append(branch_weight * channel_weights["sparse"])
            labels.append(stage_key)
            if _post_exhausted(stage_key + ".post"):
                return _partial(hit_lists)
        if branch_name == "raw":
            raw_branch_s = time.perf_counter() - branch_start

    # SQ-2 eligibility at the candidate-list level: every channel list is
    # filtered by the same resolver BEFORE fusion, so the legacy pool
    # backfill and every degraded return below can never reintroduce a raw
    # the fused path would drop.
    if hit_lists:
        _union_ids = sorted({
            int(h.get("raw_turn_id") or 0)
            for _l in hit_lists for h in _l if h.get("raw_turn_id")
        })
        if _union_ids:
            _serving = _track_resolve(conn, _union_ids, track_scope)
            hit_lists = [
                [h for h in _l
                 if not h.get("raw_turn_id")
                 or _serving.get(int(h.get("raw_turn_id") or 0)) is not None]
                for _l in hit_lists
            ]
            trace["track_scope"] = {
                "tracks": list((track_scope or {}).get("tracks") or []),
                "corpus_view": (track_scope or {}).get("corpus_view"),
            }
    if _post_exhausted("rrf"):
        return _partial(hit_lists)
    try:
        from clm_lib.embed import rrf_fuse as _rrf_fuse
        fuse_start = time.perf_counter()
        hits = _rrf_fuse(
            *hit_lists,
            k=60,
            top_k=candidate_k,
            weights=weights,
            labels=labels,
        )
        trace["stage_ms"]["rrf"] = round(
            (time.perf_counter() - fuse_start) * 1000, 3
        )
    except Exception as fuse_exc:
        trace["rrf_fallback"] = (
            f"{type(fuse_exc).__name__}: {fuse_exc}"
        )
        hits = merge_hits(*hit_lists, top_k=candidate_k)
    if _post_exhausted("post_fuse"):
        return _partial([hits])
    if trace["bench"] is not None:
        trace["bench"]["rrf_fused"] = [
            _bid for h in hits if (_bid := _bench_hit_id(h)) is not None
        ]
    if _env_flag("CLM_ASKFIX_S03", False) and (zones or subzones):
        # S03 fold (D13): record the raw_turns existence decision for the
        # requested zones. Record-only: the pre-pool filter below applies
        # the same kept set via resolve_existing_zones inside
        # filter_hits_by_zone (same helper, same data).
        _kept, _dropped, _null_rows = resolve_existing_zones(conn, zones)
        trace["zone_existence"] = {
            "requested": list(zones),
            "applied": _kept,
            "dropped_nonexistent": _dropped,
            "null_zone_rows": _null_rows,
        }
    if hits:
        if zones or subzones:
            zone_start = time.perf_counter()
            hits = filter_hits_by_zone(conn, hits, zones, subzones)
            trace["stage_ms"]["zone_filter"] = round(
                (time.perf_counter() - zone_start) * 1000, 3
            )
            trace["zone_filter_pre_pool"] = True
        # P1b Lever A pool-size gate (2026-08-10): P1a lifted recall to 0.726
        # but re-bucket showed C_pool_cutoff=12 deterministic misses where the
        # gold sat at rrf_fused rank 31-88 and was cut by the pool-30 bound.
        # CLM_POOL_SIZE selects the rerank pool bound: default "30" is
        # byte-identical to P1a; "50" widens the pool so a gold at fused
        # rank 31-50 can enter the reranker. Values outside {30,50} fall back
        # to 30. Served top_k and candidate-gen/RRF weights are unchanged.
        try:
            _pool_size_cfg = int(str(os.environ.get("CLM_POOL_SIZE", "30") or "30").strip())
        except (TypeError, ValueError):
            _pool_size_cfg = 30
        _cfg_pool = _pool_size_cfg if _pool_size_cfg in (30, 50) else 30
        # R1-h / P2-#4: never cut the rerank pool below served top_k.
        # Default live (top_k 1–10, pool 30/50) is byte-identical.
        _RERANK_TOPN = max(int(top_k or 0), _cfg_pool)
        # P0 pool-mode gate (2026-08-10): re-bucket of 73 deterministic misses
        # showed C_pool_cutoff 41/56% — gold was inside rrf_fused but was evicted
        # from the rerank pool because the pool was built in channel baseline
        # order (fts→semantic→schema→hash) + a sparse reserve, not in rrf_fused
        # order. Default is now "rrf" (pool = deduplicated rrf_fused[:30]);
        # CLM_POOL_MODE=legacy restores the pre-fix channel-order + sparse
        # reserve behaviour for one-step rollback. Read lazily so tests can
        # toggle per-call via monkeypatch.setenv.
        _pool_mode = str(os.environ.get("CLM_POOL_MODE", "rrf") or "rrf").strip().lower()
        if _pool_mode not in ("rrf", "legacy"):
            _pool_mode = "rrf"
        trace["pool_mode"] = _pool_mode
        # SQ-2 pool-layer cap: with a draft opt-in, at most floor(pool/3)
        # draft hits may enter the rerank pool. corpus_view disables caps
        # (it measures; it does not serve).
        if track_scope and not track_scope.get("corpus_view") and "draft" in (track_scope.get("tracks") or []):
            _pool_draft_ids = _track_draft_ids(conn, hits, track_scope)
            if _pool_draft_ids:
                hits = _cap_draft_hits(hits, _pool_draft_ids, _RERANK_TOPN // 3)
        # Build the legacy rerank pool without sparse candidates.  Keeping this
        # channel order isolated makes CLM_SPARSE=0 byte-for-byte equivalent in
        # membership and ordering to the pre-reservation production behavior.
        _baseline_order = {"fts": 0, "semantic": 1, "schema": 2, "hash_vector": 3}
        _baseline_seen: set[int] = set()
        _baseline_pool: list[dict[str, Any]] = []
        for _li in sorted(
            (
                i for i in range(len(hit_lists))
                if str(labels[i]).split(".")[-1] != "sparse"
            ),
            key=lambda i: _baseline_order.get(str(labels[i]).split(".")[-1], 9),
        ):
            for _h in hit_lists[_li]:
                try:
                    _hid = int(_h["id"])
                except Exception:
                    continue
                if _hid not in _baseline_seen:
                    _baseline_seen.add(_hid)
                    _baseline_pool.append(_h)
                    if len(_baseline_pool) >= _RERANK_TOPN:
                        break
            if len(_baseline_pool) >= _RERANK_TOPN:
                break
        # S13 (flag CLM_ASKFIX_S13): filter the baseline pool BEFORE
        # backfill/legacy construction. The pre-pool filter above (:995)
        # only sees the fused list; the rrf-mode backfill (:1083-1091)
        # and the legacy pool (:1117, incl. the sparse fill below) draw
        # from this unfiltered pool. Filtering once here closes all
        # three entries; the post-pool filter (:1451, unconditional when
        # the flag is on) remains the defense-in-depth. Flag off =
        # byte-identical legacy behavior. Idempotent: the filter is a
        # pure selection (F4 probe, Step 0).
        if _env_flag("CLM_ASKFIX_S13", False) and (zones or subzones):
            _pool_before = len(_baseline_pool)
            _baseline_pool = filter_hits_by_zone(
                conn, _baseline_pool, zones, subzones
            )
            trace["zone_filter_pool_source"] = {
                "before": _pool_before,
                "after": len(_baseline_pool),
            }
        if _pool_mode == "rrf":
            # rrf_fuse already returns one row per chunk id (best original
            # score kept) sorted by fused RRF score desc, so hits[:30] IS the
            # deduplicated rrf_fused top-30 — the occurrence with the highest
            # fusion rank is preserved by construction. We still dedup
            # defensively (canonical chunk id, first-occurrence-wins) so a
            # future upstream regression cannot silently re-introduce dupes
            # into the pool. When the fused list is shorter than the pool we
            # backfill from the legacy channel-union (skipping ids already
            # present, never replacing an rrf_fused occupant) so the reranker
            # still sees a full 30-doc pool on sparse corpora.
            _cand: list[dict[str, Any]] = []
            _in_pool: set[int] = set()
            for _h in hits:
                if len(_cand) >= _RERANK_TOPN:
                    break
                try:
                    _hid = int(_h["id"])
                except Exception:
                    continue
                if _hid in _in_pool:
                    continue
                _in_pool.add(_hid)
                _cand.append(_h)
            if len(_cand) < _RERANK_TOPN:
                for _h in _baseline_pool:
                    if len(_cand) >= _RERANK_TOPN:
                        break
                    _hid = int(_h["id"])
                    if _hid in _in_pool:
                        continue
                    _in_pool.add(_hid)
                    _cand.append(_h)
            # Telemetry parity with legacy mode: report how many sparse-channel
            # candidates made it into the rrf-driven pool without any reserve.
            _sparse_ids: set[int] = set()
            _sparse_retrieved_rrf = 0
            for _li, _label in enumerate(labels):
                if str(_label).split(".")[-1] != "sparse":
                    continue
                _sparse_retrieved_rrf += len(hit_lists[_li])
                for _h in hit_lists[_li]:
                    try:
                        _sparse_ids.add(int(_h["id"]))
                    except Exception:
                        continue
            trace["sparse_admission"] = {
                "retrieved": _sparse_retrieved_rrf,
                "sparse_only_available": 0,
                "sparse_only_admitted": 0,
                "sparse_in_final_top_k": 0,
                "baseline_displacement": 0,
                "pool_mode": "rrf",
                "sparse_in_pool": sum(
                    1 for _h in _cand if int(_h["id"]) in _sparse_ids
                ),
            }
        else:
            _cand = list(_baseline_pool)
            _sparse_ids = set()
            if _env_flag("CLM_SPARSE", True):
                _sparse_by_id: dict[int, tuple[float, dict[str, Any]]] = {}
                _sparse_retrieved = 0
                for _li, _label in enumerate(labels):
                    if str(_label).split(".")[-1] != "sparse":
                        continue
                    _sparse_retrieved += len(hit_lists[_li])
                    for _h in hit_lists[_li]:
                        try:
                            _hid = int(_h["id"])
                            _score = float(_h.get("score", 0.0))
                        except (KeyError, TypeError, ValueError, OverflowError):
                            continue
                        if not (-float("inf") < _score < float("inf")):
                            continue
                        _sparse_ids.add(_hid)
                        if _hid not in _sparse_by_id:
                            _sparse_by_id[_hid] = (_score, _h)
                _sparse_only = sorted(
                    (
                        (_score, _h)
                        for _hid, (_score, _h) in _sparse_by_id.items()
                        if _hid not in _baseline_seen
                    ),
                    key=lambda item: (-item[0], int(item[1]["id"])),
                )
                _sparse_only = [_h for _score, _h in _sparse_only]
                _sparse_admitted = _sparse_only[:5]
                _baseline_head = _baseline_pool[:25]
                _cand = _baseline_head + _sparse_admitted
                _cand.extend(
                    _baseline_pool[len(_baseline_head):
                                   len(_baseline_head) + (_RERANK_TOPN - len(_cand))]
                )
                trace["sparse_admission"] = {
                    "retrieved": _sparse_retrieved,
                    "sparse_only_available": len(_sparse_only),
                    "sparse_only_admitted": len(_sparse_admitted),
                    "sparse_in_final_top_k": 0,
                    "baseline_displacement": max(0, len(_baseline_pool) - len(_cand) + len(_sparse_admitted)),
                    "pool_mode": "legacy",
                }
        if not _cand:
            _cand = hits[:_RERANK_TOPN]
        # SQ-2 pool-layer cap, F-A closure: the fuse-list cap above cannot
        # see drafts that enter via the legacy baseline pool (legacy mode
        # builds _cand straight from the uncapped channel lists) or via
        # rrf-mode backfill from that same baseline pool. Re-apply the
        # pool cap on the FINAL pool, after every mode has built it and
        # after the empty-pool fallback. Denominator: the ACTUAL pool
        # size at this point, len(_cand) before capping -- the fuse cap
        # uses the configured bound _RERANK_TOPN; when the pool is full
        # the two are equal, and for a short pool len(_cand) is the
        # denominator that keeps drafts at <= 1/3 of the pool the
        # reranker really sees. _cap_draft_hits keeps the earliest
        # drafts in current pool order and drops the excess from the
        # tail; main hits are untouched and there is no backfill here.
        # corpus_view disables the cap (it measures; it does not serve),
        # and without a draft opt-in nothing changes.
        if track_scope and not track_scope.get("corpus_view") and "draft" in (track_scope.get("tracks") or []):
            _cand_draft_ids = _track_draft_ids(conn, _cand, track_scope)
            if _cand_draft_ids:
                _cand = _cap_draft_hits(_cand, _cand_draft_ids, len(_cand) // 3)
        # S03 fold (D13): re-apply the zone filter to the FINAL pool. The
        # pre-pool filter above cannot see hits that enter via the legacy
        # baseline pool or via rrf-mode backfill from it (the same leak
        # shape the SQ-2 draft cap above closes for drafts). Without this
        # a folded request can still serve out-of-zone chunks (Step-0
        # repro: 15/30 non-Z1 ids in rerank_input despite the pre-pool
        # filter). Flag-gated; flag off = byte-identical legacy behavior.
        if _env_flag("CLM_ASKFIX_S03", False) and (zones or subzones):
            _pool_before = len(_cand)
            _cand = filter_hits_by_zone(conn, _cand, zones, subzones)
            trace["zone_filter_pool"] = {
                "before": _pool_before,
                "after": len(_cand),
            }
        if trace["bench"] is not None:
            trace["bench"]["rerank_input"] = [
                _bid for h in _cand if (_bid := _bench_hit_id(h)) is not None
            ]
            trace["bench"]["pre_rerank_top5"] = [
                _bid for h in _cand[:5] if (_bid := _bench_hit_id(h)) is not None
            ]
        # Online reranker (fail-open): on success the reranked pool BECOMES the
        # candidate list so finalize ranks it; if the service is down rerank()
        # returns None and the RRF-fused order stands.
        #
        # FixQ-2630 (ISSUE-10): a hard kill-switch. If the reranker process is
        # wedged (e.g. a thread leak leaves it accepting sockets but never
        # answering), every /query would otherwise block on it until the socket
        # timeout and pile threads up in this API. CLM_RERANK_DISABLED=1 skips it
        # entirely and serves the RRF-fused order, which keeps retrieval alive
        # (at some MRR cost) while the reranker is recovered out of band.
        _rerank_disabled = _env_flag("CLM_RERANK_DISABLED", False)
        try:
            if _rerank_disabled:
                # Skip only the reranker network call; the RRF-fused order in
                # `hits` stands and the rest of the pipeline (zone filter,
                # class filter, finalize) runs exactly as in the fail-open path.
                raise _RerankDisabled()
            from clm_lib.rerank import rerank as _online_rerank
            _cand_ids = {int(h["id"]) for h in _cand}
            _min_cache = max(1, len(_cand_ids))
            # S13/J3 Sprint 3 freeze (P0-11 reader switch, PHẢI-DỰNG):
            # CLM_RERANK_CACHE_FROZEN=1 skips the cache read at this
            # call-site; the pool is reranked online as on a cache miss.
            # Default 0 = cache read live (legacy behavior). Reversal =
            # unset the flag (+ restart per P0-8); no code removal.
            if _env_flag("CLM_RERANK_CACHE_FROZEN", False):
                _cached_ranks, _cache_src = {}, "cache_miss"
                trace["rerank_cache_frozen"] = True
            else:
                _cached_ranks, _cache_src = _read_rerank_cache(
                    conn, query, _cand_ids, _min_cache,
                )
            _rstart = time.perf_counter()
            _ranked: list[tuple[int, float]] | None = None
            _rerank_source = _cache_src
            _total = 1
            if _cache_src == "cache_full":
                # Full cache hit: rebuild the ranked list from cache rows that
                # point at the current pool. Rank is 1-based, lower = better;
                # convert to a synthetic descending score so downstream merge
                # logic can treat cache and online rows uniformly.
                # S08 (flag CLM_ASKFIX_S08): the synthetic score is min-max
                # normalized to [0,1] over the EMITTED list (contract
                # section 1.4), so the cache path carries the same scale as
                # the online sigmoid scores. The cache score means rank
                # position mapped to [0,1], not channel evidence (bounded
                # exception, cache path only). Flag off: the legacy N..1
                # synthetic scale is kept byte-identically.
                _sorted_cached = sorted(
                    _cached_ranks.items(), key=lambda kv: (kv[1], kv[0]),
                )
                _total = max(len(_sorted_cached), 1)
                _cand_index_by_id = {int(h["id"]): i for i, h in enumerate(_cand)}
                _ranked = [
                    (_cand_index_by_id[cid], float(_total - pos))
                    for pos, (cid, _rk) in enumerate(_sorted_cached)
                    if cid in _cand_index_by_id
                ]
                if _env_flag("CLM_ASKFIX_S08", False):
                    _norm_values, _norm_info = _cache_minmax_normalize(
                        [_sc for _oi, _sc in _ranked]
                    )
                    _ranked = [
                        (_oi, _nv)
                        for (_oi, _sc), _nv in zip(_ranked, _norm_values)
                    ]
                    trace["cache_minmax"] = dict(_norm_info)
                trace["stage_ms"]["online_rerank"] = round(
                    (time.perf_counter() - _rstart) * 1000, 3
                )
            else:
                # Partial or miss: keep the live fail-open online rerank. We do
                # NOT blend cache rows into the online result, because P3 ranks
                # were computed against an FTS-only pool with Qwen semantics;
                # mixing score scales would corrupt the merge.
                _rtext: dict[int, str] = {}
                from clm_lib.ask_planner import truncate_excerpt
                _rids = [int(h["id"]) for h in _cand]
                for _off in range(0, len(_rids), 500):
                    _b = _rids[_off:_off + 500]
                    _ph = ",".join("?" * len(_b))
                    for _row in conn.execute(
                        "SELECT id, COALESCE(chunk_text,'') FROM rag_chunks "
                        "WHERE id IN (" + _ph + ")", _b,
                    ).fetchall():
                        _rtext[int(_row[0])] = _row[1]
                # S06 joint fix (RC-5 + M-B13 Sprint 2 :8093 leg): keep the 600-char
                # budget; cut at a sentence/word boundary with marker via the choke-point.
                # Sidecar/token leg hooks in here when rerank Sprint 2 builds the endpoint seam.
                _docs = [truncate_excerpt(_rtext.get(int(h["id"]), "") or "", 600) for h in _cand]
                # A3: retain the full pool and the approved rerank allowance,
                # bounded by this request's remaining wall and response reserve.
                _rerank_budget = min(
                    _policy["rerank_s"], max(0.0, _budget_left() - _policy["assembly_s"]),
                )
                if _rerank_budget < 0.5:
                    _ranked = None
                    _rerank_source = "deadline_skipped"
                    trace["deadline_events"].append(
                        {"stage": "online_rerank", "action": "skipped",
                         "budget_left_ms": round(_budget_left() * 1000, 1)})
                else:
                    _ranked = _online_rerank(
                        query, _docs, top_n=len(_docs), timeout=_rerank_budget)
                trace["stage_ms"]["online_rerank"] = round(
                    (time.perf_counter() - _rstart) * 1000, 3
                )
                if _rerank_source == "deadline_skipped":
                    pass
                elif _ranked:
                    _rerank_source = "online_success"
                else:
                    # rerank() collapses every failure into None, so the only way
                    # to distinguish timeout vs transport vs parse vs circuit is
                    # the module-level _last_error it writes before returning.
                    # Read it BEFORE we pick a source tag.
                    import clm_lib.rerank as _rmod_early
                    _last_err = getattr(_rmod_early, "_last_error", None) or ""
                    _last_err_l = str(_last_err).lower()
                    if _ranked is None and (
                        "timeouterror" in _last_err_l or "timed out" in _last_err_l
                    ):
                        _rerank_source = "online_timeout"
                    elif _ranked is None:
                        # circuit_open / http_5xx / results_not_list / JSON parse
                        # / connection refused / anything else: not a timeout.
                        _rerank_source = "online_error"
                    else:
                        # _ranked == [] (empty list) means the call succeeded but
                        # returned no usable rows — treat as error, not timeout.
                        _rerank_source = "online_error"
            if _ranked:
                if trace["bench"] is not None:
                    trace["bench"]["rerank_output"] = [
                        int(_cand[_oi]["id"]) for _oi, _sc in _ranked
                        if 0 <= _oi < len(_cand)
                    ]
                    trace["bench"]["post_rerank_top5"] = (
                        trace["bench"]["rerank_output"][:5]
                    )
                _cand = [dict(h) for h in _cand]
                for _pos, (_oi, _sc) in enumerate(_ranked):
                    if 0 <= _oi < len(_cand):
                        _s05_score = float(_sc)
                        if (
                            _env_flag("CLM_ASKFIX_S05", False)
                            and _rerank_source == "cache_full"
                            and not _env_flag("CLM_ASKFIX_S08", False)
                        ):
                            # S05 boundary: cache-full synthetic scores are
                            # N..1 by construction (:1190-1194); normalize
                            # to (0,1] so the field is [0,1] on both paths.
                            # Online path untouched (server sigmoid [0,1]).
                            # S08: skipped when S08 is on -- S08 already
                            # min-max normalizes the branch values to [0,1];
                            # dividing again would double-scale to [0, 1/N].
                            _s05_score = _s05_score / max(1, _total)
                        _cand[_oi]["online_rerank_score"] = round(_s05_score, 6)
                        _cand[_oi]["online_rerank_pos"] = _pos
                # P1b Lever B rerank-border refinement (2026-08-10): D_rank_gt5=13
                # deterministic misses after P1a; in 8/13 the gold sat at pool
                # (rrf_fused) rank 6-10 but the online reranker did not promote
                # it into the served top-5 (only 1/13 promoted). When
                # CLM_RERANK_BORDER=1 we add a small additive boost to the
                # online_rerank_score of candidates whose pool rank is in
                # [6..10] AND whose rerank position is outside the top-5 (i.e.
                # the reranker did not already place them in the served band).
                # Boost decays linearly with pool rank (0.25 at rank 6 down to
                # 0.05 at rank 10) and is far smaller than the typical top-5
                # rerank score, so it can tip a borderline gold across the
                # cutoff without demoting candidates the reranker correctly
                # placed at rank 1-5 (E protection). Default "0" is
                # byte-identical to P1a. Served top_k is unchanged.
                if _env_flag("CLM_RERANK_BORDER", False):
                    _border_boosted = 0
                    for _pi, _cand_hit in enumerate(_cand):
                        _rrf_rank = _pi + 1  # 1-based pool (rrf_fused) rank
                        if not (6 <= _rrf_rank <= 10):
                            continue
                        _rerank_pos = _cand_hit.get("online_rerank_pos")
                        if _rerank_pos is None:
                            continue
                        if int(_rerank_pos) + 1 <= 5:
                            # Reranker already promoted into the served band;
                            # leave E-style correct placements untouched.
                            continue
                        _boost = 0.05 * (11 - _rrf_rank)
                        _cand_hit["online_rerank_score"] = round(
                            float(_cand_hit.get("online_rerank_score") or 0.0) + _boost, 6,
                        )
                        _border_boosted += 1
                    if _border_boosted:
                        trace.setdefault("rerank_border", {})["boosted"] = _border_boosted
                if _env_flag("CLM_ASKFIX_S05", False):
                    # S05 boundary: clamp AFTER the border boost so a
                    # boosted value can never exceed [0,1] on the
                    # response. Identity for every in-range value.
                    for _s05_hit in _cand:
                        _s05_v = _s05_hit.get("online_rerank_score")
                        if _s05_v is not None:
                            _s05_hit["online_rerank_score"] = round(
                                min(max(float(_s05_v), 0.0), 1.0), 6,
                            )
                hits = _cand
                trace["reranker"] = {
                    "applied": True,
                    "source": _rerank_source,
                    "n": len(_ranked),
                }
            else:
                import clm_lib.rerank as _rmod
                _reason = getattr(_rmod, "_last_error", None)
                # An empty successful response is distinct from transport/model
                # failure: keep fail-open ordering, but make the trace explain it.
                if _ranked == [] and not _reason:
                    _reason = "empty_results"
                trace["reranker"] = {
                    "applied": False,
                    "source": _rerank_source,
                    "reason": _reason,
                    "ndocs": len(_cand),
                }
        except _RerankDisabled:
            # FixQ-2630 (ISSUE-10): reranker turned off by kill-switch. Keep the
            # RRF-fused ordering (hits unchanged) and continue the pipeline.
            trace["reranker"] = {
                "applied": False,
                "source": "disabled",
                "reason": "CLM_RERANK_DISABLED",
            }
        except Exception as _rex:
            trace["reranker"] = {
                "applied": False,
                "source": "online_error",
                "reason": "outer:" + err_type_and_tail(_rex, 150).replace(": ", ":", 1),
            }
        if _post_exhausted("assist_enrich"):
            return _partial([hits])
        try:
            _hid = [int(h["id"]) for h in hits]
            _asc: dict[int, Any] = {}
            for _off in range(0, len(_hid), 500):
                _batch = _hid[_off:_off + 500]
                _ph = ",".join("?" * len(_batch))
                _asc.update({
                    int(r[0]): r[1]
                    for r in conn.execute(
                        "SELECT r.id, d.assist_score FROM rag_chunks r "
                        "LEFT JOIN distilled_points d ON d.id = r.point_id "
                        "WHERE r.id IN (" + _ph + ")", _batch,
                    ).fetchall()
                })
            for _h in hits:
                _h["assist_score"] = _asc.get(int(_h["id"]))
        except Exception:
            pass
        # S13 (flag CLM_ASKFIX_S13): the zone filter ALWAYS runs here
        # (Reading B). The old `if not trace.get("zone_filter_pre_pool"):`
        # skip is deleted: when the pre-pool filter ran AND the fused
        # list was short, backfill/legacy hits entered unfiltered, and
        # the skip let them reach the finalizer. The pre-pool flag is
        # kept as trace/diagnostic only (J4). Double application is
        # idempotent (F4 probe, Step 0). Flag off = legacy skip.
        if _env_flag("CLM_ASKFIX_S13", False) or not trace.get(
            "zone_filter_pre_pool"
        ):
            zone_start = time.perf_counter()
            hits = filter_hits_by_zone(conn, hits, zones, subzones)
            trace["stage_ms"]["zone_filter"] = round(
                (time.perf_counter() - zone_start) * 1000, 3
            )
        # CD-P0-A containment (2026-08-11): retrieval_class filter, feature-
        # gated OFF by default. When CODE_MEMORY_FILTER_ENABLED=0 (default)
        # this block is skipped entirely and the hit list that reaches
        # _finalize_hit_ranking is byte-identical to P1a. When the operator
        # enables the filter, we post-filter the post-zone candidate list by
        # the distilled_points.retrieval_class column joined through
        # rag_chunks.point_id. Policy:
        #   * query intent "conversation" -> keep rows whose class is
        #     "conversation" or "documentation" or "mixed". Code-class rows
        #     are dropped (no code intent detected). The "conversation" intent
        #     is reachable ONLY via an explicit conversational signal; it is
        #     never the default for an unmatched non-empty query.
        #   * query intent "code"          -> keep "code" / "mixed" / "documentation".
        #   * query intent "documentation" -> keep "documentation" / "mixed".
        #   * query intent "mixed" / unset -> keep everything (no filtering).
        #   * legacy rows (retrieval_class='legacy' or NULL) are ALWAYS kept
        #     when CODE_MEMORY_LEGACY_COMPAT=1 (default ON), regardless of
        #     intent. This preserves recall on pre-taxonomy corpora.
        # Intent detection is lexical-only, no LLM, fail-open to "mixed".
        #
        # B-03 fix (2026-08-11): resolve whether the filter is enabled WITHOUT
        # importing clm_lib.code_classifier when it is OFF. The flags-OFF
        # production path must never import, never call the helper module.
        # Read the env var directly here; only import code_classifier inside
        # the enabled branch, and let any ImportError propagate (fail loud,
        # per repo convention) rather than silently degrading to "off".
        if _env_flag("CODE_MEMORY_FILTER_ENABLED", False):
            # Import inside the enabled branch only. An ImportError here is a
            # real misconfiguration (filter enabled but helper missing) and
            # MUST propagate — silently degrading to "off" would mask it.
            _rc_start = time.perf_counter()
            hits, _rc_policy = _filter_retrieval_classes(conn, hits, query)
            _rc_intent = _rc_policy["intent"]
            trace["retrieval_class_filter"] = _rc_policy
            trace["stage_ms"]["retrieval_class_filter"] = round(
                (time.perf_counter() - _rc_start) * 1000, 3
            )
            # CD-P3 containment (2026-08-11): graph-anchored candidate supply,
            # feature-gated OFF by default. This block runs ONLY when ALL of
            # the following hold — belt-and-braces so default flags stay
            # byte-identical to P1a:
            #   * CODE_MEMORY_FILTER_ENABLED=1 (we are already inside the
            #     CD-P0-A gate above — this block is unreachable when the
            #     filter flag is OFF);
            #   * CODE_MEMORY_GRAPH_SUPPLY=1 (new flag, default 0);
            #   * _rc_intent is "code" or "documentation" (mixed/conversation
            #     queries see zero behaviour change).
            # When the gate passes we batch-join the surviving candidate ids
            # to distilled_points.anchor_symbol (the same rag_chunks.point_id
            # join CD-P0-A already uses — NO new schema, NO ToolA call, NO AST
            # rebuild) and additively boost anchored hits' ranking_score via
            # the pure clm_lib.graph_supply.apply_graph_supply helper. The
            # boost is applied BEFORE _finalize_hit_ranking so the existing
            # ranker sorts on the augmented score. The whole block is wrapped
            # fail-open: ANY exception leaves `hits` untouched and retrieval
            # continues as if the feature were OFF.
            _gs_env = str(
                os.environ.get("CODE_MEMORY_GRAPH_SUPPLY", "0") or "0"
            ).strip().lower()
            if _gs_env in ("1", "true", "on", "yes") and _rc_intent in (
                "code", "documentation",
            ):
                try:
                    from clm_lib.graph_supply import (
                        apply_graph_supply as _gs_apply,
                    )
                    _gs_start = time.perf_counter()
                    _gs_ids: list[int] = []
                    for _h in hits:
                        try:
                            _gs_ids.append(int(_h["id"]))
                        except Exception:
                            continue
                    _gs_anchor_by_chunk: dict[int, Any] = {}
                    for _gs_off in range(0, len(_gs_ids), 500):
                        _gs_batch = _gs_ids[_gs_off:_gs_off + 500]
                        if not _gs_batch:
                            continue
                        _gs_ph = ",".join("?" * len(_gs_batch))
                        try:
                            for _gs_row in conn.execute(
                                "SELECT r.id, d.anchor_symbol "
                                "FROM rag_chunks r "
                                "LEFT JOIN distilled_points d "
                                "ON d.id = r.point_id "
                                "WHERE r.id IN (" + _gs_ph + ")",
                                _gs_batch,
                            ).fetchall():
                                _gs_anchor_by_chunk[int(_gs_row[0])] = _gs_row[1]
                        except Exception:
                            # anchor_symbol column missing on a pre-CD-P2 DB:
                            # treat every row as un-anchored (no boost). This
                            # preserves the additive-schema guarantee and is
                            # fail-open by construction.
                            _gs_anchor_by_chunk = {}
                            break
                    _gs_hits, _gs_stats = _gs_apply(
                        hits, _gs_anchor_by_chunk, _rc_intent,
                    )
                    # This route supplies dicts, so graph supply returns dicts.
                    hits = cast(list[dict[str, Any]], _gs_hits)
                    trace["graph_supply"] = _gs_stats
                    trace["stage_ms"]["graph_supply"] = round(
                        (time.perf_counter() - _gs_start) * 1000, 3
                    )
                except Exception as _gs_exc:
                    # Fail-open: never let a graph-supply error break
                    # retrieval. Record a minimal trace marker so operators
                    # can see the block was attempted; hits stay untouched.
                    trace["graph_supply"] = {
                        "applied": False,
                        "intent": _rc_intent,
                        "boosted": 0,
                        "no_anchor": 0,
                        "total": len(hits),
                        "error": (
                            err_type_and_tail(_gs_exc, 150).replace(": ", ":", 1)
                        ),
                    }
        if _post_exhausted("finalize"):
            return _track_final_page(conn, hits[:top_k], top_k, track_scope)
        if _env_flag("CLM_ASKFIX_S07", False):
            # S07: stamp the finalizer-input ordinal (position in the list
            # handed to _finalize_hit_ranking). The 5th sort leg; absent
            # ordinals (direct callers) fall back to the sentinel rule
            # inside the finalizer. Flag-off: no stamp, shapes unchanged.
            for _s07_i, _s07_h in enumerate(hits):
                _s07_h["input_ordinal"] = _s07_i
        hits = _finalize_hit_ranking(hits, query, top_k)
        hits = _track_final_page(conn, hits, top_k, track_scope)
        if "sparse_admission" in trace:
            trace["sparse_admission"]["sparse_in_final_top_k"] = sum(
                1 for _h in hits if int(_h["id"]) in _sparse_ids
            )
    if "reranker" not in trace:
        trace["reranker"] = {
            "applied": False,
            "source": "skipped",
            "reason": "empty_hits",
        }
    return hits

def _semantic_hits(
    conn: Any,
    query: str,
    top_k: int,
    deadline: float | None = None,
    diagnostics: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    """Return semantic hits with an intact raw -> point -> RAG live chain."""
    try:
        from clm_lib.embed import semantic_search as _sem_search

        from clm_lib.retrieval_deadline import _WORKER_DEADLINE
        from clm_lib.ask_planner import truncate_excerpt
        search_options = {}
        limits = [value for value in (deadline, _WORKER_DEADLINE) if value is not None]
        if limits:
            search_options["cold_deadline"] = min(limits)
        if diagnostics is not None:
            search_options["diagnostics"] = diagnostics
        if os.environ.get("CLM_ANN_ENABLED", "0") == "1":
            search_options["use_ann"] = True
        sem_raw = _sem_search(conn, query, top_k, **search_options)
        semantic_note = getattr(sem_raw, "partial_reason", None)
        if not sem_raw:
            return [], semantic_note
        sem_ids = list(dict.fromkeys(int(row["chunk_id"]) for row in sem_raw))
        enriched: dict[int, Any] = {}
        for offset in range(0, len(sem_ids), 500):
            batch = sem_ids[offset:offset + 500]
            placeholders = ",".join("?" * len(batch))
            for row in conn.execute(
                "SELECT r.id, r.raw_turn_id, r.writer, r.project, r.subject, r.subtopic, "
                "r.chunk_text, r.source_path, r.source_line_start, rt.created_at AS rt_created_at, "
                "COALESCE(v.mood, 'neutral') AS mood, "
                "COALESCE(v.priority, 1) AS priority "
                "FROM rag_chunks r "
                "JOIN distilled_points dp ON dp.id = r.point_id "
                "JOIN raw_turns rt ON rt.id = r.raw_turn_id "
                "LEFT JOIN vector_chunks v ON v.chunk_id = r.id AND " + _live_deleted_at("v") + " "
                "WHERE r.id IN (" + placeholders + ") "
                "AND " + _live_deleted_at("r") + " AND " + _live_deleted_at("dp") + " AND " + _live_deleted_at("rt"),
                batch,
            ).fetchall():
                enriched[int(row["id"])] = row
        hits: list[dict[str, Any]] = []
        for sem_row in sem_raw:
            chunk_id = int(sem_row["chunk_id"])
            row = enriched.get(chunk_id)
            if row is None:
                continue
            hit = {
                "id": chunk_id,
                "raw_turn_id": int(row["raw_turn_id"]),
                "score": float(sem_row["score"]),
                "source": "semantic",
                "writer": row["writer"],
                "project": row["project"],
                "subject": row["subject"],
                "subtopic": truncate_excerpt(clean_space(row["subtopic"]), 180),
                "snippet": truncate_excerpt(clean_space(row["chunk_text"]), 700),
                "source_ref": f"{row['source_path']}:{row['source_line_start']}",
                "source_path": row["source_path"],
                "source_line_start": row["source_line_start"],
                "mood": row["mood"],
                "created_at": row["rt_created_at"],
                "priority": int(row["priority"] or 1),
            }
            # S12 carry-through (D-S12-1): chunk_id rides the live path so
            # _hit_key's field-name namespacing separates rag ids from raw
            # ids. Flag-off leaves the legacy shape byte-identical.
            if _env_flag("CLM_ASKFIX_S12", False):
                hit["chunk_id"] = chunk_id
            hits.append(hit)
        return hits, semantic_note
    except Exception as exc:
        return [], f"{type(exc).__name__}: {exc}"


# CD-P0-A containment (2026-08-11): query-intent detection for the feature-
# gated retrieval_class filter. Lexical only, fail-open to "mixed" so a query
# that matches no signal is never filtered. All keywords are lowercase ASCII
# plus a small Vietnamese subset; the regex is anchored on word boundaries so
# substrings ("codebase" inside "encoded") do not trigger.
_QUERY_INTENT_CODE_RE = re.compile(
    r"\b(def|class|import|function|method|traceback|stack\s*trace|exception|"
    r"bug|fix|refactor|regex|sql|select\s+\w+\s+from|insert\s+into|update\s+\w+\s+set|"
    r"delete\s+from|create\s+table|typescript|javascript|python|java|golang|rust|"
    r"c\+\+|csharp|\.py\b|\.js\b|\.ts\b|\.java\b|\.go\b|\.rs\b|"
    r"lỗi\s*code|sửa\s*code|hàm|lớp|biến|stacktrace)\b",
    re.I,
)
_QUERY_INTENT_DOC_RE = re.compile(
    r"\b(doc|docs|documentation|readme|brief|plan|spec|design\s*doc|adr|"
    r"tài\s*liệu|kế\s*hoạch|đặc\s*tả)\b",
    re.I,
)

# Vision query-time (2026-08-18): cap images per /ask turn. Each image costs a
# full CLIP encode plus ~1k prompt tokens on :8088, so an unbounded list would
# let one request monopolise the single-slot llama-server.
_ASK_MAX_IMAGES = 4


def _detect_query_intent(query: str) -> str:
    """Return one of 'code' | 'documentation' | 'mixed'.

    NOTE: this function NEVER returns 'conversation'. The 'conversation'
    label exists only as an allowlist policy input consumed by
    _retrieval_class_allowlist when an upstream caller passes it explicitly.
    No conversational detector is currently wired here; a future explicit
    conversational signal (dedicated regex) MAY re-introduce 'conversation'
    as an opt-in intent — it must NOT be the default for an unmatched query.

    Priority among the returned labels: code > documentation > mixed. A
    query that hits BOTH code and doc signals is treated as 'mixed' (no
    filter) — choosing one would silently drop the other class.

    Fail-open semantics (B-01 fix, 2026-08-11): empty / whitespace-only
    queries return 'mixed', and an unmatched non-empty query ALSO returns
    'mixed'. Returning 'conversation' as the unmatched default contradicted
    the fail-open contract: it applied the restrictive conversation
    allowlist {"conversation","documentation","mixed"} and silently dropped
    'code'-class rows for ordinary ambiguous queries — exactly the recall-
    loss the fail-open design was meant to prevent. Failing open to 'mixed'
    disables filtering so the flag is a strict no-op for ambiguous queries."""
    q = (query or "").strip()
    if not q:
        return "mixed"
    has_code = bool(_QUERY_INTENT_CODE_RE.search(q))
    has_doc = bool(_QUERY_INTENT_DOC_RE.search(q))
    if has_code and has_doc:
        return "mixed"
    if has_code:
        return "code"
    if has_doc:
        return "documentation"
    # Fail-open default: an unmatched non-empty query is NOT conversational
    # by default. Returning "mixed" disables filtering so the flag is a
    # strict no-op for ambiguous queries — the safe, recall-preserving
    # containment posture.
    return "mixed"


def _retrieval_class_allowlist(intent: str) -> frozenset[str]:
    """Map a query intent to the set of retrieval_class values admitted.

    'legacy' is intentionally NOT in any of these sets — legacy admission is
    governed separately by CODE_MEMORY_LEGACY_COMPAT so the policy can be
    toggled without editing the allowlists. 'mixed' intent returns all non-
    legacy classes (i.e. no effective filter)."""
    if intent == "code":
        return frozenset({"code", "mixed", "documentation"})
    if intent == "documentation":
        return frozenset({"documentation", "mixed"})
    if intent == "conversation":
        return frozenset({"conversation", "documentation", "mixed"})
    # "mixed" or unknown intent — admit every taxonomy class (legacy still
    # handled separately by the legacy-compat flag).
    return frozenset({"conversation", "code", "documentation", "mixed"})


def _literal_anchors(query: str) -> tuple[list[str], list[str]]:
    """Extract exact phrases and identifier-like anchors for a small rank boost."""
    phrases = [
        clean_space(value).casefold()
        for value in re.findall(r'"([^"]{2,})"', query or "")
        if clean_space(value)
    ]
    tokens = re.findall(r"[\w./:+@#%\\-]+", query or "", flags=re.UNICODE)
    identifiers: list[str] = []
    for token in tokens:
        has_signal = (
            any(ch.isdigit() for ch in token)
            or any(ch in "./:+@#%\\-" for ch in token)
            or (any(ch.islower() for ch in token) and any(ch.isupper() for ch in token))
        )
        key = token.casefold()
        if has_signal and len(key) >= 2 and key not in identifiers:
            identifiers.append(key)
    return phrases[:4], identifiers[:12]


def _finalize_hit_ranking(
    hits: list[dict[str, Any]],
    query: str,
    top_k: int,
    *,
    max_per_raw_turn: int = 2,
) -> list[dict[str, Any]]:
    """Apply literal boosts and keep one raw turn from flooding the answer."""
    phrases, identifiers = _literal_anchors(query)
    try:
        _rec_max = float(os.environ.get("CLM_RECENCY_BOOST", "0.02") or 0.02)
    except (TypeError, ValueError):
        _rec_max = 0.02
    try:
        _hl = float(os.environ.get("CLM_RECENCY_HALFLIFE_DAYS", "30") or 30)
    except (TypeError, ValueError):
        _hl = 30.0
    _hl = _hl if _hl > 0 else 30.0
    from datetime import datetime as _rdt

    def _priority_of(hit: dict[str, Any]) -> int:
        try:
            return int(hit.get("priority") or 1)
        except (TypeError, ValueError):
            return 1

    for hit in hits:
        haystack = " ".join(
            str(hit.get(key) or "")
            for key in ("subject", "subtopic", "snippet", "project", "source_ref")
        ).casefold()
        phrase_hits = [phrase for phrase in phrases if phrase in haystack]
        identifier_hits = [identifier for identifier in identifiers if identifier in haystack]
        rerank_rank = int(hit.get("rerank_rank") or 0)
        rank_score = float(hit.get("rrf_score") or 0.0)
        online_rerank = hit.get("online_rerank_score")
        if online_rerank is not None:
            # Local Qwen3 reranker is the dominant relevance signal when present
            # (0..1); RRF order and literal boosts act as tie-breakers below.
            rank_score += float(online_rerank)
        rank_score += 0.018 * len(phrase_hits)
        rank_score += 0.006 * len(identifier_hits)
        if rerank_rank > 0:
            rank_score += 0.015 / rerank_rank
        # Recency boost (2026-08-18, Anh): when several memories are similarly
        # relevant, newer knowledge should surface first — the store has no
        # supersede-by-recency at cleanup, so a stale fact otherwise outranks the
        # current one forever. Exponential decay by age (half-life ~30d), capped
        # at +0.02 (~one literal-phrase hit) so it breaks ties without overriding
        # a genuinely more relevant older memory. Tunable via CLM_RECENCY_BOOST
        # (max, default 0.02) and CLM_RECENCY_HALFLIFE_DAYS (default 30); set the
        # max to 0 to disable.
        if _rec_max > 0:
            _ca = hit.get("created_at")
            if _ca:
                try:
                    _age_days = max(0.0, (time.time() - _rdt.fromisoformat(str(_ca)).timestamp()) / 86400.0)
                    rank_score += _rec_max * (0.5 ** (_age_days / _hl))
                except (ValueError, OverflowError, OSError, TypeError):
                    pass
        hit["literal_phrase_matches"] = phrase_hits
        hit["identifier_matches"] = identifier_hits
        hit["ranking_score"] = round(rank_score, 6)
    if _env_flag("CLM_ASKFIX_S07", False):
        # S07 total-order key: (ranking_score desc, rrf_score desc,
        # priority desc, id asc, input ordinal asc). Id = first present
        # field per _ID_FIELDS, str-normalized; missing id -> slot-(7)
        # sentinel (score_contract.md). Missing ordinal -> max+1
        # (empty set -> 0). Stable sort; equal full keys keep input order.
        from clm_lib.ask_planner import _ID_FIELDS

        _S07_ID_SENTINEL = "\U0010FFFF"
        _ordinals = [
            hit["input_ordinal"]
            for hit in hits
            if isinstance(hit.get("input_ordinal"), int)
            and not isinstance(hit.get("input_ordinal"), bool)
        ]
        _ordinal_sentinel = (max(_ordinals) + 1) if _ordinals else 0

        def _s07_id_leg(hit):
            for _field in _ID_FIELDS:
                _v = hit.get(_field)
                if _v is not None and str(_v) != "":
                    return str(_v)
            return _S07_ID_SENTINEL

        def _s07_ordinal_leg(hit):
            _o = hit.get("input_ordinal")
            if isinstance(_o, int) and not isinstance(_o, bool):
                return _o
            return _ordinal_sentinel

        hits.sort(
            key=lambda hit: (
                -float(hit.get("ranking_score") or 0.0),
                -float(hit.get("rrf_score") or 0.0),
                -_priority_of(hit),
                _s07_id_leg(hit),
                _s07_ordinal_leg(hit),
            ),
        )
    else:
        hits.sort(
            key=lambda hit: (
                float(hit.get("ranking_score") or 0.0),
                float(hit.get("rrf_score") or 0.0),
                _priority_of(hit),
            ),
            reverse=True,
        )
    # Result cleanliness (2026-08-14): collapse near-duplicate / duplicate-value
    # hits and drop meaningless (too-short) ones so the returned list is clean.
    # The corpus carries many near-identical chunks (high-overlap distilled points
    # from repeated council/session turns); without this, top_k fills with echoes
    # of the same content. Hits are already sorted by ranking_score above, so we
    # keep the HIGHEST-ranked member of each duplicate group and let the freed
    # slots surface genuinely distinct results. Env-gated CLM_RESULT_DEDUP
    # (default ON); fully fail-open (any error on a hit => it is kept, never
    # dropped by a dedup bug).
    try:
        _dedup_on = str(os.environ.get("CLM_RESULT_DEDUP", "1") or "1").strip().lower() \
            not in ("0", "false", "off", "no")
    except Exception:
        _dedup_on = True

    def _has_provenance(hit: dict[str, Any]) -> bool:
        """A short hit is still valid when it can be traced back to real memory."""
        for _k in ("point_id", "anchor_symbol", "source_ref", "raw_turn_id"):
            _v = hit.get(_k)
            if _v not in (None, "", 0, "0"):
                return True
        return False

    _DEDUP_JACCARD = 0.85
    selected: list[dict[str, Any]] = []
    raw_counts: dict[int, int] = {}
    _seen_points: set[int] = set()
    _kept_toksets: list[frozenset] = []
    for hit in hits:
        raw_id = int(hit.get("raw_turn_id") or 0)
        if raw_id and raw_counts.get(raw_id, 0) >= max_per_raw_turn:
            continue
        _pid = 0
        _toks = None
        if _dedup_on:
            try:
                _sig = " ".join(
                    str(hit.get(_k) or "")
                    for _k in ("subtopic", "snippet", "subject")
                ).casefold()
                _sig = re.sub(r"\s+", " ", _sig).strip()
                if not _sig and not _has_provenance(hit):
                    # Empty, untraceable placeholders are noise. A non-empty hit
                    # must never be dropped solely because it is shorter than an
                    # arbitrary character threshold (for example "foo()" or "x").
                    continue
                _pid = int(hit.get("point_id") or 0)
                if _pid and _pid in _seen_points:
                    continue  # duplicate value: same distilled point already kept
                _toks = frozenset(re.findall(r"\w+", _sig))
                if _toks and any(
                    (len(_toks & _kt) / len(_toks | _kt)) >= _DEDUP_JACCARD
                    for _kt in _kept_toksets
                ):
                    continue  # near-duplicate text of an already-selected hit
            except Exception:
                _pid = 0
                _toks = None
        selected.append(hit)
        if raw_id:
            raw_counts[raw_id] = raw_counts.get(raw_id, 0) + 1
        if _dedup_on:
            if _pid:
                _seen_points.add(_pid)
            if _toks:
                _kept_toksets.append(_toks)
        if len(selected) >= top_k:
            break
    return selected


def handle_observability(body: dict[str, Any]) -> dict[str, Any]:
    api = _bind_api_globals()
    from pathlib import Path
    from clm_lib.observability import snapshot
    return snapshot(Path(api.HOME))


def handle_provenance(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    from clm_lib.observability import provenance, utc_now
    import sqlite3
    conn = None
    try:
        conn = connect_readonly()
        conn.execute("PRAGMA busy_timeout=750")
        return provenance(conn, body)
    except sqlite3.Error as exc:
        return {"ok": False, "result": "provenance", "read_only": True,
                "partial": True, "generated_at": utc_now(), "items": [],
                "measured": {"sample": 0, "resolved": 0, "failed": 0},
                "degraded": ["provenance_unavailable:" + err_type_and_tail(exc, 160)]}
    finally:
        if conn is not None:
            conn.close()


# One explicit request-time scan of the DB at a time, across every route that offers
# one: a second heavy scan of the HDD under nightly I/O only queues behind the first.
_REQUEST_SCAN = threading.Lock()


def _scan_budget(body: dict[str, Any]) -> float:
    try:
        value = float(body.get("budget_s", 30.0))
    except (TypeError, ValueError):
        return 30.0
    return max(1.0, min(120.0, value)) if value == value and abs(value) != float("inf") else 30.0


def _request_scan(kind: str, body: dict[str, Any], scan: Any) -> dict[str, Any]:
    """Run an explicit `scan: true` read single-flight inside its budget (1-120 s, default 30)."""
    if not _REQUEST_SCAN.acquire(blocking=False):
        return {"ok": False, "result": kind, "status": "degraded",
                "read_only": True, "reason": "request_scan_in_progress"}
    try:
        return scan(body, _scan_budget(body))
    finally:
        _REQUEST_SCAN.release()


def _scan_connect(budget_s: float) -> Any:
    """Read-only connection that SQLite interrupts once `budget_s` has elapsed."""
    deadline = time.monotonic() + budget_s
    conn = connect_readonly()
    conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
    return conn


def _scan_budget_exhausted(kind: str, exc: BaseException, budget_s: float) -> dict[str, Any] | None:
    # An exhausted budget is not a data fault: the scan did not finish, so it proves
    # neither health nor failure.
    import sqlite3 as _sq

    if isinstance(exc, _sq.OperationalError) and "interrupt" in str(exc).lower():
        return {"ok": False, "result": kind, "status": "degraded", "read_only": True,
                "reason": "request_scan_budget_exhausted", "budget_s": budget_s}
    return None


def handle_maintenance_diagnostics(body):
    """Dashboard polls get the publisher's memory-only snapshot: no poll scans the DB.

    `scan: true` (JSON true only) is the explicit maintenance probe: FK, orphan,
    coverage, contamination and opt-in integrity checks. It runs inside the
    request-scan budget, so the HDD DB under nightly I/O answers degraded instead of
    holding the request past 110 s (STAB-275b).
    """
    _bind_api_globals()
    body = body if isinstance(body, dict) else {}
    if body.get("scan") is not True:
        from clm_lib.dashboard_publisher import get_publisher
        return get_publisher(HOME, DB_PATH).read("maintenance_diagnostics", body)
    return _request_scan("maintenance_diagnostics", body, _maintenance_scan)


def _maintenance_scan(body: dict[str, Any], budget_s: float) -> dict[str, Any]:
    """Read-only integrity, zone, coverage, and review diagnostics."""
    import sqlite3 as _sq

    try:
        sample_limit = max(0, min(100, int(body.get("samples", 20))))
    except (TypeError, ValueError):
        sample_limit = 20
    want_integrity = bool(body.get("integrity_check"))
    conn = _scan_connect(budget_s)
    try:
        conn.row_factory = _sq.Row
        conn.execute("PRAGMA query_only=ON")

        def columns(table: str) -> set[str]:
            return {str(row[1]) for row in conn.execute("PRAGMA table_info(%s)" % table)}

        def table_exists(table: str) -> bool:
            return conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name=?", (table,)
            ).fetchone() is not None

        def live_where(table: str, alias: str = "") -> str:
            prefix = (alias + ".") if alias else ""
            return "COALESCE(%sdeleted_at,'')=''" % prefix if "deleted_at" in columns(table) else "1=1"

        required = ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks")
        missing_tables = [table for table in required if not table_exists(table)]
        if missing_tables:
            return {
                "ok": False, "result": "maintenance_diagnostics", "status": "degraded",
                "read_only": True, "query_only": True,
                "schema_issues": ["required table missing: %s" % table for table in missing_tables],
            }

        counts = {
            table: int(conn.execute(
                "SELECT COUNT(*) FROM %s WHERE %s" % (table, live_where(table))
            ).fetchone()[0])
            for table in required
        }
        raw_cols = columns("raw_turns")
        zone_expr = "COALESCE(NULLIF(TRIM(rt.zone),''),'unknown_source')" if "zone" in raw_cols else "'unknown_source'"
        zone_rows = [dict(row) for row in conn.execute(
            "SELECT %s AS zone, COUNT(*) AS raw_turns FROM raw_turns rt WHERE %s GROUP BY 1 ORDER BY 1"
            % (zone_expr, live_where("raw_turns", "rt"))
        )]
        source_expr = "COALESCE(NULLIF(TRIM(rt.writer),''),'unknown_source')" if "writer" in raw_cols else "'unknown_source'"
        sources = [dict(row) for row in conn.execute(
            "SELECT %s AS source, COUNT(*) AS raw_turns FROM raw_turns rt WHERE %s GROUP BY 1 ORDER BY raw_turns DESC"
            % (source_expr, live_where("raw_turns", "rt"))
        )]

        dp_cols = columns("distilled_points")
        eligible_predicates = [live_where("distilled_points", "dp")]
        if "vector_eligible" in dp_cols:
            eligible_predicates.append("COALESCE(dp.vector_eligible,1)=1")
        eligible_where = " AND ".join(eligible_predicates)
        eligible = int(conn.execute(
            "SELECT COUNT(*) FROM distilled_points dp WHERE " + eligible_where
        ).fetchone()[0])
        with_rag = int(conn.execute(
            "SELECT COUNT(DISTINCT dp.id) FROM distilled_points dp JOIN rag_chunks rc ON rc.point_id=dp.id "
            "WHERE %s AND %s" % (eligible_where, live_where("rag_chunks", "rc"))
        ).fetchone()[0])
        rag_live = counts["rag_chunks"]
        # rag_to_vector measures the PRIMARY semantic retrieval store (bge-m3,
        # vector_chunks_semantic) that backs semantic search and covers ~all live chunks.
        # The legacy `vector_chunks` (v1) and the hybrid `vector_chunks_v2` index only a
        # narrow subset, so reading them here reported a false ~8% coverage while retrieval
        # was actually ~99% healthy.
        vtable = "vector_chunks_semantic" if table_exists("vector_chunks_semantic") else "vector_chunks"
        vector_cols = columns(vtable)
        vector_chunk_key = "chunk_id" if "chunk_id" in vector_cols else (
            "rag_chunk_id" if "rag_chunk_id" in vector_cols else None
        )
        if vector_chunk_key:
            with_vector = int(conn.execute(
                "SELECT COUNT(DISTINCT rc.id) FROM rag_chunks rc JOIN %s vc ON vc.%s=rc.id "
                "WHERE %s AND %s" % (vtable, vector_chunk_key, live_where("rag_chunks", "rc"),
                                      live_where(vtable, "vc"))
            ).fetchone()[0])
        else:
            with_vector = 0
        raw_with_distilled = int(conn.execute(
            "SELECT COUNT(DISTINCT rt.id) FROM raw_turns rt JOIN distilled_points dp ON dp.raw_turn_id=rt.id "
            "WHERE %s AND %s" % (live_where("raw_turns", "rt"), live_where("distilled_points", "dp"))
        ).fetchone()[0])

        def metric(numerator: int, denominator: int, threshold: float) -> dict[str, Any]:
            ratio = (numerator / denominator) if denominator else None
            return {
                "numerator": numerator, "denominator": denominator, "ratio": ratio,
                "threshold": threshold,
                "status": "unknown" if ratio is None else ("healthy" if ratio >= threshold else "degraded"),
            }

        thresholds = {"raw_to_distilled": 0.90, "distilled_to_rag": 0.90, "rag_to_vector": 0.90}
        if isinstance(body.get("thresholds"), dict):
            for key in thresholds:
                try:
                    thresholds[key] = max(0.0, min(1.0, float(body["thresholds"].get(key, thresholds[key]))))
                except (TypeError, ValueError):
                    pass
        coverage = {
            "raw_to_distilled": metric(raw_with_distilled, counts["raw_turns"], thresholds["raw_to_distilled"]),
            "distilled_to_rag": metric(with_rag, eligible, thresholds["distilled_to_rag"]),
            "rag_to_vector": metric(with_vector, rag_live, thresholds["rag_to_vector"]),
        }

        orphan_rag = int(conn.execute(
            "SELECT COUNT(*) FROM rag_chunks rc LEFT JOIN distilled_points dp "
            "ON dp.id=rc.point_id AND %s WHERE %s AND dp.id IS NULL" % (
                live_where("distilled_points", "dp"), live_where("rag_chunks", "rc"))
        ).fetchone()[0])
        orphan_distilled = int(conn.execute(
            "SELECT COUNT(*) FROM distilled_points dp LEFT JOIN raw_turns rt "
            "ON rt.id=dp.raw_turn_id AND %s WHERE %s AND rt.id IS NULL" % (
                live_where("raw_turns", "rt"), live_where("distilled_points", "dp"))
        ).fetchone()[0])
        unknown_source = sum(int(row["raw_turns"]) for row in zone_rows if row["zone"] == "unknown_source")
        zone_index_orphans = 0
        if table_exists("zone_index"):
            zone_index_orphans = int(conn.execute(
                "SELECT COUNT(*) FROM zone_index zi LEFT JOIN raw_turns rt ON rt.id=zi.raw_turn_id WHERE rt.id IS NULL"
            ).fetchone()[0])

        integrity_rows = ["skipped"]
        if want_integrity:
            integrity_rows = [str(row[0]) for row in conn.execute("PRAGMA integrity_check")]
        fk_count = 0
        fk_rows = []
        for row in conn.execute("PRAGMA foreign_key_check"):
            fk_count += 1
            if len(fk_rows) < sample_limit:
                fk_rows.append(dict(row))
        review_counts = {}
        accepted = 0
        if table_exists("review_queue"):
            review_counts = {str(row[0]): int(row[1]) for row in conn.execute(
                "SELECT status,COUNT(*) FROM review_queue GROUP BY status"
            )}
            accepted = review_counts.get("applied", 0)
        schema_issues = [] if vector_chunk_key else ["vector_chunks has no chunk reference column"]
        failure_reasons = []
        if want_integrity and integrity_rows != ["ok"]:
            failure_reasons.append("integrity_check_failed")
        if fk_count > 0:
            failure_reasons.append("foreign_key_violations=%d" % fk_count)
        if orphan_rag > 0:
            failure_reasons.append("orphan_rag_chunks=%d" % orphan_rag)
        if orphan_distilled > 0:
            failure_reasons.append("orphan_distilled_points=%d" % orphan_distilled)
        if zone_index_orphans > 0:
            failure_reasons.append("orphan_zone_index=%d" % zone_index_orphans)
        failures = bool(failure_reasons)
        degraded_coverage = any(item["status"] == "degraded" for item in coverage.values())
        empty_db = all(int(counts.get(table, 0) or 0) == 0 for table in required)
        if failures:
            status = "failed"
        elif degraded_coverage or unknown_source or schema_issues:
            status = "degraded"
        elif empty_db:
            status = "empty"
        else:
            status = "healthy"
        return {
            "ok": not failures, "result": "maintenance_diagnostics", "status": status,
            "failures": failure_reasons,
            "read_only": True, "query_only": bool(conn.execute("PRAGMA query_only").fetchone()[0]),
            "counts": counts, "zones": zone_rows, "source_breakdown": sources,
            "coverage": coverage,
            "review": {"counts": review_counts, "accepted_only": {"status": "applied", "count": accepted}},
            "integrity_check": integrity_rows,
            "foreign_key_violations": {"count": fk_count, "sample": fk_rows},
            "orphans": {"rag_chunks": orphan_rag, "distilled_points": orphan_distilled,
                        "zone_index": zone_index_orphans},
            "contamination": {"unknown_source": unknown_source,
                              "orphan_total": orphan_rag + orphan_distilled + zone_index_orphans},
            "schema_issues": schema_issues,
        }
    except Exception as exc:
        exhausted = _scan_budget_exhausted("maintenance_diagnostics", exc, budget_s)
        if exhausted:
            return exhausted
        return {
            "ok": False, "result": "maintenance_diagnostics", "status": "failed",
            "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 160), "read_only": True,
        }
    finally:
        conn.close()


def semantic_capability() -> dict[str, Any]:
    """Report whether the semantic vector channel can actually run.

    FixQ-2608 (ISSUE-01): the semantic branch depends on numpy inside the very
    interpreter that serves :8082. When numpy is missing the branch raises and
    contributes zero candidates, yet /health still answered "healthy" — so a
    whole retrieval channel could be dead while every probe stayed green.
    """
    try:
        import clm_semantic_embed as _cse
    except Exception as exc:
        return {"semantic_ready": False,
                "last_semantic_error": f"{type(exc).__name__}: {exc}"}
    try:
        _cse._require_numpy()
    except Exception as exc:
        return {"semantic_ready": False,
                "last_semantic_error": f"{type(exc).__name__}: {exc}"}
    if os.environ.get("CLM_SEM_SNAPSHOT_ENABLED", "1") != "1":
        return {"semantic_ready": True, "semantic_available": True,
                "last_semantic_error": None, "semantic_snapshot": {"status": "disabled"}}
    try:
        from clm_lib.semantic_snapshot import OWNER
        with closing(connect_readonly()) as conn:
            state = OWNER.readiness(conn, _cse.MODEL_VERSION)
    except Exception as exc:
        return {"semantic_ready": False, "semantic_available": True,
                "last_semantic_error": f"{type(exc).__name__}: {exc}"}
    return {"semantic_ready": state["current"], "semantic_available": True,
            "last_semantic_error": None if state["current"] else ("snapshot_stale" if state["status"] == "ready" else "snapshot_" + state["status"]),
            "semantic_snapshot": state}


def handle_health() -> dict[str, Any]:
    global _HANDLER_SNAPSHOT_FAILURES
    _bind_api_globals()
    ok = DB_PATH.exists()
    error = None
    if ok:
        try:
            with closing(connect_readonly()) as conn:
                conn.execute("SELECT 1").fetchone()
        except Exception as exc:
            ok = False
            error = f"{type(exc).__name__}: {exc}"
    log_event_failures, last_log_event_error = get_log_event_status()
    _sem = semantic_capability()
    from clm_lib.retrieval_health import snapshot
    _retrieval = snapshot()
    try:
        from clm_lib.handler_health import snapshot as handler_health_snapshot
    except ImportError:
        with _HANDLER_SNAPSHOT_FAILURES_LOCK:
            _HANDLER_SNAPSHOT_FAILURES += 1
            _snapshot_failures = _HANDLER_SNAPSHOT_FAILURES
        _handler_errors = {"status": "unknown", "scope": "handler", "passive": True,
                           "window_s": 300., "max_samples": 1000, "min_samples": 5,
                           "samples": 0, "degraded_packets": 0, "by_path": {},
                           "dropped": 0, "evicted": 0,
                           "snapshot_failures": _snapshot_failures}
    else:
        _handler_errors = handler_health_snapshot()
        # §10.2 merge: served snapshot_failures = recorder + fallback counter.
        with _HANDLER_SNAPSHOT_FAILURES_LOCK:
            _handler_errors["snapshot_failures"] += _HANDLER_SNAPSHOT_FAILURES
    if ok and (not _sem["semantic_ready"] or _retrieval["status"] == "degraded"
               or _handler_errors["status"] == "degraded"):
        status = "degraded"
    elif ok:
        status = "healthy"
    else:
        status = "unavailable"
    result = {
        "ok": ok,
        "status": status,
        "service": "clm-librarian-api",
        "port": DEFAULT_PORT,
        "db": str(DB_PATH),
        "source_path": str(Path(_active_api_module().__file__).resolve()),
        "source_sha256": source_sha256(),
        "runtime_source_sha256": RUNTIME_SOURCE_SHA256,
        "features": {"schema_hint_fast_path": True, "zone_diagnostics": True},
        "semantic_ready": _sem["semantic_ready"],
        "last_semantic_error": _sem["last_semantic_error"],
        "semantic_available": _sem.get("semantic_available", _sem["semantic_ready"]),
        "semantic_snapshot": _sem.get("semantic_snapshot"),
        "retrieval": _retrieval,
        "handler_errors": _handler_errors,
        "log_event_failures": log_event_failures,
        "last_log_event_error": last_log_event_error,
        "generation": str(globals().get("SERVER_GENERATION") or os.getpid()),
    }
    if error:
        result["error"] = error
    return result


def handle_help() -> dict[str, Any]:
    _bind_api_globals()
    return {
        "ok": True,
        "service": "clm-librarian-api",
        "endpoints": {
            "POST /pre_search": {
                "required_any": ["planned_action", "action", "prompt", "prompt_or_intent", "q", "query"],
                "returns": ["result", "reason", "suggested_query", "memory_ids", "hints", "hits", "auto_queried", "chunks_checked", "gatekeeper", "hit_gate", "negation_gate", "elapsed_ms"],
                "query_priority": list(QUERY_KEYS) + ["planned_action", "action"],
                "result_values": ["no", "hint", "weak_hit", "negation_review", "error"],
                "search_tips": 'Wrap a meaningful 2+ char term in double quotes (e.g. "CA") to force exact lexical matching/scoring; 1-char quoted terms are still ignored.',
            },
            "POST /query": {
                "required_any": ["q", "query", "prompt", "prompt_or_intent"],
                "returns": ["result", "query", "memory_ids", "hints", "hits", "hit_gate", "negation_gate", "elapsed_ms"],
                "query_priority": list(QUERY_KEYS),
                "result_values": ["no", "hit", "weak_hit", "negation_review", "error"],
                "search_tips": 'Wrap a meaningful 2+ char term in double quotes (e.g. "CA") to force exact lexical matching/scoring; 1-char quoted terms are still ignored.',
            },
            "POST /machine_cluster_report": {
                **machine_cluster_report_help_contract(),
            },
            "POST /librarian_adjudication": {
                **librarian_adjudication_help_contract(),
            },
            "POST /candidate_queue_preview": {
                **candidate_queue_preview_help_contract(),
            },
            "POST /filter_preview": {
                "selector_any": ["query", "q", "raw_turn_id", "raw_turn_ids", "id", "chunk_ids"],
                "read_only": True,
                "returns": ["result", "counts", "total", "targets", "samples", "filter_fields", "hint"],
            },
            "POST /filter_delete": {
                "selector_any": ["query", "q", "raw_turn_ids", "chunk_ids"],
                "optional": ["actor", "reason"],
                "effect": "soft-delete only (reversible)",
                "returns": ["result", "event_id", "affected", "counts"],
            },
            "POST /filter_undo": {
                "required": ["event_id"],
                "returns": ["result", "restored", "total"],
            },
            "POST /filter_purge": {
                "required": ["confirm=PURGE"],
                "effect": "physically delete soft-deleted rows + rebuild FTS + WAL checkpoint",
                "returns": ["result", "purged", "purge_detail", "total", "fts_rebuilt", "wal_checkpoint"],
            },
        },
        "hit_gate": {
            "weak_hit_score_threshold": WEAK_HIT_SCORE_THRESHOLD,
            "vector_score_min": VECTOR_SCORE_MIN,
            "schema_hint_base_score": SCHEMA_HINT_BASE_SCORE,
            "schema_hint_term_bonus": SCHEMA_HINT_TERM_BONUS,
            "schema_hint_tools_bonus": SCHEMA_HINT_TOOLS_BONUS,
            "schema_hint_payload_bonus": SCHEMA_HINT_PAYLOAD_BONUS,
            "rule": "top_score below threshold => weak_hit (not accepted)",
        },
        "default_top_k": DEFAULT_TOP_K,
        "max_query_chars": MAX_QUERY_CHARS,
        "max_body_bytes": MAX_BODY_BYTES,
    }
def handle_filter_preview(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    _lim = body.get("limit")
    if _lim is None:
        _lim = body.get("top_k")
    limit = clamp_int(_lim, 10, 1, 50)
    try:
        with closing(connect_readonly()) as conn:
            targets, raw_ids, query = resolve_filter_targets(conn, body)
            counts = {t: len(v) for t, v in targets.items()}
            samples = _preview_samples(conn, targets, limit)
        total = sum(counts.values())
        log_event({"kind": "filter_preview", "agent_id": norm_agent(body.get("agent_id")), "total": total, "counts": counts})
        return {
            "ok": True,
            "result": "match" if total else "no_match",
            "query": query,
            "raw_turn_ids": raw_ids,
            "counts": counts,
            "total": total,
            "targets": targets,
            "samples": samples,
            "read_only": True,
            "filter_fields": filter_preview_field_hint(),
            "hint": filter_preview_no_match_hint() if not total else None,
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    except Exception as exc:
        log_event({"kind": "filter_preview_error", "error": str(exc)})
        return {"ok": False, "result": "error", "error": str(exc)}

def _apply_ca_format(body: dict[str, Any], response: dict[str, Any]) -> dict[str, Any]:
    """Expose incomplete retrieval and apply the optional compact reply contract.
    Each compact hit has six fields; errors and debug=true keep the full response.
    Default replies retain their shape with explicit partial provenance when
    requested retrieval work fails or cannot complete within its budget."""
    from clm_lib.ask_planner import truncate_excerpt
    # Completed cooperative partials need the same honesty as hard-wall responses.
    # Keep negation/hit policy; incompleteness is an independent property.
    trace = response.get("retrieval_trace")
    if response.get("ok") and isinstance(trace, dict) and any(
        trace.get(key) for key in ("semantic_errors", "sparse_errors", "deadline_events",
                                  "enrich_failed", "postprocess_budget_exhausted")
    ):
        response.update(degraded=True, partial=True)
        response["reason"] = response.get("reason") or "retrieval_partial"
    if response.get("ok"):
        response["partial"] = bool(response.get("partial"))
        response["degraded"] = bool(response.get("degraded") or response["partial"])
    if str(body.get("format") or body.get("fmt") or "").strip().lower() != "ca":
        return response
    if bool(body.get("debug")) or not response.get("ok") or response.get("result") == "error":
        return response
    compact = []
    for h in (response.get("hits") or []):
        sc = h.get("snippet_clean") if isinstance(h.get("snippet_clean"), dict) else {}
        # P0 surface (2026-07-14): CA primary text = dialog point, not path wrapper.
        primary = (
            h.get("primary_text")
            or sc.get("point")
            or sc.get("evidence")
            or truncate_excerpt(clean_space(h.get("snippet")), 500)
        )
        compact.append({
            "id": h.get("id"),
            "score": h.get("score"),
            "zone": h.get("zone"),
            "snippet": primary,
            "source": h.get("source_friendly") or h.get("source"),
            "writer": h.get("writer"),
            "ts": h.get("created_at"),
        })
    slim: dict[str, Any] = {"ok": response.get("ok"), "result": response.get("result"), "hits": compact}
    for key in ("reason", "suggested_query", "query", "elapsed_ms", "degraded", "partial"):
        if key in response:
            slim[key] = response[key]
    return slim

def _parse_search_scope(body: dict[str, Any], max_top_k: int):
    """Shared top_k/limit + zone parse. Keep both public handlers."""
    _tk = body.get("top_k")
    if _tk is None:
        _tk = body.get("limit")
    top_k = clamp_int(_tk, DEFAULT_TOP_K, 1, max_top_k)
    zones = requested_zones(body)
    subzones = requested_subzones(body, zones)
    return top_k, zones, subzones

def _parse_track_scope(body: dict[str, Any]) -> dict[str, Any]:
    """Parse the Phase 1 serving track scope: `tracks` + `corpus_view`.

    `tracks` is a token list, NOT subzone values (the subzone validator
    rejects '+', clm_librarian_api.py normalize_subzone). Phase 1 honours
    only "draft"; any other value is an explicit error, never silently
    ignored -- candidate/quarantine are never served via this parameter.
    `corpus_view` selects a bench universe (SQ-4) that reuses the same
    eligibility machine with caps and demotion disabled; candidate_only
    demands the root + pin of the shadow it measures.
    """
    raw_tracks = body.get("tracks")
    tracks: list[str] = []
    if raw_tracks is not None:
        values = raw_tracks if isinstance(raw_tracks, (list, tuple, set)) else [raw_tracks]
        for value in values:
            text = str(value or "").strip().lower()
            if not text:
                continue
            if text != "draft":
                raise ValueError(
                    f"invalid track for Phase 1 serving: {text}; only 'draft' may be opted in "
                    "(candidate/quarantine are never served via tracks)"
                )
            if text not in tracks:
                tracks.append(text)
    corpus_view = str(body.get("corpus_view") or "").strip().lower() or None
    if corpus_view is not None and corpus_view not in (
        "with_legacy", "pinned_only", "candidate_only", "with_draft",
    ):
        raise ValueError(
            f"invalid corpus_view: {corpus_view}; expected one of "
            "with_legacy, pinned_only, candidate_only, with_draft"
        )
    if corpus_view == "candidate_only":
        root = body.get("root") or body.get("root_path")
        pin = body.get("pin") or body.get("pin_commit") or body.get("commit")
        if not root or not pin:
            raise ValueError(
                "corpus_view=candidate_only requires root and pin (the shadow it measures)"
            )
    return {"tracks": tracks, "corpus_view": corpus_view}
def handle_pre_search(body: dict[str, Any]) -> dict[str, Any]:
    # Retrieval-only. No LLM / enable_thinking / max_tokens. Interactive class
    # (admission + InteractiveHold) matches Ask; if a future hop generates,
    # reuse the Ask reasoning contract (T1-T6) instead of adding flags here.
    _bind_api_globals()
    start = time.perf_counter()
    # limit=0 fix (2026-07-12 stress-test): see handle_query — accept `limit` alias,
    try:
        top_k, zones, subzones = _parse_search_scope(body, 32)
    except InvalidSubzone as exc:
        return {
            "ok": False,
            "result": "error",
            "reason": str(exc),
            "error_name": "InvalidSubzone",
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    try:
        track_scope = _parse_track_scope(body)
    except ValueError as exc:
        return {
            "ok": False,
            "result": "error",
            "reason": str(exc),
            "error_name": "InvalidTrackScope",
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    raw_query = query_text(body, allow_action=True)
    try:
        needed, query, reason, chunks, gatekeeper = should_pre_search(body)
    except ValueError as exc:
        return {
            "ok": False,
            "result": "error",
            "reason": str(exc),
            "error": str(exc),
            "error_name": "ValueError",
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    raw_neg_gate = negation_gate(raw_query, [])
    if raw_neg_gate["flagged"] and not needed:
        response = {
            "ok": True,
            "result": "negation_review",
            "reason": raw_neg_gate["reason_code"],
            "suggested_query": "",
            "memory_ids": [],
            "auto_queried": False,
            "hits": [],
            "hit_gate": evaluate_hit_gate([]),
            "negation_gate": raw_neg_gate,
            "chunks_checked": len(chunks),
            "gatekeeper": gatekeeper,
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
        log_event({"kind": "negation_gate", "endpoint": "pre_search", "agent_id": body.get("agent_id"), "hits": 0, "top_hit_id": None})
        return _apply_ca_format(body, response)
    if not needed:
        response = {
            "ok": True,
            "result": "no",
            "reason": reason,
            "suggested_query": "",
            "memory_ids": [],
            "auto_queried": False,
            "hits": [],
            "hit_gate": evaluate_hit_gate([]),
            "chunks_checked": len(chunks),
            "gatekeeper": gatekeeper,
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
        log_event({"kind": "pre_search", "result": "no", "reason": reason, "agent_id": body.get("agent_id"), "hits": 0, "gatekeeper": gatekeeper})
        return _apply_ca_format(body, response)
    try:
        retrieval_trace: dict[str, Any] = {
            "candidate_k": 0,
            "final_top_k": top_k,
            "channels": {},
            "stage_ms": {},
            "semantic_errors": [],
            "deadline_events": [],
        }
        with closing(connect_readonly()) as conn:
            candidate_k = _scoped_candidate_limit(conn, top_k, zones, subzones, track_scope)
            retrieval_trace["candidate_k"] = candidate_k
            if query_is_latest_responses(query):
                retrieval_trace["mode"] = "latest_responses"
                hits = raw_latest_responses_query(conn, query, top_k, zones, subzones)
                hits = _track_filter_hits(conn, hits, track_scope)
                hits = _track_final_page(conn, hits, top_k, track_scope)
                if _env_flag("CLM_ASKFIX_S11", False):
                    # S11(d): latest hits through the finalizer so they
                    # carry ranking_score into the merge (S07/S10 key).
                    hits = _finalize_hit_ranking(hits, query, top_k)
            elif body.get("fts_only") and callable(globals().get("fts_query")):
                # Cheap fallback: 4s cap so FTS cannot add a second hybrid wall.
                retrieval_trace["mode"] = "fts_only"
                _fts_budget_ms = 4000
                retrieval_trace["query_budget_ms"] = _fts_budget_ms
                _t_fts = time.perf_counter()
                hits, _fts_deadline = run_channel_bounded(
                    conn, _fts_budget_ms / 1000.0, "fts_only",
                    fts_query, conn, query, candidate_k,
                    events=retrieval_trace["deadline_events"],
                )
                if not isinstance(hits, list):
                    hits = []
                if _fts_deadline:
                    retrieval_trace["fts_deadline"] = _fts_deadline
                if (zones or subzones) and hits:
                    hits = filter_hits_by_zone(conn, hits, zones, subzones)
                # SQ-2 rider: fts_only is a degraded path and receives the
                # same track eligibility as the fused path.
                hits = _track_filter_hits(conn, hits, track_scope)
                if hits:
                    hits = _track_final_page(conn, hits[:top_k], top_k, track_scope)
                retrieval_trace.setdefault("stage_ms", {})["fts_only"] = round(
                    (time.perf_counter() - _t_fts) * 1000, 3)
            else:
                hits = _hybrid_retrieve(
                    conn, query, top_k, zones, subzones, candidate_k, retrieval_trace, track_scope,
                )
            from clm_lib.retrieval_post_budget import exhausted, skipped_graph
            from clm_lib.retrieval_deadline import checkpoint
            _t_enrich = time.perf_counter()
            if not exhausted(start, retrieval_trace, "enrich"):
                checkpoint("enrich", retrieval_trace, hits)
                try:
                    hits = enrich_query_hits(conn, query, hits)
                except Exception as e:
                    # Sprint 5b: trace marker for silent enrich failure.
                    # Behavior unchanged (hits returned unenriched); now visible.
                    retrieval_trace["enrich_failed"] = str(e)[:200]
            retrieval_trace.setdefault("stage_ms", {})["enrich"] = round(
                (time.perf_counter() - _t_enrich) * 1000, 3)
        if exhausted(start, retrieval_trace, "graph_presearch"):
            graph_meta = skipped_graph()
        else:
            _schedule_retrieval_feedback(hits, query)
            checkpoint("graph_presearch", retrieval_trace, hits)
            graph_meta = graph_presearch(raw_query or query, top_k)
        hit_gate = evaluate_hit_gate(hits)
        neg_gate = negation_gate(raw_query or query, hits)
        accepted = hit_gate["accepted"] and not neg_gate["flagged"]
        result = "hint" if accepted else ("negation_review" if neg_gate["flagged"] else ("weak_hit" if hits else "no"))
        if neg_gate["flagged"]:
            log_event({"kind": "negation_gate", "endpoint": "pre_search", "agent_id": body.get("agent_id"), "hits": len(hits), "top_hit_id": neg_gate.get("top_hit_id")})
        response = {
            "ok": True,
            "result": result,
            "reason": "memory_candidates_found" if accepted else (neg_gate["reason_code"] if neg_gate["flagged"] else hit_gate["reason_code"]),
            "suggested_query": query[:MAX_QUERY_CHARS] if accepted else "",
            "memory_ids": [hit["id"] for hit in hits],
            "auto_queried": bool(accepted),
            "hits": hits,
            "hit_gate": hit_gate,
            "negation_gate": neg_gate,
            "chunks_checked": len(chunks),
            "gatekeeper": gatekeeper,
            "graph_status": graph_meta["graph_status"],
            "graph_used": graph_meta["graph_used"],
            "graph_degraded_reason": graph_meta["graph_degraded_reason"],
            "graph_hits": graph_meta["graph_hits"],
            "retrieval_trace": retrieval_trace,
            "hints": [_hint_of(hit) for hit in hits],
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
        log_event({"kind": "pre_search", "result": result, "agent_id": body.get("agent_id"), "hits": len(hits), "gatekeeper": gatekeeper})
        return _apply_ca_format(body, response)
    except Exception as exc:
        log_event(exception_event(
            "pre_search_error",
            exc,
            agent_id=body.get("agent_id"),
            top_k=top_k,
            chunks_checked=len(chunks),
            query_sha256=hashlib.sha256(query.encode("utf-8", errors="replace")).hexdigest() if query else "",
        ))
        locked = _retrieve_lock_fail_open(exc, start=start, extra={
            "suggested_query": "",
            "auto_queried": False,
            "chunks_checked": len(chunks),
            "gatekeeper": gatekeeper,
        })
        if locked is not None:
            return _apply_ca_format(body, locked)
        return {
            "ok": False,
            "result": "error",
            "reason": str(exc),
            "error_name": type(exc).__name__,
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }

def handle_query(body: dict[str, Any]) -> dict[str, Any]:
    # Retrieval-only. No LLM / enable_thinking / max_tokens. Interactive class
    # (admission + InteractiveHold) matches Ask; if a future hop generates,
    # reuse the Ask reasoning contract (T1-T6) instead of adding flags here.
    _bind_api_globals()
    start = time.perf_counter()
    query = require_text(body, QUERY_KEYS)
    # limit=0 fix (2026-07-12 stress-test): honor `limit` as an alias for `top_k`
    # and distinguish "not provided" (None -> default) from an explicit 0 (clamps to
    # the min of 1, instead of silently falling through to the default).
    try:
        top_k, zones, subzones = _parse_search_scope(body, 10)
    except InvalidSubzone as exc:
        return {
            "ok": False,
            "result": "error",
            "query": query,
            "reason": str(exc),
            "error_name": "InvalidSubzone",
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    try:
        track_scope = _parse_track_scope(body)
    except ValueError as exc:
        return {
            "ok": False,
            "result": "error",
            "query": query,
            "reason": str(exc),
            "error_name": "InvalidTrackScope",
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    try:
        with closing(connect_readonly()) as conn:
            candidate_k = _scoped_candidate_limit(conn, top_k, zones, subzones, track_scope)
            retrieval_trace: dict[str, Any] = {
                "candidate_k": candidate_k,
                "final_top_k": top_k,
                "channels": {},
                "stage_ms": {},
                "semantic_errors": [],
            }
            if query_is_latest_responses(query):
                hits = raw_latest_responses_query(conn, query, top_k, zones, subzones)
                hits = _track_filter_hits(conn, hits, track_scope)
                hits = _track_final_page(conn, hits, top_k, track_scope)
                if _env_flag("CLM_ASKFIX_S11", False):
                    # S11(d): latest hits through the finalizer so they
                    # carry ranking_score into the merge (S07/S10 key).
                    hits = _finalize_hit_ranking(hits, query, top_k)
                retrieval_trace["mode"] = "latest_responses"
            else:
                hits = _hybrid_retrieve(
                    conn, query, top_k, zones, subzones, candidate_k, retrieval_trace, track_scope,
                )
            from clm_lib.retrieval_post_budget import exhausted, skipped_graph
            from clm_lib.retrieval_deadline import checkpoint
            _t_enrich = time.perf_counter()
            if not exhausted(start, retrieval_trace, "enrich"):
                checkpoint("enrich", retrieval_trace, hits)
                # S15(b): enrich failure is fail-soft with log on BOTH
                # paths (unified with pre_search). Flag-off keeps the
                # legacy behavior byte-identical: the raise propagates
                # to the outer except below (ok=false, 0 hits).
                try:
                    hits = enrich_query_hits(conn, query, hits)
                except Exception as _s15_e:
                    if _env_flag("CLM_ASKFIX_S15", False):
                        retrieval_trace["enrich_failed"] = str(_s15_e)[:200]
                    else:
                        raise
            retrieval_trace.setdefault("stage_ms", {})["enrich"] = round(
                (time.perf_counter() - _t_enrich) * 1000, 3)
        _t_post = time.perf_counter()
        if exhausted(start, retrieval_trace, "graph_presearch"):
            graph_meta = skipped_graph()
        else:
            _schedule_retrieval_feedback(hits, query)
            checkpoint("graph_presearch", retrieval_trace, hits)
            graph_meta = graph_presearch(query, top_k)
        hit_gate = evaluate_hit_gate(hits)
        neg_gate = negation_gate(query, hits)
        retrieval_trace.setdefault("stage_ms", {})["post_search"] = round(
            (time.perf_counter() - _t_post) * 1000, 3)
        accepted = hit_gate["accepted"] and not neg_gate["flagged"]
        if neg_gate["flagged"]:
            log_event({"kind": "negation_gate", "endpoint": "query", "agent_id": body.get("agent_id"), "hits": len(hits), "top_hit_id": neg_gate.get("top_hit_id")})
        response = {
            "ok": True,
            "result": "hit" if accepted else ("negation_review" if neg_gate["flagged"] else ("weak_hit" if hits else "no")),
            "query": query,
            "memory_ids": [hit["id"] for hit in hits],
            "hits": hits,
            "hit_gate": hit_gate,
            "negation_gate": neg_gate,
            "graph_status": graph_meta["graph_status"],
            "graph_used": graph_meta["graph_used"],
            "graph_degraded_reason": graph_meta["graph_degraded_reason"],
            "graph_hits": graph_meta["graph_hits"],
            "retrieval_trace": retrieval_trace,
            "hints": [_hint_of(hit) for hit in hits],
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
        if graph_meta["graph_hits"]:
            response["graph_viz"] = graph_hits_to_mermaid(graph_meta["graph_hits"])
        try:
            import hashlib as _hl2
            _qlp = os.path.join(os.path.dirname(DB_PATH) if "DB_PATH" in globals() else str(HOME), "qsleep", "ledger", "query_log.jsonl")
            os.makedirs(os.path.dirname(_qlp), exist_ok=True)
            with open(_qlp, "a", encoding="utf-8") as _qf:
                _qf.write(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "query": query,
                    "query_sha256": _hl2.sha256(query.encode("utf-8")).hexdigest(),
                    "hits": len(hits), "top_ids": [h["id"] for h in hits[:8]],
                    "result": response["result"]}, ensure_ascii=False) + "\n")
        except Exception:
            pass
        log_event({"kind": "query", "result": response["result"], "agent_id": body.get("agent_id"), "hits": len(hits)})
        return _apply_ca_format(body, response)
    except Exception as exc:
        log_event(exception_event(
            "query_error",
            exc,
            agent_id=body.get("agent_id"),
            top_k=top_k,
            query_sha256=hashlib.sha256(query.encode("utf-8", errors="replace")).hexdigest() if query else "",
        ))
        locked = _retrieve_lock_fail_open(exc, start=start, extra={"query": query})
        if locked is not None:
            return _apply_ca_format(body, locked)
        return {
            "ok": False,
            "result": "error",
            "reason": str(exc),
            "error_name": type(exc).__name__,
            "hits": [],
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }

def handle_machine_cluster_report(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    raw_ids = normalize_ints(body.get("raw_ids") or body.get("raw_turn_ids") or body.get("raw_id") or body.get("raw_turn_id"))
    query = clean_space(body.get("query") or body.get("q") or "")
    _lim = body.get("limit")
    if _lim is None:
        _lim = body.get("top_k")
    limit = clamp_int(_lim, 10, 1, 50)
    recent_n = clamp_int(body.get("recent_n"), 0, 0, 100)
    zone = clean_space(body.get("zone") or "").upper() or None
    if recent_n and not raw_ids:
        with closing(connect_readonly()) as _rc:
            raw_ids = [int(r[0]) for r in _rc.execute(
                "SELECT id FROM raw_turns WHERE COALESCE(deleted_at,'')='' ORDER BY id DESC LIMIT ?",
                (recent_n,)).fetchall()]
    if not raw_ids and not query:
        if recent_n:
            return {
                "ok": True,
                "result": "machine_cluster_report",
                "raw_ids": [],
                "warnings": ["recent_n produced no live raw_turns"],
                "elapsed_ms": int((time.perf_counter() - start) * 1000),
                "candidate_only": True,
                "read_only": True,
                "schema_issues": [],
            }
        raise ValueError("missing required field: raw_ids/raw_turn_ids or query/q")
    try:
        ensure_bin_path()
        from clm_machine_cluster_report import build_report

        with closing(connect_readonly()) as conn:
            report = build_report(
                conn,
                cluster_id=clean_space(body.get("cluster_id") or "") or None,
                raw_ids=raw_ids or None,
                query=query,
                limit=limit,
                zone=zone,
            )
        report["ok"] = True
        report["result"] = "machine_cluster_report"
        report["elapsed_ms"] = int((time.perf_counter() - start) * 1000)
        log_event({"kind": "machine_cluster_report", "agent_id": body.get("agent_id"), "raw_count": len(report.get("raw_ids", [])), "warnings": report.get("warnings", [])})
        return report
    except Exception as exc:
        log_event(exception_event("machine_cluster_report_error", exc, agent_id=body.get("agent_id"), raw_ids=raw_ids, query_sha256=hashlib.sha256(query.encode("utf-8", errors="replace")).hexdigest() if query else ""))
        return {
            "ok": False,
            "result": "error",
            "error": str(exc),
            "error_name": type(exc).__name__,
            "candidate_only": True,
            "apply_status": "candidate_only",
            "read_only": True,
            "schema_issues": [],
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }

def _graph_label_snip(s: Any, n: int) -> str:
    """Human-first one-liner for graph node labels: strip markdown/code noise
    so a person reads CONTENT, not syntax (Anh 11-07: 'chỉ cần đọc nội dung
    chính').

    B7: labels derive from 240-char SQL prefixes (user_prompt / point /
    chunk_text) whose source text is often a raw JSON document, and a bare
    json.loads almost always fails on the truncated prefix — so a JSON ladder
    runs BEFORE the legacy pipeline:
      1. trimmed text starts with { or [ and parses -> first non-empty string
         among the human keys (text, content, title, subject, point,
         summary), one level of nesting, then the legacy pipeline;
      2. parse fails -> tolerant regex extraction of the first human-key
         string value, JSON-unescaped, then the legacy pipeline;
      3. neither yields a string -> legacy pipeline on the ORIGINAL text,
         byte-identical to the pre-B7 _snip.
    An extraction that yields an empty string returns "" — every label call
    site owns an `or` fallback (writer · session / subject / id).
    """

    def _pipeline(t: str) -> str:
        t = re.sub(r"```.*?```", " ", t, flags=re.S)       # code blocks
        t = re.sub(r"`[^`]*`", " ", t)                       # inline code
        t = re.sub(r"https?://\S+", " ", t)                  # urls
        t = re.sub(r"[#*|>~\[\]{}]{1,}", " ", t)             # md tokens
        t = re.sub(r"[=-]{3,}", " ", t)                      # md rulers
        t = " ".join(t.split())
        return t[:n]

    t = str(s or "")
    tt = t.strip()
    if tt[:1] in ("{", "["):
        human_keys = ("text", "content", "title", "subject", "point", "summary")
        try:
            parsed = json.loads(tt)
        except Exception:
            parsed = None
            m = re.search(
                r'"?(text|content|title|subject|point|summary)"?\s*:\s*"((?:[^"\\]|\\.)*)"',
                tt)
            if m:
                frag = m.group(2)
                try:
                    frag = json.loads('"' + frag + '"')
                except Exception:
                    pass
                if isinstance(frag, str):
                    return "" if frag == "" else _pipeline(frag)
        if parsed is not None:
            containers: list[dict[str, Any]] = []
            if isinstance(parsed, dict):
                containers.append(parsed)
                containers.extend(
                    v for v in parsed.values() if isinstance(v, dict))
            elif isinstance(parsed, list):
                containers.extend(
                    v for v in parsed if isinstance(v, dict))
            found_string = False
            for key in human_keys:
                for box in containers:
                    val = box.get(key)
                    if isinstance(val, str):
                        if val != "":
                            return _pipeline(val)
                        found_string = True
            if found_string:
                return ""
    return _pipeline(t)


def handle_graph3d(body: dict[str, Any]) -> dict[str, Any]:
    """Nodes+links for the interactive 3D data-graph card (2026-07-11).

    Render-on-demand: caller narrows by zone and/or FTS query; returns a
    bounded subgraph raw_turns -> distilled_points -> rag_chunks plus
    max_raw_id so the UI can cheap-poll for live updates."""
    _bind_api_globals()
    start = time.perf_counter()
    zone = clean_space(body.get("zone") or "").upper()
    query = clean_space(body.get("query") or body.get("q") or "")
    limit = clamp_int(body.get("limit"), 3000, 5, 3000)
    raw_budget = max(1, limit // 3)
    dp_budget_target = max(1, limit // 3)
    from clm_lib.graph_deadline import GraphDeadline, GraphTimeout
    from clm_lib.retrieval_deadline import budget_seconds
    _g3d_budget = GraphDeadline(budget_seconds(), clock=time.monotonic)
    _g3d_marks: dict[str, float] = {}
    _g3d_last = [start]
    _g3d_active = ["admission"]
    def _g3d_mark(name: str) -> None:
        _now = time.perf_counter()
        _g3d_marks[name] = round(_g3d_marks.get(name, 0.) + (_now - _g3d_last[0]) * 1000, 3)
        _g3d_last[0] = _now
        _g3d_active[0] = {"admission": "setup", "setup": "seed", "seed": "expand_dp",
                          "expand_dp": "expand_rc", "expand_rc": "finalize"}.get(name, name)
    def _g3d_emit(result: dict[str, Any], outcome: str) -> None:
        try:
            import hashlib
            from datetime import datetime, timezone
            from clm_lib.stage_records import emit_graph_record
            _base = os.path.dirname(DB_PATH) if "DB_PATH" in globals() else str(HOME)
            _stages = dict(_g3d_marks)
            if outcome == "ok":
                _stages.setdefault("expand_dp", 0.0)
                _stages.setdefault("expand_rc", 0.0)
            emit_graph_record(_base, {
                "kind": "graph3d_stage",
                "ts_utc": datetime.now(timezone.utc).isoformat(),
                "outcome": outcome,
                "zone": zone or None,
                "query_sha256": hashlib.sha256(query.encode("utf-8")).hexdigest() if query else None,
                "limit": limit,
                "counts": result.get("counts"),
                "stage_ms": _stages,
                "elapsed_ms": result.get("elapsed_ms"),
                "error_name": result.get("error_name"),
            })
        except Exception:
            pass

    def _snip(s: Any, n: int) -> str:
        _g3d_budget.check()
        return _graph_label_snip(s, n)

    def _fair(rows, key, budget):
        _g3d_budget.check()
        from collections import defaultdict, deque
        groups = defaultdict(deque)
        for row in rows:
            groups[key(row)].append(row)
        result = []
        while groups and len(result) < budget:
            for name in list(groups):
                result.append(groups[name].popleft())
                if not groups[name]:
                    del groups[name]
                if len(result) >= budget:
                    break
        return result
    try:
        with _g3d_budget.connection(
                connect_readonly, on_admitted=lambda: _g3d_mark("admission")) as conn:
            # F4 applies both to query seeds and to every expanded point.
            from clm_lib.schema import servable_point_sql
            _point_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(distilled_points)")}
            _servable_dp = servable_point_sql(_point_cols)
            _g3d_mark("setup")
            raw_rows = []
            if query:
                match = '"' + query.replace('"', '""') + '"'
                # Choose a join plan, never a truncated candidate window. Rare
                # matches start at FTS; broad matches probe recent raw IDs using
                # indexed chunks against a materialized set of ALL matching IDs.
                # This avoids re-running a global posting scan for each raw row.
                # Compare posting work with the scoped raw population, not a
                # fixed small cutoff: a medium/old term must not scan all raw history.
                population = conn.execute(
                    "SELECT COUNT(*) FROM raw_turns" + (" WHERE zone=?" if zone else ""),
                    [zone] if zone else []).fetchone()[0]
                pivot = max(1024, int(population))
                broad = len(conn.execute(
                    "SELECT rowid FROM rag_chunks_fts WHERE rag_chunks_fts MATCH ? LIMIT ?",
                    [match, pivot + 1]).fetchall()) > pivot
                scope = "AND rt.zone=? " if zone else ""
                params: list[Any] = [match] + ([zone] if zone else []) + [raw_budget]
                live_chunk = ("AND COALESCE(rc.deleted_at,'')='' "
                              "AND (dp.id IS NULL OR COALESCE(dp.deleted_at,'')='') "
                              + _servable_dp + " ")
                if broad:
                    seed = ("SELECT rt.id FROM raw_turns rt "
                            "WHERE COALESCE(rt.deleted_at,'')='' " + scope
                            + "AND EXISTS(SELECT 1 FROM rag_chunks rc "
                            "CROSS JOIN hits f ON f.rowid=rc.id "
                            "LEFT JOIN distilled_points dp ON dp.id=rc.point_id "
                            "AND dp.raw_turn_id=rt.id "
                            "WHERE rc.raw_turn_id=rt.id " + live_chunk
                            + ") ORDER BY rt.id DESC LIMIT ?")
                    prefix = ("WITH hits AS MATERIALIZED (SELECT rowid FROM rag_chunks_fts "
                              "WHERE rag_chunks_fts MATCH ?), ")
                else:
                    seed = ("SELECT DISTINCT rt.id FROM rag_chunks_fts f "
                            "JOIN rag_chunks rc ON rc.id=f.rowid "
                            "JOIN raw_turns rt ON rt.id=rc.raw_turn_id "
                            "LEFT JOIN distilled_points dp ON dp.raw_turn_id=rt.id "
                            "AND dp.id=rc.point_id "
                            "WHERE rag_chunks_fts MATCH ? AND COALESCE(rt.deleted_at,'')='' "
                            + live_chunk + scope + "ORDER BY rt.id DESC LIMIT ?")
                    prefix = "WITH "
                raw_rows = conn.execute(
                    prefix + "seed AS MATERIALIZED (" + seed + ") "
                    "SELECT rt.id, rt.writer, rt.session_id, rt.zone, rt.source_type, "
                    "substr(COALESCE(rt.user_prompt,''),1,240) "
                    "FROM seed JOIN raw_turns rt ON rt.id=seed.id ORDER BY rt.id DESC",
                    params).fetchall()
            if query and not raw_rows:
                max_raw = conn.execute(
                    "SELECT COALESCE(MAX(id),0) FROM raw_turns").fetchone()[0]
                result = {"ok": True, "nodes": [], "links": [],
                        "counts": {"raw": 0, "dp": 0, "rc": 0},
                        "max_raw_id": int(max_raw), "zone": zone or None,
                        "query": query, "reason": "no_match",
                        "elapsed_ms": int((time.perf_counter() - start) * 1000)}
                _g3d_budget.check()
                _g3d_mark("seed")
                _g3d_mark("finalize")
                _g3d_emit(result, "no_match")
                return result
            if not raw_rows:
                # default view: PREFER turns that already have distilled
                # knowledge — a graph of structure, not a star of raw backlog
                # (Anh 11-07: 'chưa thật sự graph, rời rạc').
                base = ("SELECT id, writer, session_id, zone, source_type, "
                        "substr(COALESCE(user_prompt,''),1,240) FROM raw_turns rt "
                        "WHERE COALESCE(deleted_at,'')='' ")
                dp_exists = ("AND EXISTS(SELECT 1 FROM distilled_points dp "
                             "WHERE dp.raw_turn_id=rt.id AND COALESCE(dp.deleted_at,'')='' "
                             + _servable_dp + ") ")
                if zone:
                    raw_rows = conn.execute(
                        base + "AND zone=? " + dp_exists
                        + "ORDER BY id DESC LIMIT ?", [zone, raw_budget]).fetchall()
                    if not raw_rows:  # nothing distilled yet in scope -> recent raws
                        raw_rows = conn.execute(
                            base + "AND zone=? ORDER BY id DESC LIMIT ?",
                            [zone, raw_budget]).fetchall()
                else:
                    # Enumerate zone keys through the zone index, then bound each
                    # ranked slice BEFORE reading prompt bodies. A window over
                    # all raw rows sorts/hydrates history even for limit=500.
                    zones = []
                    for (z,) in conn.execute("SELECT DISTINCT zone FROM raw_turns"):
                        if not z and "" in zones:
                            continue
                        scope = "(zone IS NULL OR zone='')" if not z else "zone=?"
                        args = [] if not z else [z]
                        if conn.execute("SELECT 1 FROM raw_turns WHERE " + scope
                                        + " AND COALESCE(deleted_at,'')='' LIMIT 1",
                                        args).fetchone():
                            zones.append(z or "")
                    per = max(1, (raw_budget + len(zones) - 1) // max(1, len(zones)))
                    for z in zones:
                        scope = "(zone IS NULL OR zone='')" if not z else "zone=?"
                        args = [] if not z else [z]
                        selected = conn.execute(
                            "SELECT id FROM raw_turns rt WHERE " + scope
                            + " AND COALESCE(deleted_at,'')='' " + dp_exists
                            + "ORDER BY id DESC LIMIT ?", args + [per]).fetchall()
                        ids = [int(row[0]) for row in selected]
                        if len(ids) < per:
                            exclusion = (" AND id NOT IN (" + ",".join("?" for _ in ids)
                                         + ")") if ids else ""
                            ids.extend(int(row[0]) for row in conn.execute(
                                "SELECT id FROM raw_turns WHERE " + scope
                                + " AND COALESCE(deleted_at,'')=''" + exclusion
                                + " ORDER BY id DESC LIMIT ?", args + ids + [per - len(ids)]))
                        if ids:
                            raw_rows.extend(conn.execute(
                                base + "AND id IN (" + ",".join("?" for _ in ids) + ")",
                                ids).fetchall())
                    raw_rows.sort(key=lambda row: row[0], reverse=True)
            raw_rows = _fair(raw_rows, lambda r: r[3] or '', raw_budget)
            _g3d_mark("seed")
            nodes: list[dict[str, Any]] = []
            links: list[dict[str, Any]] = []
            raw_ids = [int(r[0]) for r in raw_rows]
            for r in raw_rows:
                # human label = actual content snippet; ids/writer live in meta
                text = _snip(r[5], 70) or f"{r[1] or r[4] or 'turn'} · {_snip(r[2], 30)}"
                nodes.append({"id": f"r{r[0]}", "group": "raw", "zone": r[3],
                              "label": text,
                              "meta": f"Hội thoại gốc · RT {r[0]} · {r[1] or r[4] or ''} · zone {r[3] or '-'}",
                              "detail": _snip(r[5], 240), "val": 3})
            raw_zone = {int(r[0]): (r[3] or "") for r in raw_rows}
            # semantic edge 1: cùng phiên hội thoại (thread) — nối tuần tự
            by_session: dict[str, list[int]] = {}
            for r in raw_rows:
                by_session.setdefault(str(r[2] or ""), []).append(int(r[0]))
            for _sid, _ids in by_session.items():
                if _sid and len(_ids) > 1:
                    _ids.sort()
                    for _a, _b in zip(_ids, _ids[1:]):
                        links.append({"source": f"r{_a}", "target": f"r{_b}",
                                      "kind": "session"})
            dp_count = rc_count = 0
            if raw_ids:
                # (a) budget dp theo limit: dp_budget = limit - len(raw_ids), cho phép 0
                dp_budget = min(dp_budget_target, max(0, limit - len(raw_ids)))
                dp_rows = []
                if dp_budget > 0:
                    # (IN-list chunk) chunk raw_ids thành nhóm ≤500 để tránh SQLITE_MAX_VARIABLE_NUMBER
                    _CHUNK = 500
                    dp_rows_all = []
                    for _i in range(0, len(raw_ids), _CHUNK):
                        _chunk = raw_ids[_i:_i + _CHUNK]
                        _ph = ",".join("?" * len(_chunk))
                        dp_rows_all.extend(conn.execute(
                            f"SELECT id, raw_turn_id, subject, snip FROM ("
                            f"SELECT id, raw_turn_id, subject, substr(COALESCE(point,''),1,260) AS snip, "
                            f"ROW_NUMBER() OVER (PARTITION BY raw_turn_id ORDER BY "
                            f"EXISTS(SELECT 1 FROM rag_chunks rc WHERE rc.point_id=dp.id "
                            f"AND COALESCE(rc.deleted_at,'')='') DESC, id DESC) AS rn "
                            f"FROM distilled_points dp WHERE raw_turn_id IN ({_ph}) "
                            f"AND COALESCE(deleted_at,'')='' {_servable_dp}) ORDER BY rn, id DESC LIMIT ?",
                            _chunk + [dp_budget]).fetchall())
                    # gộp và sort lại theo id DESC (vì từng chunk đã sort nhưng gộp cần re-sort)
                    dp_rows_all.sort(key=lambda x: int(x[0]), reverse=True)
                    dp_rows = _fair(dp_rows_all, lambda d: raw_zone.get(int(d[1]), ''), dp_budget)
                dp_ids = []
                dp_zone = {}
                by_subject: dict[str, list[int]] = {}
                for d in dp_rows:
                    dp_ids.append(int(d[0]))
                    dp_zone[int(d[0])] = raw_zone.get(int(d[1]), "")
                    _subj = " ".join(str(d[2] or "").split()).lower()
                    if _subj:
                        by_subject.setdefault(_subj, []).append(int(d[0]))
                    nodes.append({"id": f"d{d[0]}", "group": "dp",
                                  "zone": raw_zone.get(int(d[1]), ""),
                                  "label": _snip(d[2], 48) or _snip(d[3], 48) or f"điểm {d[0]}",
                                  "meta": f"Điểm chưng cất · DP {d[0]}",
                                  "detail": _snip(d[3], 260), "val": 2})
                    links.append({"source": f"r{d[1]}", "target": f"d{d[0]}",
                                  "kind": "derive"})
                # semantic edge 2: cùng chủ đề (subject) — nối chuỗi các điểm
                # chưng cất chung subject, kể cả khác hội thoại/zone
                for _subj, _dids in by_subject.items():
                    if len(_dids) > 1:
                        _dids.sort()
                        for _a, _b in zip(_dids, _dids[1:]):
                            links.append({"source": f"d{_a}", "target": f"d{_b}",
                                          "kind": "subject"})
                dp_count = len(dp_ids)
                _g3d_mark("expand_dp")
                if dp_ids:
                    # (a) budget rc theo limit: rc_budget = limit - len(raw_ids) - len(dp_ids)
                    rc_budget = max(0, limit - len(raw_ids) - len(dp_ids))
                    if rc_budget > 0:
                        # (IN-list chunk) chunk dp_ids thành nhóm ≤500
                        _CHUNK = 500
                        rc_rows_all = []
                        for _i in range(0, len(dp_ids), _CHUNK):
                            _chunk = dp_ids[_i:_i + _CHUNK]
                            _ph2 = ",".join("?" * len(_chunk))
                            rc_rows_all.extend(conn.execute(
                                f"SELECT id, point_id, snip FROM ("
                                f"SELECT id, point_id, substr(COALESCE(chunk_text,''),1,220) AS snip, "
                                f"ROW_NUMBER() OVER (PARTITION BY point_id ORDER BY id DESC) AS rn "
                                f"FROM rag_chunks WHERE point_id IN ({_ph2}) "
                                f"AND COALESCE(deleted_at,'')='') ORDER BY rn, id DESC LIMIT ?",
                                _chunk + [rc_budget]).fetchall())
                        rc_rows_all.sort(key=lambda x: int(x[0]), reverse=True)
                        rc_rows = _fair(rc_rows_all, lambda c: dp_zone.get(int(c[1]), ''), rc_budget)
                    else:
                        rc_rows = []
                    for c in rc_rows:
                        nodes.append({"id": f"c{c[0]}", "group": "rc",
                                      "zone": dp_zone.get(int(c[1]), ""),
                                      "label": _snip(c[2], 60) or f"mảnh {c[0]}",
                                      "meta": f"Mảnh RAG · RC {c[0]}",
                                      "detail": _snip(c[2], 220), "val": 1})
                        links.append({"source": f"d{c[1]}", "target": f"c{c[0]}",
                                      "kind": "derive"})
                    rc_count = len(rc_rows)
                    _g3d_mark("expand_rc")
            max_raw = conn.execute(
                "SELECT COALESCE(MAX(id),0) FROM raw_turns").fetchone()[0]
            # (b) post-cut hàng rào tuyệt đối: nếu tổng nodes > limit, cắt theo
            # ưu tiên raw -> dp -> rc (nodes đã được append theo đúng thứ tự đó).
            if len(nodes) > limit:
                nodes = nodes[:limit]
                _kept = {n["id"] for n in nodes}
                links = [l for l in links
                         if l.get("source") in _kept and l.get("target") in _kept]
            raw_count = sum(1 for n in nodes if n.get("group") == "raw")
            dp_count = sum(1 for n in nodes if n.get("group") == "dp")
            rc_count = sum(1 for n in nodes if n.get("group") == "rc")
        _g3d_budget.check()
        result = {"ok": True, "nodes": nodes, "links": links,
                "counts": {"raw": raw_count, "dp": dp_count, "rc": rc_count},
                "max_raw_id": int(max_raw), "zone": zone or None,
                "query": query or None,
                "limit": limit, "sampled": True,
                "sampling": "balanced_raw_dp_rc_by_zone",
                "elapsed_ms": int((time.perf_counter() - start) * 1000)}
        _g3d_mark("finalize")
        _g3d_emit(result, "ok")
        return result
    except Exception as exc:
        log_event(exception_event("graph3d_error", exc, agent_id=body.get("agent_id")))
        outcome = "timeout" if isinstance(exc, GraphTimeout) else "error"
        result = {"ok": False, "result": outcome, "error": str(exc),
                "error_name": exc.error_name if isinstance(exc, GraphTimeout) else type(exc).__name__,
                "elapsed_ms": int((time.perf_counter() - start) * 1000)}
        _g3d_mark(_g3d_active[0])
        _g3d_emit(result, outcome)
        return result


def _ask_fields(planned: dict[str, Any], result: str) -> dict[str, Any]:
    """Ask diagnostic fields. Quality is not coverage %."""
    pre = planned.get("pre") or {}
    tr = pre.get("retrieval_trace") or {}
    hits = planned.get("hits") or []
    graph_hits = planned.get("graph_hits") or []
    hit_count = len(hits) + len(graph_hits)
    gate = pre.get("hit_gate") or {}
    if result == "no_context":
        gate_reason = gate.get("reason_code") or "no_hits"
    elif planned.get("fallback_used"):
        gate_reason = "fts_fallback"
    else:
        gate_reason = gate.get("reason_code") or "accepted"
    out = {
        "hit_count": hit_count,
        "gate_reason": gate_reason,
        "query_budget_ms": tr.get("query_budget_ms"),
        "fallback_used": bool(planned.get("fallback_used")),
        "ask_quality": {
            "result": result,
            "hit_count": hit_count,
            "fallback_used": bool(planned.get("fallback_used")),
            "plan_source": planned.get("plan_source"),
        },
    }
    if tr.get("retrieve_stage") is not None:
        out["retrieve_stage"] = tr.get("retrieve_stage")
    return out
def ask_prepare(body: dict[str, Any]) -> dict[str, Any]:
    """Retrieval + context build cho Ask streaming (local SSE).

    Tách phần pre-search + dùng context ra khỏi bước gọi model, để Handler có thể mở SSE
    tới :8088 với idle-watchdog. Trả về: {ok, result, sys_prompt, user_prompt, sources,...}.
    """
    _bind_api_globals()
    question = clean_space(body.get("question") or body.get("query") or body.get("q") or "")
    if not question:
        return {"ok": False, "result": "error", "error_name": "MissingField", "error": "question required"}
    from clm_lib.ask_planner import run_planned_retrieval
    planned = run_planned_retrieval(
        question, body,
        handle_pre_search=handle_pre_search,
        graph_presearch=globals().get("graph_presearch"),
        planner_text=str(body.get("planner_text") or ""),
    )
    pre = planned.get("pre") or {}
    if not planned.get("ok"):
        return {"ok": False, "result": "error",
                "error_name": pre.get("error_name") or "PRE_SEARCH_ERROR",
                "error": pre.get("reason") or pre.get("error") or "pre_search failed",
                "question": question,
                "plan": planned.get("plan"),
                "plan_source": planned.get("plan_source")}
    hits = planned.get("hits") or []
    ctx_lines = planned.get("ctx_lines") or []
    sources = planned.get("sources") or []
    graph_hits = planned.get("graph_hits") or []
    if not hits and not graph_hits and not ctx_lines:
        return {"ok": True, "result": "no_context", "question": question, "sources": [],
                "note": "Không tìm thấy context liên quan trong memory - thử câu hỏi khác hoặc bỏ filter zone.",
                "plan": planned.get("plan"),
                "plan_source": planned.get("plan_source"),
                **_ask_fields(planned, "no_context")}
    sys_prompt = ("Bạn là 'second brain' cá nhân của người dùng. CHỈ trả lời dựa trên CONTEXT "
                  "được cung cấp - không bịa. Sau mỗi ý chính, trích nguồn bằng [n] khớp số "
                  "trong CONTEXT. Nếu context không đủ, nói thẳng là không đủ dữ liệu. "
                  + (_S06_TRUNCATION_INSTRUCTION + " " if _env_flag("CLM_ASKFIX_S06", False) else "")
                  + "Trả lời tiếng Việt, ngắn gọn, có cấu trúc.")
    user_prompt = "CONTEXT:\n" + "\n".join(ctx_lines) + f"\n\nCÂU HỎI: {question}"
    return {"ok": True, "result": "prepared", "question": question, "sources": sources,
            "sys_prompt": sys_prompt, "user_prompt": user_prompt,
            "model_target": clean_space(body.get("model_target") or "qnight").lower(),
            "graph_status": (pre or {}).get("graph_status"),
            "plan": planned.get("plan"),
            "plan_source": planned.get("plan_source"),
            **_ask_fields(planned, "prepared")}


def _local_slots_busy(url: str) -> bool:
    """C3 (R2): True when the local :8088 server has NO idle generation slot.

    Fail-closed busy semantics, same D2 gate as qsleep/bin/clm_qtask_metadata.py
    _slots_gate (base-URL split pattern from its L776): timeout / connection
    error / unparseable body / non-list payload / all slots processing ALL read
    as busy; only an explicit is_processing False on a JSON list slot proceeds.
    ONE check at 0.6s, no retry loop: the interactive /ask leg must fail fast,
    unlike the batch metadata gate which re-checks SLOTS_GATE_CHECKS times.
    """
    import urllib.request as _u
    base = url.split("/v1/")[0] if "/v1/" in url else url.rstrip("/").removesuffix("/v1")
    slots_url = base.rstrip("/") + "/slots"
    try:
        with _u.urlopen(slots_url, timeout=0.6) as resp:
            status = getattr(resp, "status", 200)
            raw = resp.read().decode("utf-8", "replace")
        if 200 <= status < 300:
            payload = json.loads(raw)
            if isinstance(payload, list):
                return not any(isinstance(s, dict) and s.get("is_processing") is False
                               for s in payload)
    except Exception:
        pass  # timeout / refused / unparseable -> busy (fail-closed)
    return True


def handle_ask(body: dict[str, Any]) -> dict[str, Any]:
    """R9 GRANT-AT-ENTRY wrapper + R10-N01 three-state lease cleanup.

    The wrapper owns the entry lease/intent lifecycle, but it must NEVER
    fabricate a transport/idle proof for a lease that already POSTed. Three
    states (R9-N01):
      (a) NEVER POSTED (post_at is None): the request exited before generation
          (early return / exception / retrieval-only). No POST can be in
          flight, so the wrapper releases the holder directly.
      (b) POSTED (post_at set) but transport not yet closed: the generation
          worker/helper still owns the lease. The wrapper does NOT touch it;
          release happens only on the worker's real transport-close + idle
          proof (or the bounded owned-work reaper). Fabricating proof here
          cleared the fence while the server was still generating (max=2).
      (c) transport closed for real: the existing release discipline applies.
    """
    from clm_lib import p3_local_lease as _em
    _box = [None]
    _lease_box = [None]
    try:
        return _handle_ask_body(body, _box, _lease_box)
    finally:
        if _box[0] is not None:
            _em.complete_legacy_intent(_box[0])
        _lx = _lease_box[0]
        if _lx is not None and not _lx.released:
            if _lx.post_at is None:
                # (a) never posted: safe to release the entry holder directly.
                _lx.note_transport_closed()
                _lx.idle_proof = True
                _lx.idle_at = __import__("time").monotonic()
                _lx.release()
            # (b) posted but not transport-closed: leave the lease to the
            # worker/owned-account lifecycle; NEVER fabricate proof here.
            # (c) transport closed: the body/worker already ran the discipline.


def _handle_ask_body(body: dict[str, Any], _entry_intent_box: list, _entry_lease_box: list) -> dict[str, Any]:
    """Second-brain RAG answer (phase 2, 2026-07-11).

    pre_search top-k -> build cited CONTEXT -> local Qwen (8088, OpenAI-compat)
    synthesizes a Vietnamese answer grounded ONLY in that context, citing [n].
    Fail-loud when Qwen is down (no silent empty answer)."""
    _bind_api_globals()
    start = time.perf_counter()
    # R1-N01 (V1): the receipt is stamped ONCE at handler ENTRY under the
    # contract flag, BEFORE any pre-check/dispatch work, so pre-check delay
    # consumes the same absolute deadline D. perf_counter `start` stays only
    # for legacy elapsed_ms. Use the real time module so a frozen `time`
    # (legacy parity probes) does not break the ON path.
    import time as _time_mod
    _contract_on_entry = _env_flag("CLM_ASK_P3_CONTRACT", False)
    _receipt_monotonic = _time_mod.monotonic() if _contract_on_entry else None
    _on_epoch_gen = None
    from clm_lib import p3_local_lease as _epoch_mod
    # R10-N03/N04: classify by the REAL execution path, decided with the SAME
    # condition the P3 dispatch uses (backend local + model_target qnight + no
    # images + BACKGROUND=1). A local request WITH images under BACKGROUND=1
    # still goes JSON -> it MUST grant-at-entry too (R9-N03). backend=auto is
    # NOT reserved local at entry: the router may pick cloud, and a local holder
    # must not preempt cloud routing (R9-N04); auto grants the local fence only
    # when the local leg is actually chosen (grant-at-local-decision below).
    _backend_entry = clean_space(body.get("backend") or "auto").lower()
    if _backend_entry == "commandcode":
        _backend_entry = "cli"
    _target_entry = clean_space(body.get("model_target") or body.get("target") or "qnight").lower()
    _has_images = bool(body.get("images") or body.get("image_urls"))
    _will_p3 = (os.environ.get("CLM_P3_BACKGROUND", "0") == "1"
                and _backend_entry == "local" and _target_entry == "qnight"
                and not _has_images)
    _is_local_json = (_backend_entry == "local" and not _will_p3)
    _is_auto = (_backend_entry == "auto")
    # R11-N03: ONLY a local execution path grants/fences at entry. Explicit
    # api/cli go straight to the router (cloud is never fenced, invariant V2);
    # they do NOT open/drain the local epoch. auto grants at local-decision.
    _is_local_path = (_backend_entry == "local")
    if _contract_on_entry and _is_local_json:
        from clm_lib.backend_guard import LOCAL_QWEN_URL as _entry_url
        _gst, _gpay = _epoch_mod.grant_at_entry(_entry_url, "ask_json", want_on=True)
        if _gst == _epoch_mod.ACQUIRED:
            _entry_lease_box[0] = _gpay
            _on_epoch_gen = _epoch_mod.epoch_generation()
        else:
            return {"ok": False, "result": "error", "error_name": "ASK_LOCAL_BUSY",
                    "error": "local generation lease held by another owner",
                    "elapsed_ms": int((time.perf_counter() - start) * 1000)}
    elif _contract_on_entry and _is_local_path:
        # local P3 path: open/drain epoch here; the P3 branch grants the lease.
        _epoch_mod.set_contract_epoch(True)
        _reenter_end = _time_mod.monotonic() + 2.5
        while not _epoch_mod.epoch_on() and _time_mod.monotonic() < _reenter_end:
            if not _epoch_mod.epoch_draining():
                _epoch_mod.set_contract_epoch(True)
            if _epoch_mod.epoch_on():
                break
            _time_mod.sleep(0.02)
        if not _epoch_mod.epoch_on():
            return {"ok": False, "result": "error", "error_name": "ASK_LOCAL_BUSY",
                    "error": "local generation lease held by another owner",
                    "elapsed_ms": int((time.perf_counter() - start) * 1000)}
        _on_epoch_gen = _epoch_mod.epoch_generation()
    elif not _contract_on_entry and not _epoch_mod.any_holders():
        if _is_local_json:
            _entry_intent_box[0] = _epoch_mod.close_epoch_and_register_intent()
        elif _is_local_path or _is_auto:
            # R11-N04: a clean OFF (no holder) closes the epoch for local AND
            # auto, so a post-drain auto OFF is byte-identical HEAD (no stale
            # ON epoch forcing /slots or serialization). api/cli never touched
            # the epoch, so they need no close.
            _epoch_mod.set_contract_epoch(False)
    question = clean_space(body.get("question") or body.get("query") or body.get("q") or "")
    if not question:
        return {"ok": False, "result": "error", "error": "question required",
                "error_name": "MissingField"}
    model_target = clean_space(body.get("model_target") or body.get("target") or "qnight").lower()
    if model_target not in ("qnight", "qsleep"):
        return {"ok": False, "result": "error", "error_name": "ASK_TARGET_INVALID",
                "error": "model_target must be qnight or qsleep"}
    backend = clean_space(body.get("backend") or "auto").lower()
    if backend == "commandcode":
        backend = "cli"
    if backend not in ("auto", "local", "api", "cli"):
        return {"ok": False, "result": "error", "error_name": "ASK_BACKEND_INVALID",
                "error": "backend must be auto, local, api, or cli",
                "model_target": model_target}
    # P3 is a local execution strategy, not a backend-selection policy.
    # Auto/api/cli must reach the normal slot/preference/fallback router.
    if (os.environ.get("CLM_P3_BACKGROUND", "0") == "1"
            and backend == "local" and model_target == "qnight"
            and not (body.get("images") or body.get("image_urls"))):
        from clm_lib.p3_ask_adapter import AskAdapter, run as run_p3_ask
        from clm_lib.admission import AdmissionRejected, get_pool
        # P3 R4 (2026-11-29): the P3 branch used to bypass the R2 /slots
        # pre-check entirely (it returns before _ask_once), so backend=local
        # explicit could never report ASK_LOCAL_BUSY while P3 was on. Same
        # gate, same fail-closed helper, checked BEFORE any P3 work. The P3
        # adapter generation leg targets LOCAL_QWEN_URL (:8088), so the
        # pre-check uses that URL. Idle slot -> P3 path unchanged.
        from clm_lib.backend_guard import LOCAL_QWEN_URL
        # V2 fence (P3 seam spec 2026-11-29): while an API-owned P3 owner
        # holds the local lease -- including the window between its POST
        # intent and the POST itself, and its drain after a cancel -- a
        # second local generation must not be posted. Consulted even when
        # CLM_ASK_SLOTS_GATE=0 and while the contract flag is OFF but an
        # old owner has not drained yet.
        from clm_lib import p3_local_lease as _lease_mod
        # R9 GRANT-AT-ENTRY (owned P3): an ON P3 caller acquires the entry
        # lease HERE, before retrieval, so it is a holder for the whole
        # request. The seam generation leg reuses this lease (no late acquire).
        if _contract_on_entry and _entry_lease_box[0] is None:
            _gst, _gpay = _lease_mod.grant_at_entry(LOCAL_QWEN_URL, "p3_owned", want_on=True)
            if _gst == _lease_mod.ACQUIRED:
                _entry_lease_box[0] = _gpay
            else:
                return {"ok": False, "result": "error", "error_name": "ASK_LOCAL_BUSY",
                        "error": "local generation lease held by another owner",
                        "model_target": model_target, "backend": "local",
                        "elapsed_ms": int((time.perf_counter() - start) * 1000)}
        if _lease_mod.busy_except(LOCAL_QWEN_URL, _entry_lease_box[0]):
            log_event({"kind": "ask_local_busy_skip", "backend": "local",
                       "model_target": model_target, "url_host": "127.0.0.1",
                       "route": "p3_local_lease"})
            return {"ok": False, "result": "error", "error_name": "ASK_LOCAL_BUSY",
                    "error": "local generation lease held by another owner",
                    "model_target": model_target, "backend": "local",
                    "elapsed_ms": int((time.perf_counter() - start) * 1000)}
        if _env_flag("CLM_ASK_SLOTS_GATE", True) and _local_slots_busy(LOCAL_QWEN_URL):
            log_event({"kind": "ask_local_busy_skip", "backend": "local",
                       "model_target": model_target, "url_host": "127.0.0.1",
                       "route": "p3_background"})
            return {"ok": False, "result": "error", "error_name": "ASK_LOCAL_BUSY",
                    "error": "local slot busy (/slots pre-check): no idle generation slot",
                    "model_target": model_target, "backend": "local",
                    "elapsed_ms": int((time.perf_counter() - start) * 1000)}
        adapter = getattr(_active_api_module(), "P3_ASK_ADAPTER", None)
        if not isinstance(adapter, AskAdapter):
            return {"ok": True, "result": "p3_background", "status": "DEFERRED",
                    "executed": False, "reason": "trusted_async_adapter_unavailable"}
        try:
            # R11-N01: publish the entry lease capability for THIS request only;
            # reset the contextvar token in finally so it never leaks into a
            # later trusted request on the same thread.
            from clm_lib.p3_seam import ENTRY_LEASE as _entry_lease_var
            _el_token = _entry_lease_var.set(_entry_lease_box[0])
            try:
                if _contract_on_entry:
                    return run_p3_ask(adapter, body, get_pool(),
                                      receipt=_receipt_monotonic, contract=True)
                return run_p3_ask(adapter, body, get_pool(), contract=False)
            finally:
                _entry_lease_var.reset(_el_token)
        except AdmissionRejected as exc:
            return {"ok": False, "error_name": exc.error_name, "admission": exc.as_dict()}
        except ValueError as exc:
            return {"ok": False, "error_name": "P3_ASK_ADAPTER_INVALID", "error": str(exc)}
    from clm_lib.ask_planner import run_planned_retrieval
    planned = run_planned_retrieval(
        question, body,
        handle_pre_search=handle_pre_search,
        graph_presearch=globals().get("graph_presearch"),
        planner_text=str(body.get("planner_text") or ""),
    )
    pre = planned.get("pre") or {}
    if not planned.get("ok"):
        return {
            "ok": False,
            "result": "error",
            "error_name": pre.get("error_name") or "PRE_SEARCH_ERROR",
            "error": pre.get("reason") or pre.get("error") or "pre_search failed",
            "question": question,
            "plan": planned.get("plan"),
            "plan_source": planned.get("plan_source"),
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
    hits = planned.get("hits") or []
    ctx_lines = planned.get("ctx_lines") or []
    sources = planned.get("sources") or []
    graph_hits = planned.get("graph_hits") or []
    if not hits and not graph_hits and not ctx_lines:
        return {"ok": True, "result": "no_context", "answer": "",
                "sources": [], "question": question,
                "note": "Không tìm thấy context liên quan trong memory — thử câu hỏi khác hoặc bỏ filter zone.",
                "plan": planned.get("plan"),
                "plan_source": planned.get("plan_source"),
                "elapsed_ms": int((time.perf_counter() - start) * 1000),
                **_ask_fields(planned, "no_context")}
    sys_prompt = ("Bạn là 'second brain' cá nhân của người dùng. CHỈ trả lời dựa trên CONTEXT "
                  "được cung cấp — không bịa. Sau mỗi ý chính, trích nguồn bằng [n] khớp số "
                  "trong CONTEXT. Nếu context không đủ, nói thẳng là không đủ dữ liệu. "
                  + (_S06_TRUNCATION_INSTRUCTION + " " if _env_flag("CLM_ASKFIX_S06", False) else "")
                  + "Trả lời tiếng Việt, ngắn gọn, có cấu trúc.")
    # Qwen thinking model: without this the think block eats the whole token
    # budget and message.content comes back EMPTY (observed live 11-07;
    # '/no_think' soft-switch is NOT honored by this template — the
    # chat_template_kwargs flag is, verified against llama-server 8088).
    user_prompt = "CONTEXT:\n" + "\n".join(ctx_lines) + f"\n\nCÂU HỎI: {question}"
    # Vision query-time (2026-08-18): body.images = list of data:/http(s) URLs.
    # Images ride ALONGSIDE the retrieved CONTEXT, never replacing it. Only the
    # local Qwen-VL (:8088 with mmproj) can see them; api/cli slots stay text.
    # llama.cpp #24303: adjacent image parts merge into one "super-frame", so a
    # "[ảnh k]" text part is inserted before every image to keep them separate.
    _imgs_raw = body.get("images") or body.get("image_urls") or []
    image_urls: list[str] = []
    if isinstance(_imgs_raw, str):
        _imgs_raw = [_imgs_raw]
    if isinstance(_imgs_raw, list):
        for _u in _imgs_raw[:_ASK_MAX_IMAGES]:
            _u = str(_u or "").strip()
            if not _u.startswith(("data:image/", "http://", "https://")):
                continue
            if _u.startswith("data:image/") and len(_u) > 1_500_000:
                continue
            image_urls.append(_u)
    # model_target / backend already validated before retrieval (M-08 d).
    try:
        _slot_name = "qsleep_backend.json" if model_target == "qsleep" else "qnight_backend.json"
        _slot = json.loads((HOME / "qsleep" / "ledger" / _slot_name).read_text(encoding="utf-8"))
        if not isinstance(_slot, dict):
            _slot = {}
    except Exception:
        _slot = {}
    slot_backend = clean_space(_slot.get("backend") or "").lower()
    slot_model = clean_space(_slot.get("model") or "")
    _ask_model_id = clean_space(body.get("model_id") or body.get("ask_model") or "")
    from clm_lib.ask_prefs import AskPrefInvalid, read_ask_pref
    saved_models = None

    def model_for_leg(leg):
        nonlocal saved_models
        if leg == "local":
            return _ask_model_id if backend != "auto" else ""
        if _ask_model_id:
            return _ask_model_id
        if saved_models is None:
            _, saved_models = read_ask_pref(HOME / "qsleep" / "ledger" / "ask_pref.json")
        return clean_space(saved_models.get(leg + "_model") or "") or slot_model

    if backend in ("api", "cli"):
        try:
            _eff = model_for_leg(backend)
        except AskPrefInvalid as exc:
            return {"ok": False, "result": "error", "error_name": "ASK_PREF_INVALID", "error": str(exc)}
        if not _eff:
            return {"ok": False, "result": "error", "error_name": "ASK_MODEL_NOT_CONFIGURED",
                    "error": "%s chua co model (nap o tab Nha cung cap Cloud hoac gui model_id)" % backend,
                    "model_target": model_target, "backend": backend}
        if image_urls:
            # H-03: images only attach on local; refuse silent drop on api/cli.
            return {"ok": False, "result": "error",
                    "error_name": "ASK_IMAGES_REQUIRE_LOCAL",
                    "error": "images chi gui duoc qua backend=local (Qwen-VL)",
                    "model_target": model_target, "backend": backend,
                    "images_used": False}
    _ask_max_tokens = clamp_int(os.environ.get("CLM_ASK_MAX_TOKENS"), 2048, 128, 8192)
    import urllib.request as _ur
    from clm_lib.admission import AdmissionRejected, get_pool
    try:
        _ticket = get_pool().acquire("ask")
    except AdmissionRejected as _adm:
        return {"ok": False, "result": "error", "error_name": _adm.error_name,
                "error": str(_adm), "admission": _adm.as_dict(),
                "question": question,
                "elapsed_ms": int((time.perf_counter() - start) * 1000)}

    def _ask_once(_be, _model_id):
        from clm_lib.backend_guard import resolve_backend
        _dec = resolve_backend(
            "ask", target=model_target,
            backend_override=_be, model_override=_model_id,
        )
        _headers = {"Content-Type": "application/json"}
        _headers.update(_dec["headers"])
        _url = _dec["url"]
        _slots_checked_idle = False
        if _be in ("api", "cli"):
            _payload = {"model": "q",
                        "messages": [{"role": "system", "content": sys_prompt},
                                     {"role": "user", "content": user_prompt}],
                        "temperature": 0.3, "max_tokens": _ask_max_tokens}
            _timeout = 600
        else:
            # C3 (R2 2026-11-28): /slots pre-check BEFORE the local request. The
            # :8088 server has ONE generation slot; when qnight/qsleep holds it,
            # the POST below waits out the 180s backstop before the auto-chain
            # falls back (measured /ask 244-285s vs ~6s api). Busy -> fail fast.
            # CLM_ASK_SLOTS_GATE=0 restores the legacy wait (rollback flag).
            if _env_flag("CLM_ASK_SLOTS_GATE", True):
                if _local_slots_busy(_url):
                    from urllib.parse import urlsplit
                    try:
                        _busy_host = urlsplit(_url).hostname
                    except ValueError:
                        _busy_host = None
                    log_event({"kind": "ask_local_busy_skip", "backend": _be,
                               "model_target": model_target, "url_host": _busy_host})
                    _busy_en = "ASK_LOCAL_BUSY" if backend == "local" else "QWEN_UNAVAILABLE"
                    return (False, "", "", _busy_en,
                            "local slot busy (/slots pre-check): no idle generation slot",
                            None, None, "", None)
                _slots_checked_idle = True
            _uc = user_prompt
            if image_urls:
                _parts = [{"type": "text", "text": user_prompt}]
                for _k, _u in enumerate(image_urls, 1):
                    _parts.append({"type": "text", "text": "[anh %d]" % _k})
                    _parts.append({"type": "image_url", "image_url": {"url": _u}})
                _uc = _parts
            from clm_lib.ask_generation import build_local_payload
            _payload = build_local_payload(sys_prompt, _uc, _ask_max_tokens)
            # R5 (2026-11-29): race check-then-POST measured (P08 auto run3
            # 266s = the full 180s backstop: qnight reclaimed the idle slot
            # between the pre-check and the POST). Once the gate SAW idle,
            # cap the wait at 45s (+120s/image) -- real local answers measured
            # ~6-20s; thinking mode may exceed 45s, an approved trade-off.
            # Gate OFF keeps the legacy 180s backstop (rollback semantics).
            _timeout = min(600, (45 if _slots_checked_idle else 180) + 120 * len(image_urls))
        _timeout = min(_timeout, max(1, int(_ticket.remaining())))
        _req = _ur.Request(_url, data=json.dumps(_payload).encode("utf-8"), headers=_headers, method="POST")
        # V2 fence: a P3 owner between intent and POST (or draining after a
        # cancel) owns the single local slot; this JSON leg must not add a
        # second generation. Same fail-fast tuple as the R5 re-check.
        from clm_lib import p3_local_lease as _lease_mod
        if _be == "local" and _lease_mod.busy_except(_url, _entry_lease_box[0]):
            log_event({"kind": "ask_local_busy_skip", "backend": _be,
                       "model_target": model_target, "url_host": "127.0.0.1",
                       "route": "p3_local_lease"})
            _busy_en = "ASK_LOCAL_BUSY" if backend == "local" else "QWEN_UNAVAILABLE"
            return (False, "", "", _busy_en,
                    "local generation lease held by another owner",
                    None, None, "", None)
        # R5 (2026-11-29): pre-POST re-check narrows the check-then-POST race
        # window from retrieval+payload-build down to ~ms before the POST.
        if _slots_checked_idle and _local_slots_busy(_url):
            from urllib.parse import urlsplit
            try:
                _busy_host = urlsplit(_url).hostname
            except ValueError:
                _busy_host = None
            log_event({"kind": "ask_local_busy_skip", "backend": _be,
                       "model_target": model_target, "url_host": _busy_host,
                       "route": "local_recheck"})
            _busy_en = "ASK_LOCAL_BUSY" if backend == "local" else "QWEN_UNAVAILABLE"
            return (False, "", "", _busy_en,
                    "local slot busy (/slots re-check before POST)",
                    None, None, "", None)
        # Behavior-preserving extraction (P3 seam spec step 2): the POST +
        # error mapping + parse/labels block now lives in
        # clm_lib.ask_generation.post_and_parse, shared with the P3 seam.
        # guard=None keeps this route on the exact legacy urlopen/read path;
        # route_log/log_meta reproduce the legacy ask_leg_failed event bytes.
        from clm_lib.ask_generation import post_and_parse
        # F-03 (V2): the JSON local leg must hold the SAME exclusive lease
        # across its POST, not just sample busy(). Acquire is atomic: a P3
        # owner reserving between our busy() check and this acquire wins, and
        # we refuse instead of posting a second concurrent generation.
        # Cloud legs are never fenced.
        _json_lease = None
        _legacy_intent = None
        if _be == "local":
            # R9 GRANT-AT-ENTRY: an ON local caller already HOLDS the entry
            # lease (granted atomically at handler entry, before retrieval).
            # Reuse it directly -- no second acquire, no compare->acquire
            # window. The lease was the ON right; mark intent/post now.
            if _entry_lease_box[0] is not None:
                _json_lease = _entry_lease_box[0]
                _entry_lease_box[0] = None
                _status = _lease_mod.ACQUIRED
            elif _is_auto and _contract_on_entry:
                # R10-N04: an AUTO request did NOT reserve local at entry (the
                # router might pick cloud). Now that the LOCAL leg is actually
                # chosen, grant the local fence atomically at THIS decision
                # point (still one lock, no compare->acquire window). Cloud
                # legs never reach here, so they are never fenced.
                _gst, _gpay = _lease_mod.grant_at_entry(_url, "ask_json", want_on=True)
                if _gst == _lease_mod.ACQUIRED:
                    _json_lease = _gpay
                    _status = _lease_mod.ACQUIRED
                else:
                    _status = _lease_mod.REFUSED
                    _json_lease = None
            else:
                _status, _json_lease = _lease_mod.acquire_if_active(_url, owner="ask_json")
            # R7-N01: an OFF-era entry intent was registered AT HANDLER ENTRY
            # (before retrieval). Reuse it as the legacy intent for this POST
            # instead of the freshly acquired INACTIVE token, so the intent the
            # ON drain snapshots is the SAME one this caller completes. Complete
            # the redundant fresh token immediately.
            if _status == _lease_mod.INACTIVE and _entry_intent_box[0] is not None:
                _fresh_tok = _json_lease if isinstance(_json_lease, str) else None
                if _fresh_tok is not None:
                    _lease_mod.complete_legacy_intent(_fresh_tok)
                _json_lease = _entry_intent_box[0]
                _entry_intent_box[0] = None
            if _status == _lease_mod.REFUSED:
                # R2-N01: refused under the SAME critical section -- another
                # owner holds the endpoint. NEVER turn this into a POST via a
                # second busy() sample.
                log_event({"kind": "ask_local_busy_skip", "backend": _be,
                           "model_target": model_target, "url_host": "127.0.0.1",
                           "route": "p3_local_lease"})
                _busy_en = "ASK_LOCAL_BUSY" if backend == "local" else "QWEN_UNAVAILABLE"
                return (False, "", "", _busy_en,
                        "local generation lease held by another owner",
                        None, None, "", None)
            # R3-N02: INACTIVE carries an epoch-generation token. Revalidate it
            # right before POST under the lock; if the epoch flipped OFF->ON
            # since the decision, the INACTIVE permission is void -- re-decide
            # (acquire/refuse) instead of POSTing without a reservation.
            _legacy_intent = None
            if _status == _lease_mod.INACTIVE:
                # R3-N02 (R5): the INACTIVE token is a registered legacy intent.
                # Revalidate under lock right before POST; if the epoch opened
                # ON, complete the stale intent and re-decide (acquire/refuse).
                _legacy_intent = _json_lease if isinstance(_json_lease, str) else None
                _json_lease = None
                if _legacy_intent is not None and not _lease_mod.inactive_still_valid(_legacy_intent):
                    _lease_mod.complete_legacy_intent(_legacy_intent)
                    _legacy_intent = None
                    _status, _jl2 = _lease_mod.acquire_if_active(_url, owner="ask_json")
                    # R6-N03: keep ALL THREE re-decide outcomes. An INACTIVE
                    # second token is a REGISTERED intent -- store it in
                    # _legacy_intent so the finally completes it after transport
                    # close (or exception); dropping it orphans the intent and
                    # pins DRAINING forever.
                    if _status == _lease_mod.ACQUIRED:
                        _json_lease = _jl2 if isinstance(_jl2, _lease_mod.LocalLease) else None
                    elif _status == _lease_mod.INACTIVE:
                        _legacy_intent = _jl2 if isinstance(_jl2, str) else None
                        _json_lease = None
                    else:
                        _json_lease = None
                    if _status == _lease_mod.REFUSED:
                        log_event({"kind": "ask_local_busy_skip", "backend": _be,
                                   "model_target": model_target, "url_host": "127.0.0.1",
                                   "route": "p3_local_lease"})
                        _busy_en = "ASK_LOCAL_BUSY" if backend == "local" else "QWEN_UNAVAILABLE"
                        return (False, "", "", _busy_en,
                                "local generation lease held by another owner",
                                None, None, "", None)
            if _json_lease is not None:
                _json_lease.mark_intent()
                _json_lease.mark_post()
        try:
            return post_and_parse(_url, _headers, _payload, _timeout,
                                  backend_label=_be, route_log=log_event,
                                  log_meta={"model_target": model_target,
                                            "routing_backend": _headers.get("X-QGen-Backend")})
        finally:
            # R3-N02 (R5): complete the legacy intent after transport close so
            # an epoch-open drain knows this legacy POST is done.
            if _legacy_intent is not None:
                _lease_mod.complete_legacy_intent(_legacy_intent)
            if _json_lease is not None:
                # R1-N02: the release discipline was SNAPSHOTTED at acquire
                # time (an acquired lease only exists under the ON epoch or a
                # draining owner). Never re-read the flag here and never
                # fabricate idle_proof. A JSON owner that entered ON keeps the
                # ON idle-proof discipline until drain even if the flag flips
                # OFF mid-POST (no half-seam).
                _json_lease.note_transport_closed()
                # R1-N02 + R1-N04: a SHORT bounded idle wait inline; if not
                # proven idle quickly, hand the fence to the bounded reaper
                # (daemon) so the request thread returns promptly. The owner
                # keeps ON discipline (real idle proof) until drain -- never a
                # fabricated proof, never a flag re-read.
                if _json_lease.wait_idle(timeout=0.5):
                    _json_lease.release()
                else:
                    from clm_lib.p3_seam import _schedule_lease_reaper
                    from clm_lib.p3_deadline import SeamRequest as _SR
                    _sink = _SR(_time_mod.monotonic(), _time_mod.monotonic(), 0.0)
                    _sink.shutdown()
                    _schedule_lease_reaper(_json_lease, _sink)

    # Fix-ZB 2026-08-21: slot (qnight/qsleep_backend.json) VAN la chu so huu
    # backend+model. Ban chuoi-fallback truoc do chi doc ask_pref.json, nen mot
    # slot da chon backend=api + model=laguna-s-2.1 lai gui request KHONG co
    # X-QGen-Model -> gateway 8090 khong biet nap model nao. Nay slot_backend
    # duoc thu DAU chuoi va slot_model la fallback cuoi cho moi chang api/cli.
    from clm_lib.backend_guard import BackendConflictError
    conflict = None
    try:
        if backend == "auto":
            _order = ["api", "cli", "local"]
            if image_urls:
                # H-03: images only attach on local; try local first even if require=off.
                _order = ["local", "api", "cli"]
            elif slot_backend in _order:
                _order.remove(slot_backend)
                _order.insert(0, slot_backend)
        else:
            _order = [backend]
        _last = None; _tried = []; _skipped_cloud_local = False
        for _be in _order:
            try:
                _co2 = (HOME / "qsleep" / "ledger" / "qbackend_cloud.flag").exists()
            except Exception:
                _co2 = False
            if _be == "local" and _co2:
                _skipped_cloud_local = True
                continue
            try:
                _mid = model_for_leg(_be)
            except AskPrefInvalid as exc:
                return {"ok": False, "result": "error", "error_name": "ASK_PREF_INVALID", "error": str(exc)}
            _tried.append(_be)
            try:
                _ok, answer, model_used, _en, _er, usage, _akind, _reason, _finish = _ask_once(_be, _mid)
            except BackendConflictError as exc:
                if backend != "auto":
                    raise
                conflict = conflict or exc
                continue
            if _ok:
                log_event({"kind": "ask", "agent_id": body.get("agent_id"), "hits": len(hits),
                           "retrieval": "librarian/pre_search", "backend": _be,
                           "model_target": model_target, "model": model_used,
                           "answer_chars": len(answer), "auto_chain": _tried,
                           "answer_kind": _akind or "final",
                           "finish_reason": _finish,
                           "images_used": bool(image_urls) and _be == "local"})
                _fields = _ask_fields(planned, "answer")
                return {"ok": True, "result": "answer", "answer": answer,
                        "reasoning": _reason or "",
                        "finish_reason": _finish,
                        "sources": sources, "question": question,
                        "retrieval": "librarian/pre_search", "backend": _be,
                        "model_target": model_target, "model": model_used, "usage": usage,
                        "auto_chain": _tried,
                        "answer_kind": _akind or "final",
                        "images_used": bool(image_urls) and _be == "local",
                        "graph_status": (pre or {}).get("graph_status"),
                        "plan": planned.get("plan"),
                        "plan_source": planned.get("plan_source"),
                        "elapsed_ms": int((time.perf_counter() - start) * 1000),
                        **_fields}
            _last = {"error_name": _en, "error": _er, "backend": _be}
        if conflict is not None:
            raise conflict
        if not _tried and _skipped_cloud_local:
            return {"ok": False, "result": "error",
                    "error_name": "LOCAL_DISABLED_CLOUD_ONLY",
                    "error": "backend local bi tat (qbackend_cloud.flag)",
                    "hint": "tat qbackend_cloud.flag hoac dung backend=api/cli",
                    "sources": sources, "question": question, "backend": "local",
                    "model_target": model_target, "auto_chain": _tried,
                    "images_used": False,
                    "elapsed_ms": int((time.perf_counter() - start) * 1000)}
        return {"ok": False, "result": "error",
                "error_name": (_last or {}).get("error_name") or "ASK_ALL_BACKENDS_FAILED",
                "error": (_last or {}).get("error") or "tat ca backend deu loi",
                "hint": "auto da thu: " + ", ".join(_tried),
                "sources": sources, "question": question, "backend": (_last or {}).get("backend"),
                "model_target": model_target, "auto_chain": _tried,
                "images_used": False,
                "elapsed_ms": int((time.perf_counter() - start) * 1000)}
    finally:
        _ticket.release()


def handle_ingest_status(body: dict[str, Any]) -> dict[str, Any]:
    """Query ingest job status by job_id.

    GET/POST-compatible. Returns structured status for a known job_id,
    or JobNotFound if the job never existed or was evicted.
    """
    _bind_api_globals()
    job_id = clean_space(body.get("job_id") or "")
    if not job_id:
        return {"ok": False, "result": "error", "error": "missing required field: job_id", "error_name": "MissingField"}
    job = _INGEST_JOBS.get(job_id)
    if job is None:
        return {"ok": False, "result": "JobNotFound", "job_id": job_id, "error": f"no ingest job found for id {job_id}", "error_name": "JobNotFound"}
    return {"ok": True, "result": job.get("status", "unknown"), "job": job}

def handle_candidate_queue_preview(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    start = time.perf_counter()
    adjudication: Any = None
    try:
        if not isinstance(body, dict):
            raise ValueError(f"JSON body must be an object, got {type(body).__name__}")
        adjudication = body.get("adjudication")
        if not isinstance(adjudication, dict):
            raise ValueError("missing required object: adjudication")
        ensure_bin_path()
        from clm_candidate_queue import VERSION as QUEUE_VERSION, build_queue_items

        items = build_queue_items(adjudication)
        result = {
            "ok": True,
            "result": "candidate_queue_preview",
            "version": QUEUE_VERSION,
            "cluster_id": adjudication.get("cluster_id"),
            "items": items,
            "count": len(items),
            "candidate_only": True,
            "apply_status": "candidate_only",
            "read_only": True,
            "elapsed_ms": int((time.perf_counter() - start) * 1000),
        }
        log_event({"kind": "candidate_queue_preview", "agent_id": body.get("agent_id"), "cluster_id": result.get("cluster_id"), "count": len(items)})
        return result
    except Exception as exc:
        agent_id = body.get("agent_id") if isinstance(body, dict) else None
        log_event(exception_event("candidate_queue_preview_error", exc, agent_id=agent_id, cluster_id=adjudication.get("cluster_id") if isinstance(adjudication, dict) else ""))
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

def handle_browse(body):
    """Dashboard polls get the publisher's memory-only snapshot: no poll scans the DB.

    `scan: true` (JSON true only) is the full read the snapshot cannot give: the zone
    from zone_index, a zone filter over every live row (the snapshot filters its
    last-100 window and lists no point for a zone), tombstones on both sides of the
    lineage, and a loud failure on a missing table. It runs inside the request-scan
    budget, like the maintenance probe.
    """
    _bind_api_globals()
    body = body if isinstance(body, dict) else {}
    if body.get("scan") is not True:
        from clm_lib.dashboard_publisher import get_publisher
        return get_publisher(HOME, DB_PATH).read("browse", body)
    return _request_scan("browse", body, _browse_scan)


def _browse_scan(body: dict[str, Any], budget_s: float) -> dict[str, Any]:
    """Read-only memory browse for the [A] dashboard (P1.5). No mutation."""
    import sqlite3 as _sq

    try:
        limit = max(1, min(100, int(body.get("limit", 20))))
    except (TypeError, ValueError):
        limit = 20
    zone_filter = str(body.get("zone", "") or "").strip().upper()

    conn = _scan_connect(budget_s)
    try:
        conn.row_factory = _sq.Row

        def count_live(table: str) -> int:
            cols = {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
            if not cols:
                raise RuntimeError(f"required table missing: {table}")
            where = " WHERE COALESCE(deleted_at, '') = ''" if "deleted_at" in cols else ""
            return int(conn.execute(f"SELECT COUNT(*) FROM {table}{where}").fetchone()[0])

        counts = {table: count_live(table) for table in (
            "raw_turns", "distilled_points", "rag_chunks", "vector_chunks"
        )}
        # P5 authority = vector_chunks_semantic; keep the key for contract.
        # Do NOT COUNT(*) (with or without deleted_at) on this request:
        # 501k blob rows on D: HDD take 20-86s and trip the UI 30s AbortError.
        # UI only consumes counts.raw_turns + counts.distilled_points.
        counts["vector_chunks_semantic"] = None
        writers = [dict(r) for r in conn.execute(
            "SELECT writer, COUNT(*) AS n FROM raw_turns "
            "WHERE COALESCE(deleted_at, '') = '' GROUP BY writer"
        )]

        raw_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(raw_turns)").fetchall()}
        raw_zone_expr = (
            "COALESCE(NULLIF(TRIM(zone), ''), 'Z3')" if "zone" in raw_cols else "'Z3'"
        )
        zi_live = ""
        if _zone_index_available(conn):
            # SQ-1 (R5/R6): only LIVE zone_index lines may label a browse row.
            zi_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(zone_index)").fetchall()}
            if "deleted_at" in zi_cols:
                zi_live = " AND zi.deleted_at IS NULL"
            zone_expr = (
                "COALESCE((SELECT zi.zone FROM zone_index zi WHERE zi.raw_turn_id=raw_turns.id"
                + zi_live + " "
                "ORDER BY COALESCE((SELECT z.rank FROM zones z WHERE z.name=zi.zone), 9), "
                "COALESCE(zi.subzone,''), zi.ingested_at LIMIT 1), "
                + raw_zone_expr + ") AS zone"
            )
            subzone_expr = (
                "(SELECT zi.subzone FROM zone_index zi WHERE zi.raw_turn_id=raw_turns.id"
                + zi_live + " "
                "ORDER BY COALESCE((SELECT z.rank FROM zones z WHERE z.name=zi.zone), 9), "
                "COALESCE(zi.subzone,''), zi.ingested_at LIMIT 1) AS subzone"
            )
        else:
            zone_expr = raw_zone_expr + " AS zone"
            subzone_expr = "NULL AS subzone"

        # Fix-P 2026-08-21: source_path/source_type/source_line_* la thu duy nhat
        # cho biet mot lot du lieu den TU DAU. Khong co chung thi bang "Gan day"
        # chi con tieu de + zone, khong theo doi duoc gi.
        #
        # NHUNG phai theo cot THAT, giong cach zone_expr da lam o tren: schema
        # rag/raw da tien hoa nhieu lan va mot DB cu (hoac DB tong hop trong test)
        # co the khong co may cot nay. Select thang se lam ca /browse do bang
        # "no such column: source_path" - do dung la loi ban dau cua Fix-P, bat
        # duoc khi so voi baseline git HEAD.
        dist_cols = {str(r[1]) for r in conn.execute(
            "PRAGMA table_info(distilled_points)").fetchall()}
        _src_cols = ("source_path", "source_type", "source_line_start",
                     "source_line_end")
        _raw_src_expr = "".join(
            ("%s, " % c) if c in raw_cols else ("NULL AS %s, " % c)
            for c in _src_cols
        )
        _dist_src_expr = "".join(
            ("rt.%s AS %s, " % (c, c)) if c in raw_cols else ("NULL AS %s, " % c)
            for c in _src_cols
        ) + ("dp.created_at, " if "created_at" in dist_cols else "NULL AS created_at, ")

        raw_inner = (
            "SELECT id, writer, session_id, project, turn_index, "
            + _raw_src_expr
            + "substr(user_prompt,1,80) AS up, "
            "substr(assistant_response,1,80) AS ar, status, created_at, "
            + zone_expr + ", " + subzone_expr
            + " FROM raw_turns WHERE COALESCE(deleted_at, '') = ''"
        )
        raws = [dict(r) for r in conn.execute(
            "SELECT * FROM (" + raw_inner + ") "
            "WHERE (? = '' OR zone = ?) ORDER BY id DESC LIMIT ?",
            (zone_filter, zone_filter, limit),
        )]

        if _zone_index_available(conn):
            dist_zone_expr = (
                "COALESCE((SELECT zi.zone FROM zone_index zi WHERE zi.raw_turn_id=dp.raw_turn_id"
                + zi_live + " "
                "ORDER BY COALESCE((SELECT z.rank FROM zones z WHERE z.name=zi.zone), 9), "
                "COALESCE(zi.subzone,''), zi.ingested_at LIMIT 1), "
                "COALESCE(NULLIF(TRIM(rt.zone),''),'Z3')) AS zone"
            )
        else:
            dist_zone_expr = "COALESCE(NULLIF(TRIM(rt.zone),''),'Z3') AS zone"
        dist_inner = (
            # Fix-P 2026-08-21: tab "Gan day" khong hien duoc DUONG DAN nguon vi
            # /browse chua bao gio select source_path - trong khi DB co du
            # 63871/63871 raw_turns co source_path. Bo sung day du context de UI
            # render dang human-read: path + type + dong + project + raw_turn_id.
            "SELECT dp.id, dp.raw_turn_id, dp.subject, substr(dp.point,1,60) AS point, "
            "dp.confidence, dp.verify_status, dp.rag_indexed, "
            + _dist_src_expr
            + "rt.project AS project, rt.writer AS writer, "
            "rt.session_id AS session_id, " + dist_zone_expr
            + " FROM distilled_points dp LEFT JOIN raw_turns rt ON rt.id=dp.raw_turn_id "
            "WHERE COALESCE(dp.deleted_at, '') = '' "
            "AND COALESCE(rt.deleted_at, '') = ''"
        )
        dist = [dict(r) for r in conn.execute(
            "SELECT * FROM (" + dist_inner + ") "
            "WHERE (? = '' OR zone = ?) ORDER BY id DESC LIMIT ?",
            (zone_filter, zone_filter, limit),
        )]
        return {
            "ok": True, "result": "browse", "counts": counts, "writers": writers,
            "recent_raw_turns": raws, "recent_distilled": dist, "read_only": True,
        }
    except Exception as exc:
        exhausted = _scan_budget_exhausted("browse", exc, budget_s)
        if exhausted:
            return exhausted
        log_event(exception_event("browse_error", exc, zone=zone_filter, limit=limit))
        return {
            "ok": False, "result": "error", "error_name": type(exc).__name__,
            "error": err_type_and_tail(exc, 160), "read_only": True,
        }
    finally:
        conn.close()

def handle_review_list(body: dict[str, Any]) -> dict[str, Any]:
    """List review_queue items (default pending). Read-only."""
    _bind_api_globals()
    import sqlite3 as _sq
    status = "pending"
    zone = ""
    limit = 50
    if isinstance(body, dict):
        status = "applied" if body.get("accepted_only") else str(body.get("status") or "pending")
        zone = str(body.get("zone") or "").strip().upper()
        try:
            limit = max(1, min(200, int(body.get("limit", 50))))
        except Exception:
            limit = 50
    conn = connect_readonly()
    try:
        conn.row_factory = _sq.Row
        # review_queue schema is migrated by startup/write paths; reads never create it.
        selected = [dict(r) for r in conn.execute(
            "SELECT queue_id,cluster_id,candidate_type,payload_json,source_refs_json,status,"
            "ingested_at,decided_at,decided_by,applied_point_id FROM review_queue "
            "WHERE status=? AND (? = '' OR upper(trim(COALESCE(json_extract(payload_json, '$.zone'), ''))) = ?) "
            "ORDER BY ingested_at DESC LIMIT ?",
            (status, zone, zone, limit))]
        rows = []
        for item in selected:
            try:
                payload = json.loads(item.get("payload_json") or "{}")
            except (json.JSONDecodeError, TypeError):
                payload = {}
            item_zone = str(payload.get("zone") or "").strip().upper()
            item["zone"] = item_zone or None
            rows.append(item)
        counts = {r[0]: r[1] for r in conn.execute("SELECT status,COUNT(*) FROM review_queue GROUP BY status")}
        return {"ok": True, "result": "review_list", "status": status, "zone": zone or None,
                "accepted_only": status == "applied" and bool(isinstance(body, dict) and body.get("accepted_only")),
                "counts": counts, "items": rows, "read_only": True}
    finally:
        conn.close()

def handle_ops_mode_status(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    try:
        ensure_bin_path()
        import mode_manager as _mm
        service = _mm.llama_status()
        return {"ok": True, "result": "mode_status", "state": _mm.read_mode(),
                "llama": service, "llama_state": service.get("state"),
                "llama_alive": service.get("state") == "ready",
                "job_running": _mm.job_running_snapshot()}
    except Exception as exc:
        return {"ok": False, "result": "error", "error_name": type(exc).__name__, "error": err_type_and_tail(exc, 160)}

# Module-level caches for ops_progress extras. Poll cadence is 2.5s from the UI;
# the gateway probe (10s TTL) and the distill coverage COUNTs (30s TTL) are much
# cheaper than probing/querying on every poll.
_QGEN_HB_CACHE: dict = {"ts": 0.0, "data": None, "last_ok_at": None}
_DISTILL_CACHE: dict = {"ts": 0.0, "data": None, "busy": False}
_DISTILL_CACHE_LOCK = threading.Lock()
_STATE_IO_MOD = None
_STATE_IO_LOCK = threading.Lock()


def _load_state_io():
    """Load qsleep/state_io.py once. Polls reuse the module object."""
    global _STATE_IO_MOD
    if _STATE_IO_MOD is not None:
        return _STATE_IO_MOD
    with _STATE_IO_LOCK:
        if _STATE_IO_MOD is not None:
            return _STATE_IO_MOD
        import importlib.util as _ilu
        _sp = _ilu.spec_from_file_location(
            "_qn_state_io", Path(__file__).resolve().parents[2] / "qsleep" / "state_io.py",
        )
        _sm = _ilu.module_from_spec(_sp)
        assert _sp is not None and _sp.loader is not None
        _sp.loader.exec_module(_sm)
        _STATE_IO_MOD = _sm
        return _sm
def _read_qnight_state(path, *, required=False):
    """Status observers share DELETE so heartbeat publication stays atomic."""
    value = _load_state_io().read_json(path)
    if required and value is None:
        raise ValueError("QNIGHT_STATE_UNAVAILABLE: " + str(path))
    return value


def _qgen_heartbeat(led) -> dict:
    """api/cli generation heartbeat: markers + :8090 gateway health probe."""
    import time as _t
    now = _t.monotonic()
    if _QGEN_HB_CACHE["data"] is not None and now - _QGEN_HB_CACHE["ts"] < 10:
        return _QGEN_HB_CACHE["data"]

    def rj(name):
        try:
            return json.loads((led / name).read_text(encoding="utf-8"))
        except Exception:
            return None

    gen = rj("qgen_backend.json") or {}
    night = rj("qnight_backend.json") or {}
    hb = {
        "backend": str(gen.get("backend") or "local"),
        "model": str(gen.get("model") or ""),
        "qnight_backend": str(night.get("backend") or "local"),
        "gateway_alive": False,
        "gateway_mode": "",
        "gateway_model": "",
        "last_ok_at": _QGEN_HB_CACHE.get("last_ok_at"),
    }
    try:
        import urllib.request as _ur
        with _ur.urlopen("http://127.0.0.1:8090/health", timeout=0.6) as resp:
            info = json.loads(resp.read().decode("utf-8"))
        if info.get("ok"):
            hb["gateway_alive"] = True
            hb["gateway_mode"] = str(info.get("mode") or "")
            hb["gateway_model"] = str(info.get("model") or "")
            hb["last_ok_at"] = _t.strftime("%H:%M:%S", _t.localtime())
            _QGEN_HB_CACHE["last_ok_at"] = hb["last_ok_at"]
    except Exception:
        pass
    _QGEN_HB_CACHE.update(ts=now, data=hb)
    return hb


def _distill_progress() -> dict | None:
    """Coverage requires distinct live raw lineage; point totals cannot prove it."""
    try:
        from clm_lib.dashboard_publisher import _coverage_exact_live, get_publisher
        snapshot = get_publisher(HOME, DB_PATH)._snapshot
    except Exception:
        snapshot = None

        def _coverage_exact_live(coverage) -> bool:  # fallback: publisher import failed
            return False  # no trusted compute stamp: never affirm exact-live
    source = snapshot.get("counts_source", "unknown") if isinstance(snapshot, dict) else "dashboard_snapshot_unavailable"
    observed = snapshot.get("counts_observed_at") if isinstance(snapshot, dict) else None
    cov = snapshot.get("distill_coverage") if isinstance(snapshot, dict) else None
    if not isinstance(cov, dict):
        return {"total_raw": None, "distilled": None, "pct": None, "by_zone": {},
                "source": source, "computed_at": observed, "status": "unknown",
                "reason": "covered_raw_count_unavailable", "exact_live": False,
                "queue_count": None, "pend": None, "pending_breakdown": None}
    pct = cov.get("pct")
    if type(pct) not in (int, float) or pct != pct:
        return {"total_raw": None, "distilled": None, "pct": None, "by_zone": {},
                "source": source, "computed_at": cov.get("computed_at") or observed,
                "status": str(cov.get("status") or "unknown"),
                "reason": str(cov.get("reason") or "covered_raw_count_unavailable"),
                "exact_live": _coverage_exact_live(cov),
                "queue_count": None, "pend": None, "pending_breakdown": None}
    by_zone = cov.get("by_zone") if isinstance(cov.get("by_zone"), dict) else {}
    total_raw = cov.get("total_raw")
    distilled = cov.get("distilled")
    # Q-2/K-04: forward the publisher's queue partition untouched (same
    # coverage generation as pct/total above); malformed values degrade
    # to None (unknown), never to a fabricated 0.
    queue_count = cov.get("queue_count")
    pend = cov.get("pend")
    breakdown = cov.get("pending_breakdown")
    if not (isinstance(breakdown, dict) and all(
            type(breakdown.get(k)) is int for k in
            ("captured", "distilled_z4_requeue", "distilled_other",
             "skipped", "unindexable"))):
        breakdown = None
    # K-33: forward the coverage block's hybrid exact_live (compute-time
    # stamp + 120s serve-time age bound, _coverage_exact_live) instead of
    # hard-coding False; only the no-coverage branch above keeps False,
    # because there is no computed block whose stamp could be read.
    return {"total_raw": total_raw if type(total_raw) is int else None,
            "distilled": distilled if type(distilled) is int else None,
            "pct": float(pct), "by_zone": by_zone, "source": source,
            "computed_at": cov.get("computed_at") or observed,
            "status": str(cov.get("status") or "ok"),
            "reason": str(cov.get("reason") or "distinct_live_raw_lineage"),
            "exact_live": _coverage_exact_live(cov),
            "queue_count": queue_count if type(queue_count) is int else None,
            "pend": pend if type(pend) is int else None,
            "pending_breakdown": breakdown}

_EMBED_TP_CACHE: dict = {"ts": 0.0, "data": None, "last_rerank": None, "last_qwen": None}
_EMBED_TP_LOCK = threading.Lock()


def _embed_throughput() -> dict[str, Any]:
    """Embed/rerank/qwen throughput for the model tabs. 10s TTL, fail-open.

    - bge: caller-side accumulator in clm_semantic_embed (same process).
    - reranker: GET :8093/v1/stats, pairs/s from deltas.
    - qwen: GET :8088/slots, tok/s from same-task deltas only (slot
      counters reset per task, so a task change yields null, never a spike).
    """
    import time as _t
    now = _t.monotonic()
    with _EMBED_TP_LOCK:
        if _EMBED_TP_CACHE["data"] is not None and now - _EMBED_TP_CACHE["ts"] < 10:
            return _EMBED_TP_CACHE["data"]
    bge: dict[str, Any] = {"requests": None, "segments": None, "avg_latency_ms": None,
                           "uptime_s": None, "source": "unavailable"}
    try:
        from clm_semantic_embed import embed_stats_snapshot as _emb_snap
        snap = _emb_snap()
        bge = {"requests": snap.get("requests"), "segments": snap.get("segments"),
               "avg_latency_ms": snap.get("avg_latency_ms"), "uptime_s": snap.get("uptime_s"),
               "last_at": snap.get("last_at"), "source": "caller_accumulator"}
    except Exception:
        pass
    rr: dict[str, Any] = {"requests": None, "pairs": None, "pairs_per_s": None,
                          "avg_latency_ms": None, "source": "unavailable"}
    try:
        import urllib.request as _ur
        with _ur.urlopen("http://127.0.0.1:8093/v1/stats", timeout=0.6) as resp:
            info = json.loads(resp.read().decode("utf-8"))
        cur = {"pairs": info.get("pairs"), "t": now}
        rate = None
        prev = _EMBED_TP_CACHE.get("last_rerank")
        if (isinstance(prev, dict) and isinstance(prev.get("pairs"), int)
                and isinstance(cur.get("pairs"), int)):
            dt = max(1e-3, now - float(prev.get("t", now)))
            rate = max(0.0, (cur["pairs"] - prev["pairs"]) / dt)
        rr = {"requests": info.get("requests"), "pairs": info.get("pairs"),
              "pairs_per_s": rate, "avg_latency_ms": info.get("avg_latency_ms"),
              "uptime_s": info.get("uptime_s"), "source": "reranker_stats"}
        _EMBED_TP_CACHE["last_rerank"] = cur
    except Exception:
        pass
    qw: dict[str, Any] = {"tok_per_s": None, "busy": None, "source": "unavailable"}
    try:
        import urllib.request as _ur2
        with _ur2.urlopen("http://127.0.0.1:8088/slots", timeout=0.6) as resp:
            slots = json.loads(resp.read().decode("utf-8"))
        tot = 0
        busy = False
        task = None
        if isinstance(slots, list):
            for s in slots:
                if not isinstance(s, dict):
                    continue
                if s.get("is_processing"):
                    busy = True
                    task = s.get("id_task")
                    tot += int(s.get("n_prompt_tokens_processed") or 0)
                    nx = s.get("next_token")
                    if isinstance(nx, list):
                        for t in nx:
                            if isinstance(t, dict):
                                tot += int(t.get("n_decoded") or 0)
        rate = None
        prev = _EMBED_TP_CACHE.get("last_qwen")
        if (busy and isinstance(prev, dict) and prev.get("task") == task
                and isinstance(prev.get("tot"), int)):
            dt = max(1e-3, now - float(prev.get("t", now)))
            rate = max(0.0, (tot - prev["tot"]) / dt)
        qw = {"tok_per_s": rate, "busy": busy, "task": task,
              "source": "qwen_slots_delta"}
        _EMBED_TP_CACHE["last_qwen"] = {"task": task, "tot": tot, "t": now}
    except Exception:
        pass
    out = {"bge": bge, "reranker": rr, "qwen": qw}
    with _EMBED_TP_LOCK:
        _EMBED_TP_CACHE.update(ts=now, data=out)
    return out

def handle_ops_log_translate(body: dict[str, Any]) -> dict[str, Any]:
    """On-demand: translate recent technical log lines into human-readable Vietnamese
    (raw -> giai thich) via local Qwen. Cloud is refused (not ask/pre_search/query).
    Timestamps and system messages are preserved. The caller passes the lines it
    is currently showing."""
    _bind_api_globals()
    import urllib.request as _u
    from clm_lib.backend_guard import (
        CloudNotAllowedForPipeline, ERROR_NAME, resolve_backend,
    )
    lines = body.get("lines") if isinstance(body, dict) else None
    if not isinstance(lines, list):
        lines = []
    lines = [str(x) for x in lines if str(x).strip()][-60:]
    if not lines:
        return {"ok": False, "result": "log_translate", "error": "no log lines"}
    prompt = (
        "Bạn là trợ lý vận hành hệ thống Q (bộ nhớ second-brain). Dưới đây là log kỹ thuật. "
        "Với MỖI dòng log: giữ NGUYÊN dòng gốc (kèm mốc thời gian + thông báo hệ thống), rồi "
        "thêm ngay bên dưới một dòng giải thích TIẾNG VIỆT ngắn gọn, dễ hiểu cho người không "
        "rành kỹ thuật (hệ thống đang làm gì, kết quả/ý nghĩa). Định dạng mỗi cặp:\n"
        "<dòng log gốc>\n  → <giải thích tiếng Việt>\n\n"
        "Chỉ trả về các cặp theo đúng thứ tự, không thêm mở đầu/kết luận.\n\nLOG:\n"
        + "\n".join(lines)
    )
    try:
        decision = resolve_backend(
            "log_translate",
            target="qnight",
            url_override=os.environ.get("QSLEEP_MODEL_URL", ""),
            model_override=os.environ.get("QNIGHT_MODEL", "").strip(),
        )
    except CloudNotAllowedForPipeline as exc:
        return {"ok": False, "result": "log_translate",
                "error_name": ERROR_NAME, "error": str(exc)[:160],
                **exc.as_dict()}
    model = decision["model"] or "qwen-local"
    payload = {"model": model,
               "messages": [{"role": "user", "content": prompt}],
               "temperature": 0.2, "max_tokens": 4096,
               "chat_template_kwargs": {"enable_thinking": False}}
    url = decision["url"]
    _headers = {"Content-Type": "application/json"}
    _headers.update(decision["headers"])
    try:
        req = _u.Request(url, data=json.dumps(payload).encode("utf-8"),
                         headers=_headers, method="POST")
        with _u.urlopen(req, timeout=120) as _fh:
            raw = _fh.read().decode("utf-8", "replace")
        msg = json.loads(raw)["choices"][0]["message"]
        translation = (msg.get("content") or "").strip()
        if not translation:
            translation = (msg.get("reasoning_content") or "").strip()
        if not translation:
            return {"ok": False, "result": "log_translate",
                    "error_name": "EMPTY_TRANSLATION",
                    "error": "backend tra loi rong"}
        return {"ok": True, "result": "log_translate", "translation": translation,
                "model": model, "n_lines": len(lines)}
    except Exception as exc:
        return {"ok": False, "result": "log_translate",
                "error": err_type_and_tail(exc, 160)}


def _p5_ws_mb(pid: int):
    """Working-set MB via Win32 API; request polling must never spawn conhost."""
    if pid <= 0 or os.name != "nt":
        return None
    try:
        import ctypes
        from ctypes import wintypes

        class _PMC(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        handle = kernel32.OpenProcess(0x1000 | 0x0400, False, int(pid))
        if not handle:
            return None
        try:
            counters = _PMC()
            counters.cb = ctypes.sizeof(counters)
            psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(_PMC), wintypes.DWORD]
            psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
            if not psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
                return None
            return round(float(counters.WorkingSetSize) / (1024.0 * 1024.0), 1)
        finally:
            kernel32.CloseHandle(handle)
    except Exception:
        return None


def _p5_wal_probe() -> dict[str, Any]:
    """librarian.db-wal mtime/size. No COUNT. Unbound HOME/DB_PATH → {}."""
    from pathlib import Path as _P
    wal = None
    try:
        wal = _P(str(DB_PATH) + "-wal")
    except Exception:
        try:
            wal = HOME / "librarian.db-wal"
        except Exception:
            return {}
    out: dict[str, Any] = {}
    try:
        if not wal.exists():
            out["wal_present"] = False
            return out
        st = wal.stat()
        out["wal_present"] = True
        out["wal_size"] = int(st.st_size)
        out["wal_mtime_age"] = round(max(0.0, time.time() - float(st.st_mtime)), 1)
    except Exception:
        return {}
    return out


_P5_RSS_FLAT_GAP_S = 2.0
_P5_RSS_FLAT_MIN_GAP_S = 1.0
_P5_TAIL_MAX_BYTES = 65536
_P5_WRITER_MARKERS = ("clm_semantic_embed", "embed.py")


def _p5_interactive_hold_active(led) -> bool:
    """True when ask/query hold is live. Fail-open (False). Observe-only."""
    try:
        from clm_lib.interactive_hold import active as _hold_active
        from pathlib import Path as _P
        return bool(_hold_active(_P(led) / "interactive_gate.json"))
    except Exception:
        return False


def _p5_hold_recently_released(led, grace_s: float = 180.0) -> bool:
    """True within grace_s after the interactive hold cleared. WAL idle is expected then.

    One gate reader: interactive_hold stamps `released_at` on the last release and
    counts a lease lapse. The old body parsed `ts`, a key no gate writer produces,
    so the grace never fired and P5 reported a false wal_idle stall.
    """
    try:
        from pathlib import Path as _P
        from clm_lib.interactive_hold import recently_released
        return bool(recently_released(_P(led) / "interactive_gate.json", grace_s))
    except Exception:
        return False


def _p5_pid_identity(pid: int) -> dict[str, Any]:
    """Observe-only image + create_time. Never os.kill. Tests inject cmdline."""
    out: dict[str, Any] = {}
    if not isinstance(pid, int) or pid <= 0 or os.name != "nt":
        return out
    try:
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.CloseHandle.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.GetProcessTimes.restype = wintypes.BOOL
        kernel32.GetProcessTimes.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
        ]
        handle = kernel32.OpenProcess(0x1000, False, int(pid))
        if not handle:
            return out
        try:
            ctime = wintypes.FILETIME()
            etime = wintypes.FILETIME()
            ktime = wintypes.FILETIME()
            utime = wintypes.FILETIME()
            if kernel32.GetProcessTimes(
                handle,
                ctypes.byref(ctime),
                ctypes.byref(etime),
                ctypes.byref(ktime),
                ctypes.byref(utime),
            ):
                stamp = (int(ctime.dwHighDateTime) << 32) | int(ctime.dwLowDateTime)
                out["create_time"] = stamp / 10_000_000.0 - 11644473600.0
            size = wintypes.DWORD(32768)
            buf = ctypes.create_unicode_buffer(32768)
            qfpn = getattr(kernel32, "QueryFullProcessImageNameW", None)
            if qfpn is not None:
                qfpn.restype = wintypes.BOOL
                qfpn.argtypes = [
                    wintypes.HANDLE, wintypes.DWORD, wintypes.LPWSTR,
                    ctypes.POINTER(wintypes.DWORD),
                ]
                if qfpn(handle, 0, buf, ctypes.byref(size)):
                    out["image"] = buf.value
        finally:
            kernel32.CloseHandle(handle)
    except Exception:
        return out
    return out


def _p5_pid_bind_ok(identity: dict[str, Any], flag_meta: dict | None) -> bool | None:
    """True=writer, False=mismatch, None=not enough evidence. Observe-only."""
    if not isinstance(identity, dict):
        return None
    # Marker check only on a real cmdline. A Python image without cmdline is
    # compatible but not sufficient proof; Windows Store uses python3.12.exe.
    cmd = str(identity.get("cmdline") or identity.get("command_line") or "")
    image = str(identity.get("image") or "")
    if cmd:
        low = cmd.lower()
        if not (any(m in low for m in _P5_WRITER_MARKERS) or "embed" in low):
            return False
    elif image:
        from pathlib import Path as _P5Path
        image_name = _P5Path(image).name.lower()
        python_image = image_name in ("py.exe", "python.exe", "pythonw.exe") or (
            image_name.startswith(("python", "pythonw")) and image_name.endswith(".exe"))
        if not python_image and not (
                any(m in image_name for m in _P5_WRITER_MARKERS) or "embed" in image_name):
            return False
    meta = flag_meta if isinstance(flag_meta, dict) else {}
    flag_gen = meta.get("generation")
    live_gen = identity.get("generation")
    if flag_gen is not None and live_gen is not None and str(flag_gen) != str(live_gen):
        return False
    flag_ct = meta.get("create_time", meta.get("pid_create_time"))
    live_ct = identity.get("create_time")
    if isinstance(flag_ct, (int, float)) and isinstance(live_ct, (int, float)):
        if abs(float(live_ct) - float(flag_ct)) > 120.0:
            return False
    if cmd and any(m in cmd.lower() for m in _P5_WRITER_MARKERS):
        return True
    return None


def _p5_rss_second_sample(pid: int):
    """Second RSS sample after a real gap so rss_flat can fire."""
    try:
        time.sleep(_P5_RSS_FLAT_MIN_GAP_S)
        ws2 = _p5_ws_mb(pid)
    except Exception:
        ws2 = None
    return ws2, float(_P5_RSS_FLAT_MIN_GAP_S)


def _tail_file_lines(path, n=12, max_bytes=_P5_TAIL_MAX_BYTES) -> list[str]:
    """Last n lines via seek-from-end. Never slurp a large file."""
    try:
        n = max(1, int(n))
        max_bytes = max(256, int(max_bytes))
        size = path.stat().st_size
        with path.open("rb") as fh:
            if size <= max_bytes:
                data = fh.read()
            else:
                fh.seek(-max_bytes, os.SEEK_END)
                data = fh.read(max_bytes)
        text = data.decode("utf-8", "replace")
        if size > max_bytes:
            cut = text.find("\n")
            if cut >= 0:
                text = text[cut + 1:]
        return text.splitlines()[-n:]
    except Exception:
        return []


def _p5_from_embed_flag(led) -> dict[str, Any]:
    """ops_progress view of P5. Truth = embed.running + live PID, not qnight_state.json.

    Doctor v1: observe-only. Probe fail => reason=probe_unknown (stall insecure).
    rss_flat requires two working-set samples with gap >= 1s. Never os.kill.

    K-25: `running` stays the embed-SLOT field (fail-closed -- a
    PID-less flag still reads True, so the slot is never treated as
    free). `display_running` is the separate display field: True only
    when a pid was read from the flag AND that pid is alive (this
    phase carries no heartbeat field, so pid liveness is the gate).
    Displays (the overview ticker) must trust display_running, never
    running, for this phase.
    """
    flag = led / "embed.running"
    base: dict[str, Any] = {"running": False, "display_running": False, "job": "embed", "source": "embed.running"}
    if not flag.exists():
        return base
    raw = None
    try:
        raw = json.loads(flag.read_text(encoding="utf-8"))
    except Exception:
        raw = None
    pid = None
    started = None
    if isinstance(raw, dict):
        try:
            if raw.get("pid") is not None:
                pid = int(raw["pid"])
        except (TypeError, ValueError):
            pid = None
        started = raw.get("started")
    if pid is not None:
        base["pid"] = pid
    if isinstance(started, (int, float)):
        base["started"] = started
        try:
            base["elapsed_s"] = int(max(0, time.time() - float(started)))
        except Exception:
            pass
    elif isinstance(started, str) and started.strip():
        base["started"] = started
        try:
            from datetime import datetime as _dt_iso
            _iso = started.strip().replace("Z", "+00:00")
            _ts = _dt_iso.fromisoformat(_iso).timestamp()
            base["elapsed_s"] = int(max(0, time.time() - _ts))
        except Exception:
            pass
    # Empty / unreadable / PID-less flag is live (fail-closed), matching embed slot.
    # K-25: that fail-closed value is the SLOT field only -- with no pid
    # read, display_running stays False so no display may claim the
    # phase is running.
    if pid is None:
        base["running"] = True
        base["display_running"] = False
        if _p5_interactive_hold_active(led):
            base["reason"] = "interactive_hold"
            base["stall"] = False
            base["interactive_hold"] = True
        else:
            base["reason"] = "flag_present_no_pid"
        return base
    alive = True
    alive_probe_failed = False
    try:
        from clm_lib.runlock import _pid_alive as _rl_pid_alive
        alive = bool(_rl_pid_alive(pid))
    except Exception:
        # Slot path stays fail-open (alive=True); M-1: liveness was
        # never established, so the display field must stay False.
        alive = True
        alive_probe_failed = True
    if not alive:
        base["running"] = False
        base["reason"] = "dead_pid"
        return base
    # K-25: a pid was read AND the liveness probe confirmed it alive
    # (no probe exception) -- the display field may trust this phase
    # from here on, except the bind-mismatch return below (M-1).
    if not alive_probe_failed:
        base["display_running"] = True
    ident: dict[str, Any] = {}
    try:
        ident = _p5_pid_identity(pid) or {}
    except Exception:
        ident = {}
    if ident.get("create_time") is not None:
        base["pid_create_time"] = ident.get("create_time")
    if ident.get("cmdline"):
        base["pid_cmdline"] = str(ident.get("cmdline"))[:240]
    bind = _p5_pid_bind_ok(ident, raw if isinstance(raw, dict) else None)
    if bind is False:
        base["running"] = True
        base["reason"] = "probe_unknown"
        base["stall"] = None
        base["probe_ok"] = False
        base["pid_bind"] = "mismatch"
        # M-1: bind mismatch PROVES this pid is not the flag writer --
        # the display field must not claim the phase is running.
        base["display_running"] = False
        return base
    if bind is True:
        base["pid_bind"] = "ok"
    base["running"] = True
    if _p5_interactive_hold_active(led):
        base["reason"] = "interactive_hold"
        base["stall"] = False
        base["interactive_hold"] = True
        return base
    base["reason"] = "live_pid"
    ws = None
    wal: dict[str, Any] = {}
    try:
        ws = _p5_ws_mb(pid)
        if ws is not None:
            base["ws_mb"] = ws
    except Exception:
        ws = None
    try:
        wal = _p5_wal_probe() or {}
        if wal:
            base.update(wal)
    except Exception:
        wal = {}
    wal_ok = isinstance(wal, dict) and "wal_present" in wal
    ws_ok = isinstance(ws, (int, float))
    wal_age = wal.get("wal_mtime_age") if wal_ok else None
    wal_idle = isinstance(wal_age, (int, float)) and wal_age >= 120.0
    rss_low = ws_ok and ws < 50.0
    if rss_low and wal_idle:
        base["reason"] = "select_stall"
        base["stall"] = True
    elif wal_idle and not rss_low and ws_ok:
        if _p5_hold_recently_released(led):
            base["reason"] = "live_pid"
            base["stall"] = False
            base["hold_grace"] = True
        else:
            base["reason"] = "wal_idle"
            base["stall"] = True
    elif rss_low and wal_ok and wal.get("wal_present") is False:
        elapsed = base.get("elapsed_s")
        if isinstance(elapsed, int) and elapsed >= 90:
            ws2 = None
            gap_s = 0.0
            try:
                ws2, gap_s = _p5_rss_second_sample(pid)
            except Exception:
                ws2, gap_s = None, 0.0
            try:
                gap_s = float(gap_s or 0.0)
            except (TypeError, ValueError):
                gap_s = 0.0
            base["sample_gap_s"] = round(gap_s, 3)
            if ws2 is not None:
                base["ws_mb_2"] = ws2
                if isinstance(ws, (int, float)) and isinstance(ws2, (int, float)):
                    base["ws_delta_mb"] = round(float(ws2) - float(ws), 3)
            if gap_s < _P5_RSS_FLAT_MIN_GAP_S:
                base["reason"] = "probe_unknown"
                base["stall"] = None
                base["probe_ok"] = False
            elif isinstance(ws2, (int, float)) and ws2 < 50.0:
                base["reason"] = "rss_flat"
                base["stall"] = True
            else:
                base["reason"] = "probe_unknown"
                base["stall"] = None
                base["probe_ok"] = False
    elif not ws_ok or not wal_ok:
        base["reason"] = "probe_unknown"
        base["stall"] = None
        base["probe_ok"] = False
    return base


def _select_qnight_active(out: dict[str, Any]) -> str | None:
    """First live P1-P4 progress writer, else p5_embed from embed.running."""
    for job in ("metadata", "dedup", "rerank", "purge"):
        prog = out.get(job)
        if isinstance(prog, dict) and prog.get("running"):
            return job
    p5 = out.get("p5")
    if isinstance(p5, dict) and p5.get("running"):
        return "p5_embed"
    return None


def _qsleep_from_progress(raw: dict[str, Any] | None) -> dict[str, Any] | None:
    """Observe owner liveness even for persisted terminal snapshots; never write ledger."""
    if not isinstance(raw, dict):
        return raw
    out = dict(raw)
    out["persisted_running"] = bool(raw.get("running"))
    def stopped(reason):
        out.update(running=False, reason=reason, owner_status="historical",
                   stale_cleared=True, heartbeat_live=False)
        out["last_step"] = raw.get("step")
        out["last_updated_at"] = raw.get("updated_at")
        return out
    try:
        pid = int(raw.get("pid") or 0)
        if isinstance(raw.get("pid"), bool) or pid <= 0:
            return stopped("owner_unverified")
    except (TypeError, ValueError, OverflowError):
        return stopped("owner_unverified")
    try:
        from clm_lib.runlock import _pid_alive
        out["pid_alive"] = bool(_pid_alive(pid))
    except Exception:
        return stopped("probe_unknown")
    if not out["pid_alive"]:
        return stopped("dead_pid")
    try:
        ident = _p5_pid_identity(pid) or {}
    except Exception:
        ident = {}
    blob = str(ident.get("image") or ident.get("cmdline") or "").lower()
    foreign = any(name in blob for name in (
        "chrome.exe", "msedge.exe", "firefox.exe", "cephtmlengine",
        "photoshop.exe", "illustrator.exe", "afterfx.exe", "acrobat.exe"))
    expected = raw.get("pid_create_time", raw.get("create_time"))
    actual = ident.get("create_time")
    recycled = (isinstance(expected, (int, float)) and isinstance(actual, (int, float))
                and abs(actual - expected) > 2)
    if foreign or recycled:
        return stopped("pid_recycle")
    age = _progress_age_seconds(raw.get("heartbeat_at") or raw.get("updated_at"))
    out["heartbeat_age_s"] = age
    if age is None or age > 300:
        return stopped("stale_abandoned")
    out["heartbeat_live"] = True
    out["owner_status"] = "live" if out["persisted_running"] else "historical"
    return out


def _progress_age_seconds(stamp):
    """Unknown, malformed, and future clocks must not prove abandonment."""
    import math
    from datetime import datetime, timezone
    if isinstance(stamp, bool) or stamp is None:
        return None
    try:
        if isinstance(stamp, str):
            parsed = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            value = (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
        else:
            value = float(stamp)
        age = time.time() - value
        return age if math.isfinite(age) and age >= 0 else None
    except (ValueError, TypeError, OverflowError):
        return None


def _phase_from_progress(raw, job, led):
    """Read-only P1-P4 view: a legacy orphan must not mask the active P5."""
    if not isinstance(raw, dict) or not raw.get("running"):
        return raw
    out = dict(raw)
    out["persisted_running"] = True
    age = _progress_age_seconds(raw.get("updated_at"))
    out["progress_age_s"] = round(age, 1) if age is not None else None
    flag = led / ("%s.running" % job)
    flag_present = True
    owner = {}
    try:
        flag_raw = json.loads(flag.read_text(encoding="utf-8"))
        owner = flag_raw if isinstance(flag_raw, dict) else {}
    except FileNotFoundError:
        flag_present = False
    except (OSError, ValueError, UnicodeError):
        pass
    # A present flag can belong to a newer writer than the progress snapshot.
    identity_source = owner if flag_present else raw
    candidate_pid = identity_source.get("pid")
    pid = None
    try:
        if not isinstance(candidate_pid, bool) and candidate_pid is not None:
            value = int(candidate_pid)
            if value > 0 and str(candidate_pid).strip() == str(value):
                pid = value
    except (TypeError, ValueError, OverflowError):
        pass
    if pid is not None:
        out["owner_pid"] = pid
        try:
            from clm_lib.runlock import _pid_alive
            alive = bool(_pid_alive(pid))
        except Exception:
            out["reason"] = "probe_unknown"
            return out
        if not alive:
            out.update(running=False, reason="dead_pid")
            return out
        try:
            ident = _p5_pid_identity(pid) or {}
            expected = identity_source.get("pid_create_time", identity_source.get("create_time"))
            actual = ident.get("create_time")
            if (isinstance(expected, (int, float)) and not isinstance(expected, bool)
                    and isinstance(actual, (int, float)) and abs(actual - expected) > 2):
                out.update(running=False, reason="pid_recycle")
                return out
        except Exception:
            pass
        out["reason"] = "live_pid"
        return out
    # Flag creation precedes the first progress write. A missing flag plus a
    # long-expired, ownerless snapshot is the only age-based abandonment case.
    if not flag_present and age is not None and age > 5400:
        out.update(running=False, reason="orphan_progress", status="stale_abandoned")
    else:
        out["reason"] = "probe_unknown" if flag_present or age is None else "awaiting_owner"
    return out


def _qnight_from_state(raw):
    try:
        out = _load_state_io().apply_derived(raw)
    except Exception:
        out = dict(raw) if isinstance(raw, dict) else {}
    if not isinstance(out, dict):
        return out
    worker = out.get("current_worker")
    stamp = worker.get("heartbeat_at") if isinstance(worker, dict) else None
    age = _progress_age_seconds(stamp or out.get("heartbeat_at"))
    out["heartbeat_age_s"] = round(age, 1) if age is not None else None
    out["heartbeat_stale"] = (age is None or age > 60) if out.get("running") else False
    # API observation is not a heartbeat and must never replace the timestamp.
    out["heartbeat_kind"] = out.get("heartbeat_kind") or "legacy_state_transition"
    return out


def handle_ops_progress(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    led = HOME / "qsleep" / "ledger"
    def rj(name):
        try:
            if name == "qnight_state.json":
                return _read_qnight_state(led / name)
            return json.loads((led / name).read_text(encoding="utf-8"))
        except Exception:
            return None
    def tail(name, n=12):
        return _tail_file_lines(led / name, n)
    out = {"ok": True, "result": "progress", "bm25": rj("bm25_progress.json"),
           "bm25_log": tail("bm25.log"), "qsleep": _qsleep_from_progress(rj("qsleep_progress.json")), "qsleep_log": tail("qsleep.log")}
    out["metadata"] = _phase_from_progress(rj("metadata_progress.json"), "metadata", led)
    out["dedup"] = _phase_from_progress(rj("dedup_progress.json"), "dedup", led)
    out["rerank"] = _phase_from_progress(rj("rerank_progress.json"), "rerank", led)
    out["purge"] = _phase_from_progress(rj("purge_progress.json"), "purge", led)
    out["qnight"] = _qnight_from_state(rj("qnight_state.json"))
    # Per-phase live logs (P1-P5) so the UI can show each phase in real time.
    out["p1_log"] = tail("metadata.log")
    out["p2_log"] = tail("dedup.log")
    out["p3_log"] = tail("rerank.log")
    out["p4_log"] = tail("purge.log")
    out["p5_log"] = tail("embed.log")
    out["p5"] = _p5_from_embed_flag(led)
    if out["p5"].get("running") and not out["p5_log"]:
        _pid = out["p5"].get("pid") if out["p5"].get("pid") is not None else "?"
        _el = out["p5"].get("elapsed_s")
        _bucket = (int(_el) // 30) * 30 if isinstance(_el, int) else "?"
        out["p5_log"] = ["[p5] embed running pid=%s elapsed~%ss" % (_pid, _bucket)]
    out["paused"] = (led / "qnight_pause.json").exists()
    _activej = _select_qnight_active(out)
    out["qnight_active"] = _activej
    if _activej == "p5_embed":
        out["qnight_log"] = list(out.get("p5_log") or [])[-14:]
    elif _activej:
        out["qnight_log"] = tail("%s.log" % _activej, 14)
    else:
        out["qnight_log"] = tail("metadata.log", 4) + tail("dedup.log", 4)
    try:
        ensure_bin_path()
        import mode_manager as _mm
        _service = _mm.llama_status()
        out["llama"] = _service
        out["llama_state"] = _service.get("state")
        out["llama_alive"] = _service.get("state") == "ready"
        out["mode"] = _mm.read_mode().get("mode")
        out["job_running"] = _mm.job_running_snapshot()
    except Exception:
        pass
    out["qgen"] = _qgen_heartbeat(led)
    out["distill"] = _distill_progress()
    out["embed"] = _embed_throughput()
    # Generic overlay covers ordinary jobs only. P5 owns stronger PID/stall logic.
    from clm_lib.runlock import _pid_alive
    for key in ("bm25", "metadata", "dedup", "rerank", "purge", "qnight"):
        item = out.get(key)
        if not isinstance(item, dict):
            continue
        item = dict(item)
        out[key] = item
        persisted = bool(item.get("running"))
        pid = item.get("owner_pid") or item.get("pid")
        worker = item.get("current_worker")
        if not pid and isinstance(worker, dict):
            pid = worker.get("pid")
        stamp = item.get("heartbeat_at") or item.get("updated_at") or item.get("updated")
        if isinstance(worker, dict):
            stamp = worker.get("heartbeat_at") or stamp
        # started is admission evidence only, never a recurring heartbeat.
        if stamp is None and key not in ("embed", "p5"):
            stamp = item.get("started")
        age = _progress_age_seconds(stamp)
        alive = None
        try:
            if not isinstance(pid, bool) and int(pid or 0) > 0:
                alive = bool(_pid_alive(int(pid)))
        except Exception:
            pass
        item["persisted_running"] = persisted
        item["pid_alive"] = alive
        item["heartbeat_live"] = age is not None and age <= 300
        item["running"] = persisted and alive is True and item["heartbeat_live"]
        if persisted and not item["running"]:
            item.update(stale_cleared=True, owner_status="historical")
            item["reason"] = "dead_pid" if alive is False else (
                "stale_abandoned" if age is not None and age > 300 else "owner_unverified")
            item.setdefault("stale_reason", item["reason"])
    out["qnight_active"] = _select_qnight_active(out)
    return out

def handle_ops_diagnose(body: dict[str, Any]) -> dict[str, Any]:
    """Doctor v2: comprehensive health check for P5 embed readiness.

    Checks:
    1. Embed slot availability (embed.running flag)
    2. QNight state (active phases, stale PIDs)
    3. QNight pause status
    4. DB health (exists, accessible, chunk counts)
    5. Vector writer lock status
    6. Stale process detection
    """
    _bind_api_globals()
    led = HOME / "qsleep" / "ledger"
    out: dict[str, Any] = {"ok": True, "result": "diagnose"}

    # --- 1. Embed slot ---
    embed_flag = led / "embed.running"
    embed: dict[str, Any] = {"slot_free": not embed_flag.exists(), "flag_path": str(embed_flag)}
    if embed_flag.exists():
        try:
            raw = json.loads(embed_flag.read_text(encoding="utf-8"))
            embed["flag_content"] = raw
            pid = raw.get("pid") if isinstance(raw, dict) else None
            if pid is not None:
                pid = int(pid)
                embed["pid"] = pid
                alive = True
                try:
                    from clm_lib.runlock import _pid_alive as _rl_pid_alive
                    alive = bool(_rl_pid_alive(pid))
                except Exception:
                    alive = True
                embed["pid_alive"] = alive
                if not alive:
                    embed["recommendation"] = "stale_flag_clear_safe"
        except Exception as exc:
            embed["flag_error"] = str(exc)
    out["embed"] = embed

    # --- 2. QNight state ---
    qnight: dict[str, Any] = {"file": str(led / "qnight_state.json")}
    try:
        qn_raw = _read_qnight_state(led / "qnight_state.json", required=True)
        qnight["running"] = qn_raw.get("running", False)
        qnight["current"] = qn_raw.get("current")
        qnight["pid"] = qn_raw.get("pid")
        if qn_raw.get("pid"):
            pid = int(qn_raw["pid"])
            alive = True
            try:
                from clm_lib.runlock import _pid_alive as _rl_pid_alive
                alive = bool(_rl_pid_alive(pid))
            except Exception:
                alive = True
            qnight["pid_alive"] = alive
        # Phase results
        results = qn_raw.get("results", {})
        phases_status = {}
        for phase_name in ["p1_metadata", "p2_dedup", "p3_rerank", "p4_purge", "maintenance", "p5_embed"]:
            phase_data = results.get(phase_name)
            if isinstance(phase_data, dict):
                phases_status[phase_name] = {
                    "ok": phase_data.get("ok"),
                    "incomplete": phase_data.get("incomplete", False),
                    "remaining": phase_data.get("remaining"),
                }
            else:
                phases_status[phase_name] = {"status": "not_run"}
        qnight["phases"] = phases_status
    except Exception as exc:
        qnight["error"] = str(exc)
    out["qnight"] = qnight

    # --- 3. QNight pause ---
    pause_flag = led / "qnight_pause.json"
    pause: dict[str, Any] = {"paused": pause_flag.exists()}
    if pause_flag.exists():
        try:
            pause["content"] = json.loads(pause_flag.read_text(encoding="utf-8"))
        except Exception:
            pass
    out["pause"] = pause

    # --- 4. DB health ---
    db_path = HOME / "librarian.db"
    db: dict[str, Any] = {"path": str(db_path), "exists": db_path.exists()}
    if db_path.exists():
        db["size_bytes"] = db_path.stat().st_size
        db["size_gb"] = round(db_path.stat().st_size / (1024**3), 2)
    # Test connectivity via connect_readonly()
    try:
        with closing(connect_readonly()) as conn:
            tables = [row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
            db["tables"] = tables
            db["accessible"] = True
    except Exception as exc:
        db["accessible"] = False
        db["error"] = str(exc)
    out["db"] = db

    # --- 5. Vector writer lock (pid=20252 from stale state) ---
    vec_writer: dict[str, Any] = {}
    try:
        vw_flag = led / "embed.running"
        if vw_flag.exists():
            raw = json.loads(vw_flag.read_text(encoding="utf-8"))
            pid = raw.get("pid") if isinstance(raw, dict) else None
            if pid:
                pid = int(pid)
                vec_writer["pid"] = pid
                alive = True
                try:
                    from clm_lib.runlock import _pid_alive as _rl_pid_alive
                    alive = bool(_rl_pid_alive(pid))
                except Exception:
                    alive = True
                vec_writer["alive"] = alive
                if not alive:
                    vec_writer["recommendation"] = "clear_stale_writer_flag"
        else:
            vec_writer["status"] = "no_writer_flag"
    except Exception as exc:
        vec_writer["error"] = str(exc)
    out["vector_writer"] = vec_writer

    # --- 6. Stale PID detection ---
    stale: dict[str, Any] = {}
    # Check qnight PID
    try:
        qn_raw = _read_qnight_state(led / "qnight_state.json", required=True)
        qnight_pid = qn_raw.get("pid")
        if qnight_pid:
            alive = True
            try:
                from clm_lib.runlock import _pid_alive as _rl_pid_alive
                alive = bool(_rl_pid_alive(int(qnight_pid)))
            except Exception:
                alive = True
            stale["qnight_pid"] = {"pid": int(qnight_pid), "alive": alive}
            if not alive:
                stale["qnight_pid"]["recommendation"] = "clear_stale_qnight_state"
    except Exception:
        pass
    # Check embed PID
    try:
        if embed_flag.exists():
            raw = json.loads(embed_flag.read_text(encoding="utf-8"))
            embed_pid = raw.get("pid") if isinstance(raw, dict) else None
            if embed_pid:
                alive = True
                try:
                    from clm_lib.runlock import _pid_alive as _rl_pid_alive
                    alive = bool(_rl_pid_alive(int(embed_pid)))
                except Exception:
                    alive = True
                stale["embed_pid"] = {"pid": int(embed_pid), "alive": alive}
                if not alive:
                    stale["embed_pid"]["recommendation"] = "clear_stale_embed_flag"
    except Exception:
        pass
    out["stale_pids"] = stale

    # --- 7. Recommendations ---
    recommendations: list[str] = []
    if not embed.get("slot_free", True):
        if embed.get("pid_alive") is False:
            recommendations.append("clear_stale_embed_flag")
        else:
            recommendations.append("embed_slot_occupied")
    if qnight.get("running") and qnight.get("pid_alive") is False:
        recommendations.append("clear_stale_qnight_state")
    if not db.get("accessible", False):
        recommendations.append("db_not_accessible")
    if db.get("pending_embed", 0) > 0 and embed.get("slot_free", False):
        recommendations.append("resume_embed")
    out["recommendations"] = recommendations
    return out


def handle_qjobs_status(body):
    _bind_api_globals()
    led = HOME / "qsleep" / "ledger"
    def rj(name):
        try:
            if name == "qnight_state.json":
                return _read_qnight_state(led / name)
            return json.loads((led / name).read_text(encoding="utf-8"))
        except Exception:
            return None
    _qn_view = _qnight_from_state(rj("qnight_state.json"))
    out = {"ok": True, "result": "qjobs_status",
           "metadata": _phase_from_progress(rj("metadata_progress.json"), "metadata", led), "dedup": _phase_from_progress(rj("dedup_progress.json"), "dedup", led),
           "rerank": _phase_from_progress(rj("rerank_progress.json"), "rerank", led), "purge": _phase_from_progress(rj("purge_progress.json"), "purge", led),
           "qnight": _qn_view, "paused": (led / "qnight_pause.json").exists()}
    try:
        ensure_bin_path()
        import mode_manager as _mm
        _service = _mm.llama_status()
        out["llama"] = _service
        out["llama_state"] = _service.get("state")
        out["llama_alive"] = _service.get("state") == "ready"
        out["mode"] = _mm.read_mode().get("mode")
        out["job_running"] = _mm.job_running_snapshot()
    except Exception:
        pass
    return out


def handle_qjobs_finals(body):
    _bind_api_globals()
    import glob as _g, os as _os
    led = HOME / "qsleep" / "ledger"
    out = {"ok": True, "result": "qjobs_finals", "finals": []}
    for name in sorted(_g.glob(_os.path.join(str(led), "*-final-*.jsonl"))):
        p = _os.path.basename(name)
        try:
            sz = _os.path.getsize(name)
        except Exception:
            sz = 0
        out["finals"].append({"name": p, "size": sz})
    return out


def handle_qjobs_finals_view(body: dict[str, Any]) -> dict[str, Any]:
    _bind_api_globals()
    import glob as _g, os as _os
    led = HOME / "qsleep" / "ledger"
    name = body.get("name", "")
    if not name or "/" in name or "\\" in name:
        return {"ok": False, "error": "invalid_name"}
    matches = _g.glob(_os.path.join(str(led), name))
    if not matches:
        return {"ok": False, "error": "not_found"}
    path = matches[0]
    lines = _tail_file_lines(path, 200)
    return {"ok": True, "result": "qjobs_finals_view", "name": _os.path.basename(path), "lines": lines}


def handle_zone_list(body):
    """Memory-only dashboard read; bounded publisher owns refresh."""
    _bind_api_globals()
    from clm_lib.dashboard_publisher import get_publisher
    return get_publisher(HOME, DB_PATH).read("zone_list", body)


def handle_ui_zones(body: dict[str, Any] | None = None) -> dict[str, Any]:
    return handle_zone_list(body or {})


def handle_ui_watched(body: dict[str, Any] | None = None) -> dict[str, Any]:
    _bind_api_globals()
    from contextlib import closing
    led = HOME / "qsleep" / "ledger"
    try:
        data = json.loads((led / "watched_files.json").read_text(encoding="utf-8"))
    except Exception:
        data = []
    result = {"ok": True, "result": "ui_watched", "files": data}
    try:
        with closing(connect_readonly()) as conn:
            rows = conn.execute(
                "SELECT path, db_path, zone, subzone, recursive, "
                "auto_delete_after_hours, added_at, last_scanned_at "
                "FROM watched_folders ORDER BY path LIMIT 1001"
            ).fetchall()
        keys = ("path", "db_path", "zone", "subzone", "recursive",
                "auto_delete_after_hours", "added_at", "last_scanned_at")
        folders = [dict(zip(keys, row)) for row in rows[:1000]]
        for folder in folders:
            folder["recursive"] = bool(folder["recursive"])
        result.update(folders=folders, folders_source="watched_folders",
                      folders_truncated=len(rows) > 1000)
    except Exception as exc:
        # Missing/failed registry is unknown, never a fabricated empty list.
        result.update(folders_error="watched_folders_unavailable",
                      folders_error_type=type(exc).__name__)
    return result


def _deadline_worker_init():
    # Only the parent may log an accepted response, after its reader lease exits.
    globals()["_record_retrieval_feedback"] = lambda *a, **k: None
    globals()["_schedule_retrieval_feedback"] = lambda *a, **k: None


def _filter_retrieval_classes(conn, hits, query, *, strict=False):
    """One taxonomy policy for final ranking and deadline-safe lexical evidence."""
    from clm_lib.code_classifier import legacy_compat_enabled
    intent = _detect_query_intent(query)
    legacy_on = legacy_compat_enabled()
    dropped = kept_legacy = 0
    if intent != "mixed" and hits:
        ids = [int(hit["id"]) for hit in hits]
        classes = {}
        for offset in range(0, len(ids), 500):
            batch = ids[offset:offset + 500]
            marks = ",".join("?" * len(batch))
            try:
                for row in conn.execute(
                    "SELECT r.id, COALESCE(d.retrieval_class, 'legacy') "
                    "FROM rag_chunks r LEFT JOIN distilled_points d ON d.id=r.point_id "
                    "WHERE r.id IN (" + marks + ")", batch,
                ).fetchall():
                    classes[int(row[0])] = str(row[1] or "legacy")
            except Exception:
                if strict:
                    raise
                # Preserve additive-schema compatibility on the normal path.
                classes = {}
                break
        allowed = _retrieval_class_allowlist(intent)
        filtered = []
        for hit in hits:
            cls = classes.get(int(hit["id"]), "legacy")
            if cls == "legacy" and legacy_on:
                filtered.append(hit)
                kept_legacy += 1
            elif cls in allowed:
                filtered.append(hit)
            else:
                dropped += 1
        hits = filtered
    return hits, {"applied": True, "intent": intent, "dropped": dropped,
                  "kept_legacy": kept_legacy, "legacy_compat": legacy_on}


def _checkpoint_fts(conn, hits, zones, subzones, top_k, stage, trace, *, query="", track_scope=None):
    from clm_lib import retrieval_deadline as wall
    started = time.perf_counter()
    safe = []
    try:
        safe = filter_hits_by_zone(conn, hits, zones, subzones)
        if track_scope is not None:
            # SQ-2 rider: the checkpoint is a degraded path -- it receives
            # the same track eligibility as the fused path.
            safe = _track_filter_hits(conn, safe, track_scope)
        if _env_flag("CODE_MEMORY_FILTER_ENABLED", False):
            safe, policy = _filter_retrieval_classes(conn, safe, query, strict=True)
            trace["checkpoint_class_filter"] = policy
        safe = safe[:top_k]
    except Exception:
        # Keep an earlier verified checkpoint; never send unfiltered candidates.
        safe = []
    finally:
        # Separate from channel time: policy SQL also consumes the request wall.
        trace.setdefault("stage_ms", {})[stage + ".checkpoint"] = round(
            (time.perf_counter() - started) * 1000, 3)
    wall.checkpoint(stage, trace, safe or None)
    return safe


from clm_lib.retrieval_deadline import bounded_route as _bounded_read_route
handle_query = _bounded_read_route(handle_query, __file__)
handle_pre_search = _bounded_read_route(handle_pre_search, __file__)

