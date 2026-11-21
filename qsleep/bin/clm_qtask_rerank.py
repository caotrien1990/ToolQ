#!/usr/bin/env python3
"""P3 query-aware rerank (T8: loop-per-query via QNightJob, cluster=query_sha256).
Nguon query = qsleep/ledger/query_log.jsonl (T8a). FTS top-N -> Qwen rank -> rerank_cache.
track_processed=False (cache co TTL 24h, can refresh). handle_query blend + re-sort (da co).
Usage: python clm_qtask_rerank.py [--query "..."] [--limit-queries N] [--top-n 8] [--db PATH] [--model-url URL] [--release-after]
"""
import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error as _ue
import urllib.request as _u
from datetime import datetime, timezone
from pathlib import Path


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)  # type: ignore[union-attr]
    except Exception:
        pass


_configure_stdout()
sys.path.insert(0, str(Path(__file__).resolve().parent))
from _qbackend_shim import require_local  # noqa: E402
from clm_qnight_common import (QNightJob, QNightYielded, other_job_running,  # noqa: E402
                               DEFAULT_DB, DEFAULT_URL, LEDGER)
from clm_lib.error_format import err_type_and_tail

WORD = re.compile(r"\w{3,}", re.UNICODE)
ZONE_WEIGHTS = {"Z1": 1.0, "Z2": 0.8, "Z3": 0.6}
QUERY_LOG_MAX_BYTES = 4 * 1024 * 1024


class P3Error(RuntimeError):
    def __init__(self, error_name, message):
        super().__init__(message)
        self.error_name = error_name


def ensure_cache(conn):
    conn.execute("CREATE TABLE IF NOT EXISTS rerank_cache("
                 "query_sha256 TEXT NOT NULL, chunk_id INTEGER NOT NULL, rank INTEGER NOT NULL, "
                 "created_at TEXT NOT NULL, PRIMARY KEY(query_sha256, chunk_id))")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_rerank_cache_created ON rerank_cache(created_at)")


def fts_match(q):
    terms = WORD.findall((q or "").lower())
    return " OR ".join('"%s"' % t for t in terms[:12]) if terms else None


def _table_columns(conn, table):
    try:
        return {str(r[1]) for r in conn.execute("PRAGMA table_info(%s)" % table).fetchall()}
    except Exception:
        return set()


def _zone_weight(zone):
    if zone is None:
        return 1.0
    return ZONE_WEIGHTS.get(str(zone).upper(), ZONE_WEIGHTS["Z3"])


def apply_zone_weights(ranked, zones):
    total = max(len(ranked), 1)
    scored = []
    for chunk_id, rank in ranked.items():
        base_rank = max(int(rank), 1)
        base_score = max(total - base_rank + 1, 1)
        score = base_score * _zone_weight(zones.get(chunk_id))
        scored.append((chunk_id, base_rank, score))
    scored.sort(key=lambda item: (-item[2], item[1], item[0]))
    return {chunk_id: idx + 1 for idx, (chunk_id, _rank, _score) in enumerate(scored)}


def candidates(conn, q, n):
    m = fts_match(q)
    if not m:
        return []
    rag_cols = _table_columns(conn, "rag_chunks")
    raw_cols = _table_columns(conn, "raw_turns")
    zone_index_cols = _table_columns(conn, "zone_index")
    can_join_raw_zone = "raw_turn_id" in rag_cols and "zone" in raw_cols
    can_join_zone_index = {"raw_turn_id", "zone"}.issubset(zone_index_cols) and "raw_turn_id" in rag_cols
    if can_join_zone_index:
        raw_join = "LEFT JOIN raw_turns rt ON rt.id = r.raw_turn_id " if can_join_raw_zone else ""
        raw_zone = "rt.zone" if can_join_raw_zone else "NULL"
        zone_pick_order = "CASE zi.zone WHEN 'Z1' THEN 1 WHEN 'Z2' THEN 2 WHEN 'Z3' THEN 3 ELSE 9 END, COALESCE(zi.subzone,''), zi.ingested_at"
        zone_expr = (
            "(SELECT zi.zone FROM zone_index zi WHERE zi.raw_turn_id = r.raw_turn_id "
            "ORDER BY " + zone_pick_order + " LIMIT 1)"
        )
        subzone_expr = (
            "(SELECT zi.subzone FROM zone_index zi WHERE zi.raw_turn_id = r.raw_turn_id "
            "ORDER BY " + zone_pick_order + " LIMIT 1)"
        )
        sql = (
            "SELECT r.id, COALESCE(r.chunk_text,''), "
            "COALESCE(" + zone_expr + ", " + raw_zone + ", 'Z3') AS zone, " + subzone_expr + " AS subzone "
            "FROM rag_chunks_fts JOIN rag_chunks r ON r.id = rag_chunks_fts.rowid "
            + raw_join +
            "WHERE rag_chunks_fts MATCH ? AND r.deleted_at IS NULL "
            "ORDER BY bm25(rag_chunks_fts) LIMIT ?"
        )
    elif can_join_raw_zone:
        sql = (
            "SELECT r.id, COALESCE(r.chunk_text,''), COALESCE(rt.zone,'Z3'), NULL "
            "FROM rag_chunks_fts JOIN rag_chunks r ON r.id = rag_chunks_fts.rowid "
            "LEFT JOIN raw_turns rt ON rt.id = r.raw_turn_id "
            "WHERE rag_chunks_fts MATCH ? AND r.deleted_at IS NULL "
            "ORDER BY bm25(rag_chunks_fts) LIMIT ?"
        )
    else:
        sql = (
            "SELECT r.id, COALESCE(r.chunk_text,''), NULL, NULL "
            "FROM rag_chunks_fts JOIN rag_chunks r ON r.id = rag_chunks_fts.rowid "
            "WHERE rag_chunks_fts MATCH ? AND r.deleted_at IS NULL "
            "ORDER BY bm25(rag_chunks_fts) LIMIT ?"
        )
    try:
        return [(int(r[0]), r[1], r[2], r[3]) for r in conn.execute(sql, (m, n)).fetchall()]
    except sqlite3.Error as exc:
        raise P3Error("FTS_QUERY_FAILED", "FTS candidate query failed: %s" % err_type_and_tail(exc, 240)) from exc


def rank_qwen(url, q, frags, timeout=120):
    require_local("rerank", url_override=url)
    idmap = {i: cid for i, (cid, _t, *_rest) in enumerate(frags)}
    lines = "\n".join("[%d] %s" % (i, (t or "")[:200]) for i, (_cid, t, *_rest) in enumerate(frags))
    prompt = ("Rank these memory fragments by relevance to the query (most relevant first). "
              "Return ONLY a JSON array of bracket indices in ranked order, e.g. [2,0,1].\n"
              "Query: %s\nFragments:\n%s" % (q, lines))
    model = (os.environ.get("QNIGHT_MODEL", "").strip()
             or os.environ.get("QSLEEP_DISTILL_MODEL", "").strip() or "q")
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": prompt}],
                       "max_tokens": 1024, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    req = _u.Request(url, data=body, headers=headers, method="POST")
    _attempts = 5
    response = None
    for _a in range(_attempts):
        try:
            response = _u.urlopen(req, timeout=timeout)
            break
        except _ue.HTTPError as _e:
            _retryable = _e.code == 429 or 500 <= _e.code <= 599
            if not _retryable or _a >= _attempts - 1:
                detail = _e.read().decode("utf-8", errors="replace")[:240]
                raise P3Error("GATEWAY_REQUEST_FAILED", "gateway HTTP %s: %s" % (_e.code, detail)) from _e
            _retry_after = _e.headers.get("Retry-After") if _e.headers else None
            if _retry_after is not None:
                try:
                    _delay = min(60.0, max(0.0, float(_retry_after)))
                except (TypeError, ValueError):
                    _delay = min(12.0, 3.0 * (_a + 1))
            else:
                _delay = min(12.0, 3.0 * (_a + 1))
            time.sleep(_delay)
        except (_ue.URLError, TimeoutError, OSError) as exc:
            if _a >= _attempts - 1:
                raise P3Error("GATEWAY_REQUEST_FAILED", "gateway request failed: %s" % err_type_and_tail(exc, 240)) from exc
            time.sleep(min(12.0, 3.0 * (_a + 1)))
    if response is None:
        raise P3Error("GATEWAY_REQUEST_FAILED", "gateway request failed: no response")
    try:
        payload = json.loads(response.read().decode("utf-8", errors="replace"))
        txt = payload["choices"][0]["message"]["content"]
        if not isinstance(txt, str):
            raise TypeError("message content is not text")
    except Exception as exc:
        raise P3Error("GATEWAY_RESPONSE_INVALID", "invalid gateway response: %s" % err_type_and_tail(exc, 240)) from exc
    # deepseek-v4-flash may wrap the answer in reasoning prose; the gateway
    # (gateway.py) forwards only role/content so enable_thinking is dropped.
    # Scan ALL bracket arrays and keep the one covering the most candidate
    # indices, so a stray "[0]" mentioned in prose cannot shadow the real rank.
    valid_indices = []
    seen_indices = set()
    for raw_array in re.findall(r"\[[\d,\s]*\]", txt):
        try:
            order = json.loads(raw_array)
        except Exception:
            continue
        if not isinstance(order, list):
            continue
        picked = []
        picked_set = set()
        for idx in order:
            if type(idx) is int and idx in idmap and idx not in picked_set:
                picked.append(idx)
                picked_set.add(idx)
        if len(picked) > len(valid_indices):
            valid_indices = picked
            seen_indices = picked_set
    if frags and not valid_indices:
        raise P3Error("GATEWAY_RESPONSE_INVALID", "gateway response has no usable rank array")
    valid_indices.extend(idx for idx in range(len(frags)) if idx not in seen_indices)
    return {idmap[idx]: rank for rank, idx in enumerate(valid_indices, start=1)}


def load_query_clusters_snapshot(extra_query, limit, max_log_bytes=QUERY_LOG_MAX_BYTES):
    """Load a stable, bounded newest-first query-log snapshot with audit metadata."""
    limit = max(0, int(limit))
    max_log_bytes = max(1, int(max_log_bytes))
    qlog = LEDGER / "query_log.jsonl"
    watermark = 0
    window_start = 0
    snapshot = b""
    if qlog.exists():
        try:
            with open(qlog, "rb") as fh:
                watermark = int(os.fstat(fh.fileno()).st_size)
                requested_start = max(0, watermark - max_log_bytes)
                read_start = max(0, requested_start - 1)
                fh.seek(read_start)
                snapshot = fh.read(watermark - read_start)
            if requested_start:
                previous_byte = snapshot[:1]
                snapshot = snapshot[1:]
                window_start = requested_start
                if previous_byte != b"\n":
                    newline = snapshot.find(b"\n")
                    if newline < 0:
                        window_start = watermark
                        snapshot = b""
                    else:
                        snapshot = snapshot[newline + 1:]
                        window_start += newline + 1
        except FileNotFoundError:
            watermark = 0
            window_start = 0
            snapshot = b""

    batch_seed = ("%d:%d:" % (watermark, window_start)).encode("ascii") + snapshot
    audit = {
        "batch_id": "p3-%s" % hashlib.sha256(batch_seed).hexdigest()[:20],
        "watermark_bytes": watermark,
        "window_start_bytes": window_start,
        "scanned_lines": 0,
        "hash_mismatches": 0,
        "max_log_bytes": max_log_bytes,
    }
    seen = {}
    if extra_query and limit:
        qid = hashlib.sha256(extra_query.encode("utf-8")).hexdigest()
        seen[qid] = extra_query

    if len(seen) < limit:
        for raw_line in reversed(snapshot.splitlines()):
            audit["scanned_lines"] += 1
            try:
                entry = json.loads(raw_line.decode("utf-8"))
                query = entry.get("query")
                hits = int(entry.get("hits") or 0)
            except Exception:
                continue
            if not isinstance(query, str) or not query or hits < 1:
                continue
            qid = hashlib.sha256(query.encode("utf-8")).hexdigest()
            if str(entry.get("query_sha256") or "") != qid:
                audit["hash_mismatches"] += 1
            if qid not in seen:
                seen[qid] = query
                if len(seen) >= limit:
                    break
    return dict(seen), audit


def load_query_clusters(extra_query, limit):
    """Backward-compatible cluster-only wrapper."""
    clusters, _audit = load_query_clusters_snapshot(extra_query, limit)
    return clusters


def make_process_fn(url, clusters, top_n, job):
    from clm_qnight_common import wait_interactive_checkpoint

    def process(conn, cid):
        q = clusters.get(cid)
        try:
            stop = wait_interactive_checkpoint(job, conn, cid)
            if stop:
                return [], {stop: True}
            frags = candidates(conn, q, top_n)
            if len(frags) < 2:
                return [], {"skipped": "frags<2"}
            try:
                stop = wait_interactive_checkpoint(job, conn, cid)
                if stop:
                    return [], {stop: True}
                ranked = rank_qwen(url, q, frags)
                expected_ids = {int(row[0]) for row in frags}
                if set(ranked) != expected_ids or sorted(ranked.values()) != list(range(1, len(frags) + 1)):
                    raise P3Error(
                        "GATEWAY_RESPONSE_INVALID",
                        "gateway ranking is not a full candidate permutation",
                    )
            except P3Error as exc:
                # Only a bad response SHAPE degrades to FTS/bm25 order; genuine
                # request failures (auth/network -> GATEWAY_REQUEST_FAILED) must
                # still surface so the external gateway issue is not masked.
                if getattr(exc, "error_name", "") != "GATEWAY_RESPONSE_INVALID":
                    raise
                job.log("rerank_fallback FTS %s: %s" % (str(cid)[:16], err_type_and_tail(exc, 120)))
                ranked = {int(row[0]): rank for rank, row in enumerate(frags, start=1)}
            zones = {int(ch): zone for ch, _text, zone, _subzone in frags}
            ranked = apply_zone_weights(ranked, zones)
            from clm_lib.writer_admission import WriterBusy
            # Keep the expensive model result; retry only this atomic cache write.
            for attempt in range(5):
                stop = wait_interactive_checkpoint(job, conn, cid)
                if stop:
                    return [], {stop: True}
                try:
                    if not conn.in_transaction:
                        conn.execute("BEGIN IMMEDIATE")
                    ensure_cache(conn)
                    conn.execute("DELETE FROM rerank_cache WHERE query_sha256=?", (cid,))
                    now = datetime.now(timezone.utc).isoformat()
                    for ch, rk in ranked.items():
                        conn.execute("INSERT OR REPLACE INTO rerank_cache(query_sha256,chunk_id,rank,created_at) "
                                     "VALUES(?,?,?,?)", (cid, ch, rk, now))
                    conn.commit()
                    break
                except WriterBusy as exc:
                    conn.rollback()
                    if attempt == 4 or getattr(job, "cap_reached", lambda: False)():
                        job.log("rerank deferred %s" % err_type_and_tail(exc, 160))
                        return [], {"deferred": True, "error_name": "WRITER_BUSY", "reason": str(exc)}
                    time.sleep(0.25 * (2 ** attempt))
                except BaseException:
                    conn.rollback()
                    raise
        except Exception as exc:
            job.log("rerank err %s" % err_type_and_tail(exc, 160))
            raise
        job.log("ranked '%s' -> %d frags" % (q[:40], len(ranked)))
        return [{"query_sha256": cid, "query": q[:80], "ranked": len(ranked)}], {"ranked": len(ranked)}
    return process

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--query", default="")
    ap.add_argument("--limit-queries", type=int, default=200)
    ap.add_argument("--top-n", type=int, default=8)
    ap.add_argument("--max-log-bytes", type=int, default=QUERY_LOG_MAX_BYTES)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model-url", default=DEFAULT_URL)
    ap.add_argument("--release-after", action="store_true")
    args = ap.parse_args()
    busy = other_job_running("rerank")
    if busy:
        print(json.dumps({"ok": False, "job": "rerank", "error_name": "JOB_RUNNING",
                          "error": "job_running:%s" % busy}))
        return 1
    if os.environ.get("CLM_RERANK_CACHE_FROZEN", "").strip().lower() in (
        "1", "true", "on", "yes",
    ):
        # S13/J3 Sprint 3 freeze (P0-11 writer switch, PHẢI-DỰNG):
        # stop the writer's cache-writing role while frozen. The job
        # exits ok without ranking or writing any rerank_cache row, so
        # a job cycle under freeze writes 0 new rows (verify per rev13
        # step (4): DB + job log). Default (unset/0) = writer live.
        # Reversal = unset the flag; no code removal.
        print(json.dumps({"ok": True, "job": "rerank", "ranked": 0,
                          "note": "rerank_cache frozen: writer stopped "
                          "(CLM_RERANK_CACHE_FROZEN=1)"},
                         ensure_ascii=False))
        return 0
    clusters, query_audit = load_query_clusters_snapshot(
        args.query, args.limit_queries, max_log_bytes=args.max_log_bytes
    )
    if not clusters:
        print(json.dumps({"ok": True, "ranked": 0,
                          "note": "no queries (need query_log or --query)",
                          "query_snapshot": query_audit}))
        return 0
    job = QNightJob("rerank", db=args.db)
    try:
        try:
            res = job.run_clusters(
                sorted(clusters.keys()),
                make_process_fn(args.model_url, clusters, args.top_n, job),
                track_processed=False,
            )
        except QNightYielded as y:
            # Fix-Y 2026-08-21: PHAI dat TRUOC `except Exception` ben duoi - neu de
            # nhanh chung bat, mot lan nhuong luot binh thuong se bi bao cao thanh
            # RERANK_FAILED va set_progress(failed=True), lam UI tuong phase loi.
            # Nhuong = skip co ly do, khuon giong guard #1 (return 0, khong phai 1).
            print(json.dumps({
                "ok": False,
                "job": "rerank",
                "skipped": "job_running:%s" % y.racer,
                "race_lost_after_claim": True,
                "incomplete": True,
                "query_snapshot": query_audit,
            }, ensure_ascii=False))
            return 1
        except Exception as exc:
            error_name = getattr(exc, "error_name", "RERANK_FAILED")
            error_text = err_type_and_tail(exc, 500)
            job.set_progress({
                "running": False,
                "job": "rerank",
                "failed": True,
                "finished": False,
                "error_name": error_name,
                "error": error_text,
                "updated_at": time.time(),
            })
            print(json.dumps({
                "ok": False,
                "job": "rerank",
                "error_name": error_name,
                "error": error_text,
                "query_snapshot": query_audit,
            }, ensure_ascii=False))
            return 1
    finally:
        job.cleanup(release_after=args.release_after)
    res["query_snapshot"] = query_audit
    print(json.dumps(res, ensure_ascii=False))
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
