#!/usr/bin/env python3
"""P3 query-aware rerank (T8: loop-per-query via QNightJob, cluster=query_sha256).
Nguon query = qsleep/ledger/query_log.jsonl (T8a). FTS top-N -> Qwen rank -> rerank_cache.
track_processed=False (cache co TTL 24h, can refresh). handle_query blend + re-sort (da co).
Usage: python clm_qtask_rerank.py [--query "..."] [--limit-queries N] [--top-n 8] [--db PATH] [--model-url URL] [--release-after]
"""
import argparse, hashlib, json, os, re, sqlite3, sys, time
from datetime import datetime, timezone
from pathlib import Path


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    except Exception:
        pass


_configure_stdout()
sys.path.insert(0, str(Path(__file__).resolve().parent))
from clm_qnight_common import QNightJob, other_job_running, DEFAULT_DB, DEFAULT_URL, LEDGER

WORD = re.compile(r"\w{3,}", re.UNICODE)
ZONE_WEIGHTS = {"Z1": 1.0, "Z2": 0.8, "Z3": 0.6}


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
    except Exception:
        return []


def rank_qwen(url, q, frags, timeout=120):
    import urllib.error as _ue
    import urllib.request as _u
    idmap = {i: cid for i, (cid, _t, *_rest) in enumerate(frags)}
    lines = "\n".join("[%d] %s" % (i, (t or "")[:200]) for i, (_cid, t, *_rest) in enumerate(frags))
    prompt = ("Rank these memory fragments by relevance to the query (most relevant first). "
              "Return ONLY a JSON array of bracket indices in ranked order, e.g. [2,0,1].\n"
              "Query: %s\nFragments:\n%s" % (q, lines))
    model = (os.environ.get("QNIGHT_MODEL", "").strip()
             or os.environ.get("QSLEEP_DISTILL_MODEL", "").strip() or "q")
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": prompt}],
                       "max_tokens": 64, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    backend = (os.environ.get("QNIGHT_BACKEND", "").strip().lower()
               or os.environ.get("QSLEEP_DISTILL_BACKEND", "").strip().lower())
    if backend in ("api", "cli"):
        headers["X-QGen-Backend"] = backend
        headers["X-QGen-Target"] = ("qnight" if os.environ.get("QNIGHT_MODEL", "").strip() else "qsleep")
    if model != "q":
        headers["X-QGen-Model"] = model
    req = _u.Request(url, data=body, headers=headers, method="POST")
    try:
        response = _u.urlopen(req, timeout=timeout)
    except _ue.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:240]
        raise RuntimeError("gateway HTTP %s: %s" % (exc.code, detail)) from exc
    txt = json.loads(response.read().decode("utf-8", errors="replace"))["choices"][0]["message"]["content"]
    m = re.search(r"\[[\d,\s]*\]", txt)
    if not m:
        return None
    try:
        order = json.loads(m.group(0))
    except Exception:
        return None
    out = {}
    rank = 1
    for idx in order:
        if isinstance(idx, int) and idx in idmap and idmap[idx] not in out:
            out[idmap[idx]] = rank
            rank += 1
    return out or None


def load_query_clusters(extra_query, limit):
    seen = {}
    qlog_ts = {}
    if extra_query:
        qid = hashlib.sha256(extra_query.encode("utf-8")).hexdigest()
        seen[qid] = extra_query
        qlog_ts[qid] = datetime.now(timezone.utc).isoformat()
    qlog = LEDGER / "query_log.jsonl"
    if qlog.exists():
        for line_no, line in enumerate(open(qlog, encoding="utf-8")):
            try:
                d = json.loads(line)
                qid = d.get("query_sha256")
                if d.get("query") and qid and int(d.get("hits") or 0) >= 1:
                    seen[qid] = d["query"]
                    qlog_ts[qid] = d.get("ts") or d.get("timestamp") or d.get("created_at") or "%012d" % line_no
            except Exception:
                pass
    items = sorted(seen.items(), key=lambda entry: qlog_ts.get(entry[0], ""), reverse=True)[:limit]
    return dict(items)


def make_process_fn(url, clusters, top_n, job):
    def process(conn, cid):
        q = clusters.get(cid)
        frags = candidates(conn, q, top_n)
        if len(frags) < 2:
            return [], {"skipped": "frags<2"}
        try:
            ranked = rank_qwen(url, q, frags)
        except Exception as e:
            job.log("qwen err %s" % str(e)[:40])
            ranked = None
        if not ranked:
            return [], {"fail": 1}
        zones = {int(ch): zone for ch, _text, zone, _subzone in frags}
        ranked = apply_zone_weights(ranked, zones)
        ensure_cache(conn)
        conn.execute("DELETE FROM rerank_cache WHERE query_sha256=?", (cid,))
        now = datetime.now(timezone.utc).isoformat()
        for ch, rk in ranked.items():
            conn.execute("INSERT OR REPLACE INTO rerank_cache(query_sha256,chunk_id,rank,created_at) "
                         "VALUES(?,?,?,?)", (cid, ch, rk, now))
        conn.commit()
        job.log("ranked '%s' -> %d frags" % (q[:40], len(ranked)))
        return [{"query_sha256": cid, "query": q[:80], "ranked": len(ranked)}], {"ranked": len(ranked)}
    return process

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--query", default="")
    ap.add_argument("--limit-queries", type=int, default=200)
    ap.add_argument("--top-n", type=int, default=8)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model-url", default=DEFAULT_URL)
    ap.add_argument("--release-after", action="store_true")
    args = ap.parse_args()
    busy = other_job_running("rerank")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    clusters = load_query_clusters(args.query, args.limit_queries)
    if not clusters:
        print(json.dumps({"ok": True, "ranked": 0, "note": "no queries (need query_log or --query)"}))
        return
    job = QNightJob("rerank", db=args.db)
    try:
        res = job.run_clusters(sorted(clusters.keys()), make_process_fn(args.model_url, clusters, args.top_n, job),
                               track_processed=False)
    finally:
        job.cleanup(release_after=args.release_after)
    print(json.dumps(res, ensure_ascii=False))


if __name__ == "__main__":
    raise SystemExit(main())
