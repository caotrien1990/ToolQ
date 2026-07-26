#!/usr/bin/env python3
"""P2 dedup/merge (T7: loop-per-cluster + file-final via QNightJob). Cluster = subject group.
candidate_only -> review_queue (dedup_merge). Apply soft-delete dup + rag_chunks + FTS, giu survivor.
Usage: python clm_qtask_dedup.py [--limit N] [--db PATH] [--model-url URL] [--release-after] [--no-llm]
"""
import argparse, json, os, re, sqlite3, sys, time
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
from clm_qnight_common import QNightJob, other_job_running, DEFAULT_DB, DEFAULT_URL

SIM_AUTO = 0.85
SIM_LLM = 0.6
WORD = re.compile(r"\w{3,}", re.UNICODE)


def jaccard(a, b):
    if not a or not b:
        return 0.0
    u = len(a | b)
    return (len(a & b) / u) if u else 0.0


def llm_same(url, pa, pb, timeout=120):
    import urllib.request as _u
    prompt = ("Two memory notes. Do they state the SAME fact (just reworded)? Reply ONLY YES or NO.\n"
              "A: %s\nB: %s" % ((pa or "")[:500], (pb or "")[:500]))
    model = os.environ.get("QNIGHT_MODEL", "").strip() or "q"
    backend = os.environ.get("QNIGHT_BACKEND", "local").strip().lower()
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": prompt}],
                       "max_tokens": 4, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if backend in ("api", "cli"):
        headers["X-QGen-Backend"] = backend
        headers["X-QGen-Target"] = "qnight"
    if model != "q":
        headers["X-QGen-Model"] = model
    req = _u.Request(url, data=body, headers=headers, method="POST")
    return json.loads(_u.urlopen(req, timeout=timeout).read().decode("utf-8", errors="replace"))["choices"][0]["message"]["content"].strip().upper().startswith("Y")


def _sanitize(s):
    return re.sub(r"[^0-9a-zA-Z]+", "_", (s or "none"))[:40]


def build_clusters(db, limit):
    conn = sqlite3.connect(db, timeout=30)
    conn.row_factory = sqlite3.Row
    proposed = set()
    for (pj,) in conn.execute("SELECT payload_json FROM review_queue WHERE candidate_type='dedup_merge' "
                              "AND status IN ('pending','applying','applied')"):
        try:
            p = json.loads(pj)
            if p.get("survivor_id"):
                proposed.add(int(p["survivor_id"]))
            for d in (p.get("duplicate_ids") or []):
                proposed.add(int(d))
        except Exception:
            pass
    rows = conn.execute(
        "SELECT id, subject, subtopic FROM distilled_points "
        "WHERE COALESCE(deleted_at,'')='' AND COALESCE(point,'')!='' ORDER BY id DESC LIMIT ?",
        (limit,)).fetchall()
    conn.close()
    clusters = {}
    for r in rows:
        if r["id"] in proposed:
            continue
        cid = "dedup-%s__%s" % (_sanitize(r["subject"]), _sanitize(r["subtopic"]))
        clusters.setdefault(cid, []).append(int(r["id"]))
    return {k: v for k, v in clusters.items() if len(v) >= 2}


def make_process_fn(url, clusters, no_llm, job):
    def process(conn, cid):
        ids = clusters.get(cid, [])
        members = []
        for pid in ids:
            r = conn.execute("SELECT id, raw_turn_id, point, COALESCE(observation_count,1) oc, "
                             "COALESCE(confidence,0.5) cf, tags FROM distilled_points "
                             "WHERE id=? AND COALESCE(deleted_at,'')=''", (pid,)).fetchone()
            if r:
                members.append(r)
        toks = {m["id"]: set(WORD.findall((m["point"] or "").lower())) for m in members}
        used = set()
        cands = []
        n = len(members)
        for i in range(n):
            mi = members[i]
            if mi["id"] in used:
                continue
            cluster = [mi]
            for j in range(i + 1, n):
                mj = members[j]
                if mj["id"] in used:
                    continue
                jac = jaccard(toks[mi["id"]], toks[mj["id"]])
                if jac >= SIM_AUTO:
                    cluster.append(mj)
                elif jac >= SIM_LLM and not no_llm:
                    try:
                        if llm_same(url, mi["point"], mj["point"]):
                            cluster.append(mj)
                    except Exception as e:
                        job.log("llm err %s" % str(e)[:40])
            if len(cluster) >= 2:
                cluster.sort(key=lambda m: (m["oc"], m["cf"]), reverse=True)
                survivor, dups = cluster[0], cluster[1:]
                for m in cluster:
                    used.add(m["id"])
                mtags = set()
                for m in cluster:
                    try:
                        mtags.update(json.loads(m["tags"] or "[]"))
                    except Exception:
                        pass
                qid = "dedup_merge__s%s__%d" % (survivor["id"], int(time.time() * 1000))
                payload = {"survivor_id": survivor["id"], "duplicate_ids": [m["id"] for m in dups],
                           "reason": "jaccard>=%.2f or llm" % SIM_LLM,
                           "merged_observation_count": sum(int(m["oc"]) for m in cluster),
                           "merged_tags": sorted(mtags)[:12], "survivor_point": (survivor["point"] or "")[:200]}
                srefs = [survivor["raw_turn_id"]] + [m["raw_turn_id"] for m in dups]
                conn.execute("INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                             "payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?, 'pending', ?)",
                             (qid, "dedup_merge", "dedup_merge", json.dumps(payload, ensure_ascii=False),
                              json.dumps(srefs, ensure_ascii=False), datetime.now(timezone.utc).isoformat()))
                conn.commit()
                cands.append({"queue_id": qid, "survivor_id": survivor["id"],
                              "duplicate_ids": [m["id"] for m in dups]})
                job.log("merge survivor=%s + dups=%s" % (survivor["id"], [m["id"] for m in dups]))
        return cands, {"merges": len(cands)}
    return process


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=2000)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model-url", default=DEFAULT_URL)
    ap.add_argument("--release-after", action="store_true")
    ap.add_argument("--no-llm", action="store_true")
    args = ap.parse_args()
    busy = other_job_running("dedup")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    clusters = build_clusters(args.db, args.limit)
    if not clusters:
        print(json.dumps({"ok": True, "merges": 0, "note": "no dup clusters"}))
        return
    job = QNightJob("dedup", db=args.db)
    try:
        res = job.run_clusters(sorted(clusters.keys()), make_process_fn(args.model_url, clusters, args.no_llm, job), track_processed=False)
    finally:
        job.cleanup(release_after=args.release_after)
    print(json.dumps(res, ensure_ascii=False))


if __name__ == "__main__":
    raise SystemExit(main())
