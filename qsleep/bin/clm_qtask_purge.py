#!/usr/bin/env python3
"""P4 staleness/junk purge (T10: loop-per-cluster via QNightJob, cluster=subject).
TOGGLE: --mode report (default, 0 mutation, chi file-final) | --mode delete (ghi purge_candidate -> review_queue).
Apply that su do /review_apply (soft-delete reversible, deleted_at). candidate_only.
Detect: junk ('No response requested', len<15, confidence<0.3 extractive, evidence rong) + staleness (cu >30d & obs<2 & assist_score NULL).
Usage: python clm_qtask_purge.py [--mode report|delete] [--limit N] [--db PATH] [--release-after]
"""
import argparse, json, os, re, sqlite3, sys, time
from datetime import datetime, timezone, timedelta
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from clm_qnight_common import QNightJob, other_job_running, DEFAULT_DB

JUNK_RE = re.compile(r"no response requested", re.IGNORECASE)


def _sanitize(s):
    return re.sub(r"[^0-9a-zA-Z]+", "_", (s or "none"))[:40]


def classify(row, stale_cut):
    pt = (row["point"] or "").strip()
    if JUNK_RE.search(pt):
        return "junk", "filler 'No response requested'"
    if len(pt) < 15:
        return "junk", "too short (<15)"
    if (row["confidence"] or 0) < 0.3 and (row["point_type"] or "") == "extractive":
        return "junk", "low confidence extractive"
    if not (row["evidence_snippet"] or "").strip():
        return "junk", "empty evidence"
    ca = row["created_at"] or ""
    if ca and ca < stale_cut and (row["observation_count"] or 1) < 2 and row["assist_score"] is None:
        return "stale", "old >30d, obs<2, no assist_score"
    return None, None


def build_clusters(db, limit):
    conn = sqlite3.connect(db, timeout=30)
    conn.row_factory = sqlite3.Row
    proposed = set()
    for (pj,) in conn.execute("SELECT payload_json FROM review_queue WHERE candidate_type='purge_candidate' "
                              "AND status IN ('pending','applying','applied')"):
        try:
            proposed.add(int(json.loads(pj).get("target_id")))
        except Exception:
            pass
    rows = conn.execute("SELECT id, subject FROM distilled_points WHERE COALESCE(deleted_at,'')='' "
                        "ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    conn.close()
    clusters = {}
    for r in rows:
        if r["id"] in proposed:
            continue
        clusters.setdefault("purge-%s" % _sanitize(r["subject"]), []).append(int(r["id"]))
    return clusters


def make_process_fn(clusters, mode, stale_cut, job):
    def process(conn, cid):
        cands = []
        for pid in clusters.get(cid, []):
            row = conn.execute("SELECT id, point, point_type, confidence, evidence_snippet, created_at, "
                               "observation_count, assist_score FROM distilled_points WHERE id=?", (pid,)).fetchone()
            if not row:
                continue
            kind, reason = classify(row, stale_cut)
            if not kind:
                continue
            rec = {"target_id": pid, "kind": kind, "reason": reason, "point": (row["point"] or "")[:120]}
            if mode == "delete":
                qid = "purge_candidate__dp_%s__%d" % (pid, int(time.time() * 1000))
                conn.execute("INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                             "payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?, 'pending', ?)",
                             (qid, "purge_candidate", "purge_candidate",
                              json.dumps({"target_id": pid, "reason": reason, "kind": kind}, ensure_ascii=False),
                              json.dumps([]), datetime.now(timezone.utc).isoformat()))
                conn.commit()
                rec["queue_id"] = qid
            job.log("flag dp=%s %s: %s" % (pid, kind, reason))
            cands.append(rec)
        return cands, {"flagged": len(cands)}
    return process


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["report", "delete"], default="report")
    ap.add_argument("--limit", type=int, default=2000)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--release-after", action="store_true")
    args = ap.parse_args()
    busy = other_job_running("purge")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    stale_cut = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    clusters = build_clusters(args.db, args.limit)
    if not clusters:
        print(json.dumps({"ok": True, "flagged": 0, "note": "no clusters"}))
        return
    job = QNightJob("purge", db=args.db)
    job.log("purge mode=%s" % args.mode)
    try:
        res = job.run_clusters(sorted(clusters.keys()), make_process_fn(clusters, args.mode, stale_cut, job),
                               track_processed=False)
    finally:
        job.cleanup(release_after=args.release_after)
    res["mode"] = args.mode
    print(json.dumps(res, ensure_ascii=False))


if __name__ == "__main__":
    raise SystemExit(main())
