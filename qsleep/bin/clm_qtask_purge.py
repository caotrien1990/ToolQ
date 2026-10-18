#!/usr/bin/env python3
"""P4 staleness/junk purge with durable keyset warehouse scanning."""
import argparse, hashlib, json, re, sqlite3, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from clm_qnight_common import (  # noqa: E402
    DEFAULT_DB,
    LEDGER,
    QNightJob,
    QNightYielded,
    commit_warehouse_scan,
    other_job_running,
    plan_warehouse_scan,
)

JUNK_RE = re.compile(r"no response requested", re.IGNORECASE)


def _sanitize(value):
    return re.sub(r"[^0-9a-zA-Z]+", "_", (value or "none"))[:40]


def _cluster_id(subject):
    subject = subject or ""
    digest = hashlib.sha256(subject.encode("utf-8")).hexdigest()[:12]
    return "purge-%s__%s" % (_sanitize(subject), digest)


def classify(row, stale_cut):
    point = (row["point"] or "").strip()
    if JUNK_RE.search(point):
        return "junk", "filler 'No response requested'"
    if len(point) < 15:
        return "junk", "too short (<15)"
    if (row["confidence"] or 0) < 0.3 and (row["point_type"] or "") == "extractive":
        return "junk", "low confidence extractive"
    if not (row["evidence_snippet"] or "").strip():
        return "junk", "empty evidence"
    created_at = row["created_at"] or ""
    # Fix 2026-08-13: code/file-sourced points mirror a live source file and never
    # accrue observation_count/assist_score (those are conversational signals), so
    # the age-staleness rule must NOT purge them (was silently deleting live Z2/code
    # rag_chunks after 30d). True file removals are handled by the folder watcher.
    src_type = row["source_type"] if "source_type" in row.keys() else None
    if (created_at and created_at < stale_cut
            and (row["observation_count"] or 1) < 2
            and row["assist_score"] is None
            and src_type != "file"):
        return "stale", "old >30d, obs<2, no assist_score"
    return None, None


def build_clusters(db, limit, ledger=LEDGER):
    # Planning only reads; queue writes belong to QNightJob's 60s writer.
    conn = sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        scan = plan_warehouse_scan(conn, "purge", limit, ledger=ledger)
        locked = set()
        for row in conn.execute(
                "SELECT payload_json FROM review_queue "
                "WHERE candidate_type='purge_candidate' "
                "AND status IN ('pending','applying','applied')"):
            try:
                target_id = json.loads(row["payload_json"] or "{}").get("target_id")
                if target_id is not None:
                    locked.add(int(target_id))
            except Exception as exc:
                raise RuntimeError("PURGE_QUEUE_PAYLOAD_INVALID") from exc
        point_rows = {}
        for start in range(0, len(scan["ids"]), 500):
            chunk = scan["ids"][start:start + 500]
            marks = ",".join("?" for _ in chunk)
            query = (
                "SELECT id,subject FROM distilled_points "
                "WHERE COALESCE(deleted_at,'')='' AND id IN (%s)" % marks
            )
            for row in conn.execute(query, chunk).fetchall():
                point_rows[int(row["id"])] = row
        clusters = {}
        for point_id in scan["ids"]:
            if point_id in locked or point_id not in point_rows:
                continue
            row = point_rows[point_id]
            clusters.setdefault(_cluster_id(row["subject"]), []).append(point_id)
        return clusters, scan
    finally:
        conn.close()


def make_process_fn(clusters, mode, stale_cut, job):
    from clm_qnight_common import wait_interactive_checkpoint
    from clm_lib.writer_admission import WriterBusy
    import time

    def process(conn, cid):
        candidates = []
        for point_id in clusters.get(cid, []):
            stop = wait_interactive_checkpoint(job, conn, cid)
            if stop:
                return candidates, {"flagged": len(candidates), stop: True}
            row = conn.execute(
                "SELECT dp.id, dp.point, dp.point_type, dp.confidence, dp.evidence_snippet, "
                "dp.created_at, dp.observation_count, dp.assist_score, "
                "rt.source_type AS source_type "
                "FROM distilled_points dp LEFT JOIN raw_turns rt ON rt.id=dp.raw_turn_id "
                "WHERE dp.id=? AND COALESCE(dp.deleted_at,'')=''", (point_id,)
            ).fetchone()
            if not row:
                continue
            kind, reason = classify(row, stale_cut)
            if not kind:
                continue
            record = {"target_id": point_id, "kind": kind, "reason": reason,
                      "point": (row["point"] or "")[:120]}
            if mode == "delete":
                queue_id = "purge_candidate__dp_%s__%s" % (point_id, kind)
                inserted = 0
                for attempt in range(5):
                    stop = wait_interactive_checkpoint(job, conn, cid)
                    if stop:
                        return candidates, {"flagged": len(candidates), stop: True}
                    try:
                        inserted = conn.execute(
                            "INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                            "payload_json,source_refs_json,status,ingested_at) "
                            "VALUES(?,?,?,?,?, 'pending', ?)",
                            (queue_id, "purge_candidate", "purge_candidate",
                             json.dumps({"target_id": point_id, "reason": reason, "kind": kind},
                                        ensure_ascii=False),
                             json.dumps([]), datetime.now(timezone.utc).isoformat()),
                        ).rowcount
                        # Each idempotent candidate is a transaction boundary.
                        # Never park while retaining a cluster-sized write lock.
                        conn.commit()
                        break
                    except WriterBusy as exc:
                        conn.rollback()
                        if attempt == 4 or getattr(job, "cap_reached", lambda: False)():
                            return candidates, {"flagged": len(candidates), "deferred": True,
                                                "error_name": "WRITER_BUSY", "reason": str(exc)}
                        if str(exc) != "INTERACTIVE_READER_ACTIVE":
                            time.sleep(0.25 * (2 ** attempt))
                    except BaseException:
                        conn.rollback()
                        raise
                if not inserted:
                    continue
                record["queue_id"] = queue_id
            job.log("flag dp=%s %s: %s" % (point_id, kind, reason))
            candidates.append(record)
        conn.commit()
        return candidates, {"flagged": len(candidates)}
    return process


def _finish_scan_result(result, scan, committed):
    result["scan_committed"] = bool(committed)
    result["scan"] = {key: scan[key] for key in (
        "before_id", "next_before_id", "window_count", "wrapped")}
    if committed:
        remaining = int(scan["remaining"])
        drained = bool(scan["drained"])
    else:
        remaining = int(scan["window_count"]) + int(scan["remaining"])
        drained = False
    result["remaining"] = remaining
    result["drained"] = drained
    result["incomplete"] = bool(result.get("incomplete") or not drained)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["report", "delete"], default="report")
    parser.add_argument("--limit", type=int, default=2000)
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--release-after", action="store_true")
    args = parser.parse_args()
    busy = other_job_running("purge")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    stale_cut = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    clusters, scan = build_clusters(args.db, args.limit)
    if not clusters:
        result = {"ok": True, "flagged": 0, "candidates": 0,
                  "paused": False, "incomplete": False,
                  "note": "no clusters in scan window", "mode": args.mode}
        committed = commit_warehouse_scan(scan, result)
        print(json.dumps(_finish_scan_result(result, scan, committed), ensure_ascii=False))
        return
    job = QNightJob("purge", db=args.db)
    job.log("purge mode=%s" % args.mode)
    yielded_to = None
    try:
        result = job.run_clusters(
            sorted(clusters.keys()),
            make_process_fn(clusters, args.mode, stale_cut, job),
            track_processed=False,
        )
    except QNightYielded as y:
        # Fix-Y 2026-08-21: nhuong luot sau khi claim. ok=False nen
        # commit_warehouse_scan() bo qua -> cursor khong bi day, quet lai lan sau.
        yielded_to = y.racer
        result = {"ok": False, "skipped": "job_running:%s" % y.racer,
                  "race_lost_after_claim": True, "incomplete": True,
                  "flagged": 0, "candidates": 0, "mode": args.mode}
    finally:
        job.cleanup(release_after=args.release_after)
    committed = False if yielded_to else commit_warehouse_scan(scan, result)
    if not yielded_to:
        result["flagged"] = int(result.get("candidates", 0))
        result["mode"] = args.mode
    print(json.dumps(_finish_scan_result(result, scan, committed), ensure_ascii=False))


if __name__ == "__main__":
    raise SystemExit(main())
