#!/usr/bin/env python3
"""QNight common framework (T2) — scaffold dung chung cho P1-P4 jobs.
Loop-per-cluster + lease + file-final + QPause/QWake + processed(job_type) + flag/progress/log.
candidate_only: job ghi review_queue; framework lo lease/loop/pause/final/processed.
Tai dung LeaseManager (qsleep/ledger/lease_manager.py).
"""
import json, os, sqlite3, subprocess, sys, time
from datetime import datetime, timezone
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
DEFAULT_DB = str(HOME / "librarian.db")
DEFAULT_URL = os.environ.get("QSLEEP_MODEL_URL", "http://127.0.0.1:8088/v1/chat/completions")
LEDGER = HOME / "qsleep" / "ledger"
QUEUE = HOME / "qsleep" / "queue"
PROCESSED = LEDGER / "processed_clusters.jsonl"
PAUSE_SIGNAL = LEDGER / "qnight_pause.json"

sys.path.insert(0, str(HOME / "qsleep" / "ledger"))
try:
    from lease_manager import LeaseManager
except Exception:
    LeaseManager = None  # tolerated for import-only contexts


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def qpause_requested(pause_signal=PAUSE_SIGNAL):
    return Path(pause_signal).exists()


RUNNING_STALE_SEC = 1800  # C4: a .running flag older than this = crashed-job orphan


def other_job_running(self_job, ledger=LEDGER):
    flags = {"metadata": "metadata.running", "dedup": "dedup.running",
             "rerank": "rerank.running", "purge": "purge.running"}
    now = time.time()
    for j, f in flags.items():
        if j == self_job:
            continue
        fp = Path(ledger) / f
        if not fp.exists():
            continue
        # C4 fix (2026-07-12 stress-test): a .running flag left by a crashed job
        # (SIGKILL skips cleanup) would block every other job forever. Treat a flag
        # older than RUNNING_STALE_SEC as an orphan and ignore it — the runner's A3
        # sweep unlinks it on next start.
        try:
            if now - fp.stat().st_mtime > RUNNING_STALE_SEC:
                continue
        except OSError:
            continue
        return j
    if (Path(ledger) / "qsleep.lock").exists():
        return "qsleep"
    return None


def processed_set(job_type, processed=PROCESSED):
    s = set()
    p = Path(processed)
    if p.exists():
        for line in open(p, encoding="utf-8"):
            line = line.strip()
            if not line:
                continue
            try:
                d = json.loads(line)
                if d.get("job_type") == job_type:
                    s.add(str(d.get("cluster_id")))
            except Exception:
                pass
    return s


def mark_processed(job_type, cluster_id, stats, processed=PROCESSED):
    rec = {"job_type": job_type, "cluster_id": str(cluster_id), "completed_at": time.time()}
    rec.update(stats or {})
    with open(processed, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


class QNightJob:
    """Per-cluster loop scaffold for one P-job.

    process_fn(conn, cluster_id) -> (candidates_list, stats_dict).
    candidates_list items are appended to the file-final; process_fn is
    responsible for writing review_queue rows (candidate_only).
    """

    def __init__(self, job, db=DEFAULT_DB, ledger=LEDGER, queue=QUEUE):
        self.job = job
        self.db = db
        self.ledger = Path(ledger)
        self.queue = Path(queue)
        self.flag = self.ledger / ("%s.running" % job)
        self.progress = self.ledger / ("%s_progress.json" % job)
        self.logf = self.ledger / ("%s.log" % job)
        self.processed_path = self.ledger / "processed_clusters.jsonl"
        self.pause_signal = self.ledger / "qnight_pause.json"
        self.final_items = []
        self.ledger.mkdir(parents=True, exist_ok=True)
        self.queue.mkdir(parents=True, exist_ok=True)
        self.lease = LeaseManager(str(self.ledger)) if LeaseManager else None

    def log(self, m):
        try:
            with open(self.logf, "a", encoding="utf-8") as f:
                f.write("[%s] %s\n" % (time.strftime("%H:%M:%S"), m))
        except Exception:
            pass

    def set_progress(self, d):
        try:
            tmp = self.progress.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self.progress)
        except Exception:
            pass

    def write_final(self):
        path = self.queue / ("%s-final-%s.jsonl" % (self.job, time.strftime("%Y%m%d-%H%M%S")))
        with open(path, "w", encoding="utf-8") as f:
            for it in self.final_items:
                f.write(json.dumps(it, ensure_ascii=False) + "\n")
        return path

    def run_clusters(self, cluster_ids, process_fn, track_processed=True):
        """Loop clusters: skip processed, QPause-aware, lease per cluster (job-prefixed key)."""
        self.flag.write_text(str(time.time()), encoding="utf-8")
        started = time.time()
        done = processed_set(self.job, self.processed_path) if track_processed else set()
        conn = sqlite3.connect(self.db, timeout=30)
        conn.row_factory = sqlite3.Row
        # H4 fix (2026-07-12 stress-test): match store.connect() pragmas so QNight
        # writers share the same busy_timeout + FK enforcement as the API server.
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        total = len(cluster_ids)
        i = paused = 0
        self.set_progress({"running": True, "job": self.job, "done": 0, "total": total,
                           "pct": 0, "started_at": started, "updated_at": started})
        self.log("%s start: %d clusters" % (self.job, total))
        try:
            for cid in cluster_ids:
                if qpause_requested(self.pause_signal):
                    paused = 1
                    self.log("QPause -> stop after %d" % i)
                    break
                if str(cid) in done:
                    continue
                lease_key = "%s__%s" % (self.job, cid)
                rid = "%s-%d" % (self.job, int(time.time() * 1000))
                if self.lease and not self.lease.acquire(lease_key, rid, ttl=600):
                    self.log("lease busy %s" % cid)
                    continue
                try:
                    cands, stats = process_fn(conn, cid)
                    if cands:
                        self.final_items.extend(cands)
                    if track_processed:
                        mark_processed(self.job, cid, stats or {}, self.processed_path)
                finally:
                    if self.lease:
                        self.lease.release(lease_key, "done")
                i += 1
                self.set_progress({"running": True, "job": self.job, "done": i, "total": total,
                                   "pct": round(100.0 * i / total, 1) if total else 100.0,
                                   "last_cluster": str(cid), "started_at": started, "updated_at": time.time()})
        finally:
            conn.close()
        final_path = self.write_final()
        self.set_progress({"running": False, "job": self.job, "done": i, "total": total, "pct": 100,
                           "paused": bool(paused), "final": str(final_path),
                           "candidates": len(self.final_items),
                           "started_at": started, "updated_at": time.time(), "finished": True})
        self.log("%s DONE: clusters=%d candidates=%d paused=%d final=%s (%.1fs)"
                 % (self.job, i, len(self.final_items), paused, final_path.name, time.time() - started))
        return {"ok": True, "job": self.job, "clusters": i, "candidates": len(self.final_items),
                "paused": bool(paused), "final": str(final_path)}

    def cleanup(self, release_after=False):
        try:
            self.flag.unlink(missing_ok=True)
        except Exception:
            pass
        if release_after:
            # C3 fix (2026-07-12 stress-test): kill ONLY the Qwen llama-server by
            # port via mode_manager.kill_llama(), never a broad
            # `taskkill /IM llama-server.exe` — that also killed the bge-m3
            # embedding server (same binary name, port 8089).
            try:
                _bin = str(HOME / "bin")
                if _bin not in sys.path:
                    sys.path.insert(0, _bin)
                import mode_manager as _mm
                _mm.kill_llama()
                self.log("released model (by-port kill_llama)")
            except Exception as e:
                self.log("release model err: %s" % str(e)[:80])


if __name__ == "__main__":
    import shutil, tempfile
    tmp = tempfile.mkdtemp(prefix="qnight_test_")
    ok = True
    try:
        led = Path(tmp) / "ledger"; q = Path(tmp) / "queue"; led.mkdir(parents=True); q.mkdir(parents=True)
        (led / "cluster_leases").mkdir()
        db = str(Path(tmp) / "t.db")
        c = sqlite3.connect(db); c.execute("CREATE TABLE x(id INTEGER)"); c.commit(); c.close()

        def pfn(conn, cid):
            return ([{"cluster": cid, "v": 1}], {"n": 1})

        # run 1: 3 clusters
        j = QNightJob("metadata", db=db, ledger=led, queue=q)
        r = j.run_clusters(["c1", "c2", "c3"], pfn); j.cleanup()
        ok = ok and r["clusters"] == 3 and r["candidates"] == 3
        print("run1 3 clusters:", "PASS" if r["clusters"] == 3 else "FAIL", r)

        # processed skip: re-run -> 0 new
        j2 = QNightJob("metadata", db=db, ledger=led, queue=q)
        r2 = j2.run_clusters(["c1", "c2", "c3"], pfn); j2.cleanup()
        ok = ok and r2["clusters"] == 0
        print("processed skip:", "PASS" if r2["clusters"] == 0 else "FAIL", r2)

        # QPause: signal set -> stop immediately
        (led / "qnight_pause.json").write_text("{}", encoding="utf-8")
        j3 = QNightJob("dedup", db=db, ledger=led, queue=q)
        r3 = j3.run_clusters(["d1", "d2"], pfn); j3.cleanup()
        ok = ok and r3["paused"] and r3["clusters"] == 0
        print("QPause stop:", "PASS" if (r3["paused"] and r3["clusters"] == 0) else "FAIL", r3)
        (led / "qnight_pause.json").unlink()

        # QWake: pause cleared -> resumes
        j4 = QNightJob("dedup", db=db, ledger=led, queue=q)
        r4 = j4.run_clusters(["d1", "d2"], pfn); j4.cleanup()
        ok = ok and r4["clusters"] == 2
        print("QWake resume:", "PASS" if r4["clusters"] == 2 else "FAIL", r4)

        # file-final exists
        finals = list(q.glob("*-final-*.jsonl"))
        ok = ok and len(finals) >= 2
        print("file-final written:", "PASS" if len(finals) >= 2 else "FAIL", [f.name for f in finals])

        print("\nSELF-TEST", "PASS" if ok else "FAIL")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    raise SystemExit(0 if ok else 1)
