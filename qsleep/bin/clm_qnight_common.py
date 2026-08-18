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
# I1 phân luồng (2026-08-14, Anh): /query & /ask (interactive) chạm gate này với
# until=epoch (TTL). Trong lúc gate còn hiệu lực, distill (qnight/qsleep) TỰ NHƯỜNG
# — nhả CPU (Qwen MoE experts ngừng generate) + slot Qwen :8088 cho /ask synthesis.
# Gate hết hạn (idle vài chục giây không query) -> distill tự chạy lại (resume-safe).
INTERACTIVE_GATE = LEDGER / "interactive_gate.json"

sys.path.insert(0, str(HOME / "qsleep" / "ledger"))
try:
    from lease_manager import LeaseManager
except Exception:
    LeaseManager = None  # tolerated for import-only contexts


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def interactive_gate_active(gate_path=INTERACTIVE_GATE):
    """True khi có /query hoặc /ask interactive đang được ưu tiên (gate.until còn ở
    tương lai). Fail-open: mọi lỗi đọc/parse -> False (distill chạy bình thường)."""
    try:
        p = Path(gate_path)
        if not p.exists():
            return False
        until = float(json.loads(p.read_text(encoding="utf-8")).get("until") or 0)
        return time.time() < until
    except Exception:
        return False


def qpause_requested(pause_signal=PAUSE_SIGNAL):
    # CHỈ pause thủ công (user/ops). I1 phân luồng KHÔNG dùng đường này: overload
    # gate ở đây khiến distill EXIT ở group-boundary -> scheduler relaunch runner ->
    # ensure-gpu-mode kill+relaunch Qwen :8088 (churn + /query timeout trong lúc load).
    # Thay vào đó phân luồng dùng _yield_to_interactive() ở loop_orchestrator: distill
    # SỐNG nhưng CHỜ (không phát request Qwen) -> nhả CPU mà không restart. Xem
    # interactive_gate_active() (giữ làm helper dùng chung, không gọi trong qpause).
    return Path(pause_signal).exists()


WAREHOUSE_CURSOR_SCHEMA_VERSION = 1


def _warehouse_cursor_path(job, ledger=LEDGER):
    job_name = str(job)
    if not job_name or any(not (ch.isalnum() or ch in "_-") for ch in job_name):
        raise ValueError("invalid warehouse cursor job: %r" % job)
    return Path(ledger) / ("%s_warehouse_cursor.json" % job_name)


def _read_warehouse_cursor(path, job):
    path = Path(path)
    if not path.exists():
        return None
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise RuntimeError("WAREHOUSE_CURSOR_INVALID %s: %s" % (path, exc)) from exc
    if not isinstance(state, dict):
        raise RuntimeError("WAREHOUSE_CURSOR_INVALID %s: root must be object" % path)
    if state.get("schema_version") != WAREHOUSE_CURSOR_SCHEMA_VERSION:
        raise RuntimeError("WAREHOUSE_CURSOR_INVALID %s: schema_version" % path)
    if state.get("job") != str(job):
        raise RuntimeError("WAREHOUSE_CURSOR_INVALID %s: job mismatch" % path)
    before_id = state.get("before_id")
    if isinstance(before_id, bool) or not isinstance(before_id, int) or before_id < 1:
        raise RuntimeError("WAREHOUSE_CURSOR_INVALID %s: before_id" % path)
    return state


def plan_warehouse_scan(conn, job, limit, ledger=LEDGER):
    """Plan one durable descending keyset window without advancing its cursor."""
    if isinstance(limit, bool) or int(limit) < 1:
        raise ValueError("warehouse scan limit must be >= 1")
    limit = int(limit)
    path = _warehouse_cursor_path(job, ledger)
    state = _read_warehouse_cursor(path, job)
    max_row = conn.execute(
        "SELECT COALESCE(MAX(id),0) FROM distilled_points "
        "WHERE COALESCE(deleted_at,'')=''"
    ).fetchone()
    max_live_id = int(max_row[0] or 0)
    before_id = int(state["before_id"]) if state else max_live_id + 1
    ids = [int(row[0]) for row in conn.execute(
        "SELECT id FROM distilled_points "
        "WHERE COALESCE(deleted_at,'')='' AND id < ? "
        "ORDER BY id DESC LIMIT ?", (before_id, limit)
    ).fetchall()]
    wrapped = not ids
    next_before_id = min(ids) if ids else max_live_id + 1
    if ids:
        remaining = int(conn.execute(
            "SELECT COUNT(*) FROM distilled_points "
            "WHERE COALESCE(deleted_at,'')='' AND id < ?",
            (next_before_id,)
        ).fetchone()[0])
    else:
        remaining = 0
    return {"schema_version": WAREHOUSE_CURSOR_SCHEMA_VERSION,
            "job": str(job), "cursor_path": str(path),
            "cursor_existed": state is not None,
            "before_id": before_id, "next_before_id": next_before_id,
            "max_live_id": max_live_id, "ids": ids,
            "window_count": len(ids), "remaining": remaining,
            "drained": remaining == 0, "wrapped": wrapped}


def commit_warehouse_scan(plan, result):
    """Advance a planned scan only after a complete successful phase result."""
    if not isinstance(result, dict) or not result.get("ok"):
        return False
    if result.get("paused") or result.get("incomplete"):
        return False
    if not isinstance(plan, dict) or plan.get("schema_version") != WAREHOUSE_CURSOR_SCHEMA_VERSION:
        raise RuntimeError("WAREHOUSE_CURSOR_PLAN_INVALID")
    path = Path(plan["cursor_path"])
    current = _read_warehouse_cursor(path, plan["job"])
    expected_existing = bool(plan.get("cursor_existed"))
    if (current is not None) != expected_existing:
        raise RuntimeError("WAREHOUSE_CURSOR_STALE %s" % path)
    if current is not None and int(current["before_id"]) != int(plan["before_id"]):
        raise RuntimeError("WAREHOUSE_CURSOR_STALE %s" % path)
    state = {"schema_version": WAREHOUSE_CURSOR_SCHEMA_VERSION,
             "job": str(plan["job"]),
             "before_id": int(plan["next_before_id"]),
             "last_window_count": int(plan["window_count"]),
             "wrapped": bool(plan["wrapped"]),
             "updated_at": now_iso()}
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(".%s.%d.tmp" % (path.name, os.getpid()))
    try:
        tmp.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, path)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except Exception:
            pass
    return True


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
    # benchmark 2026-07-28: đính kèm backend+model để đo đóng góp từng model
    # (QNIGHT_* cho qnight jobs; QSLEEP_* fallback khi runner set env chung).
    rec = {"job_type": job_type, "cluster_id": str(cluster_id), "completed_at": time.time(),
           "backend": (os.environ.get("QNIGHT_BACKEND")
                       or os.environ.get("QSLEEP_DISTILL_BACKEND") or "local"),
           "model": (os.environ.get("QNIGHT_MODEL")
                     or os.environ.get("QSLEEP_DISTILL_MODEL") or "")}
    rec.update(stats or {})
    with open(processed, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


LOG_MAX_BYTES = 10 * 1024 * 1024
LOG_BACKUPS = 3


def _rotate_log(path, max_bytes=LOG_MAX_BYTES, backups=LOG_BACKUPS):
    """Best-effort bounded rotation guarded by a cross-process lock file."""
    path = Path(path)
    if max_bytes < 1 or backups < 1 or not path.exists():
        return False
    try:
        if path.stat().st_size < max_bytes:
            return False
    except OSError:
        return False
    lock_path = path.with_name(path.name + ".rotate.lock")
    lock_fd = None
    try:
        try:
            lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            try:
                if time.time() - lock_path.stat().st_mtime <= 60:
                    return False
                lock_path.unlink(missing_ok=True)
                lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except (FileExistsError, OSError):
                return False
        if not path.exists() or path.stat().st_size < max_bytes:
            return False
        oldest = path.with_name(path.name + ".%d" % backups)
        oldest.unlink(missing_ok=True)
        for index in range(backups - 1, 0, -1):
            source = path.with_name(path.name + ".%d" % index)
            target = path.with_name(path.name + ".%d" % (index + 1))
            if source.exists():
                os.replace(source, target)
        os.replace(path, path.with_name(path.name + ".1"))
        return True
    finally:
        if lock_fd is not None:
            try:
                os.close(lock_fd)
            except OSError:
                pass
            try:
                lock_path.unlink(missing_ok=True)
            except OSError:
                pass


class QNightJob:
    """Per-cluster loop scaffold for one P-job.

    process_fn(conn, cluster_id) -> (candidates_list, stats_dict).
    candidates_list items are appended to the file-final; process_fn is
    responsible for writing review_queue rows (candidate_only).
    """

    # STAB_T2 fix (2026-08-05): stale-failed fields from a previous run must be
    # cleared the moment a new run starts. Otherwise UI keeps showing the last
    # run's `failed`/`error`/`error_name` until run_clusters finishes writing
    # its first progress payload. We preserve any diagnostic history (log file,
    # jsonl finals) — only the live progress json's stale terminal-state keys
    # are dropped. Keys cleared match the failure payload written in
    # run_clusters' except branch and in clm_qtask_rerank.main's outer except.
    _STALE_TERMINAL_KEYS = (
        "failed", "finished", "error", "error_name", "error_type",
        "failed_cluster", "paused", "lease_busy",
    )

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
        self._reset_stale_terminal_state()

    def _reset_stale_terminal_state(self):
        """Drop failed/error keys from the previous run's progress json.

        Reads the existing progress file (if any), removes terminal-state keys
        listed in _STALE_TERMINAL_KEYS, and rewrites atomically. Best-effort:
        any read/parse/write error is swallowed so a corrupted progress file
        can never block a fresh run. Does NOT touch log files, processed
        jsonl, or queue finals — diagnostic history is preserved.
        """
        try:
            if not self.progress.exists():
                return
            raw = self.progress.read_text(encoding="utf-8")
            prev = json.loads(raw)
            if not isinstance(prev, dict):
                return
            cleaned = {k: v for k, v in prev.items()
                       if k not in self._STALE_TERMINAL_KEYS}
            # If nothing changed (no stale keys), skip the write to avoid
            # touching mtime unnecessarily.
            if cleaned == prev:
                return
            cleaned["running"] = False
            cleaned["job"] = self.job
            cleaned["reset_at"] = time.time()
            tmp = self.progress.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(cleaned, ensure_ascii=False),
                           encoding="utf-8")
            os.replace(tmp, self.progress)
        except Exception:
            pass

    def log(self, m):
        try:
            _rotate_log(self.logf)
        except Exception:
            pass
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
        # Match store.connect() pragmas so QNight writers share the API policy.
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        total = len(cluster_ids)
        already_done = sum(1 for cid in cluster_ids if str(cid) in done)
        i = paused = lease_busy = 0
        completed_count = already_done
        initial_pct = round(100.0 * completed_count / total, 1) if total else 100.0
        self.set_progress({"running": True, "job": self.job, "done": completed_count,
                           "total": total, "pct": initial_pct,
                           "skipped_processed": already_done,
                           "started_at": started, "updated_at": started})
        self.log("%s start: %d clusters (%d already processed)" %
                 (self.job, total, already_done))
        current_cid = None
        try:
            for cid in cluster_ids:
                if str(cid) in done:
                    continue
                current_cid = cid
                if qpause_requested(self.pause_signal):
                    paused = 1
                    self.log("QPause -> stop after %d" % i)
                    break
                lease_key = "%s__%s" % (self.job, cid)
                rid = "%s-%d" % (self.job, int(time.time() * 1000))
                if self.lease and not self.lease.acquire(lease_key, rid, ttl=600):
                    lease_busy += 1
                    self.log("lease busy %s" % cid)
                    continue
                cluster_paused = False
                lease_outcome = "done"
                try:
                    cands, stats = process_fn(conn, cid)
                    stats = stats or {}
                    if cands:
                        self.final_items.extend(cands)
                    if stats.get("paused"):
                        paused = 1
                        cluster_paused = True
                        self.log("QPause -> incomplete cluster %s" % cid)
                    elif track_processed:
                        mark_processed(self.job, cid, stats, self.processed_path)
                except Exception:
                    lease_outcome = "failed"
                    raise
                finally:
                    if self.lease:
                        self.lease.release(lease_key, lease_outcome)
                if cluster_paused:
                    break
                i += 1
                completed_count = already_done + i
                self.set_progress({"running": True, "job": self.job,
                                   "done": completed_count, "total": total,
                                   "pct": round(100.0 * completed_count / total, 1) if total else 100.0,
                                   "skipped_processed": already_done,
                                   "last_cluster": str(cid), "started_at": started,
                                   "updated_at": time.time()})
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            completed_count = already_done + i
            error_text = str(exc)[:500]
            self.set_progress({"running": False, "job": self.job,
                               "done": completed_count, "total": total,
                               "pct": round(100.0 * completed_count / total, 1) if total else 100.0,
                               "skipped_processed": already_done,
                               "failed": True, "finished": False,
                               "failed_cluster": str(current_cid) if current_cid is not None else None,
                               "error": error_text, "error_type": type(exc).__name__,
                               "started_at": started, "updated_at": time.time()})
            self.log("%s FAILED cluster=%s: %s" %
                     (self.job, current_cid, error_text))
            raise
        finally:
            conn.close()
        final_path = self.write_final()
        incomplete = bool(paused or lease_busy)
        completed_count = already_done + i
        final_pct = round(100.0 * completed_count / total, 1) if total else 100.0
        finished = not incomplete and completed_count >= total
        self.set_progress({"running": False, "job": self.job,
                           "done": completed_count, "total": total,
                           "pct": final_pct, "skipped_processed": already_done,
                           "paused": bool(paused), "lease_busy": lease_busy,
                           "final": str(final_path), "candidates": len(self.final_items),
                           "started_at": started, "updated_at": time.time(),
                           "finished": finished})
        self.log("%s DONE: clusters=%d candidates=%d paused=%d lease_busy=%d final=%s (%.1fs)"
                 % (self.job, i, len(self.final_items), paused, lease_busy,
                    final_path.name, time.time() - started))
        result = {"ok": lease_busy == 0, "job": self.job, "clusters": i,
                  "completed": completed_count, "skipped_processed": already_done,
                  "candidates": len(self.final_items), "paused": bool(paused),
                  "lease_busy": lease_busy, "incomplete": incomplete,
                  "finished": finished, "final": str(final_path)}
        if lease_busy:
            result["error_name"] = "LEASE_BUSY"
        return result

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
