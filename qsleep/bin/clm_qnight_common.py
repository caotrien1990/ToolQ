#!/usr/bin/env python3
"""QNight common framework (T2) — scaffold dung chung cho P1-P4 jobs.
Loop-per-cluster + lease + file-final + QPause/QWake + processed(job_type) + flag/progress/log.
candidate_only: job ghi review_queue; framework lo lease/loop/pause/final/processed.
Tai dung LeaseManager (qsleep/ledger/lease_manager.py).
"""
import json, os, sqlite3, subprocess, sys, time
import uuid
from datetime import datetime, timezone
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
DEFAULT_DB = str(HOME / "librarian.db")
DEFAULT_URL = "http://127.0.0.1:8088/v1/chat/completions"
LEDGER = HOME / "qsleep" / "ledger"
QUEUE = HOME / "qsleep" / "queue"
PROCESSED = LEDGER / "processed_clusters.jsonl"
PAUSE_SIGNAL = LEDGER / "qnight_pause.json"
# I1 phân luồng (2026-08-14, Anh): /query & /ask (interactive) chạm gate này với
# until=epoch (TTL). Trong lúc gate còn hiệu lực, distill (qnight/qsleep) TỰ NHƯỜNG
# — nhả CPU (Qwen MoE experts ngừng generate) + slot Qwen :8088 cho /ask synthesis.
# Gate hết hạn (idle vài chục giây không query) -> distill tự chạy lại (resume-safe).
INTERACTIVE_GATE = LEDGER / "interactive_gate.json"

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ledger"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from qsleep.ledger.process_identity import process_create_time
try:
    from lease_manager import LeaseManager
except Exception:
    LeaseManager = None  # tolerated for import-only contexts
_bin_error_format = str(Path(__file__).resolve().parents[2] / "bin")
if _bin_error_format not in sys.path:
    sys.path.append(_bin_error_format)
from clm_lib.error_format import err_type_and_tail


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def _interactive_hold():
    # The ONE gate reader (see loop_orchestrator._interactive_hold). Appended so no
    # module that already resolves changes; no raw fallback: it read Infinity as live.
    _bin = str(Path(__file__).resolve().parents[2] / "bin")
    if _bin not in sys.path:
        sys.path.append(_bin)
    from clm_lib import interactive_hold
    return interactive_hold


def interactive_gate_active(gate_path=INTERACTIVE_GATE):
    """True khi /query|/ask|/pre_search dang giu hold (until con o tuong lai)."""
    return _interactive_hold().active(Path(gate_path))


def wait_interactive_hold(max_wait, gate_path=INTERACTIVE_GATE):
    """Wait for a hold; callers must explicitly choose a bound (0 = park)."""
    return _interactive_hold().wait_clear(path=Path(gate_path), max_wait=max_wait)


def qpause_requested(pause_signal=PAUSE_SIGNAL):
    # CHỈ pause thủ công (user/ops). I1 phân luồng KHÔNG dùng đường này: overload
    # gate ở đây khiến distill EXIT ở group-boundary -> scheduler relaunch runner ->
    # ensure-gpu-mode kill+relaunch Qwen :8088 (churn + /query timeout trong lúc load).
    # Thay vào đó phân luồng dùng _yield_to_interactive() ở loop_orchestrator: distill
    # SỐNG nhưng CHỜ (không phát request Qwen) -> nhả CPU mà không restart. Xem
    # interactive_gate_active() (giữ làm helper dùng chung, không gọi trong qpause).
    return Path(pause_signal).exists()


def wait_interactive_checkpoint(job, conn, cluster):
    """Park between model/write units, never while owning a SQLite transaction.

    Return an existing phase stop reason when manual pause/cap wins. In-memory
    callers have no persistent database gate; real QNight jobs supply their ledger.
    """
    ledger = getattr(job, "ledger", None)
    if ledger is None:
        database = next((row[2] for row in conn.execute("PRAGMA database_list")
                         if row[1] == "main"), "")
        if not database:
            return None
        ledger = Path(database).resolve().parent / "qsleep" / "ledger"
    gate = Path(ledger) / "interactive_gate.json"
    heartbeat = getattr(job, "heartbeat", None)
    waited = grace_logged = False
    grace = _interactive_hold().background_grace_seconds()
    try:
        while True:
            held = interactive_gate_active(gate)
            recent = not held and _interactive_hold().recently_released(gate, grace_s=grace)
            if not held and not recent:
                break
            if conn.in_transaction or getattr(conn, "admission_owned", False):
                raise RuntimeError("INTERACTIVE_WAIT_IN_TRANSACTION")
            waited = True
            pause = getattr(job, "pause_signal", None)
            if pause is not None and qpause_requested(pause):
                return "paused"
            cap = getattr(job, "cap_reached", None)
            if callable(cap) and cap():
                return "stopped_by_cap"
            if callable(heartbeat):
                heartbeat(current_cluster=str(cluster), waiting_for_interactive=True)
            if held:
                wait_interactive_hold(max_wait=1.0, gate_path=gate)
            else:
                if not grace_logged:
                    import logging
                    logging.getLogger(__name__).debug("interactive_grace_wait cluster=%s grace_s=%s", cluster, grace)
                    grace_logged = True
                # wait_clear returns immediately once the lease is clear: sleep
                # during grace or this loop would spin at 100% CPU.
                time.sleep(1.0)
    finally:
        if waited and callable(heartbeat):
            heartbeat(current_cluster=str(cluster), waiting_for_interactive=False)
    return None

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
# Fix-J 2026-08-20: TTL cua lease theo cluster. 600s cu ngan hon MOT cluster
# metadata that (do 2026-08-20: meta-b1803 giu lease > 800s van chua xong) nen
# lease het han giua luc chay -> A3b sweep xoa file .lease va acquire() cua run
# khac cuop duoc cung cluster. heartbeat() gia han moi nhip, nen 1800s la tran
# cho truong hop tien trinh chet han (khong con ai heartbeat).
LEASE_TTL_SEC = 1800
# Fix-L 2026-08-20: 'embed' PHAI co trong JOB_FLAGS. Thiet ke la TUAN TU (seq trong
# clm_qnight_runner.main: p1_metadata -> ... -> maintenance -> qsleep -> p5_embed),
# nhung bin/clm_semantic_embed.py khong he co guard nao: goi tay la chay song song
# ngay. Su co 2026-08-20: hai pass embed (11:25 --limit 20000 va 12:35 --limit 12000)
# chay CUNG LUC voi job metadata pid 112632 => 3 writer tren librarian.db, 64/1133
# chunk 'embed_text timed out' (8089 do truc tiep chi 4-26ms - khong phai server yeu,
# ma la tranh CPU voi Qwen 35B --cpu-moe) va 1 'database is locked'. Co flag o day thi
# other_job_running() thay duoc embed, va embed thay duoc cac phase khac.
# Fix-U 2026-08-21: 'bm25' PHAI co trong JOB_FLAGS - dung ly do nhu 'embed' o
# Fix-L. clm_assist_rerank.py (POST /ops_bm25) la writer thu 5 tren librarian.db
# va la job DUY NHAT khong goi other_job_running(). Khong co key nay thi ca hai
# chieu deu mu: bm25 khong thay metadata/dedup/embed, va cac phase kia khong thay
# bm25 (mode_manager.job_running() co kiem bm25.running, nhung other_job_running
# thi khong). runlock._QNIGHT_JOB_FLAGS cung phai co, neu khong watcher van chen.
JOB_FLAGS = {"metadata": "metadata.running", "dedup": "dedup.running",
             "rerank": "rerank.running", "purge": "purge.running",
             "embed": "embed.running", "bm25": "bm25.running"}


def _flag_owner(fp):
    """Read a JSON flag once, returning its PID and ownership record."""
    try:
        raw = Path(fp).read_text(encoding="utf-8").strip()
    except OSError:
        return None, {}
    if raw.startswith("{"):
        try:
            record = json.loads(raw)
            value = record.get("pid")
            return (int(value) if value is not None else None), record
        except Exception:
            return None, {}
    return None, {}


def _flag_pid(fp):
    """PID of a JSON flag; legacy timestamps still have no known owner."""
    return _flag_owner(fp)[0]


def _proc_alive(pid):
    """tasklist exact-CSV match, cung khuon voi clm_qnight_resident._pid_alive.
    Khong xac dinh duoc -> True: tha cho cho hon la cuop flag cua tien trinh song."""
    try:
        pid = int(pid)
    except Exception:
        return True
    if pid <= 0:
        return True
    try:
        out = subprocess.run(["tasklist", "/FI", "PID eq %d" % pid, "/FO", "CSV", "/NH"],
                             capture_output=True, text=True, timeout=10,
                             creationflags=(getattr(subprocess, "CREATE_NO_WINDOW", 0)
                                            if os.name == "nt" else 0))
        if out.returncode != 0 or not (out.stdout or "").strip():
            return True  # unknown must not authorize reclaim
        # Match an exact CSV PID field, never a substring.
        return ('"%d"' % pid) in out.stdout
    except Exception:
        return True


def _proc_cmdline(pid):
    """CommandLine of pid, or None when unreadable.

    None is fail-closed for ownership: callers treat unknown as live owner.
    """
    try:
        pid = int(pid)
    except Exception:
        return None
    if pid <= 0:
        return None
    script = (
        "$ErrorActionPreference='Stop';"
        "$w=Get-CimInstance Win32_Process -Filter \"ProcessId = %d\" -ErrorAction Stop;"
        "Write-Output $w.CommandLine"
    ) % pid
    try:
        out = subprocess.run(
            ["powershell", "-NoProfile", "-Command", script],
            capture_output=True, text=True, timeout=10,
            creationflags=(getattr(subprocess, "CREATE_NO_WINDOW", 0)
                          if os.name == "nt" else 0),
        )
        if out.returncode != 0:
            return None
        line = (out.stdout or "").strip()
        return line or None
    except Exception:
        return None


def _embed_owner_alive(pid):
    """True only when pid exists AND cmdline is clm_semantic_embed.py.

    Recycled PID Adobe 40004 class -> False so exclusive-create can reclaim.
    Unreadable cmdline -> True (do not steal).
    _proc_alive stays PID-existence only; p1/qsleep keep that contract.
    """
    if not _proc_alive(pid):
        return False
    cmd = _proc_cmdline(pid)
    if cmd is None:
        return True
    return "clm_semantic_embed.py" in cmd.lower()
# Fix-W 2026-08-21: he khoa THU HAI. folder_watcher/vector/distill/capture khong
# dung *.running ma dung ToolQ/locks/q_runlock_<name>.lock (bin/clm_lib/runlock.py).
_RUNLOCK_DIR = HOME / "locks"
_RUNLOCK_WRITERS = ("folder_watcher", "folder_watcher_purge", "vector", "distill", "capture")


def _birth_gone(pid, create_time=None, written_at=None) -> bool:
    """Only a proven birth mismatch makes an otherwise live holder gone."""
    try:
        _bin = str(Path(__file__).resolve().parents[2] / "bin")
        if _bin not in sys.path:
            sys.path.append(_bin)
        import clm_lib.runlock as runlock
        return runlock._birth_matches(pid, create_time, written_at) is False
    except Exception:
        return False


def _flag_holder_gone(record) -> bool:
    """A missing or unprovable owner must not be reclaimed as dead."""
    try:
        raw_pid = record.get("pid")
        if isinstance(raw_pid, bool):
            return False
        pid = int(raw_pid)
    except (AttributeError, TypeError, ValueError, OverflowError):
        return False
    if pid <= 0:
        return False
    if not _proc_alive(pid):
        return True
    return _birth_gone(
        pid, record.get("create_time"), record.get("started", record.get("started_at"))
    )


def _runlock_owner(name, lock_dir=None):
    """Read the PID and optional integer claim epoch from one lock snapshot."""
    fp = Path(lock_dir or _RUNLOCK_DIR) / ("q_runlock_%s.lock" % name)
    try:
        raw = fp.read_text(encoding="utf-8").strip()
    except OSError:
        return None, None
    parts = raw.split("|", 1)
    try:
        pid = int(parts[0])
    except (ValueError, IndexError):
        return None, None
    try:
        epoch = int(parts[1]) if len(parts) > 1 else None
    except ValueError:
        epoch = None
    return pid, epoch


def _runlock_pid(name, lock_dir=None):
    """Compatibility reader: preserve the PID-only result for existing callers."""
    return _runlock_owner(name, lock_dir)[0]


def runlock_writer_running(self_job, lock_dir=None):
    """Writer nao cua he khoa runlock dang ghi librarian.db, hoac None.

    Fix-W 2026-08-21: cay cau giua HAI he khoa truoc day chi co MOT chieu.
    `clm_lib.runlock.foreign_writer_running()` quet CA runlock CA _QNIGHT_JOB_FLAGS
    (nen clm_folder_watcher tu nhuong cho qnight), nhung `other_job_running()` —
    thu ma MOI phase qnight va bm25 goi — chi doc JOB_FLAGS + qsleep.lock, MU
    hoan toan voi ToolQ/locks/. Bang chung 2026-08-21 15:19: folder_watcher pid
    39264 giu q_runlock_folder_watcher.lock tu 14:58, vua ghi librarian.db vua bom
    prompt 1164-token vao :8088; bm25 khong thay nen van start, roi (a) doi het
    busy timeout va chet "database is locked", (b) tut tu 2-5s/item xuong
    (Writer policy hien tai: connect(timeout=60), PRAGMA busy_timeout=60000.)
    36-74s/item vi tranh slot duy nhat (--parallel 1).

    Birth identity comes from clm_lib.runlock._birth_matches, imported lazily
    from the install's bin directory. Liveness remains _proc_alive; an unknown
    birth keeps its answer (fail closed). The lock format and claim-second
    bound share the same rule as runlock._lock_holder_alive.

    Cung khuon voi foreign_writer_running: pid CON SONG = busy, KHONG xet mtime.
    Lock cua folder_watcher khong duoc refresh (mtime 14:58 luc 15:35 van la
    tien trinh dang chay), nen mtime-stale se tha sai.
    """
    me = os.getpid()
    for name in _RUNLOCK_WRITERS:
        if name == self_job:
            continue
        pid, epoch = _runlock_owner(name, lock_dir)
        if pid is None or pid == me:
            continue
        if _proc_alive(pid) and not _birth_gone(
            pid, written_at=epoch + 1 if epoch and epoch > 0 else None
        ):
            return "%s(pid=%s)" % (name, pid)
    return None


def other_job_running(self_job, ledger=LEDGER, lock_dir=None):
    """Job nao dang giu ledger, hoac None.

    Fix-I 2026-08-20: truoc day ham nay BO QUA chinh job cua minh
    (`if j == self_job: continue`) nen HAI lan metadata chay song song duoc: job
    resident bat dau 11:18:59 (75 cluster) va mot lan goi tay 11:25:35 (1 cluster)
    cung ghi metadata.log, cung ghi metadata_progress.json va cung enrich vao
    librarian.db. Log 11:25-11:43 co hai day dp xen ke (1877xx va 1802xx) la bang
    chung. Nay flag cua CHINH job cung bi kiem tra: cung job + pid khac + pid con
    song = busy.

    Doi thu hai: orphan khong con phai cho het RUNNING_STALE_SEC. Flag co pid ma
    pid da chet duoc bo qua NGAY, nen mot job bi SIGKILL khong con chan 30 phut.

    Fix-W 2026-08-21: quet THEM he khoa runlock (xem runlock_writer_running)."""
    now = time.time()
    me = os.getpid()
    for j, f in JOB_FLAGS.items():
        fp = Path(ledger) / f
        if not fp.exists():
            continue
        pid, record = _flag_owner(fp)
        if pid == me:
            continue  # flag cua chinh tien trinh nay
        try:
            age = now - fp.stat().st_mtime
        except OSError:
            continue
        if pid is not None:
            _alive = _embed_owner_alive(pid) if j == "embed" else _proc_alive(pid)
            if not _alive or _birth_gone(
                pid, record.get("create_time"), record.get("started", record.get("started_at"))
            ):
                continue  # owner died or the PID now belongs to another process
        elif age > RUNNING_STALE_SEC:
            # C4 fix (2026-07-12): flag cu khong co pid -> chi con moc tuoi. Runner
            # A3 sweep se unlink no o lan start sau.
            continue
        return j if j != self_job else "%s(pid=%s)" % (j, pid)
    foreign = runlock_writer_running(self_job, lock_dir)
    if foreign is not None:
        return foreign
    # RC-B 2026-09-03: qsleep.lock used to block on existence alone, so a
    # dead/stale lock (or Hidden public P5) fail-closed forever. Mirror
    # resident.qsleep_active(): live PID = busy; dead PID = ignore (do not
    # unlink here -- resident self-heals). Unreadable / no-pid = fail-closed.
    qs = Path(ledger) / "qsleep.lock"
    if qs.exists():
        qpid, record = _flag_owner(qs)
        if qpid is not None:
            if _proc_alive(qpid) and not _birth_gone(
                qpid, record.get("create_time"), record.get("written_at")
            ):
                return "qsleep"
        else:
            return "qsleep"
    return None


def processed_set(job_type, processed=PROCESSED):
    result = set()
    path = Path(processed)
    if path.exists():
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                    if isinstance(row, dict) and row.get("job_type") == job_type:
                        cid = row.get("cluster_id")
                        if cid is not None:
                            result.add(str(cid))
                except (ValueError, TypeError):
                    continue
    return result


def mark_processed(job_type, cluster_id, stats, processed=PROCESSED):
    # benchmark 2026-07-28: đính kèm backend+model để đo đóng góp từng model
    # (QNIGHT_* cho qnight jobs; QSLEEP_* fallback khi runner set env chung).
    rec = {"job_type": job_type, "cluster_id": str(cluster_id), "completed_at": time.time(),
           "backend": (os.environ.get("QNIGHT_BACKEND")
                       or os.environ.get("QSLEEP_DISTILL_BACKEND") or "local"),
           "model": (os.environ.get("QNIGHT_MODEL")
                     or os.environ.get("QSLEEP_DISTILL_MODEL") or "")}
    rec = {**(stats or {}), **rec}
    with open(processed, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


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


class QNightYielded(Exception):
    """run_clusters da nhuong luot cho mot job khac - KHONG phai loi.

    Fix-Y 2026-08-21. Nem ra khi claim flag that bai vi mot pid con SONG dang
    giu, hoac khi claim xong nhung other_job_running() lai thay doi thu (cua so
    dua giua guard #1 cua main() va luc tao QNightJob rat rong: co ca _model_ready
    qua HTTP lan build_clusters quet DB o giua).

    Caller phai bat rieng exception nay va in JSON `skipped` binh thuong, khong
    duoc gop vao nhanh loi chung (vi du RERANK_FAILED) - nhuong luot la hanh vi
    DUNG cua che do tuan tu, khong phai su co.

    `.racer` la mo ta chu so huu that (dang "<job>(pid=<n>)") de bao cao.
    """

    def __init__(self, racer):
        super().__init__("job_running:%s" % racer)
        self.racer = racer
        self.error_name = "JOB_YIELDED"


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

    def __init__(self, job, db=DEFAULT_DB, ledger=LEDGER, queue=QUEUE,
                 lock_dir=None):
        self.job = job
        self.db = db
        self.ledger = Path(ledger)
        self.queue = Path(queue)
        # Fix-Y2 2026-08-21: he khoa runlock (ToolQ/locks/q_runlock_<name>.lock) la
        # he THU HAI, doc lap voi ledger. Truoc day run_clusters khong truyen
        # lock_dir nen luon quet HOME that -> mot QNightJob voi ledger tam van
        # nhuong cho runlock cua HOME khac. Mac dinh: suy ra tu ledger
        # (<home>/qsleep/ledger -> <home>/locks) de lock_dir va ledger luon cung
        # mot goc HOME; truyen tuong minh de ghi de.
        if lock_dir is not None:
            self.lock_dir = Path(lock_dir)
        else:
            self.lock_dir = self.ledger.parent.parent / "locks"
        self.flag = self.ledger / ("%s.running" % job)
        self.progress = self.ledger / ("%s_progress.json" % job)
        self.logf = self.ledger / ("%s.log" % job)
        self.processed_path = self.ledger / "processed_clusters.jsonl"
        self.pause_signal = self.ledger / "qnight_pause.json"
        self.final_items = []
        self.ledger.mkdir(parents=True, exist_ok=True)
        self.queue.mkdir(parents=True, exist_ok=True)
        self.lease = LeaseManager(str(self.ledger)) if LeaseManager else None
        # Fix-J 2026-08-20: lease dang giu, de heartbeat() gia han.
        self._lease_key = None
        self._lease_rid = None
        # Fix-Y 2026-08-21: True khi run_clusters da NHUONG luot (khong claim duoc
        # flag, hoac claim-then-verify thay doi thu). cleanup(release_after=True)
        # doc co nay de KHONG kill_llama() cua job dang thuc su chay.
        self._yielded = False
        # Fix-AAB 2026-08-23: budget thoi gian cua phase, runner truyen xuong
        # bang env (cung khuon BM25_MAX_SEC cua Fix-AAA). 0 / khong set = khong
        # gioi han, nen goi tay `python clm_qtask_metadata.py` khong doi hanh vi.
        # Xem cap_reached() de biet tai sao can cai nay.
        try:
            self._max_sec = int(float(os.environ.get("QNIGHT_PHASE_MAX_SEC") or 0))
        except (TypeError, ValueError, OverflowError):
            self._max_sec = 0
        if self._max_sec < 0:
            self._max_sec = 0
        # Fix-MQ 2026-09-23: moc SPAWN ma watchdog cua runner dem hard_deadline
        # (QNIGHT_PHASE_SPAWNED_AT, epoch giay). Xem run_clusters() cho ly do.
        # Chi tin khi co _max_sec (cung mot runner truyen ca hai) va moc nam
        # trong (0, now+5]; so sanh khoang nay da loai ca NaN va +/-inf. Sai bat
        # ky dieu kien nao = None = hanh vi Fix-AAB cu (dem tu vong lap).
        self._spawned_at = None
        self._spawned_mono = None
        if self._max_sec:
            try:
                _sp = float(os.environ.get("QNIGHT_PHASE_SPAWNED_AT") or 0)
            except (TypeError, ValueError, OverflowError):
                _sp = 0.0
            wall_received = time.time()
            if 0 < _sp <= wall_received + 5:
                self._spawned_at = _sp
                # Epoch is the cross-process handoff only. Translate once so
                # later clock corrections cannot extend/consume the phase cap.
                self._spawned_mono = time.monotonic() - max(0.0, wall_received - _sp)
        self._cap_started = None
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
            self._last_progress = dict(d)
        except Exception:
            pass

    def cap_reached(self):
        """Phase da het budget thoi gian chua? (Fix-AAB 2026-08-23)

        Truoc day mot phase KHONG co budget rieng. Runner
        (_run_with_watchdog, hard_cap_sec) chi biet mot cach dung no:
        _kill_process_tree() = SIGKILL. Hau qua do thuc te 2026-08-22:
        p1_metadata chay 22:57:58, bi cat dung 23:47:59 (3000s cua Fix-ZZ),
        `finally: job.cleanup()` va write_final() KHONG chay, nen tat ca
        cluster da xong deu mat; retry#1 bat dau lai tu 54 cluster; 3 luot x
        3000s = 9000s chi de bao "err: watchdog hardcap_3000s".

        Cap nay cho phase tu dung SACH truoc khi watchdog ra tay:
        run_clusters() kiem o BIEN cluster, va process_fn nen kiem sau moi
        DIEM (mot cluster metadata ~19 phut nen bien cluster mot minh la qua
        tho). Doc tu env QNIGHT_PHASE_MAX_SEC do runner truyen xuong; 0 hoac
        khong set = khong gioi han, nen goi tay khong doi hanh vi.
        """
        from _qnight_budget import cap_spent
        return cap_spent(self)

    def heartbeat(self, **extra):
        """Nhip tim GIUA cluster (Fix-A 2026-08-20).

        Truoc: set_progress() chi goi o BIEN cluster (run_clusters i += 1). Mot
        cluster metadata ~55 diem x ~10s + backoff 503 => vuot 1800s, watchdog
        _run_with_watchdog() doc updated_at cua progress json thay 'im lang' va
        stale_kill P1 dang chay TOT (do dem 2026-08-19: log den 05:19:06 nhung
        last_progress_ts=04:48:53). _run_phase_with_retry KHONG retry stale_kill
        nen ca phase chet oan. Nay job goi heartbeat() sau moi DIEM trong cluster:
        chi cap nhat updated_at + cac field phu, giu nguyen done/total/pct de UI
        khong nhay so. Best-effort, moi loi bi nuot."""
        try:
            base = dict(getattr(self, "_last_progress", None) or {})
            if not base:
                base = {"running": True, "job": self.job}
            base.update(extra)
            base["running"] = True
            base["job"] = self.job
            base["updated_at"] = time.time()
            tmp = self.progress.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(base, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self.progress)
            self._last_progress = base
        except Exception:
            pass
        # Fix-J 2026-08-20: gia han LEASE cung nhip. TTL 600s ngan hon mot cluster
        # metadata thuc te (meta-b1803 giu lease tu 11:27:58, sau 800s van chua
        # xong) nen lease het han GIUA luc dang chay: A3b sweep xoa file .lease, va
        # acquire() cua run khac thay 'qua han' nen cuop duoc cung cluster. Chi
        # cham leased_at, khong doi chu; mat quyen thi im lang bo qua.
        try:
            key = getattr(self, "_lease_key", None)
            if self.lease is not None and key and hasattr(self.lease, "renew"):
                self.lease.renew(key, getattr(self, "_lease_rid", None),
                                 ttl=LEASE_TTL_SEC)
        except Exception:
            pass

    def write_final(self):
        stem = "%s-final-%s-%s" % (self.job, time.strftime("%Y%m%d-%H%M%S"), uuid.uuid4().hex)
        path = self.queue / (stem + ".jsonl")
        temporary = self.queue / (stem + ".tmp")
        with temporary.open("x", encoding="utf-8") as stream:
            for item in self.final_items:
                stream.write(json.dumps(item, ensure_ascii=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        return path

    def write_failed_final(self, exc, completed_count, counts=None,
                           exception_excluded_clusters=0):
        stem = "%s-final-%s-%s" % (self.job, time.strftime("%Y%m%d-%H%M%S"), uuid.uuid4().hex)
        path = self.queue / (stem + ".jsonl")
        temporary = self.queue / (stem + ".tmp")
        marker = {"_qnight_final_marker": "failed", "job": self.job,
                  "error": "%s: %s" % (type(exc).__name__, exc),
                  "candidates": len(self.final_items),
                  "clusters_completed": completed_count}
        if counts is not None:
            # S19: marker v2 (DEC-A5) -- exception path only; direct
            # callers passing no counts keep the old marker shape.
            marker["marker_version"] = 2
            marker["committed_queue_items"] = counts.get("committed_queue_items", 0)
            marker["failed_cluster_committed"] = counts.get("failed_cluster_committed", 0)
            marker["metadata_parked_count"] = counts.get("metadata_parked_count", 0)
            marker["exception_excluded_clusters"] = exception_excluded_clusters
        with temporary.open("x", encoding="utf-8") as stream:
            for item in self.final_items:
                stream.write(json.dumps(item, ensure_ascii=False) + "\n")
            stream.write(json.dumps(marker, ensure_ascii=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        return path

    def run_clusters(self, cluster_ids, process_fn, track_processed=True):
        """Loop clusters: skip processed, QPause-aware, lease per cluster (job-prefixed key)."""
        # Fix-I 2026-08-20: flag mang PID de biet CHU SO HUU. Truoc day chi ghi
        # timestamp nen khong the phan biet 'job dang chay' voi 'orphan cua job da
        # chet', va bat ky ai cung unlink duoc flag cua nguoi khac.
        #
        # Fix-Y 2026-08-21: claim phai ATOMIC va phai VERIFY LAI sau khi claim.
        # Hai loi doc lap o cho nay:
        #  (1) `flag.write_text(...)` la ghi de vo dieu kien - hai tien trinh cung
        #      qua duoc guard #1 thi CA HAI deu claim thanh cong va cung chay, dung
        #      khuon metadata-x2 cua Fix-I. O_CREAT|O_EXCL bien claim thanh mot
        #      phep thu that: chi mot ben thang.
        #  (2) main() cua metadata/dedup/rerank/purge goi other_job_running() RAT
        #      SOM, roi con lam _model_ready (HTTP 1-3s) va build_clusters (quet DB,
        #      co the hang chuc giay) truoc khi tao QNightJob. Cua so dua o day con
        #      rong hon cua so bm25 trong Fix-X. Hoi-truoc-claim-sau khong dong
        #      duoc; phai claim roi HOI LAI, thay doi thu thi nhuong.
        # Nhuong -> raise QNightYielded. Moi main() da co `finally: job.cleanup()`
        # nen flag duoc don dung duong cu (cleanup chi cham flag CUA MINH), va
        # _yielded chan release_after giet model cua job dang chay (su co 11:43:24).
        _token = uuid.uuid4().hex
        _payload = json.dumps({"pid": os.getpid(), "job": self.job,
                               "create_time": process_create_time(os.getpid()),
                               "owner_token": _token, "started": time.time()})

        def _reentry():
            """True only when THIS job instance already owns the flag on disk.

            run_clusters() publishes no one-shot constraint, so re-entering it on the
            same job (an in-process retry pass) is a legitimate call. It used to die
            with claim_flag_failed "owner live, unknown, or replaced" -- the process
            blaming itself for a race that did not exist: the staleness probe below
            reads owner == os.getpid() with a matching create_time and correctly
            concludes "not stale", i.e. "someone live holds it". The someone was us.
            Measured 2026-09-23 on
            test_dedup_deadline_keeps_writer_progress_and_retryable_cluster.

            owner_token is the proof of self-ownership: only the instance that wrote
            the flag holds it in self._flag_token. A SECOND QNightJob inside this same
            PID mints a different uuid, so the real metadata-x2 contention this guard
            exists for still yields. cleanup() leaves _flag_token set, but a flag later
            written by another process carries another token -- so a stale attribute
            cannot launder a foreign claim either.
            """
            own = getattr(self, "_flag_token", None)
            if not own:
                return False
            try:
                data = json.loads(self.flag.read_bytes())
            except (OSError, ValueError, TypeError):
                return False
            return data.get("owner_token") == own and data.get("pid") == os.getpid()

        def _claim():
            try:
                fd = os.open(str(self.flag), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                return _reentry()
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(_payload)
            self._flag_token = _token
            return True

        if not _claim():
            # Never steal a partial write or another claim in this same PID.
            stale = False
            try:
                raw = self.flag.read_bytes()
                data = json.loads(raw)
                owner = data["pid"]
                if isinstance(owner, bool) or not isinstance(owner, int) or owner <= 0:
                    raise ValueError("invalid PID")
                birth = process_create_time(owner)
                expected = data.get("create_time")
                if birth is not None and expected is not None:
                    stale = abs(birth - float(expected)) > 0.001
                elif birth is not None and data.get("started") is not None:
                    stale = birth > float(data["started"]) + 0.001
                else:
                    stale = owner != os.getpid() and not _proc_alive(owner)
                if stale and self.flag.read_bytes() == raw:
                    self.flag.unlink()
            except (OSError, ValueError, TypeError, KeyError):
                stale = False
            if not stale or not _claim():
                self._yielded = True
                self.log("%s yield at claim: owner live, unknown, or replaced" % self.job)
                raise QNightYielded("claim_flag_failed")
        # Fix-Y2 2026-08-21: PHAI truyen ca lock_dir. Truoc day chi truyen `ledger=`
        # nen mot QNightJob dung ledger tam (test, hoac CLAUDE_MEM_HOME khac) van
        # quet ToolQ/locks/ THAT -> cach ly NUA VOI: 3 test regression do va bat ky
        # lan chay nao voi HOME rieng deu nhuong cho runlock cua HOME khac.
        # lock_dir phai di THEO ledger, cung mot goc HOME (xem self.lock_dir).
        _racer = other_job_running(self.job, ledger=self.flag.parent,
                                   lock_dir=self.lock_dir)
        if _racer:
            self._yielded = True
            self.log("%s yield after claim: %s" % (self.job, _racer))
            raise QNightYielded(_racer)
        started = time.time()
        started_mono = time.monotonic()
        # Fix-AAB 2026-08-23: moc thoi gian cua cap. Dat o day (khong phai
        # __init__) vi build_clusters() cua caller co the mat hang chuc giay
        # truoc khi QNightJob duoc tao/chay; cap dem tu luc THAT SU vao vong lap.
        # Fix-MQ 2026-09-23: nhung watchdog cua runner KHONG dem tu vong lap --
        # hard_deadline dem tu luc SPAWN. Hai dong ho lech nhau dung bang thoi
        # gian truoc vong lap, va _CAP_GRACE_SEC (300s) chi do duoc "hang chuc
        # giay": build_clusters cua p1 mat 54-74 phut -> cap cua phase khong
        # bao gio toi, watchdog SIGKILL moi pass tu 2026-09-06 -> rc=1. Khi runner
        # truyen moc spawn (_spawned_at), cap dem tu CHINH moc do, nen phase tu
        # dung SACH truoc watchdog bat ke phan truoc vong lap cham bao lau. Chay
        # tay (khong co env) giu nguyen hanh vi Fix-AAB.
        _spawned = getattr(self, "_spawned_mono", None)
        self._cap_started = min(started_mono, _spawned) if _spawned is not None else started_mono
        done = processed_set(self.job, self.processed_path) if track_processed else set()
        from clm_lib.writer_admission import connect_writer
        conn = connect_writer(self.db, timeout=60, writer="qnight." + self.job)
        conn.row_factory = sqlite3.Row
        # Match store.connect() pragmas so QNight writers share the API policy.
        conn.execute("PRAGMA busy_timeout=60000")
        # Fix-S 2026-08-21: default la FULL -> fsync moi commit xuong HDD D:, giu
        # write-lock lau hon busy_timeout. Xem clm_lib/store.py._SYNC_MODE.
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        total = len(cluster_ids)
        already_done = sum(1 for cid in cluster_ids if str(cid) in done)
        i = paused = lease_busy = cap_hit = 0
        failed_clusters = []  # Fix-B3 2026-08-20: cluster loi model, ghi nhan roi di tiep
        deferred = {}
        # S12: job-scope parked-point carriers, zeroed at entry (DEC-B33
        # re-sited per DEC-C26). Concatenated/summed in cluster order below.
        metadata_parked_points = []
        metadata_parked_count = 0
        # S16: job-scope cap-suppressed error count, zeroed at entry.
        # Summed over cap-stopped clusters in cluster order below.
        cap_suppressed_errors = 0
        # S17: job-scope failed-cluster error accumulators, zeroed at entry.
        # FAILED-CLUSTERS-ONLY: filled in the _cf arm below, over FULL lists.
        error_histogram: dict[str, int] = {}
        failed_error_total = 0
        # S19: job-scope committed-count carriers, zeroed at entry
        # (DEC-B34/B60(c)). Accumulated at the DEC-D12 site below;
        # the failed subset follows the elif-chain precedence (a
        # deferred/paused/cap cluster is not a failed cluster).
        committed_queue_items = 0
        failed_cluster_committed = 0
        # S19: job-scope subjects_dropped carrier (DEC-D6). The result
        # key rides only when some cluster reports it.
        subjects_dropped_total = 0
        subjects_dropped_reported = False
        completed_count = already_done
        initial_pct = round(100.0 * completed_count / total, 1) if total else 100.0
        self.set_progress({"running": True, "job": self.job, "done": completed_count,
                           "total": total, "pct": initial_pct,
                           "skipped_processed": already_done,
                           "started_at": started, "updated_at": started})
        self.log("%s start: %d clusters (%d already processed)" %
                 (self.job, total, already_done))
        current_cid = None
        last_accumulated_cid = None
        try:
            for cid in cluster_ids:
                if str(cid) in done:
                    continue
                current_cid = cid
                gate = self.ledger / "interactive_gate.json"
                while interactive_gate_active(gate):
                    if qpause_requested(self.pause_signal) or self.cap_reached():
                        break
                    self.heartbeat(current_cluster=str(cid), waiting_for_interactive=True)
                    wait_interactive_hold(max_wait=1.0, gate_path=gate)
                if qpause_requested(self.pause_signal):
                    paused = 1
                    self.log("QPause -> stop after %d" % i)
                    break
                # Fix-AAB 2026-08-23: TIME CAP noi bo, kiem o dau moi cluster.
                # Truoc day phase KHONG co budget rieng: no chay den khi
                # _run_with_watchdog cua runner SIGKILL o hard_cap_sec, nen
                # write_final() va job.cleanup() KHONG BAO GIO chay -> ket qua
                # partial cua ca slice bi mat va runner chi nhan
                # "err: watchdog hardcap_Ns". Do that 2026-08-22: p1_metadata
                # 22:57:58 -> bi cat 23:47:59 dung 3000s cua Fix-ZZ, retry#1
                # bat dau lai tu 54 cluster; 3 lan x 3000s = 9000s chi de cuoi
                # cung bao fail. Cap nay cho phase tu dung SACH: break ->
                # write_final -> cleanup, giu duoc so cluster da xong.
                # cap_hit tach RIENG khoi paused: xem ghi chu o result{} duoi.
                if self.cap_reached():
                    cap_hit = 1
                    self.log("%s time cap %ds -> stop sach sau %d cluster"
                             % (self.job, self._max_sec, i))
                    break
                lease_key = "%s__%s" % (self.job, cid)
                rid = "%s-%d" % (self.job, int(time.time() * 1000))
                if self.lease and not self.lease.acquire(lease_key, rid, ttl=LEASE_TTL_SEC):
                    lease_busy += 1
                    self.log("lease busy %s" % cid)
                    continue
                self._lease_key = lease_key
                self._lease_rid = rid
                cluster_paused = False
                lease_outcome = "done"
                try:
                    cands, stats = process_fn(conn, cid)
                    stats = stats or {}
                    # S12: parked carriers ride every cluster's stats
                    # (success-shaped); .get keeps other jobs working.
                    metadata_parked_points.extend(stats.get("metadata_parked_points") or [])
                    metadata_parked_count += stats.get("metadata_parked_count") or 0
                    # S19: committed/failed-subset/subjects accumulation
                    # (DEC-D12) -- unconditional, before commit/rollback
                    # and the elif chain: every returned cluster's
                    # durable effects count, including cap/deferred/
                    # paused clusters. The failed subset replicates
                    # the elif precedence below: only a cluster the
                    # _cf arm would claim counts as failed.
                    _queued = stats.get("queued") or 0
                    committed_queue_items += _queued
                    if (not stats.get("deferred") and not stats.get("paused")
                            and not stats.get("stopped_by_cap")
                            and stats.get("cluster_failed")):
                        failed_cluster_committed += _queued
                    if "subjects_dropped" in stats:
                        subjects_dropped_reported = True
                        subjects_dropped_total += stats.get("subjects_dropped") or 0
                    last_accumulated_cid = cid
                    if stats.get("cluster_failed") or stats.get("deferred"):
                        conn.rollback()
                    else:
                        conn.commit()
                        if cands:
                            self.final_items.extend(cands)
                    # Fix-B 2026-08-20: process_fn khong con raise khi ca cluster loi
                    # model; no tra ve stats['cluster_failed']. Ghi nhan roi DI TIEP
                    # (truoc: raise -> thoat ca job vi 1 cluster). Cluster loi KHONG
                    # duoc mark_processed nen lan sau se thu lai.
                    _cf = stats.get("cluster_failed")
                    if stats.get("deferred"):
                        deferred = {"deferred": True,
                                    "error_name": stats.get("error_name") or "WRITER_BUSY",
                                    "reason": stats.get("reason") or "writer admission busy"}
                        cluster_paused = True
                        lease_outcome = "deferred"
                        self.log("deferred cluster %s: %s" % (cid, deferred["reason"]))
                    elif stats.get("paused"):
                        paused = 1
                        cluster_paused = True
                        self.log("QPause -> incomplete cluster %s" % cid)
                    # Fix-AAB 2026-08-23: process_fn cung phai duoc dung giua
                    # cluster. Check o dau cluster (dong 682) mot minh la KHONG
                    # DU: mot cluster metadata = 100 diem x ~11.4s ~ 19 phut, nen
                    # phase co the vuot cap den 19 phut roi moi thay -> watchdog
                    # SIGKILL truoc. process_fn goi job.cap_reached() sau moi
                    # diem va tra ve stats['stopped_by_cap'] (dung khuon
                    # stats['paused'] cua QPause). Cluster do KHONG mark_processed
                    # nen lan sau lam lai tu dau - dung y do idempotent cua Fix-B.
                    elif stats.get("stopped_by_cap"):
                        cap_hit = 1
                        cluster_paused = True
                        # S16: the cap branch reads the count ONLY here --
                        # precedence (deferred > paused > cap) is the elif
                        # order; .get keeps legacy producers contributing 0.
                        cap_suppressed_errors += stats.get("suppressed_errors") or 0
                        self.log("time cap -> incomplete cluster %s" % cid)
                    elif _cf:
                        lease_outcome = "failed"
                        # S17: FAILED-CLUSTERS-ONLY accumulation over the
                        # FULL per-cluster lists; the [:20]/10 caps bound
                        # only the displayed entries, never these totals.
                        _entries = stats.get("error_entries") or []
                        for _ent in _entries:
                            _kind = _ent["error_class"]
                            error_histogram[_kind] = error_histogram.get(_kind, 0) + 1
                        failed_error_total += len(_entries)
                        _kinds = stats.get("error_kinds")
                        if _kinds is None:
                            _kinds = sorted({_ent["error_class"] for _ent in _entries})
                        failed_clusters.append({"cluster": str(cid), "error": str(_cf)[:300],
                                                "errors": _entries[:10],
                                                "error_kinds": list(_kinds),
                                                "errors_truncated": max(0, len(_entries) - 10)})
                    else:
                        if track_processed:
                            mark_processed(self.job, cid, stats, self.processed_path)
                        # Count accepted work before lease cleanup can raise.
                        # A failure never enters this branch; no subtraction of
                        # partially recorded attempts is needed on error paths.
                        completed_count += 1
                except BaseException:
                    lease_outcome = "failed"
                    raise
                finally:
                    try:
                        if self.lease:
                            self.lease.release(lease_key, lease_outcome, run_id=rid)
                    finally:
                        self._lease_key = None
                        self._lease_rid = None
                if cluster_paused:
                    break
                i += 1
                # Attempt count and durable completion are independent.
                self.set_progress({"running": True, "job": self.job,
                                   "done": completed_count, "total": total,
                                   "pct": round(100.0 * completed_count / total, 1) if total else 100.0,
                                   "skipped_processed": already_done,
                                   "last_cluster": str(cid), "started_at": started,
                                   "updated_at": time.time()})
        except BaseException as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            error_text = err_type_and_tail(exc, 500)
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
            try:
                # S19: the marker carries the accumulated counts; the
                # exclusion count is computed from current_cid vs
                # last_accumulated_cid, not from the accumulators
                # (DEC-C25/DEC-F5/DEC-G3). Computed inside this try so
                # a failure here still cannot mask the original.
                _excluded = (1 if current_cid is not None
                             and current_cid != last_accumulated_cid else 0)
                self.write_failed_final(
                    exc, completed_count,
                    counts={"committed_queue_items": committed_queue_items,
                            "failed_cluster_committed": failed_cluster_committed,
                            "metadata_parked_count": metadata_parked_count},
                    exception_excluded_clusters=_excluded)
            except Exception as ff_exc:
                self.log("%s write_failed_final failed: %s" % (self.job, ff_exc))
            raise
        finally:
            conn.close()
        final_path = self.write_final()
        # Fix-B3 2026-08-20: cluster loi model khong con raise giua vong lap; no
        # duoc gom vao failed_clusters. Phase phai BAO ok=False + error_name de
        # runner/UI thay, nhung van chay het cac cluster con lai truoc khi bao.
        incomplete = bool(paused or cap_hit or lease_busy or failed_clusters or deferred)
        final_pct = round(100.0 * completed_count / total, 1) if total else 100.0
        finished = not incomplete and completed_count >= total
        # WATCHDOG-FIX 2026-11-21 (§4.3): carry ok/clusters/incomplete on the
        # DONE progress record too. The runner's collect-after-hardcap reads
        # this file when the child is SIGKILLed after DONE but before RESULT;
        # without these keys the collected payload could not mirror the
        # run_clusters result verdict (ok) or the cluster count.
        self.set_progress({"running": False, "job": self.job,
                           "done": completed_count, "total": total,
                           "pct": final_pct, "skipped_processed": already_done,
                           "paused": bool(paused), "lease_busy": lease_busy,
                           "stopped_by_cap": bool(cap_hit), "deferred": bool(deferred),
                           "failed_clusters": len(failed_clusters),
                           "final": str(final_path), "candidates": len(self.final_items),
                           "clusters": i, "ok": lease_busy == 0 and not failed_clusters and not deferred,
                           "incomplete": incomplete,
                           "started_at": started, "updated_at": time.time(),
                           "finished": finished})
        # Fix-MQ charges the cap from SPAWN, so the loop time alone read "cap=1
        # (4.2s)" and hid the pre-loop minutes the stop was for: log both clocks.
        _now = time.monotonic()
        self.log("%s DONE: clusters=%d candidates=%d paused=%d cap=%d lease_busy=%d failed=%d final=%s (%.1fs, cap_clock=%.1fs)"
                 % (self.job, i, len(self.final_items), paused, cap_hit, lease_busy,
                    len(failed_clusters), final_path.name, _now - started_mono,
                    _now - self._cap_started))
        result = {"ok": lease_busy == 0 and not failed_clusters and not deferred, "job": self.job,
                  "clusters": i,
                  "completed": completed_count, "skipped_processed": already_done,
                  "candidates": len(self.final_items), "paused": bool(paused),
                  "lease_busy": lease_busy, "incomplete": incomplete,
                  "finished": finished, "final": str(final_path),
                  "metadata_parked_points": metadata_parked_points,
                  "metadata_parked_count": metadata_parked_count}
        if deferred:
            result.update(deferred)
        # Fix-AAB 2026-08-23: cap noi bo KHONG duoc bao "paused". Runner
        # (clm_qnight_runner.py:1711) thay paused=True la `return` -> dung CA
        # pass, maintenance va p5_embed mat trang, dung cai Fix-ZZ muon tranh.
        # Het gio la "con viec, di tiep phase sau", nen: ok van True (khong co
        # cluster loi), incomplete=True de _state ghi status=partial, va
        # stopped_by_cap de log/UI phan biet voi QPause that.
        if cap_hit:
            result["stopped_by_cap"] = True
            # S16: CAP-HIT-ONLY emission; 0 when the cap fired at the loop
            # head before any cluster ran (sum over zero cap-stopped clusters).
            result["cap_suppressed_errors"] = cap_suppressed_errors
            result["cap_sec"] = self._max_sec
            result["clusters_left"] = max(0, total - completed_count)
        if failed_clusters:
            result["failed_clusters"] = failed_clusters[:20]
            # S17: histogram/total over the FULL failed-cluster lists;
            # present whenever failed_clusters is present.
            result["error_histogram"] = dict(error_histogram)
            result["failed_error_total"] = failed_error_total
            # Sprint 3 (defer precedence, plan section 2c): a deferred
            # result keeps error_name="MODEL_UNAVAILABLE"; only the
            # verdict name is guarded -- the list stays for accounting.
            if not deferred:
                result["error_name"] = "CLUSTER_FAILURES"
            result["error"] = ("%d/%d cluster loi: %s"
                               % (len(failed_clusters), total,
                                  failed_clusters[0].get("error", "")[:200]))
        if lease_busy:
            result["error_name"] = result.get("error_name") or "LEASE_BUSY"
        # S19: committed-count carriage (DEC-B34) -- both keys ride
        # only when this job landed queue items; non-metadata results
        # (no `queued` stats) omit both. Consumers use .get.
        if committed_queue_items > 0:
            result["committed_queue_items"] = committed_queue_items
            result["failed_cluster_committed"] = failed_cluster_committed
        # S19: subjects_dropped carriage (DEC-D6) -- present whenever
        # any cluster reported the key, else absent.
        if subjects_dropped_reported:
            result["subjects_dropped"] = subjects_dropped_total
        # S19: failure-only passthrough (DEC-B60(b)) -- pinned
        # immediately before the return, after ALL error_name
        # assignments; the error_name vocabulary, no new values.
        if not result["ok"]:
            result["error_cause"] = result.get("error_name")
        return result

    def cleanup(self, release_after=False):
        # PID equality (or a dead foreign PID) does not grant ownership.
        token = getattr(self, "_flag_token", None)
        if not token:
            return
        try:
            raw = self.flag.read_bytes()
            data = json.loads(raw)
            if data.get("pid") != os.getpid() or data.get("owner_token") != token:
                self.log("cleanup skip: running flag belongs to another claim")
                return
            if self.flag.read_bytes() != raw:
                return
        except (OSError, ValueError, AttributeError):
            return
        # Keep admission closed while releasing the model; a yielded job never
        # releases the model being used by the winner.
        if release_after and not getattr(self, "_yielded", False):
            try:
                _bin = str(Path(__file__).resolve().parents[2] / "bin")
                if _bin not in sys.path:
                    sys.path.insert(0, _bin)
                import mode_manager as _mm
                _mm.kill_llama()
                self.log("released model (by-port kill_llama)")
            except Exception as e:
                try:
                    from clm_lib.error_format import err_type_and_tail
                    self.log("release model err: %s" % err_type_and_tail(e, 80))
                except ImportError:
                    self.log("release model err: %s" % str(e)[:80])
        try:
            if self.flag.read_bytes() == raw:
                self.flag.unlink()
                self._flag_token = None
        except OSError:
            pass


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
