#!/usr/bin/env python3
"""T14 Q-night runner: orchestrate P1->P2->P3->P4->QSleep tuan tu, pause-aware, state file.
P1-P4 = subprocess generator scripts; QSleep = local controller run over unprocessed raw_turn groups.
Usage: python clm_qnight_runner.py [--skip-qsleep] [--p2-llm] [--release-after]
       [--qsleep-max N] [--qsleep-max-audit-fails N] [--qsleep-hermes-timeout-sec N]
"""
import argparse, hashlib, json, os, subprocess, sys, threading, time, urllib.request
try:
    from http.client import HTTPConnection as _HTTPConnection
    _KEEPALIVE_AVAILABLE = True
except Exception:
    _KEEPALIVE_AVAILABLE = False


_KA_HOST = ("127.0.0.1", 8082)
_KA_CONN = None  # type: ignore[var-annotated]


def _ka_reset() -> None:
    global _KA_CONN
    try:
        if _KA_CONN is not None:
            try:
                _KA_CONN.close()
            except Exception:
                pass
    finally:
        _KA_CONN = None


def _ka_post(url: str, body: bytes, timeout: float) -> bytes:
    """POST a JSON body to 127.0.0.1:8082 reusing one HTTPConnection across the cycle.

    Falls back to fresh urllib.urlopen if keep-alive is unavailable or the
    server closes the socket. Returns response body bytes.
    """
    global _KA_CONN
    if not _KEEPALIVE_AVAILABLE or not url.startswith("http://127.0.0.1:8082"):
        req = urllib.request.Request(url, data=body,
                                     headers={"Content-Type": "application/json"},
                                     method="POST")
        return urllib.request.urlopen(req, timeout=timeout).read()
    host, _, port = url[len("http://"):].partition("/")
    h, p = host.split(":")
    path = "/" + port
    headers = {"Content-Type": "application/json",
               "Content-Length": str(len(body)),
               "Connection": "keep-alive"}
    if _KA_CONN is None or _KA_CONN.sock is None:
        _KA_CONN = _HTTPConnection(h, int(p), timeout=timeout)  # type: ignore[possibly-unbound]
    try:
        _KA_CONN.request("POST", path, body=body, headers=headers)
        resp = _KA_CONN.getresponse()
        try:
            data = resp.read()
        finally:
            resp.close()
    except Exception:
        _ka_reset()
        req = urllib.request.Request(url, data=body,
                                     headers={"Content-Type": "application/json"},
                                     method="POST")
        return urllib.request.urlopen(req, timeout=timeout).read()
    if resp.getheader("Connection", "").lower() == "close":
        _ka_reset()
    return data
from datetime import datetime, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from clm_qnight_common import LEDGER, HOME, qpause_requested
sys.path.insert(0, str(HOME / "bin"))
from clm_lib.runlock import acquire_singleton_lock
from state_io import atomic_write_json, new_run_id, read_json, state_envelope

BIN = Path(__file__).resolve().parent
STATE = LEDGER / "qnight_state.json"
PY = sys.executable


def _semantic_python():
    """Resolve a project-local interpreter that can execute P5 vector operations.

    Under heavy load (qsleep + generation running concurrently) a cold numpy
    import-probe can exceed a tight timeout and fail the whole embed phase even
    though numpy imports fine (~3s cold, <0.2s warm). So the probe gets a
    generous timeout and one retry before failing loud. Not cached: each call
    re-resolves so an env/HOME change (and the test contract) is honored.
    """
    configured = os.environ.get("QNIGHT_SEMANTIC_PYTHON", "").strip()
    default = HOME / ".venv_bge_m3" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    candidate = Path(configured) if configured else default
    if not candidate.is_file():
        raise RuntimeError(f"Semantic Python not found: {candidate}")
    last_err = None
    for _attempt in range(2):
        try:
            probe = subprocess.run(
                [str(candidate), "-c", "import numpy"],
                stdin=subprocess.DEVNULL, capture_output=True, text=True,
                timeout=90, creationflags=_hidden_process_flags(),
            )
        except subprocess.TimeoutExpired as exc:
            last_err = exc
            continue
        if probe.returncode != 0:
            raise RuntimeError(f"Semantic Python cannot import numpy: {candidate}")
        return str(candidate)
    raise RuntimeError(f"Semantic Python numpy probe timed out: {candidate} ({last_err})")


def _hidden_process_flags():
    """Hide Windows children without DETACHED_PROCESS, which breaks PIPE handles."""
    return getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0

_CAPTURE_STDOUT_LIMIT = 16000
_CAPTURE_STDERR_LIMIT = 4000


class _BoundedTail:
    """Thread-safe byte tail that never grows beyond its configured limit."""

    def __init__(self, limit: int):
        self.limit = max(1, int(limit))
        self.buffer = bytearray()
        self.lock = threading.Lock()

    def append(self, chunk: bytes) -> None:
        with self.lock:
            self.buffer.extend(chunk)
            if len(self.buffer) > self.limit:
                del self.buffer[:-self.limit]

    def text(self) -> str:
        with self.lock:
            return bytes(self.buffer).decode("utf-8", "replace")


def _drain_pipe(pipe, tail: _BoundedTail) -> None:
    try:
        while True:
            chunk = pipe.read(8192)
            if not chunk:
                break
            tail.append(chunk)
    finally:
        try:
            pipe.close()
        except Exception:
            pass


def _spawn_bounded(cmd, env=None, cwd=None):
    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        creationflags=_hidden_process_flags(),
    )
    stdout_tail = _BoundedTail(_CAPTURE_STDOUT_LIMIT)
    stderr_tail = _BoundedTail(_CAPTURE_STDERR_LIMIT)
    threads = [
        threading.Thread(target=_drain_pipe, args=(proc.stdout, stdout_tail), daemon=True),
        threading.Thread(target=_drain_pipe, args=(proc.stderr, stderr_tail), daemon=True),
    ]
    for thread in threads:
        thread.start()
    return proc, stdout_tail, stderr_tail, threads


def _finish_bounded(proc, stdout_tail, stderr_tail, threads):
    try:
        proc.wait(timeout=15)
    except Exception:
        pass
    for thread in threads:
        thread.join(timeout=5)
    return stdout_tail.text(), stderr_tail.text()


def _kill_process_tree(proc) -> str:
    kill_error = ""
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
                creationflags=_hidden_process_flags(),
            )
        except Exception as exc:
            kill_error = type(exc).__name__
    try:
        if proc.poll() is None:
            proc.kill()
    except Exception as exc:
        kill_error = kill_error or type(exc).__name__
    return kill_error


def _run_capture_tree(cmd, timeout, env=None, cwd=None):
    """Run a child with continuously drained, strictly bounded output tails."""
    try:
        proc, out_tail, err_tail, threads = _spawn_bounded(cmd, env=env, cwd=cwd)
    except OSError as exc:
        return "oserror", "", str(exc), "kick_oserror:%s" % str(exc)[:160]
    try:
        proc.wait(timeout=timeout)
        out, err = _finish_bounded(proc, out_tail, err_tail, threads)
        return proc.returncode, out, err, None
    except subprocess.TimeoutExpired:
        kill_error = _kill_process_tree(proc)
        out, err = _finish_bounded(proc, out_tail, err_tail, threads)
        reason = "kick_timeout"
        if kill_error:
            reason += "_kill_failed:" + kill_error
        return "timeout", out, err, reason


def _phase_failed(result):
    payload = _normalize_phase_result(result)
    return payload.get("ok") is not True or payload.get("error") is not None


def _normalize_phase_result(result):
    """Normalize every phase result before pause, failure, apply, or completion gates."""
    if isinstance(result, dict):
        return dict(result)
    text = str(result or "").strip()
    lowered = text.lower()
    if not text:
        return {"ok": False, "error": "empty_phase_result"}
    if lowered.startswith("err:"):
        return {"ok": False, "error": text[:1000]}
    if lowered.startswith("ok:") or lowered.startswith("skip:"):
        return {"ok": True, "note": text[:1000]}
    payload = _parse_json(text)
    if not isinstance(payload, dict) or "ok" not in payload:
        return {"ok": False, "error": "invalid_phase_result", "raw": text[-1000:]}
    return payload


def _run_with_watchdog(run_cmd, job_key, ledger_dir, stale_sec=1800, poll_sec=30, hard_cap_sec=14400):
    """Watch progress while output is drained into bounded tails."""
    prog_file = os.path.join(ledger_dir, "%s_progress.json" % job_key)
    try:
        proc, out_tail, err_tail, threads = _spawn_bounded(run_cmd)
    except OSError as exc:
        return "err: popen_fail %s" % str(exc)[:160]
    last_ts = 0
    deadline = time.time() + stale_sec
    hard_deadline = time.time() + hard_cap_sec
    while True:
        rc = proc.poll()
        if rc is not None:
            out, err = _finish_bounded(proc, out_tail, err_tail, threads)
            output = out.strip()
            err_tail_text = (err or out).strip()[-_CAPTURE_STDERR_LIMIT:]
            if rc != 0:
                return "err: exit=%s %s" % (rc, err_tail_text)
            return output or "ok: exit=0"
        try:
            with open(prog_file, encoding="utf-8") as f:
                data = json.load(f)
            ts = data.get("updated_at", 0)
            if isinstance(ts, (int, float)) and ts > last_ts:
                last_ts = ts
                deadline = time.time() + stale_sec
        except Exception:
            pass
        now = time.time()
        if now > deadline or now > hard_deadline:
            _kill_process_tree(proc)
            _finish_bounded(proc, out_tail, err_tail, threads)
            reason = "stale_kill_%ss" % stale_sec if now > deadline else "hardcap_%ss" % hard_cap_sec
            return "err: watchdog %s (last_progress_ts=%s)" % (reason, last_ts)
        time.sleep(poll_sec)


MAX_HARDCAP_RETRY = 2

def _run_phase_with_retry(run_cmd, job_key, name, state_cb):
    """Retry chi khi hardcap (progress van dieu ra, het thoi gian) — KHONG retry stale_kill.
    Idempotent: clm_qtask_metadata.py:72-73 filter review_queue status=applied -> retry skip clusters da xu ly.
    Tra ve (result_cuoi, so_retry, danh_sach_attempts) de audit."""
    attempts = [_run_with_watchdog(run_cmd, job_key, str(LEDGER))]
    retries = 0
    while "watchdog hardcap" in attempts[-1] and retries < MAX_HARDCAP_RETRY:
        retries += 1
        state_cb({"retry": "%s#%d" % (name, retries), "current": name})
        attempts.append(_run_with_watchdog(run_cmd, job_key, str(LEDGER)))
    return attempts[-1], retries, attempts

def _cleanup_kick_timeout(qroot, raw_ids, reason):
    """Best-effort cleanup when outer kick_qsleep timeout kills before finally."""
    ledger = qroot / "ledger"
    try:
        (ledger / "qsleep.lock").unlink(missing_ok=True)
    except Exception:
        pass
    prefix = "raw-" + "-".join(str(x) for x in raw_ids)
    leases = ledger / "cluster_leases"
    try:
        for f in leases.glob(prefix + "*.lease"):
            f.unlink(missing_ok=True)
    except Exception:
        pass
    try:
        progress = {
            "running": False,
            "job": "qsleep",
            "step": reason,
            "cluster": prefix,
            "loop": None,
            "updated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        tmp = (ledger / "qsleep_progress.json.tmp")
        tmp.write_text(json.dumps(progress, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, ledger / "qsleep_progress.json")
    except Exception:
        pass


def _load_deferred_raw(path):
    deferred = set()
    now = time.time()
    if not path.exists():
        return deferred
    try:
        f = open(path, encoding="utf-8")
    except Exception:
        return deferred
    with f:
        for line in f:
            # WS2 R2 (2026-08-06): parse each record independently so one bad
            # field (e.g. unparseable next_retry_at) cannot truncate the rest
            # of the ledger. A record we cannot classify is treated as
            # deferred (safe default: keep it out of the scheduler).
            try:
                d = json.loads(line)
            except Exception:
                continue
            try:
                # WS2: quarantined groups are permanently excluded regardless of timestamp.
                if d.get("quarantined"):
                    for rid in d.get("raw_ids") or []:
                        try:
                            deferred.add(int(rid))
                        except Exception:
                            pass
                    continue
                try:
                    retry_at = float(d.get("next_retry_at") or 0)
                except Exception:
                    # Malformed retry timestamp: treat as deferred (not yet due)
                    # rather than crashing the whole ledger scan.
                    retry_at = now + 1
                if retry_at <= now:
                    continue
                for rid in d.get("raw_ids") or []:
                    try:
                        deferred.add(int(rid))
                    except Exception:
                        pass
            except Exception:
                continue
    return deferred


# WS2 2026-08-06: bounded retry / quarantine classification.
# recoverable (timeout/connection/gateway 5xx) -> retry voi backoff, khong gioi han
# so lan (transient theo dinh nghia); cooldown 86400 giu nguyen.
_RECOVERABLE_REASONS = (
    "kick_timeout", "hermes_timeout", "timeout", "connection", "conn",
    "gateway", "502", "503", "504", "econn", "socket", "refused",
    "temporarily", "temporary", "unavailable", "overloaded", "rate_limit",
)
# model output invalid / json_corrupt -> retry gioi han MAX_INVALID_ATTEMPTS lan
# xuyen run roi quarantine (loi nay thuong lap lai voi cung raw -> vo han neu khong chan).
_INVALID_REASONS = (
    "json_corrupt", "invalid_json", "json_error", "parse", "malformed",
    "invalid_phase_result", "invalid output", "schema", "empty_phase_result",
)
MAX_INVALID_ATTEMPTS = 3


def _classify_reason(reason):
    r = str(reason or "").lower()
    if any(k in r for k in _INVALID_REASONS):
        return "invalid"
    if any(k in r for k in _RECOVERABLE_REASONS):
        return "recoverable"
    # Unknown: treat as recoverable (safe default — bounded by nothing but cooldown),
    # matching the pre-WS2 unbounded behaviour so we never strand a group silently.
    return "recoverable"


def _prior_attempts(path, raw_ids, reason):
    """Dem so lan nhom raw_ids nay da fail voi CUNG loai reason (xuyen run).
    Dung de cap nhat attempt_count/last_failed_at thay vi append ban ghi moi moi 24h.

    WS2 R2 (2026-08-06) — DEFECT 1 fix: so sanh theo NORMALIZED kind
    (invalid/recoverable), KHONG theo full dynamic reason message. Truoc day
    3 lan json_corrupt voi suffix khac nhau (json_corrupt: A/B/C) bi coi la 3
    reason khac nhau -> attempts [1,1,1], khong bao gio quarantine.

    WS2 R2 — DEFECT 2 fix: ton trong field attempt_count cua record cu. Lay
    max(attempt_count) cua cac record match thay vi chi dem so line, vi 1
    record co the da gom nhieu attempts tu cac run truoc."""
    want = frozenset(int(x) for x in raw_ids)
    kind = _classify_reason(reason)
    count = 0
    first_failed = None
    try:
        if not path.exists():
            return 0, first_failed
        for line in open(path, encoding="utf-8"):
            try:
                d = json.loads(line)
            except Exception:
                continue
            if d.get("quarantined"):
                continue
            try:
                ids = frozenset(int(x) for x in (d.get("raw_ids") or []))
            except Exception:
                continue
            if ids != want:
                continue
            # Compare by normalized kind, not by the full dynamic reason text.
            if _classify_reason(d.get("reason")) != kind:
                continue
            # DEFECT 2: respect the stored attempt_count; legacy records
            # missing the field default to 1 attempt.
            try:
                ac = int(d.get("attempt_count") or 1)
            except Exception:
                ac = 1
            if ac > count:
                count = ac
            try:
                fa = float(d.get("first_failed_at") or d.get("failed_at") or 0)
                if fa and (first_failed is None or fa < first_failed):
                    first_failed = fa
            except Exception:
                pass
    except Exception:
        pass
    return count, first_failed


def _defer_group(path, raw_ids, reason, cooldown_sec=86400):
    """WS2 2026-08-06: bounded retry / quarantine.
    - recoverable: append nhu cu, cooldown 86400, khong cap so lan.
    - invalid (json_corrupt v.v.): dem attempt xuyen run; sau MAX_INVALID_ATTEMPTS
      -> quarantine (next_retry_at = +inf tuong duong: dung next_retry_at rat xa +
      co quarantined=1 de resident/runner khong bao gio chon lai), khong append vo han.
    Entry cu thieu attempt_count mac dinh attempt=1."""
    try:
        kind = _classify_reason(reason)
        prior, first_failed = _prior_attempts(path, raw_ids, reason)
        attempt = prior + 1
        now = time.time()
        rec = {
            "raw_ids": list(raw_ids),
            "reason": str(reason or "unknown")[:160],
            "failed_at": now,
            "last_failed_at": now,
            "first_failed_at": first_failed or now,
            "attempt_count": attempt,
            "kind": kind,
            "next_retry_at": now + cooldown_sec,
        }
        if kind == "invalid" and attempt >= MAX_INVALID_ATTEMPTS:
            rec["quarantined"] = 1
            # Push next_retry_at far out so neither the resident's deferred filter
            # nor the runner's _load_deferred_raw ever treats it as retryable again;
            # the quarantined flag is the durable marker for compact/manual review.
            rec["next_retry_at"] = now + 10 * 365 * 86400
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        pass


_RUN_ID = None


def _state(d):
    global _RUN_ID
    previous = read_json(STATE) or {}
    _RUN_ID = d.get("run_id") or _RUN_ID or previous.get("run_id") or new_run_id("qnight")
    running = bool(d.get("running"))
    if d.get("failed") or d.get("error"):
        status = "failed"
    elif d.get("paused"):
        status = "paused"
    elif d.get("finished"):
        status = "completed"
    elif d.get("incomplete") or d.get("partial"):
        status = "partial"
    elif running:
        status = "running"
    else:
        status = "stopped"
    phase = str(d.get("current") or d.get("failed_at") or d.get("stopped_before") or "idle")
    merged = dict(previous)
    if running or d.get("finished"):
        # A resumed/completed run must not inherit terminal flags from an earlier stop.
        for key in ("failed", "failed_at", "error", "finished", "finished_at",
                    "paused", "stopped_before", "partial", "incomplete",
                    "top_level_exception"):
            merged.pop(key, None)
    if d.get("current") == "start" or d.get("finished"):
        # Failure diagnostics describe one pass. Keeping them across a resumed
        # partial pass makes the live UI blame an already-successful old phase.
        for key in ("last_failed", "failed_phases", "phase_error"):
            merged.pop(key, None)
    merged.update(d)
    try:
        merged["model_routing"] = {
            "qnight": _read_pipeline_config("qnight", persist_migration=True),
            "qsleep": _read_pipeline_config("qsleep", persist_migration=True),
        }
        merged.pop("model_routing_error", None)
    except Exception as exc:
        merged["model_routing_error"] = "%s: %s" % (
            type(exc).__name__, str(exc)[:240]
        )
    merged.update(state_envelope(
        _RUN_ID, phase, status,
        started_at=previous.get("started_at") or d.get("started") or time.time(),
        terminal_reason=(d.get("error") or d.get("failed_at") or d.get("stopped_before")
                         or (status if status != "running" else None)),
    ))
    atomic_write_json(STATE, merged)


def _parse_json(txt):
    try:
        a = txt.index("{"); b = txt.rindex("}") + 1
        return json.loads(txt[a:b])
    except Exception:
        return {'raw': (txt or '')[-120:]}


def _parse_apply_result(txt):
    payload = _parse_json(txt)
    if not isinstance(payload, dict) or 'ok' not in payload or 'failed' not in payload:
        raise RuntimeError('apply_all returned invalid JSON')
    try:
        failed = int(payload.get('failed') or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError('apply_all returned invalid failed count') from exc
    if payload.get('ok') is not True or failed:
        raise RuntimeError('apply_all failed: %s' % str(payload)[:300])
    return payload


def _maintenance(db):
    """(a)+(b) deterministic, KHONG can Qwen: strip junk tags + rebuild rag_chunks_fts (prune stale).
    Chay sau P1-P4 -> QSleep redistill tren data DA SACH."""
    import sqlite3 as _sq, re as _re
    JUNK = _re.compile(r"toolu_|task-id|task-notification|tool-use-id|output-file|^b[0-9a-z]{7,}$|^\\[a\\]$", _re.I)
    cleaned = 0
    cleaned_pids = []
    con = _sq.connect(db, timeout=30)
    con.execute("PRAGMA busy_timeout=30000")
    try:
        con.execute("BEGIN")
        rows = con.execute("SELECT id, tags FROM distilled_points WHERE COALESCE(deleted_at,'')='' "
                           "AND tags IS NOT NULL AND (tags LIKE '%toolu_%' OR tags LIKE '%task-id%' "
                           "OR tags LIKE '%task-notification%' OR tags LIKE '%tool-use-id%' "
                           "OR tags LIKE '%output-file%' OR tags LIKE '%[a]%')").fetchall()
        for pid, tg in rows:
            try:
                tags = json.loads(tg or "[]")
            except Exception:
                continue
            clean = [t for t in tags if not JUNK.search(str(t))]
            if clean != tags:
                cj = json.dumps(clean, ensure_ascii=False)
                con.execute("UPDATE distilled_points SET tags=? WHERE id=?", (cj, pid))
                con.execute("UPDATE rag_chunks SET tags_json=? WHERE point_id=? AND deleted_at IS NULL", (cj, pid))
                cleaned += 1
                cleaned_pids.append(pid)
        # FTS5 maintenance (2026-07-12 durable fix): INCREMENTAL prune instead of a
        # full DELETE-all + reinsert-38k every pass. Removes rows whose rag_chunk is
        # gone/soft-deleted (the stale that leaks nothing at query time but bloats the
        # index), re-indexes rows whose tags were just cleaned, and adds missing
        # active rows. CLM_FTS_FORCE_FULL=1 falls back to the old full rebuild.
        if os.environ.get("CLM_FTS_FORCE_FULL") == "1":
            con.execute("DELETE FROM rag_chunks_fts")
            con.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                        "SELECT id,COALESCE(chunk_text,''),COALESCE(subject,''),COALESCE(subtopic,''),"
                        "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') FROM rag_chunks WHERE deleted_at IS NULL")
        else:
            con.execute("DELETE FROM rag_chunks_fts WHERE rowid IN ("
                        "SELECT f.rowid FROM rag_chunks_fts f "
                        "LEFT JOIN rag_chunks r ON r.id=f.rowid "
                        "WHERE r.id IS NULL OR r.deleted_at IS NOT NULL)")
            if cleaned_pids:
                ph = ",".join("?" * len(cleaned_pids))
                reidx = [r[0] for r in con.execute(
                    "SELECT id FROM rag_chunks WHERE point_id IN (%s) AND deleted_at IS NULL" % ph,
                    cleaned_pids).fetchall()]
                for rcid in reidx:
                    con.execute("DELETE FROM rag_chunks_fts WHERE rowid=?", (rcid,))
                con.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                            "SELECT id,COALESCE(chunk_text,''),COALESCE(subject,''),COALESCE(subtopic,''),"
                            "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') FROM rag_chunks WHERE point_id IN (%s) AND deleted_at IS NULL" % ph,
                            cleaned_pids)
            con.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                        "SELECT id,COALESCE(chunk_text,''),COALESCE(subject,''),COALESCE(subtopic,''),"
                        "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') FROM rag_chunks r "
                        "WHERE r.deleted_at IS NULL AND r.id NOT IN (SELECT rowid FROM rag_chunks_fts)")
        con.commit()
        fts = con.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()
    return {"ok": True, "tags_cleaned": cleaned, "fts_rows": fts}


def _embed_pending(db):
    """Embed pending semantic vectors and return drain-aware, fail-loud telemetry."""
    bin_dir = HOME / "bin"
    embed_script = bin_dir / "clm_semantic_embed.py"
    if not embed_script.exists():
        return {"ok": False, "error": "clm_semantic_embed.py not found", "pending_total": 0}
    try:
        semantic_py = _semantic_python()
        out = subprocess.run(
            [semantic_py, str(embed_script), "--db", db, "--index", "--apply", "--limit", "5000"],
            capture_output=True, text=True, timeout=1800,
            creationflags=_hidden_process_flags(),
        )
        stats = _parse_json(out.stdout or "")
        required = ("errors", "pending_total", "remaining", "incomplete", "drained")
        if not isinstance(stats, dict) or any(key not in stats for key in required):
            return {"ok": False, "error": "embed_invalid_json_or_schema",
                    "returncode": out.returncode, "raw_stdout": (out.stdout or "")[-1000:],
                    "stderr": (out.stderr or "")[-500:]}
        try:
            errors = int(stats.get("errors") or 0)
        except (TypeError, ValueError):
            errors = 1
            stats["error"] = "embed_invalid_errors_count"
        stats["ok"] = out.returncode == 0 and errors == 0  # type: ignore[assignment]
        stats["returncode"] = out.returncode  # type: ignore[assignment]
        if not stats["ok"]:
            stats["error"] = stats.get("error") or (out.stderr or "embed_failed")[-500:]
        return stats
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "embed timeout 1800s", "pending_total": -1}
    except Exception as exc:
        return {"ok": False, "error": "embed err: %s" % str(exc)[:160], "pending_total": -1}


def _json_dict(path: Path) -> dict:
    try:
        data = read_json(path) or {}
    except Exception:
        data = {}
    return data if isinstance(data, dict) else {}


def _pipeline_config_path(target: str) -> Path:
    name = "qsleep_backend.json" if target == "qsleep" else "qnight_backend.json"
    return LEDGER / name


def _normalize_backend(value) -> str:
    backend = str(value or "").strip().lower()
    return backend if backend in ("local", "api", "cli") else ""


def _thinking_policy(target: str) -> dict:
    """Persist the intentional phase split for the shared local Qwen model."""
    if target == "qsleep":
        return {"mode": "audit_only", "distill": False, "audit": True}
    return {"mode": "off", "distill": False, "audit": False}


_LOCAL_MODEL_PROVENANCE = None


def _resolve_local_model_provenance() -> dict:
    """Resolve the exact live llama.cpp model and a stable metadata fingerprint."""
    global _LOCAL_MODEL_PROVENANCE
    if isinstance(_LOCAL_MODEL_PROVENANCE, dict):
        return dict(_LOCAL_MODEL_PROVENANCE)

    endpoint = "http://127.0.0.1:8188/v1"
    first: dict = {}
    error_class = ""
    try:
        with urllib.request.urlopen(endpoint + "/models", timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        entries = data.get("data") or data.get("models") or []
        if entries and isinstance(entries[0], dict):
            first = entries[0]
    except Exception as exc:
        error_class = type(exc).__name__

    _meta = first.get("meta")
    meta: dict = _meta if isinstance(_meta, dict) else {}
    served = str(
        first.get("model") or first.get("name") or first.get("id")
        or meta.get("model") or "unresolved-local"
    ).strip()
    owned_by = str(first.get("owned_by") or meta.get("owned_by") or "llamacpp").strip()
    fingerprint_data = {
        "served_model": served,
        "owned_by": owned_by,
        "n_params": meta.get("n_params", first.get("n_params")),
        "size_bytes": meta.get("size", meta.get("size_bytes", first.get("size"))),
        "n_ctx_train": meta.get("n_ctx_train", first.get("n_ctx_train")),
        "n_ctx": meta.get("n_ctx", first.get("n_ctx")),
    }
    if error_class:
        fingerprint_data["resolution_error"] = error_class
    canonical = json.dumps(fingerprint_data, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    fingerprint = dict(fingerprint_data)
    fingerprint["sha256"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    _LOCAL_MODEL_PROVENANCE = {
        "model": served,
        "provider_id": "local-llamacpp",
        "endpoint": endpoint,
        "model_fingerprint": fingerprint,
    }
    return dict(_LOCAL_MODEL_PROVENANCE)



def _resolve_local_model_identity() -> str:
    """Compatibility helper for callers that only need the served model name."""
    return str(_resolve_local_model_provenance()["model"])


def _read_pipeline_config(target: str, persist_migration: bool = False) -> dict:
    """Read and, when requested, canonically persist one pipeline route."""
    target = "qsleep" if target == "qsleep" else "qnight"
    target_path = _pipeline_config_path(target)
    data = _json_dict(target_path)
    backend = _normalize_backend(data.get("backend"))
    model = str(data.get("model") or data.get("model_id") or data.get("cc_model") or "").strip()
    migrated_from = []

    if not backend and target == "qsleep":
        old_qnight = _json_dict(LEDGER / "qnight_backend.json")
        backend = _normalize_backend(old_qnight.get("backend"))
        if not model:
            model = str(
                old_qnight.get("model") or old_qnight.get("model_id")
                or old_qnight.get("cc_model") or ""
            ).strip()
        if backend:
            migrated_from.append("qnight_backend.json")

    if not backend:
        backend = "local"

    if backend in ("api", "cli") and not model:
        for candidate in (LEDGER / "qgen_backend.json", LEDGER / "qnight_backend.json"):
            old = _json_dict(candidate)
            model = str(
                old.get("model") or old.get("model_id") or old.get("cc_model") or ""
            ).strip()
            if model:
                migrated_from.append(candidate.name)
                break

    cfg = {"backend": backend, "model": model, "thinking": _thinking_policy(target)}
    if backend == "local":
        local = _resolve_local_model_provenance()
        cfg.update(local)
        cfg["model"] = local["model"]
    else:
        if data.get("provider_id"):
            cfg["provider_id"] = data["provider_id"]
        if data.get("endpoint"):
            cfg["endpoint"] = data["endpoint"]
        if isinstance(data.get("model_fingerprint"), dict):
            cfg["model_fingerprint"] = data["model_fingerprint"]

    canonical_changed = any(data.get(key) != value for key, value in cfg.items())
    if persist_migration and (canonical_changed or migrated_from):
        payload = dict(data)
        payload.update(cfg)
        payload["updated_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        if migrated_from:
            payload["migrated_from"] = sorted(set(migrated_from))
        atomic_write_json(target_path, payload)
    return cfg


def _resolve_distill_env(base_env=None):
    """Resolve persisted QNight distill and QSleep audit routes."""
    env = dict(base_env or os.environ)
    audit_cfg = _read_pipeline_config("qsleep", persist_migration=True)
    night_cfg = _read_pipeline_config("qnight", persist_migration=True)
    backend, audit_model = audit_cfg["backend"], audit_cfg["model"]
    distill_model = str(night_cfg.get("model") or "").strip() or audit_model

    if backend in ("api", "cli"):
        env["QSLEEP_MODEL_URL"] = "http://127.0.0.1:8090/v1/chat/completions"
        env["QSLEEP_DISTILL_BACKEND"] = backend
        env["QSLEEP_DISTILL_MODEL"] = distill_model
        env["QSLEEP_AUDIT_MODEL"] = audit_model
        if backend == "api":
            env["QSLEEP_DISTILL_NO_FALLBACK"] = "1"
        else:
            env.pop("QSLEEP_DISTILL_NO_FALLBACK", None)
    else:
        env["QSLEEP_MODEL_URL"] = "http://127.0.0.1:8188/v1/chat/completions"
        env["QSLEEP_DISTILL_BACKEND"] = "api"
        env["QSLEEP_DISTILL_MODEL"] = distill_model
        env["QSLEEP_AUDIT_MODEL"] = audit_model
        env["QSLEEP_API_NO_THINK"] = "1"
        env.setdefault(
            "QSLEEP_API_MAX_TOKENS",
            os.environ.get("QSLEEP_LOCAL_MAX_TOKENS", "8192"),
        )
        env.pop("QSLEEP_DISTILL_NO_FALLBACK", None)

    env["QSLEEP_MODEL_PROVENANCE"] = json.dumps(
        {"qnight": night_cfg, "qsleep": audit_cfg},
        ensure_ascii=True,
        sort_keys=True,
    )
    return env, backend, distill_model


def _load_processed_raw_ids(path: Path) -> set[int]:
    processed: set[int] = set()
    if not path.exists():
        return processed
    try:
        for line in open(path, encoding="utf-8"):
            try:
                d = json.loads(line)
            except Exception:
                continue
            if "job_type" in d:
                continue
            for rid in d.get("raw_ids") or []:
                try:
                    processed.add(int(rid))
                except Exception:
                    pass
            for seg in str(d.get("cluster_id") or "").split("-"):
                if seg.isdigit():
                    processed.add(int(seg))
    except Exception:
        pass
    return processed


def _table_names(conn) -> set[str]:
    return {str(r[0]) for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','view')"
    )}


def _table_columns(conn, table: str) -> set[str]:
    try:
        return {str(r[1]) for r in conn.execute("PRAGMA table_info(%s)" % table)}
    except Exception:
        return set()


def _eligible_qsleep_rows(
    db_path: str,
    processed_raw: set[int] | None = None,
    deferred_raw: set[int] | None = None,
) -> list[dict]:
    """Return DB-truth redistill candidates.

    processed_raw is retained for caller compatibility but intentionally ignored:
    a processed-cluster receipt proves queue publication, not point commit.
    """
    import sqlite3 as _sq
    deferred_raw = deferred_raw or set()
    con = _sq.connect(db_path, timeout=30)
    con.row_factory = _sq.Row
    con.execute("PRAGMA busy_timeout=30000")
    try:
        names = _table_names(con)
        raw_cols = _table_columns(con, "raw_turns")
        dp_cols = _table_columns(con, "distilled_points") if "distilled_points" in names else set()
        zone_expr = "COALESCE(NULLIF(TRIM(rt.zone),''),'UNZONED')" if "zone" in raw_cols else "'UNZONED'"
        source_expr = "COALESCE(NULLIF(TRIM(rt.source_type),''),'')" if "source_type" in raw_cols else "''"
        created_expr = "COALESCE(NULLIF(TRIM(rt.created_at),''),'')" if "created_at" in raw_cols else "''"
        where = []
        if "deleted_at" in raw_cols:
            where.append("COALESCE(rt.deleted_at,'')=''")
        if "distilled_points" in names and "raw_turn_id" in dp_cols:
            dp_live = "COALESCE(dp.deleted_at,'')=''" if "deleted_at" in dp_cols else "1=1"
            where.append(
                "NOT EXISTS (SELECT 1 FROM distilled_points dp "
                "WHERE dp.raw_turn_id=rt.id AND %s)" % dp_live
            )
        sql = (
            "SELECT rt.id AS id, %s AS zone, %s AS source_type, %s AS created_at "
            "FROM raw_turns rt %s ORDER BY rt.id" % (
                zone_expr, source_expr, created_expr,
                ("WHERE " + " AND ".join(where)) if where else ""
            )
        )
        rows = []
        for row in con.execute(sql):
            try:
                rid = int(row["id"])
            except Exception:
                continue
            if rid in deferred_raw:
                continue
            rows.append({
                "id": rid,
                "zone": str(row["zone"] or "UNZONED").strip().upper() or "UNZONED",
                "source_type": str(row["source_type"] or ""),
                "created_at": str(row["created_at"] or ""),
            })
        return rows
    finally:
        con.close()


def _parse_zone_quota(value: str | None = None) -> tuple[int, dict[str, int]]:
    raw = (value if value is not None else os.environ.get("QSLEEP_ZONE_QUOTAS") or os.environ.get("QSLEEP_ZONE_QUOTA") or "1")
    default_quota = 1
    quotas: dict[str, int] = {}
    for part in str(raw or "").split(","):
        item = part.strip()
        if not item:
            continue
        if "=" in item:
            key, val = item.split("=", 1)
            key = key.strip().upper() or "*"
        else:
            key, val = "*", item
        try:
            parsed = max(1, min(50, int(val)))
        except Exception:
            continue
        if key == "*":
            default_quota = parsed
        else:
            quotas[key] = parsed
    return default_quota, quotas


def candidate_score(recency: float, zone_weight: float, source_authority: float, novelty: float = 1.0) -> float:
    """Pure value-aware score for a QSleep redistill candidate.

    Formula (monotonic, multiplicative, bounded):
        score = recency * zone_weight * source_authority * novelty

    Each input is expected in roughly (0, +inf). The four factors are
    intentionally multiplicative so a single zero/very-low signal (e.g. very
    old + low-novelty) keeps the score low even if another factor is large
    (e.g. high zone weight), and vice-versa.

    Inputs:
        recency:         non-negative scalar, typically an age-decay factor
                         (1.0 = just captured, ~0.0 = very old). Caller is
                         responsible for converting `created_at` into a
                         decay-style scalar (see `_recency_from_created_at`).
        zone_weight:     >=0, 1.0 = neutral zone. Higher = zone is more
                         important. Source: existing zone system (Z1 > Z2 >
                         Z3). Caller may pass 1.0 when zone is unknown.
        source_authority: >=0, 1.0 = neutral source. Higher = source more
                         trusted. Sourced from `source_type`/`zone` (e.g.
                         'session' from claude/codex writers is more
                         authoritative than ad-hoc 'manual').
        novelty:         >=0, optional. 1.0 = neutral (deprioritises
                         near-duplicates of existing points). When the BGE
                         embedding server is unavailable, callers should
                         pass 1.0 so the core ranking is testable without
                         an embedding backend.

    Returns:
        float >= 0. NaN / negative inputs are clamped to 0 so the score is
        always finite and non-negative.
    """
    def _clamp(x: float, lo: float = 0.0) -> float:
        try:
            v = float(x)
        except (TypeError, ValueError):
            return lo
        if v != v:  # NaN check
            return lo
        return v if v > lo else lo

    r = _clamp(recency)
    z = _clamp(zone_weight)
    a = _clamp(source_authority)
    n = _clamp(novelty)
    return r * z * a * n


# Zone weight lookup. Mirrors the Z1 > Z2 > Z3 trust order already used by
# the rerank cache (clm_qtask_rerank.ZONE_WEIGHTS). Unknown zones -> 1.0
# (neutral) so we never punish a zone we have no information about.
ZONE_WEIGHTS = {"Z1": 1.20, "Z2": 0.95, "Z3": 0.70}


def _zone_weight(zone: str | None) -> float:
    if not zone:
        return 1.0
    return ZONE_WEIGHTS.get(str(zone).strip().upper(), 1.0)


# Source authority lookup. session-captured rows (claude/codex) are more
# authoritative than ad-hoc manual rows; other source_type strings fall back
# to neutral 1.0. This is intentionally simple: source_authority is an
# *input* to the score, not the score itself.
SOURCE_AUTHORITY = {
    "session": 1.15,
    "manual": 0.90,
}


def _source_authority(source_type: str | None, zone: str | None) -> float:
    if source_type:
        key = str(source_type).strip().lower()
        if key in SOURCE_AUTHORITY:
            return SOURCE_AUTHORITY[key]
    # Fallback: trust follows the zone ladder when source_type is unknown.
    z = (zone or "").strip().upper()
    if z == "Z1":
        return 1.10
    if z == "Z2":
        return 1.00
    if z == "Z3":
        return 0.85
    return 1.0


# Recency: half-life ~7 days, monotone decreasing in age. Returns 1.0 for
# rows with no/invalid created_at so they still get scheduled (with neutral
# recency rather than zeroing them out). Floor at 0.05 so ancient rows still
# pick up the tiniest scheduling chance instead of being immortal-but-0.
RECENCY_HALF_LIFE_DAYS = 7.0
RECENCY_FLOOR = 0.05


def _recency_from_created_at(created_at: str | None) -> float:
    if not created_at:
        return 1.0
    from datetime import datetime, timezone
    raw = str(created_at).strip()
    if not raw:
        return 1.0
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except Exception:
        return 1.0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        now = datetime.now(timezone.utc)
        age_days = max(0.0, (now - dt).total_seconds() / 86400.0)
    except Exception:
        return 1.0
    import math
    decay = math.pow(0.5, age_days / RECENCY_HALF_LIFE_DAYS)
    return max(RECENCY_FLOOR, decay)


def _score_qsleep_row(row: dict, novelty: float = 1.0) -> float:
    """Compose the four inputs into a final score for one eligible row.

    `novelty` is optional. Pass 1.0 (default) when no embedding backend is
    available; the core ranking is testable without BGE.
    """
    recency = _recency_from_created_at(row.get("created_at"))
    zone_w = _zone_weight(row.get("zone"))
    auth = _source_authority(row.get("source_type"), row.get("zone"))
    return candidate_score(
        recency=recency,
        zone_weight=zone_w,
        source_authority=auth,
        novelty=novelty,
    )


def _select_qsleep_groups(
    db_path: str,
    processed_raw: set[int] | None = None,
    deferred_raw: set[int] | None = None,
    max_groups: int = 12,
    group_size: int = 5,
    zone_quota: str | None = None,
    novelty_by_raw: dict[int, float] | None = None,
) -> dict:
    """Pick value-aware QSleep groups.

    The existing **zone-fairness structure is preserved**: we still round-robin
    across zones in `OrderedDict` insertion order with a per-zone quota, so
    no zone is starved. The change vs. the prior pure-id-order version is
    that within each zone we *rank eligible rows by `candidate_score` first*
    (score = recency * zone_weight * source_authority * novelty), then
    chunk the highest-value rows into `group_size` groups.

    `novelty_by_raw` is optional. When omitted (or when a raw id is
    missing from the map) the novelty factor defaults to 1.0, so the core
    scheduler is testable without a BGE/embedding backend.
    """
    from collections import OrderedDict, deque
    processed_raw = processed_raw or set()
    deferred_raw = deferred_raw or set()
    novelty_by_raw = novelty_by_raw or {}
    rows = _eligible_qsleep_rows(db_path, processed_raw, deferred_raw)
    by_zone: "OrderedDict[str, list[dict]]" = OrderedDict()
    for row in rows:
        by_zone.setdefault(row["zone"], []).append(row)
    # Q-6 value-aware rank: sort each zone's eligible rows by score DESC
    # (tie-break: id ASC for determinism). We carry the full row so the
    # returned groups preserve zone metadata and so future fields can
    # surface into the scheduler.
    for zone, zone_rows in by_zone.items():
        def _key(r: dict) -> tuple[float, int]:
            nov = float(novelty_by_raw.get(r["id"], 1.0))
            return (-_score_qsleep_row(r, novelty=nov), r["id"])
        zone_rows.sort(key=_key)
    eligible_by_zone = {zone: len(items) for zone, items in by_zone.items()}
    # Deques now drain highest-score-first per zone.
    by_zone_deques = {zone: deque(items) for zone, items in by_zone.items()}
    group_size = max(1, min(50, int(group_size or 5)))
    max_groups = max(0, int(max_groups or 0))
    quota_default, quota_by_zone = _parse_zone_quota(zone_quota)
    groups = []
    # Track per-zone selected id sequence (debug/test surface).
    selection_order: list[tuple[str, int, float]] = []
    while len(groups) < max_groups and any(by_zone_deques.values()):
        made_progress = False
        for zone in list(by_zone_deques.keys()):
            quota = quota_by_zone.get(zone, quota_default)
            for _ in range(quota):
                if not by_zone_deques[zone]:
                    break
                raw_items: list[dict] = []
                while by_zone_deques[zone] and len(raw_items) < group_size:
                    raw_items.append(by_zone_deques[zone].popleft())
                if raw_items:
                    raw_ids = [item["id"] for item in raw_items]
                    top_score = _score_qsleep_row(
                        raw_items[0],
                        novelty=float(novelty_by_raw.get(raw_items[0]["id"], 1.0)),
                    )
                    groups.append({
                        "zone": zone,
                        "raw_ids": raw_ids,
                        "top_score": top_score,
                    })
                    for item in raw_items:
                        nov = float(novelty_by_raw.get(item["id"], 1.0))
                        selection_order.append(
                            (zone, item["id"], _score_qsleep_row(item, novelty=nov))
                        )
                    made_progress = True
                if len(groups) >= max_groups:
                    break
            if len(groups) >= max_groups:
                break
        if not made_progress:
            break
    selected_by_zone: dict[str, int] = {}
    for group in groups:
        selected_by_zone[group["zone"]] = selected_by_zone.get(group["zone"], 0) + 1
    total_groups = sum((count + group_size - 1) // group_size for count in eligible_by_zone.values())
    return {
        "groups": groups,
        "eligible_raw_total": sum(eligible_by_zone.values()),
        "eligible_groups_total": total_groups,
        "eligible_by_zone": eligible_by_zone,
        "selected_by_zone": selected_by_zone,
        "zone_quota_default": quota_default,
        "zone_quotas": quota_by_zone,
        "group_size": group_size,
        "selection_order": selection_order,
    }


def run_qsleep_loop(max_clusters):
    """Zone-fair QSleep redistill for active raw rows that still lack live distilled_points."""
    qroot = HOME / "qsleep"
    ctrl = qroot / "controller"
    db = str(HOME / "librarian.db")
    failed_path = HOME / "qsleep" / "ledger" / "qsleep_failed_groups.jsonl"
    # Queue-publication receipts are not completion. DB live-point truth below
    # decides eligibility; only active retry deferrals suppress selection.
    processed_raw = set()
    deferred_raw = _load_deferred_raw(failed_path)
    try:
        # Bigger batches = fewer dispatches: pack more raw into each LLM call so the
        # shared LTNAI proxy sees far fewer concurrent/rapid requests (it chokes under
        # request count, not content size). 2 strong models handle large context well.
        group_size = int(os.environ.get("QSLEEP_RAW_GROUP_SIZE", "15"))
    except Exception:
        group_size = 15
    selection = _select_qsleep_groups(
        db,
        processed_raw=processed_raw,
        deferred_raw=deferred_raw,
        max_groups=max_clusters,
        group_size=group_size,
    )
    groups = selection["groups"]
    env, distill_backend, distill_model = _resolve_distill_env()
    env["QSLEEP_FORCE"] = "1"
    try:
        from urllib.parse import urlsplit as _urlsplit
        _url = _urlsplit(env.get("QSLEEP_MODEL_URL", ""))
        _endpoint = "%s://%s" % (_url.scheme, _url.netloc) if _url.scheme and _url.netloc else ""
    except Exception:
        _endpoint = ""
    try:
        with open(LEDGER / "qsleep.log", "a", encoding="utf-8") as _log:
            _log.write("[%s] event=distill_env backend=%s distill_model=%s audit_model=%s endpoint=%s selected_by_zone=%s%s" % (
                time.strftime("%H:%M:%S"), distill_backend, distill_model or "(empty)",
                env.get("QSLEEP_AUDIT_MODEL") or "(empty)",
                _endpoint or "(empty)", json.dumps(selection.get("selected_by_zone"), sort_keys=True), chr(10)))
    except Exception:
        pass
    detail = []
    processed = []
    skipped = 0
    errors = 0
    tried = 0
    paused = False
    for group in groups:
        g = group["raw_ids"]
        if len(processed) >= max_clusters or tried >= max_clusters:
            break
        if qpause_requested():
            paused = True
            break
        tried += 1
        env["QSLEEP_RAW_IDS"] = ",".join(str(x) for x in g)
        label = "redistill %s raw " % group.get("zone", "UNZONED") + ",".join(str(x) for x in g[:3])
        cmd = [PY, str(ctrl / "kick_qsleep.py"), label, str(qroot),
               str(qroot / "skills"), str(qroot / "queue")]
        try:
            timeout = int(env.get("QSLEEP_KICK_TIMEOUT_SEC", "3600"))
            code, stdout, stderr, run_error = _run_capture_tree(cmd, timeout, env=env)
            if run_error:
                _cleanup_kick_timeout(qroot, g, run_error.split(":", 1)[0])
            res = {"error": run_error} if run_error else _parse_json(stdout or stderr or "")
        except Exception as e:
            res = {"error": str(e)[:100]}
            code, stdout, stderr = None, "", ""
        rec = {"raw_ids": g, "zone": group.get("zone"), "result": "unknown",
               "cluster_id": res.get("cluster_id")}
        if res.get("ok") and int(res.get("approved") or 0) > 0:
            processed.append(res.get("cluster_id"))
            rec["result"] = "ok"
        elif res.get("ok"):
            skipped += 1
            rec["result"] = "skipped"
            rec["reason"] = "no_approved_candidates"
            _defer_group(failed_path, g, rec["reason"])
        elif res.get("error"):
            errors += 1
            rec["result"] = "error"
            rec["error"] = res.get("error")
            _defer_group(failed_path, g, res.get("error"))
        else:
            skipped += 1
            rec["result"] = "skipped"
            rec["reason"] = res.get("skipped") or res.get("bail") or res.get("rejected") or res.get("raw")
            _defer_group(failed_path, g, rec["reason"])
        if code is not None:
            rec["exit_code"] = code
            rec["stdout_tail"] = (stdout or "")[-240:]
            rec["stderr_tail"] = (stderr or "")[-240:]
        detail.append(rec)
    review_ingest = {}
    redistill_apply = {}
    try:
        review_ingest = json.loads(_ka_post(
            "http://127.0.0.1:8082/review_ingest",
            json.dumps({"queue_dir": str(qroot / "queue")}).encode(),
            120,
        ).decode())
        if not review_ingest.get("ok"):
            raise RuntimeError("review_ingest_failed:%s" % review_ingest.get("error"))
        redistill_apply = json.loads(_ka_post(
            "http://127.0.0.1:8082/qjobs/apply_all",
            json.dumps({"candidate_type": "redistill_candidate", "limit": 5000}).encode(),
            1800,
        ).decode())
        if not redistill_apply.get("ok"):
            raise RuntimeError("redistill_apply_failed:%s" % redistill_apply.get("error"))
    except Exception as exc:
        errors += 1
        if not redistill_apply:
            redistill_apply = {"ok": False, "error": str(exc)[:200]}

    # Completion is database truth after review ingest/apply, never queue receipts.
    post_apply = _select_qsleep_groups(
        db, processed_raw=set(), deferred_raw=_load_deferred_raw(failed_path),
        max_groups=0, group_size=group_size,
    )
    pending_total = int(selection.get("eligible_groups_total", 0) or 0)
    remaining = int(post_apply.get("eligible_groups_total", 0) or 0)
    drained = remaining == 0 and errors == 0 and skipped == 0
    try:
        model_provenance = json.loads(env.get("QSLEEP_MODEL_PROVENANCE", "{}"))
    except (TypeError, ValueError):
        model_provenance = {}
    result = {"processed_clusters": processed, "new": len(processed), "skipped": skipped,
              "errors": errors, "groups_tried": tried, "pending_total": pending_total,
              "remaining": remaining, "drained": drained, "incomplete": not drained,
              "paused": paused, "unprocessed_groups_total": pending_total,
              "backend": distill_backend, "model": distill_model,
              "review_ingest": review_ingest, "redistill_apply": redistill_apply,
              "model_provenance": model_provenance, "detail": detail,
              "scheduler": {k: selection[k] for k in (
                  "eligible_raw_total", "eligible_by_zone", "selected_by_zone",
                  "zone_quota_default", "zone_quotas", "group_size")}}
    if errors:
        result["ok"] = False
        result["error"] = "qsleep_group_errors:%d" % errors
    elif tried and not processed and skipped == tried:
        result["ok"] = False
        result["error"] = "qsleep_all_groups_failed"
    else:
        result["ok"] = True
    return result

def main():
    run_lock = acquire_singleton_lock("qnight", stale_after_s=24 * 60 * 60)
    if run_lock is None:
        result = {"ok": False, "error": "qnight_already_running"}
        print(json.dumps(result))
        return 3

    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-qsleep", action="store_true")
    ap.add_argument("--p2-llm", action="store_true")
    ap.add_argument("--release-after", action="store_true")
    ap.add_argument("--qsleep-max", type=int, default=12)
    ap.add_argument("--qsleep-max-audit-fails", type=int, default=5)
    ap.add_argument("--qsleep-hermes-timeout-sec", type=int, default=1200)
    ap.add_argument("--gpu-mode", default="low", choices=["low"])
    ap.add_argument("--no-auto-apply", action="store_true")
    args = ap.parse_args()

    # C-A fix 12-07: check qpause TRUOC khi ensure GPU mode. Dong race:
    # resident spawn runner ngay truoc/luc user qpause -> ops_set_mode se
    # relaunch model vua bi kill. Pause-signal do ops_qpause/ops_qwake/qjobs_pause ghi.
    if qpause_requested():
        _state({"running": False, "paused": True, "done": [], "stopped_before": "gpu_mode",
                "started": time.time(), "updated": time.time()})
        print(json.dumps({"ok": True, "paused": True, "done": [], "stopped_before": "gpu_mode"}))
        return

    jobs = [
        ("p1_metadata", [PY, str(BIN / "clm_qtask_metadata.py"), "--limit", "5000"]),
        ("p2_dedup", [PY, str(BIN / "clm_qtask_dedup.py"), "--limit", "3000"] + (["--no-llm"] if not args.p2_llm and os.environ.get("QNIGHT_P2_NO_LLM", "").strip() == "1" else [])),
        ("p3_rerank", [PY, str(BIN / "clm_qtask_rerank.py"), "--limit-queries", "50"]),
        ("p4_purge", [PY, str(BIN / "clm_qtask_purge.py"), "--mode",
                      ("report" if args.no_auto_apply else "delete")]),
        ("p5_embed", [_semantic_python(), str(HOME / "bin" / "clm_semantic_embed.py"),
                      "--index", "--apply", "--limit", "20000"]),
    ]
    # ensure safe GPU mode (mid) truoc chuoi: full nghet VRAM voi GPG -> model wedge/timeout
    # F023/F042 fix (2026-07-11): was fail-open (bare except: pass) — when
    # mode_manager was down the runner proceeded on an UNCONFIRMED GPU mode.
    # Now: retry with backoff, verify the mode took, fail CLOSED for non-'mid'
    # targets; 'mid' (the safe profile) proceeds with a loud degraded note.
    def _ops_call(path, body, timeout):
        return json.loads(_ka_post("http://127.0.0.1:8082" + path,
                                  json.dumps(body).encode(), timeout).decode())

    _mode_ok, _mode_err = False, None
    # T14 fix (2026-08-13): the mode FLAG alone is not enough - a manual QWake kills
    # llama but leaves mode_state="low", so qnight used to proceed with NO model on
    # :8188. When the QNight distill backend is local, also require llama_alive and
    # force a launch (/ops_set_mode launches when llama is down) until :8188 serves.
    _need_model = _read_pipeline_config("qnight").get("backend", "local") == "local"
    for _delay in (0, 5, 15):
        if _delay:
            time.sleep(_delay)
        try:
            _ms = _ops_call("/ops_mode_status", {}, 10)
            _alive = bool(_ms.get("llama_alive"))
            if (_ms.get("state") or {}).get("mode") == args.gpu_mode and (not _need_model or _alive):
                _mode_ok = True
                break
            _ops_call("/ops_set_mode", {"mode": args.gpu_mode}, 120)
            _ms = _ops_call("/ops_mode_status", {}, 10)
            _got = (_ms.get("state") or {}).get("mode")
            _alive = bool(_ms.get("llama_alive"))
            if _got == args.gpu_mode and (not _need_model or _alive):
                _mode_ok = True
                break
            _mode_err = f"mode_not_confirmed: want={args.gpu_mode} got={_got} alive={_alive}"
        except Exception as _exc:
            _mode_err = f"{type(_exc).__name__}: {_exc}"
    if not _mode_ok:
        sys.stderr.write(f"[qnight] GPU mode switch FAILED ({_mode_err}); target={args.gpu_mode}\n")
        if args.gpu_mode != "mid":
            _state({"running": False, "error": f"gpu_mode_switch_failed: {_mode_err}",
                    "target_mode": args.gpu_mode, "updated": time.time()})
            print(json.dumps({"ok": False, "error": "gpu_mode_switch_failed",
                              "detail": _mode_err, "target_mode": args.gpu_mode}))
            return 2
    seq = list(jobs) + [("maintenance", None)] + ([] if args.skip_qsleep else [("qsleep", None)]) + [("p5_embed", None)]
    started = time.time()
    previous = read_json(STATE) or {}
    resumable = previous.get("status") in ("running", "paused", "failed", "partial")
    done = [str(item) for item in previous.get("done", [])] if resumable else []
    results = dict(previous.get("results") or {}) if resumable else {}
    failed_phases: list[str] = []
    _state({"running": True, "current": "start", "done": done, "results": results,
            "started": previous.get("started") or started, "resumed": bool(done),
            "updated": time.time()})
    # A3: don *.running orphan tu cycle truoc (mtime > 30p = process chet, try/finally khong bat duoc SIGKILL)
    for _f in ["metadata.running", "dedup.running", "rerank.running", "purge.running"]:
        _p = os.path.join(str(LEDGER), _f)
        try:
            if os.path.exists(_p) and (time.time() - os.path.getmtime(_p)) > 1800:
                os.unlink(_p)
        except Exception:
            pass
    # A3b: don orphan leases trong cluster_leases (age > 600s TTL = process chet, release khong chay)
    _leases_dir = os.path.join(str(LEDGER), "cluster_leases")
    if os.path.isdir(_leases_dir):
        for _lf in os.listdir(_leases_dir):
            if not _lf.endswith(".lease"):
                continue
            _lp = os.path.join(_leases_dir, _lf)
            try:
                if time.time() - os.path.getmtime(_lp) > 600:
                    os.unlink(_lp)
            except Exception:
                pass
    for name, cmd in seq:
        if name in done:
            continue
        if qpause_requested():
            _state({"running": False, "paused": True, "done": done, "stopped_before": name,
                    "started": started, "updated": time.time()})
            print(json.dumps({"ok": True, "paused": True, "done": done}))
            return
        _state({"running": True, "current": name, "done": done, "started": started, "updated": time.time()})
        if name == "qsleep":
            os.environ["QSLEEP_MAX_AUDIT_FAILS"] = str(args.qsleep_max_audit_fails)
            os.environ["QSLEEP_HERMES_TIMEOUT_SEC"] = str(args.qsleep_hermes_timeout_sec)
            # T14 fix (2026-08-13): QWake can kill llama mid-pass; the qsleep phase
            # (distill + audit) needs :8188 on a local backend. Re-ensure the model
            # here so a mid-run kill does not silently starve the phase.
            if _read_pipeline_config("qnight").get("backend", "local") == "local":
                _alive = bool((_ops_call("/ops_mode_status", {}, 10) or {}).get("llama_alive"))
                if not _alive:
                    _ops_call("/ops_set_mode", {"mode": args.gpu_mode}, 120)
            results[name] = run_qsleep_loop(args.qsleep_max)
        elif name == "maintenance":
            results[name] = _maintenance(str(HOME / "librarian.db"))
        elif name == "p5_embed":
            results[name] = _embed_pending(str(HOME / "librarian.db"))
        else:
            run_cmd = list(cmd)  # type: ignore[arg-type]
            if args.release_after and name == "p4_purge" and args.skip_qsleep:
                run_cmd.append("--release-after")
            job_key = name.split("_")[1] if "_" in name else name
            result, retries, attempts = _run_phase_with_retry(
                run_cmd, job_key, name,
                lambda st: _state({"running": True, "current": name, "retry": st.get("retry"),
                                   "done": done, "results": results, "started": started, "updated": time.time()})
            )
            results[name] = _normalize_phase_result(result)
            if retries:
                results[name + "_retry"] = {"count": retries, "attempts": attempts,
                                                   "final": results[name]}
        phase_result = _normalize_phase_result(results.get(name))
        results[name] = phase_result
        if phase_result.get("paused"):
            _state({"running": False, "paused": True, "stopped_before": name,
                    "done": done, "results": results, "started": started, "updated": time.time()})
            print(json.dumps({"ok": True, "paused": True, "done": done,
                              "stopped_before": name}, ensure_ascii=False))
            return
        if _phase_failed(phase_result):
            # Continue independent phases, but preserve the failure and make the
            # final process/state fail instead of reporting a false completion.
            failed_phases.append(name)
            _state({"running": True, "last_failed": name,
                    "failed_phases": list(failed_phases),
                    "phase_error": str(phase_result)[:500],
                    "done": done, "results": results,
                    "started": started, "updated": time.time()})
            print(json.dumps({"phase_failed": name, "error": str(phase_result)[:200]},
                             ensure_ascii=False), flush=True)
            continue
        # Apply completed P-job batches before yielding a partial warehouse sweep.
        # Pause/failure gates above still prevent applying an interrupted batch.
        if not args.no_auto_apply and name in ("p1_metadata", "p2_dedup", "p4_purge"):
            _ct = {"p1_metadata": "metadata_enrich", "p2_dedup": "dedup_merge",
                   "p4_purge": "purge_candidate"}[name]
            try:
                _b = json.dumps({"candidate_type": _ct, "limit": 5000}).encode("utf-8")
                _raw = _ka_post("http://127.0.0.1:8082/qjobs/apply_all", _b, 600).decode("utf-8", "replace")
                results[name + "_apply"] = _parse_apply_result(_raw)
            except Exception as _e:
                results[name + "_apply"] = "apply err: %s" % str(_e)[:120]
                _state({"running": False, "failed": True, "failed_at": name + "_apply",
                        "done": done, "results": results,
                        "started": started, "updated": time.time()})
                raise RuntimeError(results[name + "_apply"])
        if phase_result.get("incomplete"):
            if name == "p5_embed":
                # 2026-08-13 fix: p5_embed drains incrementally, so a residual backlog is the
                # NORMAL steady state (191 items were persistently un-embeddable). Treating it
                # as a pass-stopping "incomplete" aborted every pass BEFORE maintenance+qsleep
                # ran — the root cause of qsleep going dark (qnight never "finished" because
                # embed never fully drains). Record partial progress and fall through so the
                # downstream maintenance/qsleep still run; embed catches up over passes.
                _state({"running": True, "current": name + ":partial", "done": done,
                        "results": results, "started": started, "updated": time.time()})
            else:
                _state({"running": False, "partial": True, "incomplete": True,
                        "stopped_before": name, "done": done, "results": results,
                        "started": started, "updated": time.time()})
                print(json.dumps({"ok": True, "partial": True, "incomplete": True,
                                  "done": done, "stopped_before": name,
                                  "remaining": phase_result.get("remaining")}, ensure_ascii=False))
                return
        done.append(name)
        _state({"running": True, "current": name + ":done", "done": done, "results": results,
                "started": started, "updated": time.time()})
    # Closed-loop self-adjudication of pending QSleep redistill candidates: Q reranks
    # each distilled candidate against its raw evidence and auto-approves the faithful,
    # grounded, confident ones into canonical (no human). Soft -- never fails the run.
    if not args.no_auto_apply:
        try:
            _rb = json.dumps({"candidate_type": "redistill_candidate", "limit": 5000}).encode("utf-8")
            _rraw = _ka_post("http://127.0.0.1:8082/qjobs/apply_all", _rb, 900).decode("utf-8", "replace")
            results["redistill_self_adjudicate"] = _parse_apply_result(_rraw)
        except Exception as _e:
            results["redistill_self_adjudicate"] = "err: %s" % str(_e)[:120]
    if failed_phases:
        failed_at = failed_phases[-1]
        _state({"running": False, "failed": True, "failed_at": failed_at,
                "failed_phases": failed_phases, "done": done, "results": results,
                "started": started, "updated": time.time()})
        print(json.dumps({"ok": False, "failed_at": failed_at,
                          "failed_phases": failed_phases, "done": done,
                          "results": results}, ensure_ascii=False))
        return 1
    _state({"running": False, "finished": True, "done": done, "results": results,
            "started": started, "updated": time.time()})
    print(json.dumps({"ok": True, "done": done, "results": results}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except BaseException as exc:
        try:
            _previous = read_json(STATE) or {}
            _failed_at = _previous.get('failed_at') or _previous.get('current') or 'top_level'
            _state({'running': False, 'failed': True, 'failed_at': _failed_at,
                    'top_level_exception': '%s: %s' % (type(exc).__name__, str(exc)[:500]),
                    'error': _previous.get('error') or '%s: %s' % (type(exc).__name__, str(exc)[:500]),
                    'updated': time.time()})
        finally:
            raise
