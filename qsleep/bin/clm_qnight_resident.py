#!/usr/bin/env python3
"""Qnight RESIDENT daemon: luon chay (khong hen gio). Co data -> qnight low pass:
P1-P5 enrich + QSleep distill raw_turns moi (C-A bridge: folder-watcher chi ingest
vao raw_turns; resident phat hien raw chua distill va chay distill lowmode).
PAUSE khi: QSleep dang chay (qsleep.lock), job khac (job_running), hoac pause-signal
qnight_pause.json — do /qjobs/pause HOAC ops_qpause/ops_qwake ghi (C-A fix 12-07:
qpause/qwake KHONG con la dieu kien resume; truoc day resident coi "qpause xong" =
resume roi relaunch model vua bi kill sau 90s -> instability). Resident chi resume
khi pause-signal duoc xoa boi /qjobs/resume | /ops_qsleep | /qjobs/run_qnight.
Run: python clm_qnight_resident.py [--once]  (singleton, onlogon)
"""
import os, sys, time, json, sqlite3, subprocess
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
sys.path.insert(0, str(HOME / "bin"))
try:
    import mode_manager as mm
except Exception:
    mm = None

LED = HOME / "qsleep" / "ledger"
LOCK = LED / "qnight_resident.lock"
PAUSE = LED / "qnight_pause.json"
QSLOCK = LED / "qsleep.lock"
LOG = LED / "qnight_resident.log"
RUNNER = HOME / "qsleep" / "bin" / "clm_qnight_runner.py"
STATE = LED / "qnight_state.json"
DB = str(HOME / "librarian.db")
PY = sys.executable
POLL = 90
# FixQ-2607: with the local Qwen retired and generation running on the LTNAI API, the
# old cap of 2 groups/pass was the bottleneck, not the model. group_size defaults to 5,
# so 2 groups meant ~10 raw rows every 90s -- against a 60k-row backlog that is weeks of
# wall time. The API is durable, so drain the store instead: run_qsleep_loop() re-checks
# qpause_requested() before EVERY group (clm_qnight_runner.py:626) and the resident caps
# a pass at 6h, so a large value stays interruptible and resumable.
QSLEEP_MAX = max(1, int(os.environ.get("QNIGHT_QSLEEP_MAX", "500") or 500))


def _log(m):
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("[%s] %s%s" % (time.strftime("%H:%M:%S"), m, chr(10)))
    except Exception:
        pass


def _no_window_flags() -> int:
    """FixQ-2607: on Windows a console-subsystem child (tasklist/taskkill/python.exe)
    launched from a parent that has no console of its own gets a BRAND NEW console
    window. The resident polls every POLL=90s, so each poll flashed a terminal."""
    return getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0


def _pid_alive(pid: int) -> bool:
    """Check if a process is alive on Windows (tasklist pattern, same as mode_manager._llama_proc_alive)."""
    try:
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                             capture_output=True, text=True, timeout=10,
                             creationflags=_no_window_flags())
        # exact CSV field match: bare `str(pid) in stdout` also matched
        # SUPERSTRING pids (123 in "1234") -> false-positive "alive"
        return f'"{pid}"' in (out.stdout or "")
    except Exception:
        # If we can't confirm, assume alive — safer (don't steal a live process's lock)
        return True


def singleton():
    LED.mkdir(parents=True, exist_ok=True)
    for _ in range(2):
        try:
            fd = os.open(str(LOCK), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode())
            os.close(fd)
            return True
        except FileExistsError:
            try:
                pid = int(LOCK.read_text().strip())
                if _pid_alive(pid):
                    return False  # process alive -> yield, don't steal lock
                # process dead -> reclaim lock
                LOCK.unlink()
            except (ValueError, OSError):
                try:
                    LOCK.unlink()
                except OSError:
                    return False
    return False


def qsleep_active():
    return QSLOCK.exists() or PAUSE.exists()


def resume_pending():
    """Return True when a bounded runner pass yielded with resumable backlog."""
    try:
        state = json.loads(STATE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeError):
        return False
    return (
        state.get("status") == "partial"
        and state.get("incomplete") is True
        and not state.get("paused")
        and not state.get("failed")
    )


def has_work():
    """Enrich work: distilled_points thieu metadata/confidence thap (P1 target)."""
    try:
        c = sqlite3.connect(DB, timeout=20)
        n = c.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE COALESCE(deleted_at,'')='' "
            "AND (confidence<0.9 OR COALESCE(tags,'[]')='[]' OR subject IS NULL OR subject='general') "
            "AND id NOT IN (SELECT json_extract(payload_json,'$.target_id') FROM review_queue "
            "  WHERE candidate_type='metadata_enrich' AND status IN ('pending','applying','applied'))").fetchone()[0]
        c.close()
        return n > 0
    except Exception:
        return False


def _raw_cols(c):
    try:
        return {str(r[1]) for r in c.execute("PRAGMA table_info(raw_turns)")}
    except Exception:
        return set()


def _table_names(c):
    return {str(r[0]) for r in c.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','view')")}


def _dp_cols(c):
    try:
        return {str(r[1]) for r in c.execute("PRAGMA table_info(distilled_points)")}
    except Exception:
        return set()


def distill_pending_count(c, processed, deferred):
    """DB truth: so raw_turns THUC SU can distill — khop semantics voi
    clm_qnight_runner._eligible_qsleep_rows() (raw ton tai + chua deleted +
    NOT EXISTS live distilled_points), tru processed/deferred BO SUNG.

    WS2 fix 2026-08-06: logic cu dem `SELECT id FROM raw_turns` tru
    processed_clusters.jsonl (file CU chi 1.838 dong) -> bao ~10.7k "pending"
    trong khi chi ~300 raw that can distill. Bay gio distilled_points la nguon
    su that chinh; processed_clusters.jsonl chi la exclusion phu (giu nguyen de
    khong drift voi runner)."""
    names = _table_names(c)
    raw_cols = _raw_cols(c)
    where = []
    if "deleted_at" in raw_cols:
        where.append("COALESCE(rt.deleted_at,'')=''")
    if "distilled_points" in names and "raw_turn_id" in _dp_cols(c):
        dp_live = "COALESCE(dp.deleted_at,'')=''" if "deleted_at" in _dp_cols(c) else "1=1"
        where.append(
            "NOT EXISTS (SELECT 1 FROM distilled_points dp "
            "WHERE dp.raw_turn_id=rt.id AND %s)" % dp_live)
    sql = "SELECT rt.id FROM raw_turns rt" + (
        (" WHERE " + " AND ".join(where)) if where else "")
    n = 0
    for (rid,) in c.execute(sql):
        try:
            i = int(rid)
        except Exception:
            continue
        if i in processed or i in deferred:
            continue
        n += 1
    return n


def distill_pending():
    """C-A bridge: dem raw_turns CHUA distill (folder-watcher ingest xong la nam day).
    DB truth (xem distill_pending_count); processed_clusters.jsonl + deferred failed-groups
    chi la exclusion BO SUNG — khong phai nguon su that chinh (WS2 2026-08-06)."""
    try:
        processed = set()
        pc = LED / "processed_clusters.jsonl"
        if pc.exists():
            for line in open(pc, encoding="utf-8"):
                line = line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except Exception:
                    continue
                if "job_type" in d:
                    continue
                for seg in str(d.get("cluster_id") or "").split("-"):
                    if seg.isdigit():
                        processed.add(int(seg))
        deferred = set()
        fp = LED / "qsleep_failed_groups.jsonl"
        now = time.time()
        if fp.exists():
            for line in open(fp, encoding="utf-8"):
                try:
                    d = json.loads(line)
                except Exception:
                    continue
                # WS2 R2 (2026-08-06) — RISK 4 fix: parse each record
                # independently so one bad field (e.g. unparseable
                # next_retry_at) cannot cut off the rest of the ledger.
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
                        # Malformed retry timestamp: treat as deferred (not yet
                        # due) rather than crashing the whole ledger scan.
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
        c = sqlite3.connect(DB, timeout=20)
        try:
            return distill_pending_count(c, processed, deferred)
        finally:
            c.close()
    except Exception:
        return 0


def run_qnight_low(with_qsleep=False):
    """Lowmode pass. with_qsleep=True -> kem QSleep distill raw moi (gioi han
    QNIGHT_QSLEEP_MAX cum/pass de pass ngan, kip nha lease + check pause)."""
    cmd = [PY, str(RUNNER), "--gpu-mode", "low"]
    if with_qsleep:
        cmd += ["--qsleep-max", str(QSLEEP_MAX)]
    else:
        cmd += ["--skip-qsleep", "--qsleep-max", "0"]
    # 2026-07-17: honor qnight_backend.json (local/api/cli) so the auto-on-ingest
    # resident dispatches each round to the cloud gen gateway (:8090) when Anh
    # picks api/cli, exactly like the manual QNight launcher and idle_watcher.
    env = dict(os.environ)
    try:
        _b = json.loads((LED / "qnight_backend.json").read_text(encoding="utf-8"))
        if _b.get("backend") in ("api", "cli"):
            env["QSLEEP_MODEL_URL"] = "http://127.0.0.1:8090/v1/chat/completions"
            env["QSLEEP_DISTILL_BACKEND"] = _b.get("backend")
            # Doc model tu chinh qnight_backend.json (nguon chuan), khong qua qgen_backend.
            model = str(_b.get("model") or "").strip() if isinstance(_b, dict) else ""
            env["QNIGHT_MODEL"] = model
            env["QNIGHT_BACKEND"] = str(_b.get("backend"))
            env["QSLEEP_DISTILL_MODEL"] = model
            # QSLEEP_AUDIT_MODEL is intentionally NOT forced to the QNight model here:
            # the runner's _resolve_distill_env routes audit to the QSleep model
            # (qsleep_backend.json, e.g. deepseek-v4-pro) so raw distill stays on flash
            # and only the audit quality-gate pays for pro.
    except Exception:
        pass
    # FixQ-2613 (ISSUE-09): every pass now ends with exactly one terminal event.
    # FixQ-2607 bound both streams to DEVNULL and discarded the CompletedProcess,
    # so a runner that exited nonzero was indistinguishable from a clean pass and
    # its diagnostics were gone. We still must hand Python valid handles (the
    # runner print()s its result JSON), so capture into a bounded buffer instead.
    _pass_id = time.strftime("%Y%m%dT%H%M%S")
    _t0 = time.time()
    try:
        proc = subprocess.run(cmd, cwd=str(RUNNER.parent), env=env, timeout=21600,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              creationflags=(getattr(subprocess, "CREATE_NO_WINDOW", 0) |
                                             getattr(subprocess, "DETACHED_PROCESS", 0)) if os.name == "nt" else 0)
    except subprocess.TimeoutExpired:
        _log("qnight pass %s RESULT=timeout rc=none elapsed=%.1fs (hard cap 21600s)"
             % (_pass_id, time.time() - _t0))
        return False
    except Exception as e:
        _log("qnight pass %s RESULT=error rc=none elapsed=%.1fs err=%s"
             % (_pass_id, time.time() - _t0, str(e)[:120]))
        return False
    _elapsed = time.time() - _t0
    _out = (proc.stdout or b"").decode("utf-8", "replace")
    if proc.returncode == 0:
        _log("qnight pass %s RESULT=ok rc=0 elapsed=%.1fs out=%s"
             % (_pass_id, _elapsed, _out.strip()[-400:]))
        return True
    _log("qnight pass %s RESULT=failed rc=%s elapsed=%.1fs out=%s"
         % (_pass_id, proc.returncode, _elapsed, _out.strip()[-1200:]))
    return False


def _recover_gen_circuit():
    """LTNAI auth blips trip the gen circuit (reason=auth), which does NOT self-close,
    so distill would stay 503 until the 15-min QAgentWatchdog resets it. Give EVERY pass
    a fresh circuit: when it is auth-open, optimistically reset + probe once. Best-effort;
    a probe failure never blocks the pass (the pass is resilient to phase failures)."""
    import urllib.request
    try:
        h = json.loads(urllib.request.urlopen("http://127.0.0.1:8090/health", timeout=6).read())
        cb = h.get("circuit") or {}
        if not (cb.get("state") == "open" and cb.get("reason") == "auth"):
            return
    except Exception:
        return
    try:
        urllib.request.urlopen(urllib.request.Request(
            "http://127.0.0.1:8092/api/v2/circuit/reset", data=b"{}",
            headers={"Content-Type": "application/json"}), timeout=8).read()
    except Exception:
        return
    try:
        body = json.dumps({"model": "deepseek/deepseek-v4-flash", "reasoning_effort": "none",
                           "max_tokens": 16, "messages": [{"role": "user", "content": "ping"}]}).encode()
        urllib.request.urlopen(urllib.request.Request(
            "http://127.0.0.1:8090/v1/chat/completions", data=body,
            headers={"Content-Type": "application/json"}), timeout=20).read()
        _log("gen circuit was auth-open; probe OK -> reset (per-pass auto-recover)")
    except Exception:
        pass


def _run_post_dedup():
    """Dedup + apply immediately AFTER a distill pass so template-dupes from the fresh
    output are merged in the same cycle. The in-pass P2 runs BEFORE qsleep, so it would
    otherwise lag one pass. Pure hash/token dedup (--no-llm) — no LLM/proxy dependency,
    incremental keyset scan (only new clusters)."""
    try:
        subprocess.run([PY, str(HOME / "qsleep" / "bin" / "clm_qtask_dedup.py"),
                        "--no-llm", "--limit", "3000"],
                       cwd=str(RUNNER.parent), env=dict(os.environ), timeout=1800,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       creationflags=(getattr(subprocess, "CREATE_NO_WINDOW", 0) |
                                      getattr(subprocess, "DETACHED_PROCESS", 0)) if os.name == "nt" else 0)
        import urllib.request
        b = json.dumps({"candidate_type": "dedup_merge", "limit": 5000}).encode()
        urllib.request.urlopen(urllib.request.Request(
            "http://127.0.0.1:8082/qjobs/apply_all", data=b,
            headers={"Content-Type": "application/json"}), timeout=600).read()
    except Exception as e:
        _log("post-dedup err: %s" % str(e)[:80])


def cycle():
    if qsleep_active():
        return "paused(qsleep/qpause)"
    if mm and mm.job_running():
        return "paused(job)"
    n_distill = distill_pending()
    resume_partial = resume_pending()
    if n_distill or has_work() or resume_partial:
        _recover_gen_circuit()
        _log("work found (distill_raw=%d resume_partial=%d) -> qnight low pass"
             % (n_distill, int(resume_partial)))
        # A partial pass can have stopped before QSleep even when the current raw
        # selector is empty, so preserve the full sequence while resuming.
        if not run_qnight_low(with_qsleep=n_distill > 0 or resume_partial):
            _log("qnight low pass failed; skip post-dedup and preserve failure")
            return "failed"
        _run_post_dedup()
        return "ran"
    return "idle"


def main():
    if "--once" in sys.argv:
        print(json.dumps({"cycle": cycle(), "qsleep_active": qsleep_active(),
                          "has_work": has_work(), "distill_pending": distill_pending()}))
        return
    if not singleton():
        print("another qnight resident running; exit")
        return
    _log("qnight resident start (poll %ss, qsleep_max %s)" % (POLL, QSLEEP_MAX))
    try:
        while True:
            try:
                cycle()
            except Exception as e:
                _log("loop err: %s" % str(e)[:80])
            time.sleep(POLL)
    finally:
        # Only unlink lock if it still belongs to us (avoid stealing another resident's lock)
        try:
            if LOCK.exists():
                pid_in_lock = LOCK.read_text().strip()
                if pid_in_lock == str(os.getpid()):
                    LOCK.unlink(missing_ok=True)
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
