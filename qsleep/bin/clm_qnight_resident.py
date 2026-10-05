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

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bin"))
try:
    import mode_manager as mm
except Exception:
    mm = None
from clm_qnight_runner import _run_capture_tree
from _qbackend_shim import require_local  # noqa: E402

LED = HOME / "qsleep" / "ledger"
LOCK = LED / "qnight_resident.lock"
PAUSE = LED / "qnight_pause.json"
QSLOCK = LED / "qsleep.lock"
LOG = LED / "qnight_resident.log"
RUNNER = Path(__file__).resolve().parent / "clm_qnight_runner.py"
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


def _live_apply_generation() -> str:
    """GET :8082/health generation so apply_all does not refuse GENERATION_MISSING."""
    try:
        import sys
        import time
        import urllib.request
        from pathlib import Path as _DeadlinePath
        _here = str(_DeadlinePath(__file__).resolve().parent)
        if _here not in sys.path:
            sys.path.insert(0, _here)
        from _http_deadline import read_bounded, urlopen_deadline
        deadline = time.monotonic() + 5.0
        req = urllib.request.Request("http://127.0.0.1:8082/health", method="GET")
        with urlopen_deadline(req, deadline) as response:
            raw = read_bounded(response, deadline, 65536, "HEALTH_RESPONSE_INVALID")
        data = json.loads(raw.decode("utf-8", "replace"))
        gen = str((data or {}).get("generation") or "").strip()
        if gen:
            return gen
    except Exception:
        pass
    # leftover-P0: fail closed. Never invent os.getpid() as a generation.
    return ""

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


def _lock_text():
    """Record the claim second so a reused PID can be distinguished."""
    return "%d|%d" % (os.getpid(), int(time.time()))


def _reused(pid, epoch):
    """Only a proven birth after the claim makes this another process."""
    if epoch is None or epoch <= 0:
        return False
    try:
        from clm_lib.runlock import _birth_matches
        return _birth_matches(pid, written_at=epoch + 1) is False
    except Exception:
        return False


def _flag_reused(pid, record) -> bool:
    """Unknown identity keeps the existing liveness answer."""
    if not isinstance(record, dict):
        return False
    try:
        from clm_lib.runlock import _birth_matches
        return _birth_matches(
            pid, record.get("create_time"), record.get("started", record.get("started_at"))
        ) is False
    except Exception:
        return False


def singleton():
    LED.mkdir(parents=True, exist_ok=True)
    for _ in range(2):
        try:
            fd = os.open(str(LOCK), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, _lock_text().encode())
            os.close(fd)
            return True
        except FileExistsError:
            try:
                parts = LOCK.read_text().strip().split("|", 1)
                pid = int(parts[0])
                try:
                    epoch = int(parts[1]) if len(parts) > 1 else None
                except ValueError:
                    epoch = None
                if _pid_alive(pid) and not _reused(pid, epoch):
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
    if PAUSE.exists():
        return True
    if not QSLOCK.exists():
        return False
    # Lock present: only treat as active if the holder is still alive. A stale
    # lock (holder crashed before _cleanup_kick_timeout unlinked it) would
    # otherwise pause the resident forever, so self-heal by reclaiming it.
    try:
        pid = int(json.loads(QSLOCK.read_text(encoding="utf-8")).get("pid") or 0)
    except (OSError, ValueError, json.JSONDecodeError, UnicodeError):
        pid = 0
    if pid > 0 and _pid_alive(pid):
        return True
    try:
        QSLOCK.unlink(missing_ok=True)
        _log("cleared stale qsleep.lock (dead pid=%d)" % pid)
    except OSError:
        pass
    return False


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


def distill_pending_count(c, processed=None, deferred=None):
    """Count active raw rows without a live distilled point.

    processed_clusters.jsonl is only a queue-publication receipt, not proof
    that review ingest/apply committed a distilled point. Keep processed as a
    compatibility argument, but deliberately do not use it. Active retry
    deferrals and quarantines remain excluded.
    """
    deferred = deferred or set()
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
        if i in deferred:
            continue
        n += 1
    return n


def distill_pending():
    """Count DB-truth redistill work, excluding only active retry deferrals.

    processed_clusters.jsonl is not completion: it records queue publication
    before review ingest/self-adjudication creates distilled_points.
    """
    try:
        deferred = set()
        fp = LED / "qsleep_failed_groups.jsonl"
        now = time.time()
        if fp.exists():
            for line in open(fp, encoding="utf-8"):
                try:
                    d = json.loads(line)
                except Exception:
                    continue
                try:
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
            return distill_pending_count(c, deferred=deferred)
        finally:
            c.close()
    except Exception:
        return 0


def run_qnight_low(with_qsleep=False, p5_only=False):
    """Lowmode pass. with_qsleep=True -> kem QSleep distill raw moi (gioi han
    QNIGHT_QSLEEP_MAX cum/pass de pass ngan, kip nha lease + check pause).
    p5_only=True -> runner skips p1-p4 so a metadata backlog cannot eat the
    21600s budget before p5_embed."""
    cmd = [PY, str(RUNNER), "--gpu-mode", "low"]
    if p5_only:
        cmd += ["--p5-only", "--skip-qsleep", "--qsleep-max", "0"]
    elif with_qsleep:
        cmd += ["--qsleep-max", str(QSLEEP_MAX)]
    else:
        cmd += ["--skip-qsleep", "--qsleep-max", "0"]
    require_local("qnight")
    env = dict(os.environ)
    env["QSLEEP_MODEL_URL"] = "http://127.0.0.1:8088/v1/chat/completions"
    env["QSLEEP_DISTILL_BACKEND"] = "local"
    # Capture only bounded tails while preserving the runner return code.
    _pass_id = time.strftime("%Y%m%dT%H%M%S")
    _t0 = time.time()
    code, out, err, run_error = _run_capture_tree(
        cmd, timeout=21600, env=env, cwd=str(RUNNER.parent)
    )
    _elapsed = time.time() - _t0
    if run_error:
        _log("qnight pass %s RESULT=%s rc=%s elapsed=%.1fs err=%s"
             % (_pass_id, run_error, code, _elapsed, (err or out).strip()[-1200:]))
        return False
    if code in (0, 75):
        try:
            summary = json.loads(out.strip().splitlines()[-1])
        except (ValueError, IndexError, AttributeError):
            summary = {}
        if (isinstance(summary, dict) and summary.get("incomplete") is True
                and isinstance(summary.get("deferred_phases"), list)
                and summary["deferred_phases"]):
            _log("qnight pass %s RESULT=deferred_writer rc=%s elapsed=%.1fs"
                 % (_pass_id, code, _elapsed))
            return None
        if code == 0:
            _log("qnight pass %s RESULT=ok rc=0 elapsed=%.1fs out=%s"
                 % (_pass_id, _elapsed, out.strip()[-400:]))
            return True
    _log("qnight pass %s RESULT=failed rc=%s elapsed=%.1fs out=%s"
         % (_pass_id, code, _elapsed, (err or out).strip()[-1200:]))
    return False


def _recover_gen_circuit():
    """Gen-gateway circuit reset is a cloud path. Pipeline stays local; no-op."""
    require_local("qnight")
    return


def _run_post_dedup():
    """Dedup + apply immediately AFTER a distill pass so template-dupes from the fresh
    output are merged in the same cycle. The in-pass P2 runs BEFORE qsleep, so it would
    otherwise lag one pass. Pure hash/token dedup (--no-llm) — no LLM/proxy dependency,
    incremental keyset scan (only new clusters)."""
    try:
        subprocess.run([PY, str(RUNNER.parent / "clm_qtask_dedup.py"),
                        "--no-llm", "--limit", "3000"],
                       cwd=str(RUNNER.parent), env=dict(os.environ), timeout=1800,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0)
        import urllib.request
        from _http_deadline import read_bounded, urlopen_deadline
        b = json.dumps({"candidate_type": "dedup_merge", "limit": 5000, "generation": _live_apply_generation()}).encode()
        deadline = time.monotonic() + 600.0
        req = urllib.request.Request(
            "http://127.0.0.1:8082/qjobs/apply_all", data=b,
            headers={"Content-Type": "application/json"})
        with urlopen_deadline(req, deadline) as resp:
            read_bounded(resp, deadline, 8 * 1024 * 1024, "APPLY_ALL_INVALID")
    except Exception as e:
        try:
            from clm_lib.error_format import err_type_and_tail
            _log("post-dedup err: %s" % err_type_and_tail(e, 80))
        except ImportError:
            _log("post-dedup err: %s" % str(e)[:80])


P5_COVERAGE_TARGET = 0.95


def p5_coverage_pending():
    """True when live searchable vectors cover < 95% of embeddable rag.

    Searchable = vector_chunks_semantic.deleted_at IS NULL (what search uses).
    Embeddable rag = live rag minus chunks already tombstoned as
    near_duplicate (select_pending will never re-embed those).
    COUNT(*) of all vec rows counts tombstones and cannot hit 95% live.
    Fail closed on DB errors so a locked DB does not spawn a second writer.
    """
    try:
        uri = Path(DB).resolve().as_uri() + "?mode=ro"
        c = sqlite3.connect(uri, uri=True, timeout=20)
        try:
            names = _table_names(c)
            if "rag_chunks" not in names or "vector_chunks_semantic" not in names:
                return False
            rag = int(c.execute(
                "SELECT COUNT(*) FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"
            ).fetchone()[0] or 0)
            if rag <= 0:
                return False
            near = int(c.execute(
                "SELECT COUNT(DISTINCT chunk_id) FROM vector_chunks_semantic "
                "WHERE deleted_reason LIKE 'near_duplicate%'"
            ).fetchone()[0] or 0)
            denom = rag - near
            if denom <= 0:
                return False
            vec = int(c.execute(
                "SELECT COUNT(*) FROM vector_chunks_semantic "
                "WHERE deleted_at IS NULL"
            ).fetchone()[0] or 0)
            return (float(vec) / float(denom)) < P5_COVERAGE_TARGET
        finally:
            c.close()
    except Exception:
        return False


def embed_slot_busy():
    """True when a live embed.running owner holds the exclusive P5 slot."""
    flag = LED / "embed.running"
    if not flag.exists():
        return False
    rec: dict = {}
    try:
        rec = json.loads(flag.read_text(encoding="utf-8"))
        pid = int(rec.get("pid") or 0)
    except (OSError, ValueError, json.JSONDecodeError, UnicodeError):
        pid = 0
    if pid > 0:
        return _pid_alive(pid) and not _flag_reused(pid, rec)
    # Empty/unreadable flag: fail closed busy (do not second-writer).
    return True


def cycle():
    try:
        from clm_qnight_common import interactive_gate_active, wait_interactive_hold
        if interactive_gate_active():
            wait_interactive_hold()
            if interactive_gate_active():
                return "paused(interactive)"
    except Exception:
        pass
    if qsleep_active():
        return "paused(qsleep/qpause)"
    if mm and mm.job_running():
        return "paused(job)"
    n_distill = distill_pending()
    resume_partial = resume_pending()
    enrich = has_work()
    # New raw still needs a full distill pass. Metadata hunger (has_work) and a
    # leftover partial must NOT starve P5: live search sits ~65% while p1 never
    # drains (585k remaining / 2699s cap). Prefer a p5-only poll when the gap
    # exists and the embed slot is free.
    if n_distill:
        _recover_gen_circuit()
        _log("work found (distill_raw=%d resume_partial=%d) -> qnight low pass"
             % (n_distill, int(resume_partial)))
        outcome = run_qnight_low(with_qsleep=True)
        if outcome is None:
            _log("qnight writer admission deferred; skip post-dedup, retry next cycle")
            return "deferred(writer)"
        if not outcome:
            _log("qnight low pass failed; skip post-dedup and preserve failure")
            return "failed"
        _run_post_dedup()
        return "ran"
    if p5_coverage_pending():
        if embed_slot_busy():
            _log("p5 gap but embed slot busy; donot second-writer")
            return "paused(embed)"
        _log("p5 coverage gap -> p5-only poll")
        if not run_qnight_low(with_qsleep=False, p5_only=True):
            _log("p5 poll failed; preserve failure")
            return "failed"
        return "ran_p5"
    if enrich or resume_partial:
        _recover_gen_circuit()
        _log("work found (distill_raw=0 resume_partial=%d) -> qnight low pass"
             % int(resume_partial))
        outcome = run_qnight_low(with_qsleep=bool(resume_partial))
        if outcome is None:
            _log("qnight writer admission deferred; skip post-dedup, retry next cycle")
            return "deferred(writer)"
        if not outcome:
            _log("qnight low pass failed; skip post-dedup and preserve failure")
            return "failed"
        _run_post_dedup()
        return "ran"
    return "idle"


def _release_lock():
    try:
        if LOCK.exists():
            pid_in_lock = LOCK.read_text().strip()
            if pid_in_lock.split("|", 1)[0] == str(os.getpid()):
                LOCK.unlink(missing_ok=True)
    except Exception:
        pass


def main():
    if "--once" in sys.argv:
        cycle_result = cycle()
        print(json.dumps({"cycle": cycle_result, "qsleep_active": qsleep_active(),
                          "has_work": has_work(), "distill_pending": distill_pending(),
                          "p5_coverage_pending": p5_coverage_pending()}))
        return 1 if cycle_result == "failed" else 0
    if not singleton():
        print("another qnight resident running; exit")
        return
    _log("qnight resident start (poll %ss, qsleep_max %s)" % (POLL, QSLEEP_MAX))
    try:
        while True:
            try:
                cycle()
            except Exception as e:
                try:
                    from clm_lib.error_format import err_type_and_tail
                    _log("loop err: %s" % err_type_and_tail(e, 80))
                except ImportError:
                    _log("loop err: %s" % str(e)[:80])
            time.sleep(POLL)
    finally:
        # Only unlink lock if it still belongs to us (avoid stealing another resident's lock)
        _release_lock()


if __name__ == "__main__":
    raise SystemExit(main())
