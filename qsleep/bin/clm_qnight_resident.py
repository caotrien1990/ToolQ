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
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bin"))
# clm_lib (owner_state) is code, not data: resolve it from THIS install when
# CLAUDE_MEM_HOME names a home without bin/. Appended, so a real HOME/bin wins.
sys.path.append(str(Path(__file__).resolve().parents[2] / "bin"))
try:
    import mode_manager as mm
except Exception:
    mm = None
from _qbackend_shim import require_local  # noqa: E402
from clm_qnight_runner import _run_capture_tree  # noqa: E402
from clm_lib.runlock import owner_state  # noqa: E402

from qsleep.ledger.session_pause import active as session_pause_active, pause_active  # noqa: E402

LED = HOME / "qsleep" / "ledger"
LOCK = LED / "qnight_resident.lock"
PAUSE = LED / "qnight_pause.json"
SESSION_PAUSE = LED / "qnight_session_pause.json"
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


def _pid_alive(pid: int, record=None) -> bool:
    """Whether a lock owner may still be alive; only a PROVEN exit answers False.

    #47 follow-up: the tasklist copy here read a nonzero exit or empty output as
    "dead", so singleton() and qsleep_active() unlinked the lock of a LIVE
    resident / QSleep whenever tasklist itself failed. runlock.pid_state is the
    one tri-state probe; unknown (None) keeps the lock.

    #41 follow-up: a record naming the owner's birth (qsleep.lock carries
    create_time / written_at) also proves a REUSED pid gone. The bare pid probe
    read whatever process picked up a killed QSleep's number as the live owner,
    so the resident parked forever. runlock.owner_state is that one rule.
    """
    rec = record if isinstance(record, dict) else {}
    return owner_state(pid, rec.get("create_time"), rec.get("written_at")) is not False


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
    # pause_active reclaims only a dead QSleep session's claim; every user pause
    # still parks. A bare PAUSE.exists() kept a killed session's claim forever.
    if pause_active(PAUSE) or session_pause_active(SESSION_PAUSE):
        return True
    if not QSLOCK.exists():
        return False
    # Lock present: only treat as active if the holder is still alive. A stale
    # lock (holder crashed before _cleanup_kick_timeout unlinked it) would
    # otherwise pause the resident forever, so self-heal by reclaiming it.
    # The record's create_time/written_at let a REUSED pid read as gone too.
    try:
        data = json.loads(QSLOCK.read_text(encoding="utf-8"))
        pid = int(data.get("pid") or 0)
    except (OSError, ValueError, AttributeError, TypeError, json.JSONDecodeError, UnicodeError):
        data, pid = {}, 0
    if pid > 0 and _pid_alive(pid, data):
        return True
    try:
        QSLOCK.unlink(missing_ok=True)
        _log("cleared stale qsleep.lock (dead or reused pid=%d)" % pid)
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
    """Enrich work: distilled_points thieu metadata/confidence thap (P1 target).

    Fix-MQ 2026-09-23: hoi bang CHINH predicate cua p1 (_METADATA_PENDING),
    khong giu ban sao. Ban sao cu `id NOT IN (SELECT json_extract(...))` da
    lech khoi p1: khong loc NULL (mot payload '{}' dua NULL vao list -> predicate
    NULL cho MOI dong -> 0 viec trong khi p1 van thay backlog) va khong guard
    json_valid (payload hong -> raise -> False). Hai cau hoi "con viec metadata
    khong" phai co MOT matcher. LIMIT 1: chi can biet co/khong, khong can dem.
    """
    try:
        from clm_qtask_metadata import _METADATA_PENDING, _METADATA_PENDING_PARAMS
        uri = Path(DB).resolve().as_uri() + "?mode=ro"
        c = sqlite3.connect(uri, uri=True, timeout=20)
        try:
            row = c.execute("SELECT 1 FROM distilled_points dp WHERE "
                            + _METADATA_PENDING + " LIMIT 1",
                            _METADATA_PENDING_PARAMS).fetchone()
        finally:
            c.close()
        return row is not None
    except Exception as exc:
        _log("has_work error pid=%d db=%s: %s: %s" % (os.getpid(), DB, type(exc).__name__, exc))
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
        uri = Path(DB).resolve().as_uri() + "?mode=ro"
        c = sqlite3.connect(uri, uri=True, timeout=20)
        try:
            return distill_pending_count(c, deferred=deferred)
        finally:
            c.close()
    except Exception as exc:
        _log("distill_pending error pid=%d db=%s: %s: %s" % (os.getpid(), DB, type(exc).__name__, exc))
        return 0


def _pass_summary(out):
    """Runner summary = its LAST stdout line, parsed. {} when nothing is parsable."""
    try:
        summary = json.loads((out or "").strip().splitlines()[-1])
    except (ValueError, IndexError, AttributeError):
        return {}
    return summary if isinstance(summary, dict) else {}


def _summary_diagnostics(summary):
    """Name the failure fields of a pass, in a fixed short order.

    Returns "" for an empty/unparsable summary so the caller falls back to a raw tail.
    This exists because clm_qnight_runner.py prints its diagnostics BEFORE a `results`
    blob of unbounded size: ANY fixed-size tail of raw stdout shows the end of
    `results` and can never show the phase that failed. Reading the parsed keys is the
    only bounded log that cannot lose them.
    """
    if not summary:
        return ""
    parts = []
    for key in ("failed_at", "stopped_before", "failed_phases", "partial_phases",
                "deferred_phases", "incomplete", "error_name", "error", "detail",
                "state_publication", "result_record_error", "summary_oversize"):
        value = summary.get(key)
        if value is None or value is False or value == "" or value == [] or value == {}:
            continue
        if isinstance(value, list):
            names = []
            for item in value:
                if isinstance(item, dict):
                    names.append(str(item.get("phase") or item.get("name") or item))
                else:
                    names.append(str(item))
            value = ",".join(names)
        parts.append("%s=%s" % (key, str(value)[:200]))
    done = summary.get("done")
    if isinstance(done, list):
        parts.append("done=%d" % len(done))
    if not parts:
        # A parsable summary with no failure field is a real state, not a gap: say so
        # instead of returning "" and letting the caller print a misleading raw tail.
        parts.append("no_failure_fields")
    return " ".join(parts)

def run_qnight_low(with_qsleep=False, p5_only=False):
    """One pass, with one identity and spawn-time budget shared by both processes."""
    global _LAST_PASS_ACCOUNT
    from clm_lib.qnight_control import QNIGHT_PASS_TIMEOUT_SEC
    from clm_lib import qnight_accounting as qa
    from qsleep.state_io import read_json
    _LAST_PASS_ACCOUNT = None
    cmd = [PY, str(RUNNER), "--gpu-mode", "low"]
    if p5_only:
        cmd += ["--p5-only", "--skip-qsleep", "--qsleep-max", "0"]
    elif with_qsleep:
        cmd += ["--qsleep-max", str(QSLEEP_MAX)]
    else:
        cmd += ["--skip-qsleep", "--qsleep-max", "0"]
    if session_pause_active(SESSION_PAUSE):
        return None
    require_local("qnight")
    env = dict(os.environ)
    env["QSLEEP_MODEL_URL"] = "http://127.0.0.1:8088/v1/chat/completions"
    env["QSLEEP_DISTILL_BACKEND"] = "local"
    from clm_lib.qnight_launch import mint_pass
    spawned_at = time.time()
    start = time.monotonic()
    env = mint_pass(env, "resident", wall=spawned_at, mono=start)
    token, pass_id = env["QNIGHT_PASS_TOKEN"], env["QNIGHT_PASS_ID"]
    code, out, err, run_error = _run_capture_tree(
        cmd, timeout=QNIGHT_PASS_TIMEOUT_SEC, env=env, cwd=str(RUNNER.parent))
    elapsed = time.monotonic() - start
    record = read_json(STATE.parent / "qnight_pass_results" / (token + ".json"))
    valid = isinstance(record, dict) and record.get("token") == token
    final = valid and record.get("final") is not False and isinstance(record.get("summary"), dict)
    if final:
        source = "pass_record"
    else:
        summary = _pass_summary(out)
        if summary:
            if valid and not summary.get("owner_key"):
                summary = dict(summary, owner_key=qa.result_body(record).get("owner_key"))
            record = {"token": token, "run_id": pass_id, "summary": summary}
            source = "stdout"
        elif valid and record.get("final") is False:
            source = "pass_checkpoint"
        else:
            record, source = {}, "unavailable"
    summary = qa.result_body(record)
    has_final = bool(record) and record.get("final") is not False and isinstance(record.get("summary"), dict)
    # An unexpected nonzero exit with no final evidence is a crash, not a phase error.
    killed = bool(run_error) or (code not in (0, 3, 75) and not has_final)
    item = qa.account(LED, qa.load_book(LED), token, record, code, killed, spawned_at + elapsed,
                      source=source, run_id=pass_id, since=spawned_at, stdout=out, stderr=err,
                      snapshot=read_json(STATE), normal_post=not p5_only, run_error=run_error)
    _LAST_PASS_ACCOUNT = item
    diagnostic = _summary_diagnostics(summary) or (
        "cause=unknown stdout_tail=" + repr(out[-500:]) + " stderr_tail=" + repr(err[-500:]))
    _log("qnight pass %s RESULT=%s rc=%s elapsed=%.1fs %s summary_source=%s cause=%s alarms=%s"
         % (pass_id, item["outcome"], code, elapsed, diagnostic, source, item["cause"], item["alarms"]))
    if item["outcome"] in ("failed", "stalled_unhealthy") or (item["alarms"] and item["outcome"] not in ("deferred_phase", "collision")):
        return False
    if item["pending"] or item["outcome"] != "completed":
        return None
    return True


def _recover_gen_circuit():
    """Gen-gateway circuit reset is a cloud path. Pipeline stays local; no-op."""
    require_local("qnight")
    return


def _run_post_dedup():
    """Dedup + apply immediately AFTER a distill pass so template-dupes from the fresh
    output are merged in the same cycle. The in-pass P2 runs BEFORE qsleep, so it would
    otherwise lag one pass. Pure hash/token dedup (--no-llm) — no LLM/proxy dependency,
    incremental keyset scan (only new clusters)."""
    dedup_err = ""  # [4]
    dedup_err_truncated = False  # [4]
    dedup_err_bytes = 0  # [4]
    try:
        import tempfile  # [4] local import, inside try so an import failure still returns False
        with tempfile.TemporaryFile(mode="w+b") as err_f:  # [4] stderr to a temp file, not DEVNULL
            try:
                subprocess.run([PY, str(RUNNER.parent / "clm_qtask_dedup.py"),
                                "--no-llm", "--limit", "3000"],
                               cwd=str(RUNNER.parent), env=dict(os.environ), timeout=1800, check=True,
                               stdout=subprocess.DEVNULL, stderr=err_f,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0)
            finally:
                # [4] finally, not after run(): a TimeoutExpired still leaves a tail to read.
                err_f.seek(0, 2)
                dedup_err_bytes = err_f.tell()
                err_f.seek(max(0, dedup_err_bytes - 2048))
                dedup_err = err_f.read().decode("utf-8", "replace")
                dedup_err_truncated = dedup_err_bytes > 2048
        import urllib.request
        from _http_deadline import read_bounded, urlopen_deadline
        b = json.dumps({"candidate_type": "dedup_merge", "limit": 5000, "generation": _live_apply_generation()}).encode()
        deadline = time.monotonic() + 600.0
        req = urllib.request.Request(
            "http://127.0.0.1:8082/qjobs/apply_all", data=b,
            headers={"Content-Type": "application/json"})
        with urlopen_deadline(req, deadline) as resp:
            read_bounded(resp, deadline, 8 * 1024 * 1024, "APPLY_ALL_INVALID")
        return True
    except Exception as e:
        try:
            from clm_lib.error_format import err_type_and_tail
            reason = getattr(e, "reason", e)  # [1b] URLError wraps the OSError in .reason
            errno = getattr(reason, "errno", None)  # [1b]
            winerror = getattr(reason, "winerror", None)  # [1b]
            _log("post-dedup err pid=%d rc=%s errno=%s winerror=%s dedup_stderr_bytes=%d dedup_stderr_truncated=%s dedup_stderr_tail=%r: %s"  # [1b]+[4]
                 % (os.getpid(), getattr(e, "returncode", None), errno, winerror,
                    dedup_err_bytes, dedup_err_truncated, dedup_err, err_type_and_tail(e, 200)))
        except ImportError:
            _log("post-dedup err pid=%d: %s" % (os.getpid(), str(e)[:200]))
        return False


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


_PREFER_P5 = False
_LAST_RESUME_TOKEN = ""
_LAST_PASS_ACCOUNT = None


def _recover_passes():
    """Reconcile before admission, including an orphan that exited after startup."""
    from clm_lib import qnight_accounting as qa
    book = qa.load_book(LED)
    previous_debt = set(book["debt"])
    qa.sweep(LED, book, _log)
    new_pending = {token for token, debt in book["debt"].items()
                   if token not in previous_debt and debt.get("pending")}
    if qa.parked(LED, book, qa.singleton_owner(LED), time.time(), _log):
        return "paused(orphan)"
    if not qa.discharge(LED, book, _run_post_dedup, hold=new_pending):
        return "failed"
    return "deferred(state_publication)" if new_pending else None


def _run_cycle_pass(*, with_qsleep=False, p5_only=False):
    """Keep the legacy bool call contract; durable classification owns scheduling."""
    global _LAST_PASS_ACCOUNT
    from clm_lib import qnight_accounting as qa
    _LAST_PASS_ACCOUNT = None
    outcome = run_qnight_low(with_qsleep=with_qsleep, p5_only=p5_only)
    item = _LAST_PASS_ACCOUNT
    if item is None:
        # No pass opened (pause), or an older runner adapter still returns bool.
        if outcome is None:
            return "deferred(writer)"
        if not outcome or (not p5_only and not _run_post_dedup()):
            return "failed"
        return "ran_p5" if p5_only else "ran"
    kind = item["outcome"]
    if kind in ("failed", "stalled_unhealthy") or (item["alarms"] and kind not in ("deferred_phase", "collision")):
        return "failed"
    if item["pending"]:
        return "deferred(state_publication)"
    if not qa.discharge(LED, qa.load_book(LED), _run_post_dedup):
        return "failed"
    if kind == "completed":
        return "ran_p5" if p5_only else "ran"
    # Healthy soft budget/interrupt/defer never clear or increase failure history.
    return kind


def cycle():
    global _PREFER_P5
    recovery = _recover_passes()
    if recovery is not None:
        return recovery
    try:
        from clm_qnight_common import interactive_gate_active
        if interactive_gate_active():
            # Yield this tick; the outer scheduler owns polling and shutdown.
            return "paused(interactive)"
    except Exception:
        pass
    if qsleep_active():
        return "paused(qsleep/qpause)"
    if mm and mm.job_running():
        _log_job_wait()
        return "deferred(writer)"
    n_distill = distill_pending()
    resume_partial = resume_pending()
    enrich = has_work()
    # Alternate raw/full passes with P5 whenever both have work. Continuous
    # ingest must not starve embeddings; P5 must not starve new raw turns either.
    # _cycle_with_backoff persists the next lane across resident restarts.
    p5_pending = p5_coverage_pending()
    if n_distill and not (_PREFER_P5 and p5_pending):
        _PREFER_P5 = True
        _recover_gen_circuit()
        _log("work found (distill_raw=%d resume_partial=%d) -> qnight low pass"
             % (n_distill, int(resume_partial)))
        return _run_cycle_pass(with_qsleep=True)
    if p5_pending:
        # A blocked P5 lane consumes its turn too; its flag cannot pin scheduling.
        _PREFER_P5 = False
        if embed_slot_busy():
            _log("p5 gap but embed slot busy; donot second-writer")
            return "paused(embed)"
        _log("p5 coverage gap -> p5-only poll")
        return _run_cycle_pass(p5_only=True)
    if enrich or resume_partial:
        _recover_gen_circuit()
        _log("work found (distill_raw=0 resume_partial=%d) -> qnight low pass"
             % int(resume_partial))
        return _run_cycle_pass(with_qsleep=bool(resume_partial))
    return "idle"


def _release_lock():
    try:
        if LOCK.exists():
            pid_in_lock = LOCK.read_text().strip()
            if pid_in_lock.split("|", 1)[0] == str(os.getpid()):
                LOCK.unlink(missing_ok=True)
    except Exception:
        pass


def _cycle_with_backoff():
    """Fold each pass into retry state exactly once, including recovered orphans."""
    global _LAST_RESUME_TOKEN, _PREFER_P5
    import math
    from clm_lib.qnight_control import resume_token
    from clm_lib.qnight_accounting import load_book
    from qsleep.state_io import atomic_write_json
    path = LED / "resident_retry.json"
    try:
        state: dict = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        state = {"failures": 0, "next_retry_at": 0}
    if (not isinstance(state, dict) or type(state.get("failures")) is not int
            or not 0 <= state["failures"] <= 32
            or type(state.get("next_retry_at")) not in (int, float)
            or not math.isfinite(state["next_retry_at"]) or state["next_retry_at"] < 0):
        raise ValueError("RESIDENT_RETRY_STATE_INVALID")
    consumed = state.setdefault("accounted_passes", [])
    if not isinstance(consumed, list) or any(not isinstance(t, str) for t in consumed):
        raise ValueError("RESIDENT_RETRY_ACCOUNTING_INVALID")
    collisions = state.setdefault("collisions", 0)
    if type(collisions) is not int or collisions < 0:
        raise ValueError("RESIDENT_RETRY_ACCOUNTING_INVALID")
    _PREFER_P5 = state.get("prefer_p5") is True

    def save():
        state["prefer_p5"] = _PREFER_P5
        atomic_write_json(path, state)

    def failed(stamp):
        count = min(32, state["failures"] + 1)
        delay = min(3600, POLL * 2 ** min(count, 6))
        state.update(failures=count, next_retry_at=stamp + delay)
        _log("failed pass #%d; retry after %ss" % (count, delay))

    def fold():
        added = []
        for pass_token, item in load_book(LED)["applied"].items():
            if pass_token in consumed:
                continue
            if item["outcome"] == "collision":
                state["collisions"] = int(state.get("collisions", 0)) + 1
            elif item["outcome"] == "deferred_phase":
                pass
            elif item["outcome"] in ("failed", "stalled_unhealthy") or item["alarms"]:
                failed(float(item["accounted_at"]))
            elif item["outcome"] == "completed":
                state.update(failures=0, next_retry_at=0)
            consumed.append(pass_token)
            added.append(item)
        if added:
            save()
        return added

    recovery = _recover_passes()
    fold()
    try:
        token = resume_token(HOME)
    except (OSError, ValueError) as exc:
        _log("wake signal unreadable: %s" % str(exc)[:120])
        token = state.get("resume_token", "")
        if not isinstance(token, str):
            token = ""
    _LAST_RESUME_TOKEN = token
    if token and token != state.get("resume_token", ""):
        state["next_retry_at"] = 0
    state["resume_token"] = token
    save()
    if recovery is not None:
        if recovery == "failed":
            failed(time.time())
            save()
        return recovery
    now = time.time()
    if state["next_retry_at"] > now:
        state["next_retry_at"] = min(state["next_retry_at"], now + 3600)
        save()
        _log("deferred(backoff) failures=%d next_retry_at=%.3f next_poll_at=%.3f" %
             (state["failures"], state["next_retry_at"], now + POLL))
        return "deferred(backoff)"
    try:
        result = cycle()
    except Exception:
        added = fold()
        if not any(i["outcome"] in ("failed", "stalled_unhealthy") or (i["alarms"] and i["outcome"] not in ("deferred_phase", "collision")) for i in added):
            failed(time.time())
        save()
        raise
    added = fold()
    if result == "failed" and not any(i["outcome"] in ("failed", "stalled_unhealthy") or (i["alarms"] and i["outcome"] not in ("deferred_phase", "collision")) for i in added):
        failed(time.time())
    elif not added and result in ("ran", "ran_p5", "idle"):
        state.update(failures=0, next_retry_at=0)
    save()
    return result


def _log_job_wait():
    """Explain each blocked poll without treating a diagnostic read as authority."""
    now = time.time()
    blockers = []
    try:
        from qsleep.ledger.lease_manager import lease_expired
        from qsleep.state_io import read_json
        leases = LED / "cluster_leases"
        if leases.is_dir():
            for path in leases.glob("*.lease"):
                # Diagnostics must not veto the heartbeat's atomic replacement
                # on Windows: use the shared-delete reader, not Path.read_text.
                data = read_json(path)
                if not isinstance(data, dict):
                    blockers.append({"lease": path.name, "probe_error": "unavailable"})
                elif not lease_expired(data, now):
                    blockers.append({"lease": path.name, "run_id": data.get("run_id"),
                                     "pid": data.get("pid"),
                                     "expires_at": float(data.get("leased_at", 0))
                                     + float(data.get("ttl", 300))})
                if len(blockers) >= 8:
                    blockers.append({"more": True})
                    break
        for name in ("qsleep.lock", "bm25.running"):
            path = LED / name
            if path.exists():
                blockers.append({"marker": name})
    except (OSError, ValueError, TypeError, AttributeError, ImportError) as exc:
        blockers.append({"probe_error": type(exc).__name__})
    _log("deferred(writer) admission=job next_poll_at=%.3f blockers=%s" %
         (now + POLL, json.dumps(blockers or [{"reason": "unknown_or_changed"}])))


def main():
    if "--once" in sys.argv:
        _log("qnight resident start pid=%d at %s mode=once (poll %ss, qsleep_max %s)" % (os.getpid(), time.strftime("%Y-%m-%d %H:%M:%S"), POLL, QSLEEP_MAX))
        cycle_result = _cycle_with_backoff()
        print(json.dumps({"cycle": cycle_result, "qsleep_active": qsleep_active(),
                          "has_work": has_work(), "distill_pending": distill_pending(),
                          "p5_coverage_pending": p5_coverage_pending()}))
        return 1 if cycle_result == "failed" else 0
    if not singleton():
        print("another qnight resident running; exit")
        return
    _log("qnight resident start pid=%d at %s mode=daemon (poll %ss, qsleep_max %s)" % (os.getpid(), time.strftime("%Y-%m-%d %H:%M:%S"), POLL, QSLEEP_MAX))
    try:
        while True:
            try:
                cycle_result = _cycle_with_backoff()
                if cycle_result in ("budget_exhausted", "interrupted_progressing"):
                    continue
            except Exception as e:
                try:
                    from clm_lib.error_format import err_type_and_tail
                    _log("loop err: %s" % err_type_and_tail(e, 80))
                except ImportError:
                    _log("loop err: %s" % str(e)[:80])
            # Wake requests interrupt only the polling sleep, never an active pass.
            from clm_lib.qnight_control import resume_token
            deadline = time.monotonic() + POLL
            while time.monotonic() < deadline:
                try:
                    if resume_token(HOME) != _LAST_RESUME_TOKEN:
                        break
                except (OSError, ValueError) as exc:
                    _log("wake signal unreadable: %s" % str(exc)[:120])
                    time.sleep(max(0.0, deadline - time.monotonic()))
                    break
                time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    finally:
        # Only unlink lock if it still belongs to us (avoid stealing another resident's lock)
        _release_lock()


if __name__ == "__main__":
    raise SystemExit(main())
