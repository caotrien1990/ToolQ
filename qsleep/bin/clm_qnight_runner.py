#!/usr/bin/env python3
"""T14 Q-night runner: orchestrate P1->P2->P3->P4->QSleep tuan tu, pause-aware, state file.
P1-P4 = subprocess generator scripts; QSleep = local controller run over unprocessed raw_turn groups.
Usage: python clm_qnight_runner.py [--skip-qsleep] [--p2-llm] [--release-after]
       [--qsleep-max N] [--qsleep-max-audit-fails N] [--qsleep-hermes-timeout-sec N]
"""
import argparse, hashlib, json, math, os, subprocess, sys, threading, time, urllib.request
from pathlib import Path as _DeadlinePath
_deadline_here = str(_DeadlinePath(__file__).resolve().parent)
if _deadline_here not in sys.path:
    sys.path.insert(0, _deadline_here)
from _http_deadline import (  # noqa: E402
    install_begin_deadline,
    read_bounded,
    restore_begin_deadline,
    urlopen_deadline,
)
try:
    from http.client import HTTPConnection as _HTTPConnection
    _KEEPALIVE_AVAILABLE = True
except Exception:
    _KEEPALIVE_AVAILABLE = False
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
    """Send once: a missing response does not prove a mutating POST failed."""
    global _KA_CONN
    from urllib.parse import urlsplit
    from urllib.error import HTTPError
    if isinstance(timeout, bool) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("POST timeout must be finite and positive")
    deadline = time.monotonic() + float(timeout)
    parts = urlsplit(url)
    limit = 8 * 1024 * 1024
    host_match = (
        parts.scheme == "http"
        and parts.hostname == _KA_HOST[0]
        and int(parts.port or 80) == int(_KA_HOST[1])
    )
    if not _KEEPALIVE_AVAILABLE or not host_match:
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urlopen_deadline(req, deadline) as response:
                return read_bounded(response, deadline, limit, "RUNNER_RESPONSE_INVALID")
        except HTTPError as exc:
            closer = getattr(exc, "close", None)
            if callable(closer):
                closer()
            raise
    path = parts.path or "/"
    if parts.query:
        path += "?" + parts.query
    headers = {"Content-Type": "application/json", "Content-Length": str(len(body)),
               "Connection": "keep-alive"}
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("HTTP_REQUEST_DEADLINE")
    if _KA_CONN is None or _KA_CONN.sock is None:
        _ka_reset()
        _KA_CONN = _HTTPConnection(*_KA_HOST, timeout=remaining)  # type: ignore[possibly-unbound]
    else:
        try:
            if hasattr(_KA_CONN.sock, "getpeername"):
                _KA_CONN.sock.getpeername()
        except OSError:
            _ka_reset()
            _KA_CONN = _HTTPConnection(*_KA_HOST, timeout=remaining)  # type: ignore[possibly-unbound]
    _KA_CONN.timeout = remaining
    if _KA_CONN.sock is not None:
        try:
            _KA_CONN.sock.settimeout(remaining)
        except OSError:
            pass
    prev = install_begin_deadline(deadline)
    close_connection = False
    try:
        _KA_CONN.request("POST", path, body=body, headers=headers)
        response = _KA_CONN.getresponse()
        try:
            status, reason = response.status, response.reason
            response_headers = response.headers
            close_connection = (response.getheader("Connection") or "").lower() == "close"
            data = read_bounded(response, deadline, limit, "RUNNER_RESPONSE_INVALID")
        finally:
            response.close()
        if not 200 <= status < 300:
            raise HTTPError(url, status, reason, response_headers, None)
    except BaseException:
        _ka_reset()
        raise
    finally:
        restore_begin_deadline(prev)
    if close_connection:
        _ka_reset()
    return data


def _live_apply_generation() -> str:
    """GET :8082/health generation so apply_all does not refuse GENERATION_MISSING."""
    try:
        deadline = time.monotonic() + 5.0
        req = urllib.request.Request("http://127.0.0.1:8082/health", method="GET")
        with urlopen_deadline(req, deadline) as response:
            raw = read_bounded(response, deadline, 65536, "HEALTH_RESPONSE_INVALID")
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            return ""
        gen = str((data or {}).get("generation") or "").strip()
        if gen:
            return gen
    except Exception:
        pass
    # leftover-P0: fail closed. A PID is not a generation — live 14020 /health
    # has no field, so inventing os.getpid() caused GENERATION_MISMATCH.
    return ""
from datetime import datetime, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from clm_qnight_common import LEDGER, HOME, qpause_requested, wait_interactive_hold, interactive_gate_active


def _runner_interactive_checkpoint():
    """One bounded poll, then defer pending work instead of parking the pass."""
    if _PASS_FRAME is not None:
        phase = str(_runner_state().get("current") or "opening")
        return _wait_inprocess(phase, probe=lambda: "INTERACTIVE_READER_ACTIVE" if interactive_gate_active() else None)
    if not interactive_gate_active():
        return None
    waited = float(wait_interactive_hold(max_wait=1.0) or 0.)
    if not interactive_gate_active():
        return None
    return {"ok": False, "deferred": True, "retryable": True, "incomplete": True,
            "drained": False, "error_name": "WRITER_BUSY",
            "reason": "INTERACTIVE_READER_ACTIVE", "interactive_wait_seconds": waited}
# Fix-I 2026-08-20: A3 sweep can hoi 'chu so huu flag con song khong', khong chi mtime.
# Fix-U 2026-08-21: JOB_FLAGS de sweep dung CHUNG danh sach, khong hard-code lai.
from clm_qnight_common import _flag_pid as _qc_flag_pid, _proc_alive as _qc_proc_alive, _flag_owner as _qc_flag_owner, _flag_holder_gone as _qc_flag_holder_gone
from clm_qnight_common import JOB_FLAGS as _QC_JOB_FLAGS, other_job_running as _qc_other_job_running
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bin"))
from clm_lib.error_format import err_type_and_tail
_PASS_FRAME = None
from clm_lib.runlock import acquire_singleton_lock
from state_io import atomic_write_json, new_run_id, read_json, state_envelope, apply_derived
from _qbackend_shim import resolve_backend  # noqa: E402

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
                [str(candidate), "-c", "import numpy, psutil"],
                stdin=subprocess.DEVNULL, capture_output=True, text=True,
                timeout=90, creationflags=_hidden_process_flags(),
            )
        except subprocess.TimeoutExpired as exc:
            last_err = exc
            continue
        if probe.returncode != 0:
            raise RuntimeError(f"Semantic Python cannot import numpy, psutil: {candidate}")
        return str(candidate)
    raise RuntimeError(f"Semantic Python numpy, psutil probe timed out: {candidate} ({last_err})")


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
        return "oserror", "", str(exc), "kick_oserror:%s" % err_type_and_tail(exc, 160)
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
        normalized = dict(result)
        if os.environ.get("CLM_P3_DELTA", "0") == "1":
            from clm_lib.p3_candidates import qnight_checkpoint
            from clm_lib.p3_delta import Identity
            context = normalized.get("p3_checkpoint")
            try:
                if not isinstance(context, dict):
                    raise ValueError("checkpoint_context_missing")
                before = Identity(**context["before"])
                after = Identity(**context["after"])
                decision = qnight_checkpoint(
                    before, after, watermark=context["watermark"],
                    observed=context["observed"], remaining=normalized.get("remaining"),
                    errors=normalized["errors"], deferred=context["deferred"],
                    pass_local=normalized.get("pass_local"))
                normalized["p3_checkpoint_result"] = decision
                normalized["drained"] = decision["drained"]
                normalized["incomplete"] = decision["incomplete"]
                # A proposal only; existing durable checkpoint ownership stays with caller.
                normalized["p3_watermark"] = decision["watermark"]
            except (KeyError, TypeError, ValueError) as exc:
                normalized.update(drained=False, incomplete=True)
                normalized["p3_checkpoint_result"] = {
                    "status": "DEFERRED", "executed": False,
                    "reason": "checkpoint_context_invalid:" + type(exc).__name__}
        return normalized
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


_CAP_GRACE_SEC = 300


def _collect_done_progress(prog_file, spawn_wall):
    """WATCHDOG-FIX 2026-11-21 (§4.3): recover a DONE payload after SIGKILL.

    Returns a run_clusters-shaped dict ONLY when the progress file proves
    THIS child finished its cluster loop: running=False, a durable final
    path, no failed/error/lease_busy/deferred/paused flags, and updated_at
    at/after spawn (minus 1s clock skew). The freshness guard is essential:
    _reset_stale_terminal_state does not clear running/final, so a previous
    run's DONE record sits in the same file until the new run's first
    heartbeat. Anything else returns None and the caller keeps the err:
    string contract (ST02/S18 unchanged).
    """
    try:
        with open(prog_file, encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return None
    if not isinstance(data, dict) or data.get("running") is not False:
        return None
    if not data.get("final"):
        return None
    if any(data.get(k) for k in ("failed", "error", "lease_busy", "deferred", "paused")):
        return None
    raw_ts = data.get("updated_at")
    if raw_ts is None:
        return None
    try:
        ts = float(raw_ts)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(ts) or ts < spawn_wall - 1:
        return None
    payload = {k: data[k] for k in (
        "job", "clusters", "done", "skipped_processed", "candidates",
        "paused", "lease_busy", "incomplete", "finished", "final",
        "stopped_by_cap", "failed_clusters") if k in data}
    # Pre-fix DONE records lack "ok"; derive it from failed_clusters only.
    payload["ok"] = data.get("ok", not data.get("failed_clusters"))
    payload["completed"] = data.get("done", payload.get("clusters", 0))
    payload["_collected_after_hardcap"] = True
    return payload


def _run_with_watchdog(run_cmd, job_key, ledger_dir, stale_sec=1800, poll_sec=30, hard_cap_sec: float = 14400):
    """Watch progress while output is drained into bounded tails.

    Return contract (S18): rc!=0 + a parseable FAILURE phase payload on
    stdout -> the payload dict verbatim, annotated with ``_watchdog_rc``;
    rc!=0 + a success payload or unparseable stdout -> today's ``err:``
    string. A failure payload is one ``_phase_failed`` would fail.
    """
    watchdog_started = time.monotonic()
    prog_file = os.path.join(ledger_dir, "%s_progress.json" % job_key)
    # Fix-AAB 2026-08-23: truyen budget xuong CHINH PHASE (QNIGHT_PHASE_MAX_SEC,
    # doc boi QNightJob.cap_reached()). Truoc day watchdog chi biet mot cach dung
    # phase: _kill_process_tree() = SIGKILL, nen `finally: job.cleanup()` va
    # write_final() khong chay va MOI cluster da xong deu mat (p1_metadata
    # 2026-08-22: cat luc 3000s, retry#1 lam lai tu 54 cluster, 3 x 3000s roi
    # bao fail). Phase tu dung som hon watchdog _CAP_GRACE_SEC de kip ghi final
    # + don flag; hardcap cua watchdog giu nguyen lam net an toan cuoi cho
    # truong hop phase treo trong C-code (llama call) va khong kiem cap duoc.
    _env = dict(os.environ)
    _env["QNIGHT_PHASE_MAX_SEC"] = str(max(1, int(hard_cap_sec - min(_CAP_GRACE_SEC, hard_cap_sec * .1))))
    # Fix-MQ 2026-09-23: truyen luon MOC ma hard_deadline ben duoi dem tu do.
    # Khong co moc nay, phase dem cap tu luc vao vong lap (Fix-AAB) con
    # watchdog dem tu spawn: phan truoc vong lap dai hon _CAP_GRACE_SEC (p1
    # build_clusters 54-74 phut) la SIGKILL chac chan, final/cleanup mat het.
    _spawn_wall = time.time()
    _env["QNIGHT_PHASE_SPAWNED_AT"] = repr(_spawn_wall)
    try:
        proc, out_tail, err_tail, threads = _spawn_bounded(run_cmd, env=_env)
    except OSError as exc:
        return "err: popen_fail %s" % err_type_and_tail(exc, 160)
    last_ts = 0
    deadline = time.monotonic() + stale_sec
    hard_deadline = watchdog_started + hard_cap_sec
    while True:
        rc = proc.poll()
        if rc is not None:
            out, err = _finish_bounded(proc, out_tail, err_tail, threads)
            output = out.strip()
            err_tail_text = (err or out).strip()[-_CAPTURE_STDERR_LIMIT:]
            if rc != 0:
                # S18 (DEC-C18/DEC-G4): strict predicate, standalone — strip
                # + strict json.loads + dict + "ok" in payload + failure
                # shape. Stricter than _parse_json: no brace extraction, so
                # a truncated/embedded tail falls back to the err: string.
                try:
                    payload = json.loads(output)
                except (TypeError, ValueError, RecursionError):
                    payload = None
                if (isinstance(payload, dict) and "ok" in payload
                        and (payload.get("ok") is not True
                             or payload.get("error") is not None)):
                    payload["_watchdog_rc"] = rc
                    return payload
                return "err: exit=%s %s" % (rc, err_tail_text)
            return output or "ok: exit=0"
        try:
            with open(prog_file, encoding="utf-8") as f:
                data = json.load(f)
            ts = data.get("updated_at", 0)
            if isinstance(ts, str):
                try:
                    ts = float(ts)
                except ValueError:
                    parsed = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                    ts = (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
            if not isinstance(ts, bool) and isinstance(ts, (int, float)) and math.isfinite(ts) and ts > last_ts:
                last_ts = ts
                deadline = time.monotonic() + stale_sec
        except Exception:
            pass
        now = time.monotonic()
        if now >= deadline or now >= hard_deadline:
            _kill_process_tree(proc)
            _finish_bounded(proc, out_tail, err_tail, threads)
            # WATCHDOG-FIX 2026-11-21 (§4.3): the child may have finished
            # run_clusters (DONE progress on disk) and died in the post-DONE
            # bookkeeping tail before printing RESULT (pass 20261121T035731:
            # SIGKILL +16.615s after DONE, result discarded). Collect the
            # durable DONE payload instead of flattening it into an err:
            # string. The stale-guard inside rejects a PREVIOUS run's record.
            collected = _collect_done_progress(prog_file, _spawn_wall)
            if collected is not None:
                return collected
            # WATCHDOG-FIX 2026-11-21 (§4.5): label the deadline that actually
            # fired first (smaller absolute deadline), not "now > deadline":
            # when both are overdue the old ternary mislabeled hardcap as
            # stale_kill, and now == deadline fell to hardcap by accident.
            reason = ("hardcap_%ss" % hard_cap_sec if hard_deadline <= deadline
                      else "stale_kill_%ss" % stale_sec)
            return "err: watchdog %s (last_progress_ts=%s)" % (reason, last_ts)
        time.sleep(max(0.001, min(poll_sec, deadline - now, hard_deadline - now)))


MAX_HARDCAP_RETRY = 2

# Fix-1 2026-08-20: stale_sec 1800s la QUA NGAN cho p1_metadata. Mot cluster
# metadata = 100 diem x (~10s enrich + backoff 503 den 12s) co the vuot 30 phut
# ma khong sang cluster moi -> watchdog stale_kill mot phase DANG CHAY TOT (do
# dem 2026-08-19: log den 05:19:06 nhung last_progress_ts=04:48:53), va
# _run_phase_with_retry KHONG retry stale_kill nen ca phase chet oan. Ket hop
# voi heartbeat() giua cluster (Fix-A), moc nay chi con la net an toan cuoi.
_PHASE_STALE_SEC = {
    "p1_metadata": 5400,
    "p2_dedup": 3600,
    "p3_rerank": 3600,
    "p4_purge": 3600,
    "p4_precision": 120,
}
_DEFAULT_STALE_SEC = 1800
# Fix-K 2026-08-20: nguong coi qsleep_progress.json la orphan khi ban ghi KHONG co pid
# (ban ghi cu, truoc Fix-K). 5400s = bang p1_metadata, moc dai nhat trong he - de khong
# bao gio reset oan mot buoc qsleep dang chay cham. Ban ghi CO pid thi khong dung nguong
# nay: hoi tasklist truc tiep, chinh xac hon nhieu.
_QSLEEP_PROGRESS_STALE_SEC = 5400


def _writer_busy_reason(result):
    """Only structured admission refusal with no work is safe to retry."""
    payload = result
    if not isinstance(payload, dict):
        text = str(payload or "").strip()
        if text.startswith("err: exit="):
            parts = text.split(" ", 2)
            text = parts[2] if len(parts) == 3 else ""
        try:
            payload = json.loads(text)
        except (TypeError, ValueError):
            return None
    if not isinstance(payload, dict) or payload.get("ok") is not False:
        return None
    if any(payload.get(key) for key in (
            "candidates", "completed", "clusters", "applied", "attempted", "final", "errors")):
        return None
    reason = payload.get("skipped")
    if not isinstance(reason, str) or not reason.startswith("job_running:"):
        reason = payload.get("error") if payload.get("error_name") == "JOB_RUNNING" else None
    return reason if isinstance(reason, str) and reason.startswith("job_running:") else None


def _writer_wait_cap(lane):
    if _PASS_FRAME is None:
        return 300.
    key = "writer_wait_s" if lane == "subprocess" else "inprocess_wait_s"
    return float(_PASS_FRAME.metrics.get(key, _PASS_FRAME.metrics["writer_wait_s"]))


def _record_writer_wait(phase, start, censored, reason, lane):
    if _PASS_FRAME is None:
        return
    _PASS_FRAME.wait_events.append({"seconds": max(0., time.monotonic() - start),
                                   "censored": censored, "phase": phase,
                                   "reason": reason, "lane": lane})
    _checkpoint_pass(_runner_state())


def _writer_seconds_left(now):
    if _PASS_FRAME is None:
        return float("inf")
    budget = _PASS_FRAME.budget
    if _PASS_FRAME.close_started is None:
        return budget.left(now)
    closing_end = min(budget.origin + budget.soft + budget.reserve,
                      _PASS_FRAME.close_started + budget.reserve)
    return max(0., closing_end - now)


def _wait_inprocess(phase, probe=None):
    """Wait before admission, never replay a mutation whose result is unknown."""
    if _PASS_FRAME is None:
        return None
    if probe is None:
        def current_blocker():
            if interactive_gate_active():
                return "INTERACTIVE_READER_ACTIVE"
            try:
                return _qc_other_job_running("qnight", ledger=LEDGER,
                                             lock_dir=LEDGER.parent.parent / "locks")
            except Exception:
                return "writer_probe_unknown"
        probe = current_blocker
    start = time.monotonic()
    deadline = start + min(_writer_wait_cap("inprocess"), _writer_seconds_left(start))
    reason = probe()
    if not reason:
        return None
    while True:
        if qpause_requested():
            _record_writer_wait(phase, start, True, str(reason), "inprocess")
            return {"ok": True, "paused": True, "incomplete": True}
        left = min(deadline - time.monotonic(), _writer_seconds_left(time.monotonic()))
        if left <= 0:
            _record_writer_wait(phase, start, True, str(reason), "inprocess")
            return {"ok": False, "deferred": True, "retryable": True, "incomplete": True,
                    "drained": False, "error_name": "WRITER_BUSY", "reason": str(reason),
                    "wait_seconds": max(0., time.monotonic() - start)}
        time.sleep(min(5., left))
        next_reason = probe()
        if not next_reason and time.monotonic() < deadline:
            _record_writer_wait(phase, start, False, str(reason), "inprocess")
            return None
        reason = next_reason or reason


def _admitted_post(phase, url, body, timeout):
    admission = _wait_inprocess(phase)
    if admission:
        return json.dumps({**admission, "failed": 0}).encode()
    if _PASS_FRAME is not None:
        timeout = min(timeout, _writer_seconds_left(time.monotonic()))
        if timeout <= 0:
            return json.dumps({"ok": False, "deferred": True, "incomplete": True,
                               "failed": 0, "error_name": "WRITER_BUSY", "reason": "pass_budget_exhausted"}).encode()
    return _ka_post(url, body, timeout)


def _run_phase_with_retry(run_cmd, job_key, name, state_cb, hard_cap_sec: float = 14400., budget_left_cb=None):
    """Retry bounded writer admission separately from hardcap/model/SQLite errors."""
    stale_sec = _PHASE_STALE_SEC.get(name, _DEFAULT_STALE_SEC)
    attempts = []
    retries = 0
    hardcap_retries = 0
    busy_deadline = None
    wait_refund = 0.0  # WATCHDOG-FIX §4.6: accumulated admission-wait refund

    def budget_left():
        if budget_left_cb is None:
            return float("inf")
        try:
            value = float(budget_left_cb())
            return value if math.isfinite(value) else 0.0
        except Exception:
            return 0.0

    # Admission, child runtime and retries consume one monotonic phase wall.
    phase_deadline = time.monotonic() + max(0.0, min(float(hard_cap_sec), budget_left()))

    def remaining_phase():
        # WATCHDOG-FIX 2026-11-21 (§4.6, F-A2): admission wait is refunded to
        # BOTH the phase wall and the pass-remainder clamp, so a successful
        # wait never shrinks the next child's hardcap. The resident's outer
        # pass timeout still bounds the whole pass.
        return max(0.0, min(phase_deadline - time.monotonic(), budget_left() + wait_refund))

    while True:
        child_budget = remaining_phase()
        if child_budget < 1:
            return ({"ok": True, "stopped_by_cap": True, "incomplete": True,
                     "drained": False, "reason": "phase_budget_exhausted"}, retries, attempts)
        result = _run_with_watchdog(run_cmd, job_key, str(LEDGER),
                                   stale_sec=stale_sec, hard_cap_sec=child_budget)
        attempts.append(result)
        busy = _writer_busy_reason(result)
        if busy:
            if busy_deadline is None:
                busy_deadline = min(phase_deadline, time.monotonic() + _writer_wait_cap("subprocess"))
            episode_start, episode_reason = time.monotonic(), busy
            while True:
                if qpause_requested():
                    paused = {"ok": True, "paused": True, "incomplete": True,
                              "blocked_by": busy}
                    _record_writer_wait(name, episode_start, True, episode_reason, "subprocess")
                    return paused, retries, attempts
                remaining_wait = busy_deadline - time.monotonic()
                reserve = remaining_phase()
                if remaining_wait <= 0 or reserve <= 0:
                    pending = {"ok": False, "deferred": True, "retryable": True,
                               "incomplete": True, "drained": False,
                               "error_name": "WRITER_BUSY", "blocked_by": busy,
                               "reason": "writer_wait_budget_exhausted"}
                    _record_writer_wait(name, episode_start, True, episode_reason, "subprocess")
                    attempts.append(pending)
                    return pending, retries, attempts
                state_cb({"current": name, "waiting_for_writer": busy,
                          "retry": "%s:writer#%d" % (name, retries + 1)})
                time.sleep(max(0.001, min(5.0, remaining_wait, reserve)))
                if qpause_requested():
                    continue
                # Probe the existing guards without claiming/reclaiming any lock.
                # A race after this probe is checked again by the phase itself.
                try:
                    blocker = _qc_other_job_running(job_key, ledger=LEDGER,
                                                   lock_dir=LEDGER.parent.parent / "locks")
                except Exception:
                    blocker = "probe_unknown"
                if blocker:
                    busy = str(blocker)
                    continue
                # Reuse only what remains; waiting never reserves a second full phase.
                if time.monotonic() >= busy_deadline or remaining_phase() <= 0:
                    continue
                state_cb({"current": name, "waiting_for_writer": None,
                          "retry": "%s:writer#%d" % (name, retries + 1)})
                _record_writer_wait(name, episode_start, False, episode_reason, "subprocess")
                # WATCHDOG-FIX 2026-11-21 (§4.6, F-A2): admission wait must not
                # consume the child hardcap. Refund the waited seconds to the
                # phase wall AND relax the pass-remainder clamp by the same
                # amount, so the next child gets the budget it would have had
                # without the wait (incident counterfactual: 188.485s wait ->
                # ~205s of post-DONE room instead of 16.6s). The refund equals
                # real wait time (<= writer_wait_cap per episode); the
                # resident's outer pass timeout still bounds everything.
                _waited = max(0.0, time.monotonic() - episode_start)
                phase_deadline += _waited
                wait_refund += _waited
                retries += 1
                break
            continue
        if "watchdog hardcap" in str(result) and hardcap_retries < MAX_HARDCAP_RETRY:
            if remaining_phase() <= 0:
                exhausted = "err: watchdog hardcap_budget_exhausted (left=%.0fs)" % remaining_phase()
                attempts.append(exhausted)
                return exhausted, retries, attempts
            hardcap_retries += 1
            retries += 1
            state_cb({"retry": "%s#%d" % (name, hardcap_retries), "current": name})
            continue
        return result, retries, attempts

def _cleanup_kick_timeout(qroot, raw_ids, reason):
    """A timed-out child is not proof that any current lock/lease belongs to it.

    The prior prefix glob could remove raw-10 or raw-1-2 while handling raw-1.
    Leave ownership files and progress intact. The next admission/wake performs
    its normal owner/expiry checks, including leases created after the timeout.
    """
    return {"cleanup_deferred": True, "reason": reason, "raw_ids": list(raw_ids),
            "ledger": str(qroot / "ledger"),
            "next_action": "owner_checked_admission_and_expired_lease_recovery"}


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
    # QNIGHT_QREMER400 fix 3: capacity faults are backend-transient, never
    # invalid data, even when only the reason text survives (no kind).
    "exceed_context_size", "api_context_exceeded", "backend_capacity",
    "context size",
)
# model output invalid / json_corrupt -> retry gioi han MAX_INVALID_ATTEMPTS lan
# xuyen run roi quarantine (loi nay thuong lap lai voi cung raw -> vo han neu khong chan).
_INVALID_REASONS = (
    "json_corrupt", "invalid_json", "json_error", "parse", "malformed",
    "invalid_phase_result", "invalid output", "schema", "empty_phase_result",
    "no_converge", "no_approved", "self_log",
)
MAX_INVALID_ATTEMPTS = 3
# QNIGHT_QREMER400 fix 4: stop the qsleep phase after this many CONSECUTIVE
# backend-capacity faults (deterministic 400s) instead of burning the budget.
try:
    _CAPACITY_BREAKER_LIMIT = max(1, int(os.environ.get("QSLEEP_CAPACITY_BREAKER", "3")))
except (TypeError, ValueError):
    _CAPACITY_BREAKER_LIMIT = 3
# fix 3: backend-capacity defers retry soon; they are not bad data.
try:
    _BACKEND_DEFER_SEC = max(60, int(os.environ.get("QSLEEP_BACKEND_DEFER_SEC", "900")))
except (TypeError, ValueError):
    _BACKEND_DEFER_SEC = 900


def _classify_reason(reason):
    r = str(reason or "").lower()
    if any(k in r for k in _INVALID_REASONS):
        return "invalid"
    if any(k in r for k in _RECOVERABLE_REASONS):
        return "recoverable"
    # leftover-P1: unknown quality-fail stays bounded-invalid.
    # Transient tokens stay recoverable. Unknown leftovers are no longer unbounded.
    return "invalid"


_RETRY_KINDS = ("recoverable", "invalid", "backend")


def _retry_kind(reason, kind=None):
    """The ONE answer to 'retry or charge toward quarantine?'.
    A producer that knows the fault type (kick_qsleep.retry_kind, a stored
    ledger kind) wins; the reason text is only guessed when it said nothing.
    Guessing first quarantined raw groups for a dead wire (FIX_TOOLQ_1809 #44)."""
    return kind if kind in _RETRY_KINDS else _classify_reason(reason)


def _kick_timeout_entries(path):
    """Count actual kicks per exact raw-id set. Other recoverable faults share attempt_count."""
    counts = {}
    try:
        stream = open(path, encoding="utf-8")
    except FileNotFoundError:
        return counts
    with stream:
        for line in stream:
            try:
                entry = json.loads(line)
                reason = str(entry["reason"]).lower()
                if "kick_timeout" not in reason or _classify_reason(reason) != "recoverable":
                    continue
                key = frozenset(int(i) for i in entry["raw_ids"])
            except (KeyError, TypeError, ValueError):
                continue
            if key:
                counts[key] = counts.get(key, 0) + 1
    return counts


def _prior_attempts(path, raw_ids, reason, kind=None):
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
    kind = _retry_kind(reason, kind)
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
            # Compare by normalized kind, not by the full dynamic reason text;
            # a record that stored its kind keeps that verdict (#44).
            if _retry_kind(d.get("reason"), d.get("kind")) != kind:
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


def _defer_group(path, raw_ids, reason, cooldown_sec=86400, kind=None, *, context=None):
    """WS2 2026-08-06: bounded retry / quarantine.
    - recoverable: append nhu cu, cooldown 86400, khong cap so lan.
    - invalid (json_corrupt v.v.): dem attempt xuyen run; sau MAX_INVALID_ATTEMPTS
      -> quarantine (next_retry_at = +inf tuong duong: dung next_retry_at rat xa +
      co quarantined=1 de resident/runner khong bao gio chon lai), khong append vo han.
    Entry cu thieu attempt_count mac dinh attempt=1.
    ``kind`` is the producer's type-based verdict; the reason text only decides
    when the producer gave none (FIX_TOOLQ_1809 #44)."""
    try:
        context = context if isinstance(context, dict) else {}
        kind = _retry_kind(reason, kind)
        if kind == "backend":
            # QNIGHT_QREMER400 fix 3: a capacity wall is the backend's fault,
            # not the group's; short cooldown, never the 24h invalid quarantine.
            cooldown_sec = min(cooldown_sec, _BACKEND_DEFER_SEC)
        prior, first_failed = _prior_attempts(path, raw_ids, reason, kind=kind)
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
            # Prospective producer evidence only: historical time windows cannot
            # prove which endpoint failed. Group retries and HTTP retries differ.
            "run_id": _RUN_ID,
            "attempt_id": context.get("attempt_id"),
            "stage": context.get("stage") or "qsleep.cluster",
            "endpoint": context.get("endpoint"),
            "request_id": context.get("request_id"),
            "request_attempt": context.get("request_attempt"),
        }
        if "kick_timeout" in str(reason).lower() and _classify_reason(reason) == "recoverable":
            kicks = _kick_timeout_entries(path).get(frozenset(int(i) for i in raw_ids), 0) + 1
            rec["kick_timeout_count"] = kicks
            if kicks >= 3:
                rec["manual_review"] = "kick_timeout_limit"
        if kind == "invalid" and attempt >= MAX_INVALID_ATTEMPTS:
            rec["quarantined"] = 1
            # Push next_retry_at far out so neither the resident's deferred filter
            # nor the runner's _load_deferred_raw ever treats it as retryable again;
            # the quarantined flag is the durable marker for compact/manual review.
            rec["next_retry_at"] = now + 10 * 365 * 86400
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception as exc:
        raise RuntimeError("FAILED_GROUP_LEDGER_WRITE: " + str(path)) from exc


_RUN_ID = None


_STATE_LOCK = threading.RLock()
_RUNNER_SOURCE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()

# Only publication contention is recoverable. The journal is a durable fallback,
# not a replacement for the authoritative failure/quarantine ledger.
_STATE_PENDING = None
_STATE_RECOVERY_CHECKED = False
_STATE_PUBLICATION = {}


def _state_error_record(exc, step):
    from state_io import utc_now
    return {"timestamp": utc_now(), "step": getattr(exc, "state_io_step", step),
            "operation": step, "path": getattr(exc, "state_io_path", str(STATE)),
            "run_id": _RUN_ID, "winerror": getattr(exc, "winerror", None),
            "error": err_type_and_tail(exc, 500)}


def _state_revision(state):
    return hashlib.sha256(json.dumps(state, sort_keys=True,
                                    ensure_ascii=False).encode("utf-8")).hexdigest()


def _runner_state():
    """Recover the last unpublished snapshot, never silently resume stale progress."""
    global _STATE_PENDING, _STATE_RECOVERY_CHECKED, _STATE_PUBLICATION
    if _STATE_PENDING is not None:
        return json.loads(json.dumps(_STATE_PENDING))
    published = read_json(STATE) or {}
    if _STATE_RECOVERY_CHECKED:
        return published
    journal = STATE.with_suffix(".write_events.jsonl")
    last = None
    try:
        from state_io import _open_json_reader
        with _open_json_reader(journal) as source:
            # History is append-only evidence; recovery reads only the last record.
            source.seek(0, os.SEEK_END)
            pos = source.tell()
            chunks = []
            while pos:
                size = min(pos, 65536)
                pos -= size
                source.seek(pos)
                chunk = source.read(size)
                if not chunks:
                    chunk = chunk.rstrip(b"\r\n")
                    if not chunk:
                        continue
                split = chunk.rfind(b"\n")
                if split >= 0:
                    chunks.append(chunk[split + 1:])
                    break
                chunks.append(chunk)
            if chunks:
                last = json.loads(b"".join(reversed(chunks)))
    except FileNotFoundError:
        pass
    except (OSError, ValueError) as exc:
        raise RuntimeError("STATE_RECOVERY_JOURNAL_INVALID: " + str(journal)) from exc
    if last is not None:
        if (not isinstance(last, dict) or last.get("event") != "state_write_deferred"
                or not isinstance(last.get("snapshot"), dict) or not last.get("event_id")):
            raise RuntimeError("STATE_RECOVERY_JOURNAL_INVALID: " + str(journal))
        marker = published.get("state_publication") or {}
        if marker.get("event_id") != last["event_id"]:
            # A crash before publication is recoverable only while the published
            # base is unchanged. An external conflicting write is not ours to erase.
            if _state_revision(published) != last.get("base_revision"):
                raise RuntimeError("STATE_RECOVERY_CONFLICT: " + str(journal))
            _STATE_PENDING = last["snapshot"]
            _STATE_PUBLICATION = dict(_STATE_PENDING["state_publication"])
            print("qnight_state_recovered: " + json.dumps({
                "event_id": last["event_id"], "path": str(journal),
                "run_id": _STATE_PENDING.get("run_id")}), file=sys.stderr, flush=True)
        else:
            _STATE_PUBLICATION = dict(marker)
    _STATE_RECOVERY_CHECKED = True
    return json.loads(json.dumps(_STATE_PENDING)) if _STATE_PENDING is not None else published


def _publish_state(state):
    """Bounded sharing retries; persist an exact snapshot before containing a loss."""
    global _STATE_PENDING, _STATE_PUBLICATION
    if _STATE_PUBLICATION:
        state["state_publication"] = dict(_STATE_PUBLICATION, pending=False)
    event = None
    for attempt in range(3):
        try:
            atomic_write_json(STATE, state)
            _STATE_PENDING = None
            if _STATE_PUBLICATION:
                _STATE_PUBLICATION = dict(state["state_publication"])
            return True
        except OSError as exc:
            # ERROR_ACCESS_DENIED can be a real ACL failure, not a sharing veto.
            if getattr(exc, "winerror", None) not in (32, 33):
                raise
            if attempt < 2:
                time.sleep(0.05 * (attempt + 1))
                continue
            event = _state_error_record(exc, "state_publish")
    assert event is not None  # Successful publication returned inside the loop.
    event_id = os.urandom(16).hex()
    journal = STATE.with_suffix(".write_events.jsonl")
    publication = {"pending": True, "failures": int(_STATE_PUBLICATION.get("failures", 0)) + 1,
                   "event_id": event_id, "journal": str(journal)}
    state["state_publication"] = publication
    event.update(event="state_write_deferred", event_id=event_id,
                 base_revision=_state_revision(read_json(STATE) or {}), snapshot=state)
    try:
        journal.parent.mkdir(parents=True, exist_ok=True)
        with open(journal, "a", encoding="utf-8", newline="\n") as target:
            target.write(json.dumps(event, ensure_ascii=False) + "\n")
            target.flush()
            os.fsync(target.fileno())
    except OSError as exc:
        raise RuntimeError("STATE_RECOVERY_JOURNAL_FAILED: " + str(journal)) from exc
    _STATE_PENDING = json.loads(json.dumps(state))
    _STATE_PUBLICATION = publication
    diagnostic = {key: value for key, value in event.items() if key != "snapshot"}
    print("qnight_state_write_deferred: " + json.dumps(diagnostic),
          file=sys.stderr, flush=True)
    return False


def _pass_record(summary, *, final):
    """Same publication diagnostics and identity for checkpoints and final records."""
    if _STATE_PUBLICATION:
        summary = dict(summary, state_publication=dict(_STATE_PUBLICATION))
    from state_io import utc_now
    stamp = (datetime.fromtimestamp(_PASS_FRAME.epoch(time.monotonic()), timezone.utc).isoformat()
             if _PASS_FRAME is not None else utc_now())
    return {"token": os.environ.get("QNIGHT_PASS_TOKEN", ""), "run_id": _RUN_ID,
            "pid": os.getpid(), "timestamp": stamp, "final": final,
            "launcher": os.environ.get("QNIGHT_PASS_SOURCE") or "cli",
            "summary" if final else "evidence": summary}

def _checkpoint_pass(state):
    if _PASS_FRAME is None or _PASS_FRAME.sealed is not None:
        return
    token = os.environ.get("QNIGHT_PASS_TOKEN", "")
    if not token:
        return
    if len(token) != 32 or any(c not in "0123456789abcdef" for c in token):
        raise ValueError("QNIGHT_PASS_TOKEN_INVALID")
    evidence = _PASS_FRAME.evidence(state)
    atomic_write_json(STATE.parent / "qnight_pass_results" / (token + ".json"),
                      _pass_record(evidence, final=False))


def _seal_budget(phase, phase_result=None):
    """Publish immutable budget outcome before any closing apply can be interrupted."""
    if _PASS_FRAME is None or _PASS_FRAME.sealed is not None:
        return
    summary = dict(_runner_state())
    summary.update(ok=not bool(summary.get("failed_phases")), incomplete=True,
                   outcome="budget_exhausted", running=False, finished=False)
    summary["done"] = list(summary.get("done") or [])
    summary["results"] = dict(summary.get("results") or {})
    existing = summary["results"].get(phase)
    started = phase_result is not None or (isinstance(existing, dict) and not existing.get("carried_from_pass"))
    summary["partial_phases"] = list(summary.get("partial_phases") or [])
    if started:
        if phase not in summary["done"]:
            summary["done"].append(phase)
        if not any(p.get("phase") == phase for p in summary["partial_phases"] if isinstance(p, dict)):
            summary["partial_phases"].append({"phase": phase, "stopped_by_cap": True})
    else:
        summary["stopped_before"] = phase
    if phase_result is not None:
        summary["results"][phase] = phase_result
    summary = _PASS_FRAME.evidence(summary)
    from clm_lib.qnight_pass import classify
    summary["outcome"] = classify({"final": True, "summary": summary}, 0)[0]
    _emit_result(json.dumps(summary))
    # Freeze only AFTER the result was successfully published (or no-token stdout).
    _PASS_FRAME.close_started = time.monotonic()
    _PASS_FRAME.sealed = summary


def _emit_result(encoded):
    """A per-invocation result record survives bounded stdout capture and stderr noise."""
    if _PASS_FRAME is not None and _PASS_FRAME.sealed is not None:
        return
    summary = json.loads(encoded)
    if _PASS_FRAME is not None:
        prior = _runner_state()
        for key in ("failed_phases", "error_name", "results"):
            if key not in summary and prior.get("run_id") == _RUN_ID and key in prior:
                summary[key] = prior[key]
        summary = _PASS_FRAME.evidence(summary)
    if _STATE_PUBLICATION:
        summary["state_publication"] = dict(_STATE_PUBLICATION)
    token = os.environ.get("QNIGHT_PASS_TOKEN", "")
    if not token:
        print(json.dumps(summary, ensure_ascii=False), flush=True)
        return
    if len(token) != 32 or any(c not in "0123456789abcdef" for c in token):
        raise ValueError("QNIGHT_PASS_TOKEN_INVALID")
    path = STATE.parent / "qnight_pass_results" / (token + ".json")
    # Shared publisher uses the same envelope for checkpoints and final results.
    record = _pass_record(summary, final=True)
    # This file is unique to the invocation, so no progress poll can veto replacing it.
    compact = {key: value for key, value in summary.items() if key != "results"}
    compact["results_omitted"] = "results" in summary
    publication_error = None
    try:
        atomic_write_json(path, record)
        compact["result_record"] = str(path)
    except OSError as exc:
        compact["result_record_error"] = err_type_and_tail(exc, 300)
        print("qnight_result_record_failed: " +
              json.dumps(_state_error_record(exc, "pass_result_publish")),
              file=sys.stderr, flush=True)
        if summary.get("incomplete") and summary.get("outcome") in ("budget_exhausted", "stalled_unhealthy", "failed"):
            publication_error = exc
    if len(json.dumps(compact, ensure_ascii=False).encode("utf-8")) > 12000:
        compact = {"ok": summary.get("ok"), "summary_oversize": True,
                   "token": token, "run_id": _RUN_ID, "owner_key": summary.get("owner_key"),
                   "failed_at": str(summary.get("failed_at") or "")[:256],
                   "error": str(summary.get("error") or "")[:512],
                   "result_record": compact.get("result_record"),
                   "result_record_error": compact.get("result_record_error"),
                   "state_publication": summary.get("state_publication")}
    print(json.dumps(compact, ensure_ascii=False), flush=True)
    if publication_error is not None:
        raise publication_error


def _heartbeat_once():
    """Refresh this runner's liveness only; never progress or watchdog deadlines."""
    with _STATE_LOCK:
        state = _runner_state()
        worker = state.get("current_worker")
        if (not _RUN_ID or not state.get("running") or state.get("status") != "running"
                or state.get("run_id") != _RUN_ID or not isinstance(worker, dict)
                or worker.get("pid") != os.getpid() or worker.get("run_id") != _RUN_ID):
            return False
        stamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        state["heartbeat_at"] = stamp
        state["heartbeat_kind"] = "runner_liveness"
        state["current_worker"] = {**worker, "heartbeat_at": stamp}
        if _STATE_PENDING is not None:
            return _publish_state(state)
        atomic_write_json(STATE, state)
        return True


class _RunnerHeartbeat:
    """One owned thread for a CLI run; terminal writes share the same lock."""

    def __init__(self, interval=15.0):
        self.interval = max(0.005, float(interval))
        self.stop = threading.Event()
        self.thread = None

    def __enter__(self):
        def beat():
            reported = False
            while not self.stop.wait(self.interval):
                try:
                    _heartbeat_once()
                    reported = False
                except Exception as exc:
                    if not reported:
                        print("qnight_heartbeat_write_failed: " +
                              json.dumps(_state_error_record(exc, "heartbeat_publish")),
                              file=sys.stderr, flush=True)
                        reported = True
        self.thread = threading.Thread(target=beat, name="qnight-runner-heartbeat", daemon=True)
        self.thread.start()
        return self
    def __exit__(self, *exc):
        self.stop.set()
        if self.thread is not None:
            self.thread.join(timeout=5)
            if self.thread.is_alive():
                print("qnight_heartbeat_stop_timeout", file=sys.stderr, flush=True)


def _state(d):
    with _STATE_LOCK:
        return _write_state(d)


def _write_state(d):
    global _RUN_ID
    previous = _runner_state()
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
    new_pass = previous.get("run_id") != _RUN_ID
    if new_pass:
        merged["results"] = _carry_results(previous)
    if new_pass or running or d.get("finished"):
        # A resumed/completed run must not inherit terminal flags from an earlier stop.
        for key in ("failed", "failed_at", "error", "finished", "finished_at",
                    "paused", "stopped_before", "partial", "incomplete",
                    "top_level_exception", "error_name", "detail", "model_state", "deferred"):
            merged.pop(key, None)
    if new_pass or d.get("current") == "start" or d.get("finished"):
        # Failure diagnostics describe one pass. Keeping them across a resumed
        # partial pass makes the live UI blame an already-successful old phase.
        for key in ("last_failed", "failed_phases", "phase_error", "deferred_phases", "waiting_for_writer"):
            merged.pop(key, None)
    merged.update(d)
    try:
        merged["model_routing"] = {
            "qnight": _read_pipeline_config("qnight", persist_migration=True),
            "qsleep": _read_pipeline_config("qsleep", persist_migration=True),
        }
        merged.pop("model_routing_error", None)
    except Exception as exc:
        merged["model_routing_error"] = err_type_and_tail(exc, 240)
    merged.update(state_envelope(
        _RUN_ID, phase, status,
        started_at=(previous.get("started_at") if previous.get("run_id") == _RUN_ID else None)
                   or d.get("started") or time.time(),
        terminal_reason=(d.get("error") or d.get("failed_at") or d.get("stopped_before")
                         or (status if status != "running" else None)),
    ))
    if status == "running":
        merged["current_worker"] = {
            "pid": os.getpid(),
            "run_id": _RUN_ID,
            "phase": phase,
            "heartbeat_at": merged.get("heartbeat_at"),
            "loaded_source_sha256": _RUNNER_SOURCE_SHA256,
        }
        merged["pid"] = os.getpid()
        merged["running"] = True
    else:
        _cw = merged.get("current_worker") if isinstance(merged.get("current_worker"), dict) else {}
        # last_result must describe THIS pass. _carry_results() tags every phase result
        # inherited from an earlier pass, so split on that tag instead of republishing
        # the whole accumulator -- otherwise a phase that did not run here is reported
        # as this pass's outcome (measured: a 2026-09-21 p2_dedup failure reappeared in
        # every later pass report). carried_phases keeps the inherited names visible so
        # the split is auditable rather than a silent drop.
        _all_results = merged.get("results")
        if isinstance(_all_results, dict):
            _ran_results = {key: value for key, value in _all_results.items()
                            if not (isinstance(value, dict) and value.get("carried_from_pass"))}
            _carried_names = sorted(key for key in _all_results if key not in _ran_results)
        else:
            _ran_results, _carried_names = _all_results, []
        merged["last_result"] = {
            "run_id": _RUN_ID,
            "phase": phase,
            "results": _ran_results,
            "carried_phases": _carried_names,
            "finished_at": merged.get("finished_at") or merged.get("updated_at"),
            "status": status,
            "pid": (_cw or {}).get("pid") or merged.get("pid"),
        }
        merged["current_worker"] = None
        merged["running"] = False
    _publish_state(merged)
    if _PASS_FRAME is not None:
        _PASS_FRAME.observe(merged, time.monotonic())
        _checkpoint_pass(merged)


def _carry_results(previous):
    """Copy prior-pass phase results forward, TAGGED with the pass that produced them.

    A resume reuses the prior run_id on purpose, so run_id can never separate "this
    phase ran in this pass" from "this phase ran two passes ago and was inherited".
    Measured 2026-09-23: p2_dedup last executed 2026-09-21 21:47:50, yet its result
    block was republished in the report of every pass after it, so a two-day-old
    cluster failure read as a fresh per-pass failure and sent the diagnosis to the
    wrong phase. The marker therefore has to live on each ENTRY, not on the run.

    A phase that really runs this pass overwrites its entry through _state(), which
    drops the tag -- so the absence of carried_from_pass is the honest "ran here"
    signal, and setdefault keeps the FIRST (true) pass when an entry is carried more
    than once.
    """
    prior = previous.get("results") or {}
    if not isinstance(prior, dict):
        return {}
    stamp = (previous.get("updated_at") or previous.get("updated")
             or previous.get("started_at") or previous.get("started"))
    carried = {}
    for phase, value in prior.items():
        if isinstance(value, dict):
            entry = dict(value)
            entry.setdefault("carried_from_pass", stamp or "unknown")
            carried[phase] = entry
        else:
            # Legacy non-dict result: tagging it would change its type, so keep it
            # verbatim. carried_phases in last_result cannot name it -- that gap is
            # deliberate and visible, not silent.
            carried[phase] = value
    return carried


def _reopen_phases(previous):
    """Phases that must run again even though the previous pass marked them done.

    Legacy rule: any phase stopped by its per-phase cap (partial_phases entries
    with stopped_by_cap). F3 fix A (PURGE_F3_INVESTIGATION_REPORT_OPE_20261125,
    approved separately 2026-11-26): p4_purge ALSO reopens when its last result
    is ok=True but drained=False -- the purge window can end without a cap stop
    while remaining > 0 (steady-state backlog). The cap-only rule left p4_purge
    in done forever and _carry_results republished the stale result every pass
    (measured: purge idled 13 days 08->21/11 and ~19h on 25/11, remaining 60909).
    Scope discipline: p4_purge ONLY -- p2_dedup has the same warehouse shape but
    a heavier window and is deliberately excluded (own budget review). A result
    without a drained key keeps legacy behavior (fail-safe on old/foreign result
    shapes); ok=False belongs to failed_phases handling, not this rule. The
    carried_from_pass tag marks provenance and must not mask incompleteness.
    """
    if not isinstance(previous, dict):
        return set()
    reopen = set()
    partials = previous.get("partial_phases") or []
    if isinstance(partials, list):
        for entry in partials:
            if isinstance(entry, dict) and entry.get("stopped_by_cap"):
                phase = entry.get("phase")
                if isinstance(phase, str):
                    reopen.add(phase)
    results = previous.get("results")
    if isinstance(results, dict):
        p4 = results.get("p4_purge")
        if isinstance(p4, dict) and p4.get("ok") is True and p4.get("drained") is False:
            reopen.add("p4_purge")
    return reopen

def _parse_json(txt):
    try:
        a = txt.index("{"); b = txt.rindex("}") + 1
        return json.loads(txt[a:b])
    except Exception:
        return {'raw': (txt or '')[-120:]}


def _apply_result_deferred(payload):
    # Partial commits are retained; only an explicit admission outcome may defer.
    # A prior data failure must still fail the pass, even if contention follows it.
    return (isinstance(payload, dict) and payload.get("ok") is False
            and payload.get("deferred") is True and payload.get("error_name") == "WRITER_BUSY"
            and type(payload.get("failed")) is int and payload["failed"] == 0)


def _parse_apply_result(txt):
    payload = _parse_json(txt)
    if not isinstance(payload, dict) or 'ok' not in payload or 'failed' not in payload:
        raise RuntimeError('apply_all returned invalid JSON')
    try:
        failed = int(payload.get('failed') or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError('apply_all returned invalid failed count') from exc
    if _apply_result_deferred(payload):
        return payload
    if payload.get('ok') is not True or failed:
        raise RuntimeError('apply_all failed: %s' % str(payload)[:300])
    return payload


def _maintenance(db):
    """(a)+(b) deterministic, KHONG can Qwen: strip junk tags + rebuild rag_chunks_fts (prune stale).
    Chay sau P1-P4 -> QSleep redistill tren data DA SACH."""
    import re as _re
    JUNK = _re.compile(r"toolu_|task-id|task-notification|tool-use-id|output-file|^b[0-9a-z]{7,}$|^\\[a\\]$", _re.I)
    cleaned = 0
    cleaned_pids = []
    # Fix-ZV 2026-08-22: ba loi chong nhau lam qnight chet o 'maintenance' voi
    # sqlite3.OperationalError: database is locked, lap lai moi pass (21:45:24 la
    # lan do duoc). Ca ba deu o day, khong phai tranh chap ngau nhien:
    #  (1) BEGIN mac dinh la DEFERRED. SELECT o duoi lay SHARED, roi UPDATE moi
    #      nang len RESERVED. SQLite KHONG goi busy handler cho cu NANG lock
    #      (SQLITE_BUSY_SNAPSHOT) -- cho chi dan toi deadlock -- nen no tra BUSY
    #      NGAY. Vi vay timeout=60 va PRAGMA busy_timeout=60000 deu VO HIEU dung
    #      tai dong UPDATE. Sua: BEGIN IMMEDIATE, lay write lock ngay tu dau --
    #      luc do busy handler MOI thuc su cho duoc.
    #  (2) do duoc 275074 hang khop dieu kien junk-tag. Gop het vao MOT
    #      transaction giu write lock rat lau; WAL chi cho-mot-writer nen no chan
    #      ca distill -- chinh cai ta vua chua o Fix-ZT. Sua: commit theo lo.
    #  (3) FTS reindex dung IN (%s) voi mot placeholder cho moi pid. 275074 >
    #      32766 = gioi han SQLITE_MAX_VARIABLE_NUMBER -> 'too many SQL variables'.
    #      Loi nay chua bao gio no vi (1) chet truoc. Sua: chunk placeholder.
    _BATCH = int(os.environ.get("CLM_MAINT_BATCH") or 2000)
    _CHUNK = 900
    fts = 0
    from clm_lib.writer_admission import connect_writer
    con = connect_writer(db, timeout=60, writer="qnight.maintenance")
    con.execute("PRAGMA busy_timeout=60000")

    def _reindex(pids):
        """Xoa + chen lai rag_chunks_fts cho cac point_id nay, chunk de khong vuot
        SQLITE_MAX_VARIABLE_NUMBER (32766)."""
        for i in range(0, len(pids), _CHUNK):
            part = pids[i:i + _CHUNK]
            ph = ",".join("?" * len(part))
            reidx = [r[0] for r in con.execute(
                "SELECT id FROM rag_chunks WHERE point_id IN (%s) AND deleted_at IS NULL" % ph,
                part).fetchall()]
            for rcid in reidx:
                con.execute("DELETE FROM rag_chunks_fts WHERE rowid=?", (rcid,))
            con.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                        "SELECT id,COALESCE(chunk_text,''),COALESCE(subject,''),COALESCE(subtopic,''),"
                        "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') FROM rag_chunks "
                        "WHERE point_id IN (%s) AND deleted_at IS NULL" % ph, part)

    try:
        # Doc TRUOC, ngoai transaction: read-only nen khong giu lock nao.
        rows = con.execute("SELECT id, tags FROM distilled_points WHERE COALESCE(deleted_at,'')='' "
                           "AND tags IS NOT NULL AND (tags LIKE '%toolu_%' OR tags LIKE '%task-id%' "
                           "OR tags LIKE '%task-notification%' OR tags LIKE '%tool-use-id%' "
                           "OR tags LIKE '%output-file%' OR tags LIKE '%[a]%')").fetchall()
        pending = []
        for pid, tg in rows:
            try:
                tags = json.loads(tg or "[]")
            except Exception:
                continue
            clean = [t for t in tags if not JUNK.search(str(t))]
            if clean != tags:
                pending.append((pid, json.dumps(clean, ensure_ascii=False)))

        for i in range(0, len(pending), _BATCH):
            batch = pending[i:i + _BATCH]
            con.execute("BEGIN IMMEDIATE")
            try:
                for pid, cj in batch:
                    con.execute("UPDATE distilled_points SET tags=? WHERE id=?", (cj, pid))
                    con.execute("UPDATE rag_chunks SET tags_json=? WHERE point_id=? AND deleted_at IS NULL", (cj, pid))
                _reindex([p for p, _ in batch])
                con.commit()
            except Exception:
                con.rollback()
                raise
            cleaned += len(batch)
            cleaned_pids.extend(p for p, _ in batch)

        # FTS prune / backfill: transaction rieng, khong dinh vao vong tren.
        con.execute("BEGIN IMMEDIATE")
        try:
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
                con.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                            "SELECT id,COALESCE(chunk_text,''),COALESCE(subject,''),COALESCE(subtopic,''),"
                            "COALESCE(tags_json,'') || ' ' || COALESCE(aliases_json,'') FROM rag_chunks r "
                            "WHERE r.deleted_at IS NULL AND r.id NOT IN (SELECT rowid FROM rag_chunks_fts)")
            con.commit()
        except Exception:
            con.rollback()
            raise
        fts = con.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
    finally:
        con.close()
    return {"ok": True, "tags_cleaned": cleaned, "fts_rows": fts}


def _embed_pending(db, budget_sec=None):
    """Embed pending semantic vectors and return drain-aware, fail-loud telemetry.

    Fix-N 2026-08-21: p5_embed bao 'embed timeout' o MOI pass ke tu khi co telemetry,
    va do KHONG phai loi ngau nhien. Do duoc: 200 chunk / 290s = 1.45 s/chunk, nen
    --limit 10000 can ~4 gio trong khi subprocess timeout la 3600s -> bi kill 100%.
    Nang timeout them nua khong sua duoc gi: pass qnight chi dai 21600s va p5 la phase
    CUOI, sau qsleep - nen p5 lay bao nhieu thoi gian la phan CON LAI, khong phai mot
    hang so. Vi vay:
      - ngan sach thoi gian la tham so (budget_sec), khong phai --limit cung;
      - script tu dung khi het ngan sach (--max-seconds) VA IN JSON, thay vi bi kill
        giua duong khong bao gi;
      - subprocess timeout = budget + 300s, chi con la luoi an toan cho treo that.
    """
    bin_dir = Path(__file__).resolve().parents[2] / "bin"
    embed_script = bin_dir / "clm_semantic_embed.py"
    if not embed_script.exists():
        return {"ok": False, "error": "clm_semantic_embed.py not found", "pending_total": 0}
    try:
        admission = _wait_inprocess("p5_embed")
        if admission:
            return admission
        budget = float(budget_sec) if budget_sec is not None else 3600.0
        if _PASS_FRAME is not None:
            budget = min(budget, _PASS_FRAME.budget.left(time.monotonic()))
    except (TypeError, ValueError):
        budget = 3600.0
    # Duoi 300s thi khong du chay mot lo commit (200 chunk ~290s) -> bo qua han,
    # bao ro thay vi chay mot phat vo nghia roi bi cat.
    if budget < 300:
        return {"ok": True, "skipped": "no_time_budget", "budget_sec": round(budget, 1),
                "errors": 0, "pending_total": -1, "remaining": -1,
                "incomplete": True, "drained": False}
    try:
        probe_started = time.monotonic()
        semantic_py = _semantic_python()
        watchdog_budget = min(budget + 300, _PASS_FRAME.budget.left(time.monotonic())
                              if _PASS_FRAME is not None else budget + 300)
        budget = min(budget, watchdog_budget - 300.) if _PASS_FRAME is not None else budget
        if budget < 1:
            return {"ok": True, "skipped": "no_time_budget", "incomplete": True,
                    "drained": False, "remaining": -1, "probe_seconds": time.monotonic() - probe_started}
        out = subprocess.run(
            [semantic_py, str(embed_script), "--db", db, "--index", "--apply",
             # Fix-N2 2026-08-21: tran nay phai KHONG BAO GIO chan truoc budget, neu
             # khong thi --max-seconds thanh vo nghia. Do duoc pass 20260821T00:34:
             # budget_sec=12420 nhung chi lam 10000 chunk roi dung - vi dung tran
             # "--limit 10000", con budget van con du. Throughput thuc ~1.1 s/chunk
             # (vector bucket 22h/23h/00h: 3369+4104+2512), nen mot budget 21000s co
             # the lam ~19000 chunk. Lay budget/0.5 lam tran: gap doi nang luc thuc,
             # du de budget luon la thu chan truoc, nhung van la tran that neu embed
             # bat ngo nhanh len (tranh keo ca 420k row pending vao RAM mot lan).
             "--limit", str(max(2000, int(budget / 0.5))),
             "--max-seconds", str(int(budget)),
             # Fix-L 2026-08-20: --force vi day CHINH LA p5_embed trong chuoi seq -
             # phase cuoi, moi phase truoc da xong, khong ai chay cung. Guard trong
             # clm_semantic_embed.py chi de chan NGUOI GOI TAY song song.
             "--force"],
            capture_output=True, text=True,
            # Luoi an toan: script tu dung o budget, nen den duoc moc nay tuc la no
            # treo that (model khong tra loi, DB khoa cung), khong phai "cham".
            timeout=watchdog_budget,
             # Fix-M: CLM_EMBED_TIMEOUT_SEC 8 -> 16 CHI cho tien trinh con nay.
             # KHONG sua default 8.0 trong clm_semantic_embed.py: mocs do dung chung
             # voi duong /query (deadline 12s) - nang len se pha /query. Comment goc
             # tai cho ay da chi ro 'offline batch can raise this via env'. Batch
             # embed tranh CPU voi Qwen 35B --cpu-moe nen 8s lam timeout ~5.7% chunk.
             # CLM_EMBED_SEQ=1: public --force alone must NOT skip other_job_running.
             # Only this sequential p5 child may pair --force with the seq mark.
             env={**os.environ, 'CLM_EMBED_TIMEOUT_SEC': '16', 'CLM_EMBED_SEQ': '1'},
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
        if (stats.get("deferred") is True and stats.get("error_name") == "WRITER_BUSY"
                and errors == 0 and out.returncode in (0, 75)):
            return {**stats, "ok": False, "incomplete": True, "drained": False,
                    "retryable": True, "returncode": out.returncode,
                    "budget_sec": round(budget, 1)}
        stats["ok"] = out.returncode == 0 and errors == 0  # type: ignore[assignment]
        stats["returncode"] = out.returncode  # type: ignore[assignment]
        stats["budget_sec"] = round(budget, 1)  # type: ignore[assignment]
        if not stats["ok"]:
            stats["error"] = stats.get("error") or (out.stderr or "embed_failed")[-500:]
        return stats
    except subprocess.TimeoutExpired:
        # Voi Fix-N day KHONG con la duong binh thuong: script da co --max-seconds de
        # tu dung. Den day tuc la no khong phan hoi ca sau budget+300s.
        return {"ok": False, "error": "embed hung past budget %ds+300s" % int(budget),
                "pending_total": -1}
    except Exception as exc:
        return {"ok": False, "error": "embed err: %s" % err_type_and_tail(exc, 160), "pending_total": -1}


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

    endpoint = "http://127.0.0.1:8088/v1"
    first: dict = {}
    error_class = ""
    try:
        deadline = time.monotonic() + 3.0
        req = urllib.request.Request(endpoint + "/models", method="GET")
        with urlopen_deadline(req, deadline) as resp:
            data = json.loads(read_bounded(resp, deadline, 65536, "MODELS_RESPONSE_INVALID").decode("utf-8"))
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
    provenance = {
        "model": served,
        "provider_id": "local-llamacpp",
        "endpoint": endpoint,
        "model_fingerprint": fingerprint,
    }
    # A transient 503 must not poison provenance for the rest of this process.
    if served != "unresolved-local":
        _LOCAL_MODEL_PROVENANCE = dict(provenance)
    return provenance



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
    # CHECK-4: never persist the "unresolved-local" sentinel (:8088 down) into
    # the marker; the runtime view still carries it and the heal path stays.
    sentinel_pending = backend == "local" and str(cfg.get("model") or "") == "unresolved-local"
    if persist_migration and (canonical_changed or migrated_from) and not sentinel_pending:
        payload = dict(data)
        payload.update(cfg)
        payload["updated_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        if migrated_from:
            payload["migrated_from"] = sorted(set(migrated_from))
        atomic_write_json(target_path, payload)
    return cfg


def _configured_local_model(target: str) -> str:
    """Return the persisted model identity without probing the live endpoint."""
    target = "qsleep" if target == "qsleep" else "qnight"
    data = _json_dict(_pipeline_config_path(target))
    model = str(
        data.get("model") or data.get("model_id") or data.get("cc_model") or ""
    ).strip()
    fingerprint = data.get("model_fingerprint")
    if not model and isinstance(fingerprint, dict):
        model = str(fingerprint.get("served_model") or "").strip()
    if not model and target == "qsleep":
        fallback = _json_dict(_pipeline_config_path("qnight"))
        model = str(
            fallback.get("model") or fallback.get("model_id")
            or fallback.get("cc_model") or ""
        ).strip()
        fingerprint = fallback.get("model_fingerprint")
        if not model and isinstance(fingerprint, dict):
            model = str(fingerprint.get("served_model") or "").strip()
    return model


def _probe_local_model_state(
    expected_model: str = "", timeout: float = 3.0
) -> tuple[str, str]:
    """Classify :8088 without treating a real 503 Loading response as dead."""
    url = "http://127.0.0.1:8088/v1/models"
    try:
        deadline = time.monotonic() + float(timeout)
        req = urllib.request.Request(url, method="GET")
        with urlopen_deadline(req, deadline) as response:
            status = int(getattr(response, "status", 200) or 200)
            raw_body = read_bounded(response, deadline, 65536, "MODELS_RESPONSE_INVALID")
    except Exception as exc:
        status = int(getattr(exc, "code", 0) or 0)
        raw_body = b""
        read_body = getattr(exc, "read", None)
        if callable(read_body):
            try:
                candidate_body = read_body()
                if isinstance(candidate_body, bytes):
                    raw_body = candidate_body
                elif isinstance(candidate_body, str):
                    raw_body = candidate_body.encode("utf-8")
            except Exception:
                pass
        body = raw_body.decode("utf-8", errors="replace")
        if status == 503 and "loading model" in body.lower():
            return "loading", "http_503_loading_model"
        suffix = f"http_{status}" if status else type(exc).__name__
        return "down", f"{suffix}: {body[:120]}".rstrip(": ")

    if status != 200:
        return "down", f"http_{status}"
    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception as exc:
        return "down", f"invalid_models_json: {type(exc).__name__}"

    entries = payload.get("data") or payload.get("models") or []
    served_raw: list[str] = []
    for item in entries if isinstance(entries, list) else []:
        if isinstance(item, str):
            value = item.strip()
        elif isinstance(item, dict):
            raw_meta = item.get("meta")
            meta = raw_meta if isinstance(raw_meta, dict) else {}
            value = str(
                item.get("id") or item.get("model") or item.get("name")
                or meta.get("model") or ""
            ).strip()
        else:
            value = ""
        if value:
            served_raw.append(value)
    if not served_raw:
        return "down", "models_empty"

    served_ids = {value for value in served_raw}
    served_ids.update(Path(value).name for value in served_raw)
    expected_model = str(expected_model or "").strip()
    if expected_model:
        expected_ids = {expected_model, Path(expected_model).name}
        if served_ids.isdisjoint(expected_ids):
            return "foreign", (
                f"expected={expected_model} served={','.join(served_raw)}"
            )
    return "ready", f"model={served_raw[0]}"


def _ensure_local_model_mode(
    ops_call,
    target_mode: str,
    pipeline_target: str,
    *,
    loading_grace_sec: float | None = None,
    poll_sec: float = 5.0,
) -> dict:
    """Ensure a local pipeline is ready without restarting a model that is loading."""
    config = _read_pipeline_config(pipeline_target)
    if config.get("backend", "local") != "local":
        return {"ok": True, "state": "not_required", "pipeline": pipeline_target}

    expected_model = _configured_local_model(pipeline_target)
    if loading_grace_sec is None:
        loading_grace_sec = float(
            os.environ.get("QNIGHT_MODEL_LOADING_GRACE_SEC") or 360
        )
    loading_deadline = None
    set_requested = False
    last_error = "mode_check_not_run"

    for delay in (0.0, 5.0, 15.0):
        if delay:
            time.sleep(delay)
        try:
            mode_status = ops_call("/ops_mode_status", {}, 10) or {}
            got_mode = (mode_status.get("state") or {}).get("mode")
            model_state, detail = _probe_local_model_state(expected_model)

            while model_state == "loading":
                wait_interactive_hold(max_wait=1.0)
                if qpause_requested():
                    return {
                        "ok": False,
                        "paused": True,
                        "state": "loading",
                        "detail": detail,
                    }
                if loading_deadline is None:
                    loading_deadline = (
                        time.monotonic() + max(0.0, float(loading_grace_sec))
                    )
                remaining = loading_deadline - time.monotonic()
                if remaining <= 0:
                    return {
                        "ok": False,
                        "state": "loading",
                        "detail": f"model_loading_timeout: {detail}",
                    }
                time.sleep(min(max(0.1, poll_sec), remaining))
                model_state, detail = _probe_local_model_state(expected_model)
                if model_state != "loading":
                    mode_status = ops_call("/ops_mode_status", {}, 10) or {}
                    got_mode = (mode_status.get("state") or {}).get("mode")

            if model_state == "ready" and got_mode == target_mode:
                global _LOCAL_MODEL_PROVENANCE
                _LOCAL_MODEL_PROVENANCE = None
                return {
                    "ok": True,
                    "state": "ready",
                    "detail": detail,
                    "mode": got_mode,
                }
            if model_state == "foreign":
                return {"ok": False, "state": model_state, "detail": detail}

            last_error = (
                f"mode_not_confirmed: want={target_mode} got={got_mode} "
                f"model_state={model_state} detail={detail}"
            )
            if not set_requested:
                ops_call("/ops_set_mode", {"mode": target_mode}, 120)
                set_requested = True
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"

    return {"ok": False, "state": "down", "detail": last_error}


def _resolve_distill_env(base_env=None):
    """Resolve persisted QNight distill and QSleep audit routes. Local-only."""
    env = dict(os.environ if base_env is None else base_env)

    # Guard the exact ledger and environment subsequently used for model lookup.
    # Reject cloud before provenance probes or migration writes.
    decision = resolve_backend("distill", target="qnight", env=env, ledger=LEDGER)
    resolve_backend("distill", target="qsleep", env=env, ledger=LEDGER)

    audit_cfg = _read_pipeline_config("qsleep", persist_migration=True)
    night_cfg = _read_pipeline_config("qnight", persist_migration=True)
    audit_model = audit_cfg["model"]
    distill_model = str(night_cfg.get("model") or "").strip() or audit_model
    env["QSLEEP_MODEL_URL"] = decision["url"]
    env["QSLEEP_DISTILL_BACKEND"] = "local"
    env["QSLEEP_DISTILL_MODEL"] = distill_model
    env["QSLEEP_AUDIT_MODEL"] = audit_model
    env["QSLEEP_API_NO_THINK"] = "1"
    env.setdefault("QSLEEP_API_MAX_TOKENS", os.environ.get("QSLEEP_LOCAL_MAX_TOKENS", "8192"))
    env.pop("QSLEEP_DISTILL_NO_FALLBACK", None)
    env["QSLEEP_MODEL_PROVENANCE"] = json.dumps({"qnight": night_cfg, "qsleep": audit_cfg}, ensure_ascii=True, sort_keys=True)
    return env, decision["backend"], distill_model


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
    con = _sq.connect(db_path, timeout=60)
    con.row_factory = _sq.Row
    con.execute("PRAGMA busy_timeout=60000")
    # Fix-S 2026-08-21: default la FULL -> fsync moi commit xuong HDD D:, giu
    # write-lock lau hon busy_timeout. Xem clm_lib/store.py._SYNC_MODE.
    con.execute("PRAGMA synchronous=NORMAL")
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
        path_expr = "COALESCE(NULLIF(TRIM(rt.source_path),''),'')" if "source_path" in raw_cols else "''"
        sql = (
            "SELECT rt.id AS id, %s AS zone, %s AS source_type, %s AS created_at, %s AS source_path "
            "FROM raw_turns rt %s ORDER BY rt.id" % (
                zone_expr, source_expr, created_expr, path_expr,
                ("WHERE " + " AND ".join(where)) if where else ""
            )
        )
        _ctrl = str(Path(__file__).resolve().parent.parent / "controller")
        if _ctrl not in sys.path:
            sys.path.insert(0, _ctrl)
        import importlib.util as _ilu
        _spec = _ilu.spec_from_file_location(
            "qsleep_core_select",
            Path(_ctrl) / "qsleep_core.py",
        )
        assert _spec is not None
        _mod = _ilu.module_from_spec(_spec)
        assert _spec.loader is not None
        _spec.loader.exec_module(_mod)
        _is_self_log_path = _mod.is_self_log_source_path
        rows = []
        for row in con.execute(sql):
            try:
                rid = int(row["id"])
            except Exception:
                continue
            if rid in deferred_raw:
                continue
            if _is_self_log_path(row["source_path"]):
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
    review_groups = {ids for ids, count in _kick_timeout_entries(
        Path(db_path).parent / "qsleep/ledger/qsleep_failed_groups.jsonl").items() if count >= 3}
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
                    if frozenset(raw_ids) in review_groups:
                        made_progress = True
                        continue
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
        "deferred_raw_total": len(deferred_raw),
    }


def _review_ingest_deferred(result):
    return (isinstance(result, dict) and result.get("deferred") is True
            and result.get("error_name") in ("REVIEW_INGEST_DEADLINE", "WRITER_BUSY")
            and not result.get("error_count"))

def _drain_published_queues(qroot):
    """Land every published redistill queue: review_ingest, then apply_all.

    Both are idempotent (queue_id dedup), so a pass runs this before it selects
    groups and again after them. Returns (review_ingest, redistill_apply,
    paused, error); error is None when both calls answered ok.
    """
    from clm_lib.qnight_apply_pause import pause_distill
    import uuid
    client_key = "ck_" + uuid.uuid4().hex
    # Keep the intent handle before POST: lost bytes never authorize a resend.
    review_ingest = {"client_key": client_key, "retryable": False, "poll_required": True,
                     "outcome_url": "/review_ingest/outcome?client_key=" + client_key}
    redistill_apply = {}
    stage = "review_ingest"
    try:
        review_ingest = json.loads(_admitted_post(
            "review_ingest",
            "http://127.0.0.1:8082/review_ingest",
            json.dumps({"queue_dir": str(qroot / "queue"), "client_key": client_key}).encode(),
            120,
        ).decode())
        if review_ingest.get("paused"):
            return review_ingest, {"ok": True, "skipped": "paused"}, True, None
        if _review_ingest_deferred(review_ingest):
            review_ingest["stage"] = stage
            return review_ingest, {"ok": False, "skipped": "review_ingest_deferred"}, False, "review_ingest_deferred"
        if not review_ingest.get("ok"):
            raise RuntimeError("review_ingest_failed:%s" % review_ingest.get("error"))
        # R31-04: recheck pause before every mutation (apply_all / server commit).
        if qpause_requested():
            return review_ingest, {"ok": True, "skipped": "paused"}, True, None
        stage = "redistill_apply"
        with pause_distill(LEDGER):
            redistill_apply = json.loads(_admitted_post(
                "redistill_apply",
                "http://127.0.0.1:8082/qjobs/apply_all",
                json.dumps({"candidate_type": "redistill_candidate", "limit": 5000, "generation": _live_apply_generation()}).encode(),
                1800,
            ).decode())
        if redistill_apply.get("paused"):
            return review_ingest, redistill_apply, True, None
        if _apply_result_deferred(redistill_apply):
            redistill_apply["stage"] = stage
            return review_ingest, redistill_apply, False, "redistill_apply_deferred"
        if not redistill_apply.get("ok"):
            raise RuntimeError("redistill_apply_failed:%s" % redistill_apply.get("error"))
    except Exception as exc:
        error = err_type_and_tail(exc, 200)
        failure = {"ok": False, "error_name": type(exc).__name__,
                   "error": error, "stage": stage}
        if stage == "review_ingest":
            review_ingest = {**failure, **(review_ingest if isinstance(review_ingest, dict) else {}),
                             "ok": False, "stage": stage}
            redistill_apply = {"ok": False, "skipped": "review_ingest_failed", "error": error}
        else:
            redistill_apply = {**failure, **(redistill_apply if isinstance(redistill_apply, dict) else {}),
                              "ok": False, "stage": stage}
        return review_ingest, redistill_apply, False, error
    return review_ingest, redistill_apply, False, None


def run_qsleep_loop(max_clusters):
    """Zone-fair QSleep redistill for active raw rows that still lack live distilled_points."""
    qroot = HOME / "qsleep"
    ctrl = Path(__file__).resolve().parent.parent / "controller"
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
    # A pass can die between publish and its closing ingest (the resident's 6h
    # kill, a crash, a pause). Selection reads live points, so land that work
    # FIRST; otherwise the next pass re-distills the same raws into a canonical
    # collision (FIX_TOOLQ_1809: 15 Qwen runs wasted, then charged invalid).
    paused = False
    drain_error = None
    preflight = {}
    if qpause_requested():
        paused = True  # DS-08: pause must not POST mutate endpoints.
    else:
        pre_ingest, pre_apply, paused, drain_error = _drain_published_queues(qroot)
        preflight = {"review_ingest": pre_ingest, "redistill_apply": pre_apply,
                     "error": drain_error}
    drain_deferred = (_review_ingest_deferred(preflight.get('review_ingest'))
                      or _apply_result_deferred(preflight.get('redistill_apply')))
    selection = _select_qsleep_groups(
        db,
        processed_raw=processed_raw,
        deferred_raw=deferred_raw,
        max_groups=max_clusters,
        group_size=group_size,
    )
    # Queues the librarian cannot take yet must not grow by another pass.
    groups = [] if (paused or drain_error) else selection["groups"]
    env, distill_backend, distill_model = _resolve_distill_env()
    env["QSLEEP_FORCE"] = "1"
    timeout = int(env.get("QSLEEP_KICK_TIMEOUT_SEC", "7200"))
    if timeout <= 0:
        raise ValueError("QSLEEP_KICK_TIMEOUT_INVALID")
    budget_stop = False
    if _PASS_FRAME is not None:
        _PASS_FRAME.begin_qsleep(time.monotonic(), timeout)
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
    errors = 1 if drain_error and not drain_deferred else 0
    tried = 0
    published_incomplete = 0
    not_attempted = None
    interactive_deferred = None
    capacity_streak = 0
    capacity_break = False
    for group in groups:
        g = group["raw_ids"]
        if len(processed) >= max_clusters or tried >= max_clusters:
            break
        interactive_deferred = (_wait_inprocess("qsleep") if _PASS_FRAME is not None
                                else _runner_interactive_checkpoint())
        if interactive_deferred:
            not_attempted = "interactive_reader_active"
            break
        if qpause_requested():
            paused = True
            break
        if _PASS_FRAME is not None and not _PASS_FRAME.budget.admits(timeout, time.monotonic()):
            budget_stop = True
            not_attempted = "pass_budget_exhausted"
            break
        tried += 1
        attempt_id = os.urandom(16).hex()
        env["QSLEEP_WORKFLOW_RUN_ID"] = str(_RUN_ID or "")
        env["QSLEEP_ATTEMPT_ID"] = attempt_id
        env["QSLEEP_RAW_IDS"] = ",".join(str(x) for x in g)
        label = "redistill %s raw " % group.get("zone", "UNZONED") + ",".join(str(x) for x in g[:3])
        cmd = [PY, str(ctrl / "kick_qsleep.py"), label, str(qroot),
               str(qroot / "skills"), str(qroot / "queue")]
        try:
            # timeout is validated before admission; never shorten an audit cluster.
            code, stdout, stderr, run_error = _run_capture_tree(cmd, timeout, env=env)
            if run_error:
                _cleanup_kick_timeout(qroot, g, run_error.split(":", 1)[0])
            res = {"error": run_error} if run_error else _parse_json(stdout or stderr or "")
        except Exception as e:
            res = {"error": err_type_and_tail(e, 100), "error_name": type(e).__name__}
            code, stdout, stderr = None, "", ""
        child_context = res.get("provenance")
        provenance = dict(child_context) if isinstance(child_context, dict) else {}
        # The launcher owns workflow/attempt identity; never trust a child's copy.
        provenance["attempt_id"] = attempt_id
        rec = {"raw_ids": g, "zone": group.get("zone"), "result": "unknown",
               "cluster_id": res.get("cluster_id")}
        # kick names the retry class from the fault TYPE; the reason text is
        # only the fallback for outcomes that carry none (#44).
        retry_kind = res.get("retry_kind")
        if res.get("ok") and int(res.get("approved") or 0) > 0:
            processed.append(res.get("cluster_id"))
            rec["result"] = "ok"
        elif res.get("ok"):
            skipped += 1
            rec["result"] = "skipped"
            rec["reason"] = "no_approved_candidates"
            _defer_group(failed_path, g, rec["reason"], context=provenance)
        elif res.get("published"):
            # The queue exists and review_ingest completes it from the DB, so
            # charging the group would retry or quarantine landed work.
            processed.append(res.get("cluster_id"))
            published_incomplete += 1
            rec["result"] = "published_incomplete"
            rec["error"] = res.get("error")
        elif res.get("deferred") and res.get("reason") == "INTERACTIVE_READER_ACTIVE":
            # The model phase exhausted its reader-yield budget, not its data retries.
            interactive_deferred = {
                "ok": False, "deferred": True, "retryable": True, "incomplete": True,
                "drained": False, "error_name": "WRITER_BUSY",
                "reason": "INTERACTIVE_READER_ACTIVE"}
            not_attempted = "interactive_reader_active"
            rec["result"] = "deferred"
            rec["reason"] = not_attempted
        elif res.get("attempted") is False:
            # Gate/lock refused before any raw was read; every later group
            # meets the same machine and none of them is at fault.
            skipped += 1
            not_attempted = res.get("skipped") or "not_attempted"
            rec["result"] = "not_attempted"
            rec["reason"] = not_attempted
        elif res.get("error"):
            errors += 1
            rec["result"] = "error"
            rec["error"] = res.get("error")
            _defer_group(failed_path, g, res.get("error"), kind=retry_kind, context=provenance)
        else:
            skipped += 1
            rec["result"] = "skipped"
            rec["reason"] = res.get("skipped") or res.get("bail") or res.get("rejected") or res.get("raw")
            _defer_group(failed_path, g, rec["reason"], kind=retry_kind, context=provenance)
        # fix 4 streak: only consecutive capacity faults open the breaker;
        # any other outcome (ok, skip, data error) resets it.
        if retry_kind == "backend":
            capacity_streak += 1
        else:
            capacity_streak = 0
        if code is not None:
            rec["exit_code"] = code
            rec["stdout_tail"] = (stdout or "")[-240:]
            rec["stderr_tail"] = (stderr or "")[-240:]
        detail.append(rec)
        if _PASS_FRAME is not None:
            if rec["result"] == "ok":
                _PASS_FRAME.cluster_completed(time.monotonic())
            snapshot = dict(_runner_state())
            if errors:
                snapshot["error_name"] = "QSLEEP_GROUP_FAILED"
            _checkpoint_pass(snapshot)
        # QNIGHT_QREMER400 fix 4: N consecutive backend-capacity faults mean
        # the server cannot take ANY group of this size; stop the phase early
        # and escalate instead of burning the whole pass budget on identical
        # deterministic 400s.
        if capacity_streak >= _CAPACITY_BREAKER_LIMIT:
            capacity_break = True
            not_attempted = "backend_capacity_circuit_open"
            try:
                with open(LEDGER / "qsleep.log", "a", encoding="utf-8") as _log:
                    _log.write("[%s] event=backend_capacity_circuit_open consecutive=%d groups_tried=%d errors=%d action=stop_phase_escalate" % (
                        time.strftime("%H:%M:%S"), capacity_streak, tried, errors) + chr(10))
            except Exception:
                pass
            if _PASS_FRAME is not None:
                snapshot = dict(_runner_state())
                snapshot["error_name"] = "QSLEEP_BACKEND_CAPACITY"
                _checkpoint_pass(snapshot)
            break
        if rec["result"] in ("not_attempted", "deferred"):
            break
    if budget_stop:
        _seal_budget("qsleep", {"ok": errors == 0, "incomplete": True,
                               "processed_clusters": processed, "errors": errors,
                               "error_name": "QSLEEP_GROUP_FAILED" if errors else None})
    if capacity_break:
        _seal_budget("qsleep", {"ok": False, "incomplete": True,
                               "processed_clusters": processed, "errors": errors,
                               "error_name": "QSLEEP_BACKEND_CAPACITY",
                               "not_attempted": not_attempted})
    review_ingest = {}
    redistill_apply = {}
    if paused:
        # DS-08: pause must not POST mutate endpoints.
        review_ingest = {"ok": True, "skipped": "paused"}
        redistill_apply = {"ok": True, "skipped": "paused"}
    elif interactive_deferred:
        # Keep published queues for the next pass; this pass yielded its admission.
        review_ingest = dict(interactive_deferred)
        redistill_apply = dict(interactive_deferred)
    elif preflight and not tried:
        # Nothing was published since the preflight drain (or that drain failed).
        review_ingest = preflight["review_ingest"]
        redistill_apply = preflight["redistill_apply"]
    else:
        review_ingest, redistill_apply, paused, drain_fault = _drain_published_queues(qroot)
        drain_deferred = (_review_ingest_deferred(review_ingest)
                          or _apply_result_deferred(redistill_apply))
        if drain_fault and not drain_deferred:
            drain_error = drain_fault
            errors += 1
    # Completion is database truth after review ingest/apply, never queue receipts.
    post_apply = _select_qsleep_groups(
        db, processed_raw=set(), deferred_raw=_load_deferred_raw(failed_path),
        max_groups=0, group_size=group_size,
    )
    pending_total = int(selection.get("eligible_groups_total", 0) or 0)
    remaining = int(post_apply.get("eligible_groups_total", 0) or 0)
    deferred_count = int(post_apply.get("deferred_raw_total", 0) or 0)
    # DS-10: deferred backlog is still pending; remaining==0 must not drain it.
    drained = remaining == 0 and errors == 0 and skipped == 0 and deferred_count == 0
    try:
        model_provenance = json.loads(env.get("QSLEEP_MODEL_PROVENANCE", "{}"))
    except (TypeError, ValueError):
        model_provenance = {}
    result = {"processed_clusters": processed, "new": len(processed), "skipped": skipped,
              "errors": errors, "groups_tried": tried, "pending_total": pending_total,
              "remaining": remaining, "drained": drained, "incomplete": not drained,
              "paused": paused, "unprocessed_groups_total": pending_total,
              "deferred_raw_total": deferred_count,
              "published_incomplete": published_incomplete,
              "not_attempted": not_attempted,
              "backend": distill_backend, "model": distill_model,
              "preflight": preflight,
              "review_ingest": review_ingest, "redistill_apply": redistill_apply,
              "model_provenance": model_provenance, "detail": detail,
              "scheduler": {k: selection[k] for k in (
                  "eligible_raw_total", "eligible_by_zone", "selected_by_zone",
                  "zone_quota_default", "zone_quotas", "group_size")}}
    if interactive_deferred and not errors:
        result.update(interactive_deferred)
    elif drain_deferred and not errors:
        source = redistill_apply if _apply_result_deferred(redistill_apply) else review_ingest
        result.update(ok=False, deferred=True, retryable=True, incomplete=True,
                      drained=False, error_name=source.get("error_name"),
                      reason=source.get("reason") or "review_ingest_budget_exhausted")
    elif drain_error:
        # Preserve the actual preflight/closing drain cause and committed groups.
        result.update(ok=False, error_name="QSLEEP_DRAIN_FAILED", error="qsleep_drain_failed")
    elif capacity_break:
        # fix 4: the breaker stopped the phase; name the backend fault loud.
        result.update(ok=False, error_name="QSLEEP_BACKEND_CAPACITY",
                      error="qsleep_backend_capacity_circuit_open")
    elif errors:
        result.update(ok=False, error_name="QSLEEP_GROUP_FAILED", error="qsleep_group_errors")
    elif tried and not processed and skipped == tried:
        result["ok"] = False
        result["error"] = ("qsleep_not_attempted" if not_attempted
                           else "qsleep_all_groups_failed")
    elif published_incomplete:
        # The data landed; the run still leaked a lease/receipt/heartbeat fault.
        result["ok"] = False
        result["error"] = "qsleep_published_incomplete"
    else:
        result["ok"] = True
    return result

def _precision_job(env, home, python_exe, code_root=None):
    # Provision the separate queue offline before enabling; never migrate the corpus.
    if env.get("CLM_QS_PRECISION", "").strip() != "1":
        return []
    return [("p4_precision", [python_exe, str((code_root or home) / "bin" / "clm_qsleep_precision.py"),
                              "--db", str(home / "librarian.db"),
                              "--queue", str(home / "qsleep" / "ledger" / "qs_precision.sqlite"),
                              "--limit", "512"])]


def _sweep_orphan_flags(ledger):
    """Reclaim only proven-gone holders; legacy flags keep their mtime rule."""
    for _f in list(_QC_JOB_FLAGS.values()):
        _p = os.path.join(str(ledger), _f)
        try:
            if not os.path.exists(_p):
                continue
            _pid, _rec = _qc_flag_owner(_p)
            if _pid is not None:
                if _qc_flag_holder_gone(_rec):
                    os.unlink(_p)
                continue
            if (time.time() - os.path.getmtime(_p)) > 1800:
                os.unlink(_p)
        except Exception:
            pass


def _reset_stale_qsleep_progress(ledger):
    _qp = os.path.join(str(ledger), 'qsleep_progress.json')
    try:
        if os.path.exists(_qp):
            _d = json.loads(open(_qp, encoding='utf-8').read())
            if _d.get('running'):
                _pid = _d.get('pid')
                _dead = False
                if _pid is not None:
                    _dead = _qc_flag_holder_gone({"pid": _pid, "create_time": _d.get("create_time")})
                elif not os.path.exists(os.path.join(str(ledger), 'qsleep.lock')):
                    _ua = _d.get('updated_at')
                    try:
                        _t = datetime.fromisoformat(str(_ua).replace('Z', '+00:00'))
                        _age = (datetime.now(timezone.utc) - _t).total_seconds()
                    except Exception:
                        _age = 0.0
                    _dead = _age > _QSLEEP_PROGRESS_STALE_SEC
                if _dead:
                    _d['running'] = False
                    _d['stale_reset'] = True
                    _d['stale_reset_at'] = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
                    _d['stale_reset_by'] = 'a3c_sweep'
                    _tp = _qp + '.tmp'
                    with open(_tp, 'w', encoding='utf-8') as _fh:
                        json.dump(_d, _fh, ensure_ascii=False)
                    os.replace(_tp, _qp)
    except Exception:
        pass


def _calibrate_pass():
    """Refresh the actual served model before choosing this invocation's thresholds."""
    global _LOCAL_MODEL_PROVENANCE
    if _PASS_FRAME is None:
        return
    from clm_lib.qnight_history import from_ledger
    from clm_lib.qnight_control import QNIGHT_PASS_TIMEOUT_SEC
    prior = _json_dict(_pipeline_config_path("qsleep"))
    _LOCAL_MODEL_PROVENANCE = None
    config = _read_pipeline_config("qsleep", persist_migration=False)
    def identity(value):
        return (value.get("backend"), value.get("model"),
                (value.get("model_fingerprint") or {}).get("sha256"))
    if prior and identity(prior) != identity(config):
        config["calibration_since"] = _PASS_FRAME.epoch(time.monotonic())
    metrics = from_ledger(LEDGER, config)
    _PASS_FRAME.metrics = metrics
    _PASS_FRAME.budget.reserve = metrics["close_seconds"]
    _PASS_FRAME.budget.soft = min(_PASS_FRAME.budget.soft,
                                 max(0., QNIGHT_PASS_TIMEOUT_SEC - metrics["close_seconds"]))
    if metrics.get("drift_alert"):
        print("qnight_calibration_escalation: " + json.dumps(metrics), file=sys.stderr, flush=True)


def main():
    global _PASS_FRAME, _RUN_ID
    from clm_lib.qnight_pass import Frame
    from clm_lib.qnight_launch import reserve_pass
    try:
        frame = Frame(os.environ, time.time(), time.monotonic())
    except (OSError, ValueError) as exc:
        print(f"QNIGHT_PASS_ADMISSION_FAILED: {exc}", file=sys.stderr, flush=True)
        return 2
    _PASS_FRAME = frame
    _RUN_ID = os.environ.get("QNIGHT_PASS_ID") or os.environ.get("QNIGHT_PASS_TOKEN") or new_run_id("qnight")
    from clm_lib.qnight_apply_pause import pause_distill
    from clm_lib.qnight_control import QNIGHT_PASS_TIMEOUT_SEC, acknowledge_runner
    # Singleton recovery needs dead-owner proof; duration alone never authorizes
    # killing a live process. The resident owns the pass execution timeout.
    def prepare_owner():
        epoch = reserve_pass(os.environ, LEDGER)
        frame.owner_key = f"{os.getpid()}|{epoch}"
        return epoch

    try:
        run_lock = acquire_singleton_lock("qnight", stale_after_s=QNIGHT_PASS_TIMEOUT_SEC,
                                          reclaim_tree=True, prepare_owner=prepare_owner)
    except (OSError, ValueError) as exc:
        print(f"QNIGHT_PASS_ADMISSION_FAILED: {exc}", file=sys.stderr, flush=True)
        return 2
    if run_lock is None:
        _PASS_FRAME.owner_key = None
        result = {"ok": False, "error": "qnight_already_running"}
        _emit_result(json.dumps(result))
        return 3
    previous = apply_derived(_runner_state())
    _checkpoint_pass({"current": "opening", "done": [], "results": {}, "failed_phases": [],
                      "resumed_from": previous.get("run_id"), "started": _PASS_FRAME.spawn_epoch})
    _calibrate_pass()
    acknowledge_runner(HOME)
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-qsleep", action="store_true")
    ap.add_argument("--p5-only", action="store_true")
    ap.add_argument("--p2-llm", action="store_true")
    ap.add_argument("--release-after", action="store_true")
    ap.add_argument("--qsleep-max", type=int, default=12)
    ap.add_argument("--qsleep-max-audit-fails", type=int, default=5)
    ap.add_argument("--qsleep-hermes-timeout-sec", type=int, default=1200)
    ap.add_argument("--gpu-mode", default="low", choices=["low"])
    ap.add_argument("--no-auto-apply", action="store_true")
    args = ap.parse_args()
    _PASS_FRAME.p5_only = args.p5_only

    # C-A fix 12-07: check qpause TRUOC khi ensure GPU mode. Dong race:
    # resident spawn runner ngay truoc/luc user qpause -> ops_set_mode se
    # relaunch model vua bi kill. Pause-signal do ops_qpause/ops_qwake/qjobs_pause ghi.
    interactive_deferred = _runner_interactive_checkpoint()
    if qpause_requested():
        _state({"running": False, "paused": True, "done": [], "stopped_before": "gpu_mode",
                "started": time.time(), "updated": time.time()})
        _emit_result(json.dumps({"ok": True, "paused": True, "done": [], "stopped_before": "gpu_mode"}))
        return
    if interactive_deferred:
        result = dict(interactive_deferred, done=[], deferred_phases=["gpu_mode"])
        _state(dict(result, running=False, partial=True, failed=False,
                    current="gpu_mode", updated=time.time()))
        _emit_result(json.dumps(result))
        return 75

    jobs = [
        ("p1_metadata", [PY, str(BIN / "clm_qtask_metadata.py"), "--limit", "5000"]),
        ("p2_dedup", [PY, str(BIN / "clm_qtask_dedup.py"), "--limit", "3000"] + (["--no-llm"] if not args.p2_llm and os.environ.get("QNIGHT_P2_NO_LLM", "").strip() == "1" else [])),
        ("p3_rerank", [PY, str(BIN / "clm_qtask_rerank.py"), "--limit-queries", "50"]),
        ("p4_purge", [PY, str(BIN / "clm_qtask_purge.py"), "--mode",
                      ("report" if args.no_auto_apply else "delete")]),
    ]
    jobs.extend(_precision_job(os.environ, HOME, PY, Path(__file__).resolve().parents[2]))
    if args.p5_only:
        # Coverage poll: skip p1-p4 so a 585k metadata backlog cannot eat the
        # 21600s budget before p5_embed. maintenance + p5 still run below.
        jobs = []
    # ensure safe GPU mode (mid) truoc chuoi: full nghet VRAM voi GPG -> model wedge/timeout
    # F023/F042 fix (2026-07-11): was fail-open (bare except: pass) — when
    # mode_manager was down the runner proceeded on an UNCONFIRMED GPU mode.
    # Now: retry with backoff, verify the mode took, fail CLOSED for non-'mid'
    # targets; 'mid' (the safe profile) proceeds with a loud degraded note.
    def _ops_call(path, body, timeout):
        return json.loads(_ka_post("http://127.0.0.1:8082" + path,
                                  json.dumps(body).encode(), timeout).decode())

    _mode_result = _ensure_local_model_mode(
        _ops_call, args.gpu_mode, "qnight"
    )
    if _mode_result.get("paused"):
        _state({
            "running": False,
            "paused": True,
            "done": [],
            "stopped_before": "gpu_mode",
            "started": time.time(),
            "updated": time.time(),
        })
        _emit_result(json.dumps({
            "ok": True,
            "paused": True,
            "done": [],
            "stopped_before": "gpu_mode",
        }))
        return
    _mode_ok = bool(_mode_result.get("ok"))
    _mode_err = str(_mode_result.get("detail") or _mode_result.get("state"))
    if not _mode_ok:
        loading = _mode_result.get("state") == "loading"
        prior = apply_derived(_runner_state())
        resume_done = (list(prior.get("done") or []) if prior.get("run_id")
                       and prior.get("status") in ("running", "paused", "failed", "partial") else [])
        result = {
            "ok": loading, "done": resume_done, "detail": _mode_err,
            "target_mode": args.gpu_mode, "model_state": _mode_result.get("state"),
            "error_name": "MODEL_LOADING" if loading else "GPU_MODE_SWITCH_FAILED",
        }
        if loading:
            result.update(deferred=True, incomplete=True, deferred_phases=["gpu_mode"])
        else:
            result.update(error="gpu_mode_switch_failed", failed_at="gpu_mode")
            sys.stderr.write(f"[qnight] GPU mode switch FAILED ({_mode_err}); target={args.gpu_mode}\n")
        _state(dict(result, running=False, partial=loading, failed=not loading,
                    current="gpu_mode", error=result.get("error"),
                    failed_at=result.get("failed_at"), paused=False,
                    finished=False, updated=time.time()))
        _emit_result(json.dumps(result))
        return 75 if loading else 2
    # RC-A 2026-09-03: p5 BEFORE qsleep. Old order put p5 last; QSLEEP_MAX=500
    # + thousands of distill_raw let qsleep eat the 21600s pass so p5 got 0.
    # Embeddings of THIS pass miss qsleep-new points (next pass picks them up).
    seq = list(jobs) + [("maintenance", None)] + [("p5_embed", None)] + ([] if args.skip_qsleep else [("qsleep", None)])
    started = _PASS_FRAME.spawn_epoch
    # previous was captured before publishing this invocation's opening checkpoint.
    prior_run = str(previous.get("run_id") or "").strip()
    resumable = bool(prior_run) and previous.get("status") in ("running", "paused", "failed", "partial")
    # New invocation identity is independent of inherited phase results.
    # F3 fix A (26/11, Anh duyệt riêng): cap-stopped OR p4_purge ok-but-not-drained.
    reopen = _reopen_phases(previous)
    done = [str(item) for item in previous.get("done", []) if item not in reopen] if resumable else []
    results = _carry_results(previous) if resumable else {}
    failed_phases: list[str] = []
    deferred_phases: list[dict] = []
    # Fix-AAC 2026-08-23: phase con backlog (permanent slice) khong con lam dung
    # pass; ghi lai o day de bao cao that thay vi im lang. Xem dong ~1767.
    partial_phases: list[dict] = []
    _state({"running": True, "current": "start", "done": done, "results": results,
            "started": started, "resumed": bool(done), "resumed_from": prior_run if resumable else None,
            "run_id": _RUN_ID, "updated": time.time()})
    # A3: don *.running orphan tu cycle truoc (SIGKILL bo qua try/finally).
    # Fix-I 2026-08-20: moc 'mtime > 1800s' MOT MINH la sai. p1_metadata chay
    # 5400s (xem _PHASE_STALE_SEC) va heartbeat() chi cham progress json, KHONG
    # cham *.running -> flag cua mot job dang chay tot van gia hon 1800s va bi
    # sweep nay xoa. Mat flag = dedup/rerank/purge thay ranh, vao cung librarian.db
    # -> 'metadata FAILED cluster=...: database is locked'. Nay flag mang {pid} nen
    # hoi thang: pid con song thi GIU, chet moi don. Flag cu (chi timestamp) van
    # theo mtime de tuong thich nguoc.
    # Fix-U 2026-08-21: lay LUON tu JOB_FLAGS thay vi hard-code. Danh sach cung
    # thieu ca 'embed.running' (sot tu Fix-L) va 'bm25.running': hai flag do
    # khong bao gio duoc sweep, nen mot embed/bm25 bi SIGKILL de lai orphan
    # vinh vien -> other_job_running() van biet no chet (nho pid) nhung file
    # rac khong ai don. Doc key tu JOB_FLAGS = khong bao gio drift lan nua.
    _sweep_orphan_flags(LEDGER)
    # Reclaim only the observed owner under the lease manager's fence. New
    # leases prove death by PID + birth; legacy leases still wait for their TTL.
    # This shares the admission predicate and cannot unlink a renewed successor.
    from qsleep.ledger.lease_manager import LeaseManager
    _lease_manager = LeaseManager(str(LEDGER))
    for _lease in _lease_manager.scan_expired_leases():
        _cid, _rid = _lease.get("cluster_id"), _lease.get("run_id")
        if _cid and _rid and _lease.get("status") not in {"corrupt", "io_error"}:
            _lease_manager.rollback_pending(_cid, run_id=_rid, require_expired=True)

    # A3c: don qsleep_progress.json treo running:true cua mot run da chet.
    # Fix-K 2026-08-20: 'running' trong file nay do loop_orchestrator._update_meta suy
    # ra tu meta['status'], nen mot run bi kill giua buoc (vd qdre1_running) khong bao
    # gio duoc ghi lai False. Su co that: run qs-20260820-074458-b51e chet luc
    # 00:47:24Z, qwake da chuyen run dir sang runs/_failed/, nhung den 12:12 progress
    # van bao running:true - 11.5 gio DUONG TINH GIA cho UI va cho bat ky ai doc
    # /api/... de quyet dinh 'qsleep co dang chay khong'. Nay progress mang pid nen hoi
    # thang: pid chet -> danh dau stale_reset. Ban ghi CU (khong co pid) thi dua vao
    # tuoi updated_at: qua _QSLEEP_PROGRESS_STALE_SEC ma khong co qsleep.lock -> orphan.
    _reset_stale_qsleep_progress(LEDGER)
    for name, cmd in seq:
        if name in done:
            continue
        interactive_deferred = _runner_interactive_checkpoint()
        if qpause_requested():
            _state({"running": False, "paused": True, "done": done, "stopped_before": name,
                    "started": started, "updated": time.time()})
            _emit_result(json.dumps({"ok": True, "paused": True, "done": done}))
            return
        if _PASS_FRAME.budget.left(time.monotonic()) <= 0:
            _seal_budget(name)
            break
        _state({"running": True, "current": name, "done": done, "results": results,
                "failed_phases": failed_phases, "started": started, "updated": time.time()})
        if interactive_deferred:
            results[name] = interactive_deferred
        elif name == "qsleep":
            os.environ["QSLEEP_MAX_AUDIT_FAILS"] = str(args.qsleep_max_audit_fails)
            os.environ["QSLEEP_HERMES_TIMEOUT_SEC"] = str(args.qsleep_hermes_timeout_sec)
            # QSleep can route independently from QNight. A local audit route must
            # be ready, while a remote route must never wake or relaunch :8088.
            _qsleep_mode = _ensure_local_model_mode(
                _ops_call, args.gpu_mode, "qsleep"
            )
            if _qsleep_mode.get("paused"):
                results[name] = {
                    "ok": True,
                    "paused": True,
                    "detail": _qsleep_mode.get("detail"),
                }
            elif not _qsleep_mode.get("ok"):
                _loading = _qsleep_mode.get("state") == "loading"
                results[name] = {
                    "ok": _loading, "deferred": _loading,
                    "error_name": "MODEL_LOADING" if _loading else "GPU_MODE_SWITCH_FAILED",
                    "detail": _qsleep_mode.get("detail"),
                }
                if not _loading:
                    results[name]["error"] = "gpu_mode_switch_failed"
            else:
                results[name] = run_qsleep_loop(args.qsleep_max)
        elif name == "maintenance":
            results[name] = _maintenance(str(HOME / "librarian.db"))
        elif name == "p5_embed":
            # RC-A 2026-09-03: p5 now sits after maintenance, before qsleep.
            # Budget is still leftover of the 21600s pass minus 600s so the
            # resident timeout cannot cut the tree mid-commit.
            # timeout=21600s (clm_qnight_resident.py: _run_capture_tree(..., 21600)).
            # Tru 600s de con cho lo commit cuoi + ghi state kip.
            _left = _PASS_FRAME.budget.left(time.monotonic())
            results[name] = _embed_pending(str(HOME / "librarian.db"), budget_sec=_left)
        else:
            run_cmd = list(cmd)  # type: ignore[arg-type]
            if args.release_after and name == "p4_purge" and args.skip_qsleep:
                run_cmd.append("--release-after")
            job_key = name.split("_")[1] if "_" in name else name
            # Fix-ZZ 2026-08-22 (comment rewritten WATCHDOG-FIX 2026-11-21,
            # §4.4): a phase's wall is its SHARE of the leftover pass budget,
            # not a constant. _left = Budget.left(now) -- the pass soft wall
            # (21000s of the resident's 21600s timeout, 600s closing reserve);
            # _phase_cap = min(_left, max(600, _left / remaining phases)), so
            # the last remaining phase (p1 on a resumed pass) is handed the
            # whole remainder. The superseded model this comment used to
            # narrate (constant 14400s hardcap + MAX_HARDCAP_RETRY=2 giving
            # 3 x 4h = 12h > the 6h pass) no longer exists. The hardcap retry
            # stays dead BY DESIGN when the phase runs last: the exhausted
            # branch checks remaining_phase() <= 0 before the retry counter.
            # Writer-admission wait is refunded to the child hardcap (§4.6).
            _left = _PASS_FRAME.budget.left(time.monotonic())
            _remaining_phases = max(1, len([n for n, _ in seq if n not in done]))
            _phase_cap = max(1.0, min(_left, max(600.0, _left / _remaining_phases)))
            # Announce priority BEFORE JOB_RUNNING polling, not only at apply.
            # Already-owned background transactions finish atomically; their next
            # admission defers so the process-lifetime launch guard can clear.
            with pause_distill(LEDGER):
                result, retries, attempts = _run_phase_with_retry(
                    run_cmd, job_key, name,
                    lambda st: _state({"running": True, "current": name, "retry": st.get("retry"),
                                        "waiting_for_writer": st.get("waiting_for_writer"),
                                        "done": done, "results": results, "started": started, "updated": time.time()}),
                    hard_cap_sec=_phase_cap, budget_left_cb=lambda budget=_PASS_FRAME.budget: budget.left(time.monotonic())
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
            _emit_result(json.dumps({"ok": True, "paused": True, "done": done,
                              "stopped_before": name}, ensure_ascii=False))
            return
        # Any structured writer/phase DEFERRAL keeps the phase pending: it must not
        # land in `done`, must not trigger apply_all, and the pass must exit 75
        # (incomplete). WRITER_BUSY is the folder_watcher/lease contention case;
        # DISK_PRESSURE_DEFERRED / BOOT_WRITER_STAGGER_DEFERRED come from the HDD
        # admission guard (bin/clm_lib/disk_pressure.py). A writer emits ok:True on a
        # disk defer so its process succeeds, but a deferred phase did no work, so the
        # nightly runner must classify it as deferred here, not as a completed phase.
        _defer_reason = str(phase_result.get("reason") or "")
        _is_admission_defer = (phase_result.get("error_name") in ("WRITER_BUSY", "MODEL_LOADING",
                                                                "MODEL_UNAVAILABLE", "REVIEW_INGEST_DEADLINE")
                               or _defer_reason.startswith("DISK_PRESSURE")
                               or _defer_reason.startswith("BOOT_WRITER_STAGGER"))
        # DEC-A3 (rc-aware defer): a nonzero watchdog rc vetoes deferral.
        if (phase_result.get("deferred") and _is_admission_defer
                and phase_result.get("_watchdog_rc", 0) == 0):
            deferred_phases.append({"phase": name, "blocked_by": phase_result.get("blocked_by"),
                                    "reason": _defer_reason or None})
            _state({"running": True, "current": name + ":deferred", "done": done,
                    "deferred_phases": deferred_phases, "results": results,
                    "started": started, "updated": time.time()})
            continue
        # Phase cap preserves completed work and leaves backlog for later.
        # phai loi va khong phai QPause: no giu duoc phan da lam va di tiep phase
        # sau (dung y do Fix-ZZ: maintenance/p5_embed phai co gio). _phase_failed
        # tra False vi ok=True + khong co "error", nen chi can log cho thay ro.
        if phase_result.get("stopped_by_cap"):
            print(json.dumps({"phase_capped": name,
                              "cap_sec": phase_result.get("cap_sec"),
                              "clusters": phase_result.get("clusters"),
                              "clusters_left": phase_result.get("clusters_left")},
                             ensure_ascii=False), flush=True)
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
        if not args.no_auto_apply and name in ("p1_metadata", "p2_dedup", "p4_purge"):
            if qpause_requested():
                _state({"running": False, "paused": True, "stopped_before": name + "_apply",
                        "done": done, "results": results, "started": started, "updated": time.time()})
                _emit_result(json.dumps({"ok": True, "paused": True, "done": done,
                                  "stopped_before": name + "_apply"}, ensure_ascii=False))
                return
            _ct = {"p1_metadata": "metadata_enrich", "p2_dedup": "dedup_merge",
                   "p4_purge": "purge_candidate"}[name]
            try:
                _b = json.dumps({"candidate_type": _ct, "limit": 5000, "generation": _live_apply_generation()}).encode("utf-8")
                with pause_distill(LEDGER):
                    _raw = _admitted_post(name + "_apply", "http://127.0.0.1:8082/qjobs/apply_all", _b, 600).decode("utf-8", "replace")
                results[name + "_apply"] = _parse_apply_result(_raw)
                if results[name + "_apply"].get("paused"):
                    _state({"running": False, "paused": True, "stopped_before": name + "_apply",
                            "done": done, "results": results, "started": started, "updated": time.time()})
                    _emit_result(json.dumps({"ok": True, "paused": True, "done": done,
                                            "results": results, "stopped_before": name + "_apply"}))
                    return
                if _apply_result_deferred(results[name + "_apply"]):
                    deferred_phases.append({"phase": name + "_apply",
                                            "reason": results[name + "_apply"].get("reason")})
                    _state({"running": True, "current": name + "_apply:deferred",
                            "deferred_phases": deferred_phases, "done": done,
                            "results": results, "started": started, "updated": time.time()})
                    continue
            except Exception as _e:
                # Apply is phase-local: retain the failure without starving fresh
                # distill, maintenance and embeddings in this same pass.
                failed_phases.append(name + "_apply")
                results[name + "_apply"] = {
                    "ok": False, "error_name": type(_e).__name__,
                    "error": err_type_and_tail(_e, 120),
                }
                _state({"running": True, "last_failed": name + "_apply",
                        "failed_phases": list(failed_phases), "done": done,
                        "results": results, "started": started, "updated": time.time()})
                continue
        if phase_result.get("incomplete"):
            # Fix-AAC 2026-08-23 (Bug #11): TRUOC day moi phase != p5_embed ma bao
            # incomplete=True se `return` -> ca pass dung tai do. Nhung `incomplete`
            # KHONG phai loi: clm_qtask_metadata.py:419 dat res["incomplete"] =
            # bool(remaining) va remaining = 455,152 diem (do live 2026-08-22, 62.7
            # s/diem = 330 ngay) -> p1_metadata VINH VIEN incomplete. dedup:311 va
            # purge:143 cung khuon (`not drained`). Bang chung trong
            # ledger/qnight_resident.log: 2 pass gan nhat deu RESULT=ok nhung
            # stopped_before=p1_metadata, done=[] -> maintenance/qsleep/p5_embed
            # CHUA BAO GIO chay. Nghich ly: p1 fail thi pass di tiep (continue o
            # nhanh failed_phases), p1 THANH CONG thi pass dung.
            # p5_embed da co mien tru nay tu 2026-08-13 voi dung ly do; Fix-AAC chi
            # mo rong cho moi phase: backlog con lai la steady state, khong phai loi.
            # Van bao cao that: ghi vao partial_phases de pass cuoi in ra day du.
            partial_phases.append({"phase": name,
                                   "remaining": phase_result.get("remaining"),
                                   "stopped_by_cap": bool(phase_result.get("stopped_by_cap"))})
            _state({"running": True, "current": name + ":partial", "done": done,
                    "partial_phases": partial_phases,
                    "results": results, "started": started, "updated": time.time()})
        done.append(name)
        _state({"running": True, "current": name + ":done", "done": done, "results": results,
                "started": started, "updated": time.time()})
    # Closed-loop self-adjudication of pending QSleep redistill candidates: Q reranks
    # each distilled candidate against its raw evidence and auto-approves the faithful,
    # grounded, confident ones into canonical (no human). Soft -- never fails the run.
    if _PASS_FRAME is not None and _PASS_FRAME.budget.left(time.monotonic()) <= 0 and partial_phases:
        _seal_budget(partial_phases[-1]["phase"])
    if not args.no_auto_apply and not deferred_phases:
        if qpause_requested():
            results["redistill_self_adjudicate"] = {"ok": True, "skipped": "paused"}
        else:
            try:
                _rb = json.dumps({"candidate_type": "redistill_candidate", "limit": 5000, "generation": _live_apply_generation()}).encode("utf-8")
                with pause_distill(LEDGER):
                    _rraw = _admitted_post("redistill_self_adjudicate", "http://127.0.0.1:8082/qjobs/apply_all", _rb, 900).decode("utf-8", "replace")
                results["redistill_self_adjudicate"] = _parse_apply_result(_rraw)
                if _apply_result_deferred(results["redistill_self_adjudicate"]):
                    deferred_phases.append({"phase": "redistill_self_adjudicate",
                                            "reason": results["redistill_self_adjudicate"].get("reason")})
            except Exception as _e:
                results["redistill_self_adjudicate"] = "err: %s" % err_type_and_tail(_e, 120)
    if _PASS_FRAME is not None and _PASS_FRAME.sealed is not None:
        _state(dict(_PASS_FRAME.sealed, running=False, partial=True,
                    closing_results=results, closing_deferred_phases=deferred_phases,
                    closing_finished_at=time.time(), updated=time.time()))
        return 1 if _PASS_FRAME.sealed.get("outcome") in ("failed", "stalled_unhealthy") else 0
    if failed_phases:
        failed_at = failed_phases[-1]
        _state({"running": False, "failed": True, "failed_at": failed_at,
                "failed_phases": failed_phases, "partial_phases": partial_phases,
                "done": done, "results": results,
                "started": started, "updated": time.time()})
        _emit_result(json.dumps({"ok": False, "failed_at": failed_at,
                          "failed_phases": failed_phases,
                          "partial_phases": partial_phases, "done": done,
                          "results": results}, ensure_ascii=False))
        return 1
    if deferred_phases:
        _state({"running": False, "partial": True, "incomplete": True,
                "deferred_phases": deferred_phases, "partial_phases": partial_phases,
                "done": done, "results": results, "started": started, "updated": time.time()})
        _emit_result(json.dumps({"ok": True, "incomplete": True, "drained": False,
                          "deferred_phases": deferred_phases, "partial_phases": partial_phases,
                          "done": done, "results": results}, ensure_ascii=False))
        # EX_TEMPFAIL also keeps older residents from running post-dedup.
        return 75
    _state({"running": False, "finished": True, "done": done, "results": results,
            "partial_phases": partial_phases,
            "started": started, "updated": time.time()})
    _emit_result(json.dumps({"ok": True, "done": done, "partial_phases": partial_phases,
                      "results": results}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    with _RunnerHeartbeat():
        try:
            raise SystemExit(main())
        except SystemExit:
            raise
        except BaseException as exc:
            try:
                _previous = _runner_state()
                _failed_at = _previous.get('failed_at') or _previous.get('current') or 'top_level'
                _failure = {'running': False, 'failed': True, 'ok': False,
                            'failed_at': _failed_at,
                            'top_level_exception': err_type_and_tail(exc, 500),
                            'error': err_type_and_tail(exc, 500), 'updated': time.time()}
                try:
                    _state(_failure)
                finally:
                    # A failed rescue write must not hide the original exception.
                    _emit_result(json.dumps(_failure, ensure_ascii=False))
            finally:
                raise
