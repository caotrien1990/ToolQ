#!/usr/bin/env python3
"""P1 metadata-enrich (T6: loop-per-cluster + file-final via QNightJob).
candidate_only -> review_queue (metadata_enrich). Cluster = id-bucket on dat (pid//BUCKET).
Apply that su do /review_apply (3-tang propagation). Usage:
python clm_qtask_metadata.py [--limit N] [--db PATH] [--model-url URL] [--release-after]
"""
import argparse
import json
import math
import os
from contextlib import closing
import re
import sqlite3
import sys
import time
import urllib.error as _ue
import urllib.request as _u
from datetime import datetime, timezone
from pathlib import Path


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)  # type: ignore[union-attr]
    except Exception:
        pass


_configure_stdout()
_INSTALL_ROOT = Path(__file__).resolve().parents[2]
HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or _INSTALL_ROOT)
sys.path.insert(0, str(_INSTALL_ROOT / "bin"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from _qbackend_shim import CloudNotAllowedForPipeline, require_local  # noqa: E402
from clm_qnight_common import (DEFAULT_DB, DEFAULT_URL, QNightJob, QNightYielded,  # noqa: E402
                               other_job_running, qpause_requested)
from _qnight_budget import call_budget, stopped_by_cap  # noqa: E402

BUCKET = 100
SUBJECTS = ("general-session-memory", "clau-mem/librarian", "assistant-response-capture",
            "[A]/council", "workflow-loop-guardrails", "rawcut", "mcp-config",
            "frontend/design", "bugfix/debug")
# FixQ-2807-B: prompt từng chứa placeholder literal "<cat1>"/"<cat2>" trong OUTPUT
# JSON — model copy nguyên placeholder thay vì chọn category thật. Đổi sang mô tả
# rõ ràng, không chứa chuỗi placeholder nào model có thể bắt chước.
PROMPT = (
    "You enrich memory-note metadata. Your ENTIRE reply must be ONE JSON object. "
    "Do NOT think, do NOT explain, do NOT write any text before or after the JSON.\n"
    "Categories: " + ", ".join(SUBJECTS) + "\n"
    "INPUT subject(old): {subject}\nPoint: {point}\nEvidence: {ev}\nOld tags: {tags}\n"
    "OUTPUT JSON shape: {{\"subjects\": [two strings], \"tags\": [keywords], \"aliases\": [], \"confidence\": 0.5}}\n"
    "Rules: subjects = EXACTLY 2 strings copied VERBATIM from Categories above, "
    "first=most specific. NEVER output placeholder text or example text as subjects. "
    "tags=2-8 short keywords (code/tool/table/error names in English). "
    "aliases=0-2 alt phrasings. confidence float 0.5-0.95 by clarity/specificity/factual density."
)
# STAB_T3 (2026-08-05): when the FIRST reply cannot be reduced to a usable JSON
# object (deepseek/mimo reasoning trace cut mid-string by max_tokens, no
# balanced-brace JSON at all, or every decoded subject lands outside SUBJECTS),
# retry with a stricter prompt that strips every thinking escape hatch. Kept
# separate from PROMPT so the happy-path request body stays byte-identical.
RETRY_PROMPT = (
    "You enrich memory-note metadata. CRITICAL: reply with ONE RAW JSON OBJECT ONLY. "
    "NO reasoning. NO chain-of-thought. NO thinking. NO markdown fence (```). "
    "NO prose before or after. NO commentary. The FIRST character of your reply MUST "
    "be '{{' and the LAST character MUST be '}}'.\n"
    "Categories: " + ", ".join(SUBJECTS) + "\n"
    "INPUT subject(old): {subject}\nPoint: {point}\nEvidence: {ev}\nOld tags: {tags}\n"
    "OUTPUT JSON shape: {{\"subjects\": [two strings], \"tags\": [keywords], \"aliases\": [], \"confidence\": 0.5}}\n"
    "Rules: subjects = EXACTLY 2 strings copied VERBATIM from Categories above, "
    "first=most specific. NEVER output placeholder text or example text as subjects. "
    "tags=2-8 short keywords (code/tool/table/error names in English). "
    "aliases=0-2 alt phrasings. confidence float 0.5-0.95 by clarity/specificity/factual density."
)


def _model_request(model, backend):
    headers = {"Content-Type": "application/json"}
    if backend in ("api", "cli"):
        headers["X-QGen-Backend"] = backend
        headers["X-QGen-Target"] = "qnight"
    # API resolves the model from X-QGen-Target. CLI still requires the
    # explicit model header because the gateway CLI branch does not use target slots.
    if backend != 'api' and model and model != 'q':
        headers['X-QGen-Model'] = model
    return headers


def _classify_error(exc) -> str:
    """Map a transport failure to its error class (Sprint 1 taxonomy).

    Predicates mirror _llm_dependency_unavailable in clm_qtask_dedup.py:
    HTTP status is classified before transport (HTTPError is a URLError
    subclass), and the URLError rule is exhaustive over reasons: a timeout
    reason is timeout_deadline, a refused reason is transport_refused, and
    ANY other reason is transport_other. An unknown exception is never
    mapped to a silence class.
    """
    if isinstance(exc, _ue.HTTPError):
        if exc.code == 429:
            return "http_429"
        if exc.code in (502, 503, 504):
            return "http_5xx_unavailable"
        if 500 <= exc.code <= 599:
            return "http_5xx_other"
        if 400 <= exc.code <= 499:
            return "http_4xx"
        return "unclassified_error"
    if isinstance(exc, CloudNotAllowedForPipeline):
        return "config_error"
    if isinstance(exc, _ue.URLError):
        reason = exc.reason
        if isinstance(reason, TimeoutError):
            return "timeout_deadline"
        if isinstance(reason, ConnectionRefusedError):
            return "transport_refused"
        return "transport_other"
    if isinstance(exc, ConnectionRefusedError):
        return "transport_refused"
    if isinstance(exc, ConnectionError):
        return "transport_other"
    if isinstance(exc, TimeoutError):
        return "timeout_deadline"
    return "unclassified_error"


def _ensure_error_class(exc):
    """Attach error_class from _classify_error if the exception lacks one."""
    if not getattr(exc, "error_class", None):
        exc.error_class = _classify_error(exc)
    return exc


def _post_chat(url, content, timeout):
    """Single chat-completion POST. Returns the assistant message text.

    Raises whatever urlopen / response-envelope decoding raises; retry policy
    lives in _fetch_with_transient_retry, not here.
    """
    try:
        require_local("metadata", url_override=url)
    except CloudNotAllowedForPipeline as exc:
        setattr(exc, "error_class", "config_error")
        raise
    model = os.environ.get("QNIGHT_MODEL", "").strip() or "q"
    # FixQ-2807-B: max_tokens 256->2048 vì mimo bỏ qua enable_thinking=False và
    # sinh reasoning trace dài trước JSON — tokens nhỏ bị cắt mất phần JSON.
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": content}],
                       "max_tokens": 2048, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    req = _u.Request(url, data=body, headers=_model_request(model, "local"), method="POST")
    with _u.urlopen(req, timeout=timeout) as response:
        data = response.read(4 * 1024 * 1024 + 1)
    try:
        if len(data) > 4 * 1024 * 1024:
            raise ValueError("metadata response exceeds 4 MiB")
        raw = data.decode("utf-8", errors="strict")
        return json.loads(raw)["choices"][0]["message"]["content"]
    except Exception as exc:
        setattr(exc, "error_class", "envelope_error")
        raise


def _parse_enrich_json(txt):
    """Read complete JSON objects, respecting nested braces and quoted strings."""
    if not isinstance(txt, str) or len(txt) > 1024 * 1024:
        return None
    decoder = json.JSONDecoder()
    result = None
    cursor = 0
    while cursor < len(txt):
        start = txt.find("{", cursor)
        if start < 0:
            break
        try:
            obj, end = decoder.raw_decode(txt, start)
        except ValueError:
            cursor = start + 1
            continue
        cursor = end
        if not isinstance(obj, dict) or not isinstance(obj.get("subjects"), list):
            continue
        subs = list(dict.fromkeys(s.strip() for s in obj["subjects"]
                                  if isinstance(s, str) and s.strip() in SUBJECTS))[:2]
        if subs:
            result = {"_obj": obj, "subjects": subs}
    return result


def _fetch_with_transient_retry(url, content, timeout, attempts, deadline=None):
    """Retry transient gateway errors inside one overall point deadline."""
    deadline = deadline if deadline is not None else time.monotonic() + timeout
    last_exc = None
    for attempt in range(max(1, min(10, attempts))):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            deadline_exc = TimeoutError("metadata enrichment deadline exceeded")
            setattr(deadline_exc, "error_class", "timeout_deadline")
            raise deadline_exc
        try:
            return _post_chat(url, content, min(timeout, remaining))
        except _ue.HTTPError as exc:
            last_exc = exc
            # Authentication failures need corrected credentials, not backoff.
            if exc.code != 429 and not 500 <= exc.code <= 599:
                _ensure_error_class(exc)
                raise
            if attempt >= attempts - 1:
                _ensure_error_class(exc)
                raise
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            try:
                delay = float(retry_after or "")
                if not math.isfinite(delay):
                    raise ValueError("nonfinite Retry-After")
                delay = min(60.0, max(0.0, delay))
            except (TypeError, ValueError):
                delay = min(12.0, 3.0 * (attempt + 1))
        except (_ue.URLError, TimeoutError, OSError) as exc:
            last_exc = exc
            if attempt >= attempts - 1:
                _ensure_error_class(exc)
                raise
            delay = min(12.0, 3.0 * (attempt + 1))
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            deadline_exc = TimeoutError("metadata enrichment deadline exceeded")
            setattr(deadline_exc, "error_class", "timeout_deadline")
            raise deadline_exc from last_exc
        time.sleep(min(delay, remaining))
    exhausted_exc = TimeoutError("metadata enrichment retries exhausted")
    setattr(exhausted_exc, "error_class", "timeout_deadline")
    raise exhausted_exc from last_exc


def enrich_one(url, subject, point, ev, tags, timeout: "float | int" = 120, _depth=0, _deadline=None):
    """Enrich one point with bounded transport and parse retries."""
    try:
        timeout = float(timeout)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("invalid timeout")
    except (TypeError, ValueError):
        timeout = 120.0
    deadline = _deadline if _deadline is not None else time.monotonic() + timeout
    prompt_template = PROMPT if _depth == 0 else RETRY_PROMPT
    content = prompt_template.format(subject=subject or "", point=(point or "")[:1200],
                                     ev=(ev or "")[:400], tags=tags or "[]")
    try:
        attempts = int(os.environ.get("QNIGHT_ENRICH_ATTEMPTS", "5") or 5)
    except (TypeError, ValueError):
        attempts = 5
    attempts = max(1, min(10, attempts))
    txt = _fetch_with_transient_retry(url, content, timeout, attempts, deadline=deadline)
    parsed = _parse_enrich_json(txt)
    if parsed is None:
        try:
            parse_retries = int(os.environ.get("QNIGHT_ENRICH_PARSE_RETRIES", "1") or 1)
        except (TypeError, ValueError):
            parse_retries = 1
        if _depth < max(0, min(2, parse_retries)):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("metadata enrichment deadline exceeded")
            time.sleep(min(1.5 * (_depth + 1), remaining))
            return enrich_one(url, subject, point, ev, tags, timeout=timeout,
                              _depth=_depth + 1, _deadline=deadline)
        return None
    obj = parsed["_obj"]
    subs = list(parsed["subjects"])
    if len(subs) == 1:
        fallback = subject if subject in SUBJECTS and subject not in subs else "general-session-memory"
        if fallback in subs:
            fallback = next(s for s in SUBJECTS if s not in subs)
        subs.append(fallback)

    def strings(value, limit):
        if not isinstance(value, list):
            return []
        return list(dict.fromkeys(t.strip()[:160] for t in value
                                  if isinstance(t, str) and t.strip()))[:limit]

    raw_conf = obj.get("confidence")
    try:
        conf = float(raw_conf)
        if isinstance(raw_conf, bool) or not math.isfinite(conf):
            raise ValueError("invalid confidence")
    except (TypeError, ValueError):
        conf = 0.6
    return {"subjects": subs, "tags": strings(obj.get("tags"), 8),
            "aliases": strings(obj.get("aliases"), 2),
            "confidence": max(0.5, min(0.95, conf))}


# Fix-MQ 2026-09-23: NOT IN over a list built ONCE, not a correlated NOT EXISTS.
# The correlated form re-scanned review_queue for every dp row (plan: SCAN dp ->
# CORRELATED SCALAR SUBQUERY -> SCAN rq; json_extract cannot use an index):
# 38.4s for a 301-row window = 0.128 s/row on the live DB. build_clusters
# (--limit 5000) therefore spent 54-74 min BEFORE run_clusters started its cap
# clock, the watchdog SIGKILLed p1_metadata on every pass since 2026-09-06 (last
# "metadata DONE" 12:43) and the pass ended rc=1 on hardcap_budget_exhausted.
# This form evaluates the subquery once (plan: LIST SUBQUERY + BLOOM FILTER):
# 0.2s for the same window, identical ids 171/171.
# `WHERE t IS NOT NULL` is load-bearing: a single NULL in a NOT IN list makes the
# predicate NULL for EVERY row and hides the whole backlog (payload '{}'); the
# json_valid guard keeps a malformed payload from raising. IN compares like `=`,
# so dp.id's INTEGER affinity still matches a text target_id "123" to id 123.
_METADATA_PENDING = (
    "COALESCE(dp.deleted_at,'')='' "
    "AND (dp.confidence < 0.9 OR COALESCE(dp.tags,'[]')='[]' "
    "OR dp.subject IS NULL OR dp.subject='general') "
    "AND dp.id NOT IN (SELECT t FROM (SELECT CASE WHEN json_valid(rq.payload_json) "
    "THEN json_extract(rq.payload_json,'$.target_id') END AS t FROM review_queue rq "
    "WHERE rq.candidate_type='metadata_enrich' AND rq.status IN ('pending','applying','applied')) "
    "WHERE t IS NOT NULL)"
)


def build_clusters(db, limit):
    with closing(sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro", uri=True, timeout=1.5)) as conn:
        rows = conn.execute(
            "SELECT dp.id FROM distilled_points dp WHERE " + _METADATA_PENDING
            + " ORDER BY dp.id DESC LIMIT ?", (limit,)).fetchall()
    clusters = {}
    for row in rows:
        pid = int(row[0])
        clusters.setdefault("meta-b%d" % (pid // BUCKET), []).append(pid)
    return clusters


def count_metadata_remaining(db):
    """Count live candidates; invalid or NULL review payloads cannot poison SQL."""
    with closing(sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro", uri=True, timeout=1.5)) as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM distilled_points dp WHERE " + _METADATA_PENDING
        ).fetchone()
        return int(row[0] or 0)


# Fix-P5f 2026-09-27: a backend that answers nothing must end the phase, not the cluster.
# Measured: llama-server slot 0 wedged ~31 h; every request waited its full 120 s and
# failed, each failure heartbeat kept the 1800 s stale watchdog alive, and the live-pid
# metadata.running flag kept distill/vector at skipped_overlap the whole time.
# Any model answer (valid or not) proves the backend is alive and resets the streak;
# a cap-derived stop is the phase budget, not the backend, and is not counted.
MODEL_CONSECUTIVE_FAILURE_LIMIT = 3
# Sprint 2 classified streak limits (plan disposition table): SILENCE
# and UNAVAIL mirror the legacy limit's shape; SLOW = 6 is the Phase 0
# decision (plan 2b, safety-margin argument); VISIBLE surfaces a
# phase-level visible failure at 3.
SILENCE_STREAK_LIMIT = 3
SLOW_STREAK_LIMIT = 6
UNAVAIL_STREAK_LIMIT = 3
VISIBLE_STREAK_LIMIT = 3


class ModelBackendDown(RuntimeError):
    """Consecutive model-call failures across clusters: stop the whole phase."""


class MetadataPhaseError(RuntimeError):
    """Visible phase failure under its own error_name: raised when the
    VISIBLE streak reaches its limit. Never a defer, never labelled
    down; main() prints it via _failure_payload and returns 1."""

    def __init__(self, error_name, message):
        super().__init__(message)
        self.error_name = error_name


def make_process_fn(url, clusters, job):
    from clm_qnight_common import wait_interactive_checkpoint
    from clm_lib.writer_admission import WriterBusy

    log_fn = getattr(job, "log", None)
    if callable(log_fn):
        log_fn("metadata classify v1 active")
    legacy_mode = os.environ.get("QNIGHT_METADATA_BREAKER_CLASSIFY") == "0"
    if callable(log_fn):
        log_fn("metadata breaker mode=%s" % ("legacy" if legacy_mode else "classify"))
    consecutive_failures = 0
    silence_streak = 0
    slow_streak = 0
    unavail_streak = 0
    visible_streak = 0

    def process(conn, cid):
        nonlocal consecutive_failures, silence_streak, slow_streak, unavail_streak, visible_streak
        cands = []
        attempted = 0
        skipped_dead = 0
        errors: list[str] = []
        paused = False
        deferred = {}
        yield_deferred = {}
        # Fix-AAB 2026-08-23: budget cua phase phai duoc ton trong GIUA cluster.
        # Mot cluster = toi 100 diem x ~11.4s ~ 19 phut, nen neu chi kiem o bien
        # cluster (run_clusters) thi phase co the vuot cap den 19 phut va bi
        # watchdog SIGKILL - dung cai ma cap muon tranh. Dung khuon
        # qpause_requested ngay duoi: break sach, cluster nay KHONG
        # mark_processed nen lan sau lam lai tu dau.
        cap_stop = False
        for pid in clusters.get(cid, []):
            stop = wait_interactive_checkpoint(job, conn, cid)
            if stop:
                paused = stop == "paused"
                cap_stop = stop == "stopped_by_cap"
                break
            if qpause_requested(job.pause_signal):
                paused = True
                job.log("QPause -> stop metadata inside cluster %s after %d records"
                        % (cid, attempted))
                break
            if job.cap_reached():
                cap_stop = True
                job.log("time cap -> stop metadata inside cluster %s after %d records"
                        % (cid, attempted))
                break
            # Fix-B 2026-08-20: LOC deleted_at ngay tai day. build_clusters() loc
            # deleted_at nhung snapshot id co the cu hang gio; row nay doc lai KHONG
            # loc -> gui diem DA soft-delete cho model. Do dem 2026-08-19: bucket
            # meta-b453 co 44 diem, live=0/dead=44, dp 45353 chet tu 19/08 van bi
            # enrich -> 503 -> MODEL_REQUEST_FAILURES -> sap ca phase, lap 2330 lan.
            row = conn.execute("SELECT id,raw_turn_id,subject,point,evidence_snippet,tags "
                               "FROM distilled_points WHERE id=? "
                               "AND COALESCE(deleted_at,'')=''", (pid,)).fetchone()
            if not row:
                skipped_dead += 1
                continue
            # Fix-MQ2 2026-09-23: budget + timeout classification come from
            # _qnight_budget, the same functions dedup uses. The private copy that
            # stood here passed int(budget): a 0.4s remainder became 0, enrich_one
            # read 0 as "no timeout" and ran a full 120s past the cap; and a timeout
            # against that cap-derived deadline was filed as a model error, so a pass
            # that just ran out of time reported MODEL_REQUEST_FAILURES.
            budget, from_cap = call_budget(job, 120.0)
            if budget is None:
                cap_stop = True
                job.log("time cap -> stop metadata inside cluster %s after %d records"
                        % (cid, attempted))
                break
            attempted += 1
            failure = None
            try:
                res = enrich_one(url, row["subject"], row["point"],
                                 row["evidence_snippet"], row["tags"], timeout=budget)
            except Exception as exc:
                if stopped_by_cap(job, exc, from_cap):
                    cap_stop = True
                    job.log("time cap -> stop metadata inside cluster %s at id=%s (%s)"
                            % (cid, pid, type(exc).__name__))
                    break
                error_class = getattr(exc, "error_class", None) or _classify_error(exc)
                try:
                    from clm_lib.error_format import err_type_and_tail
                    failure = err_type_and_tail(exc, 80)
                except ImportError:
                    failure = "%s: %s" % (type(exc).__name__, str(exc)[:80])
                failure = "%s: %s" % (error_class, failure)
                job.log("enrich err id=%s %s" % (pid, failure))
                res = None
                if legacy_mode:
                    consecutive_failures += 1
                    if consecutive_failures >= MODEL_CONSECUTIVE_FAILURE_LIMIT:
                        job.log("MODEL_BACKEND_DOWN consecutive=%d at cluster %s id=%s last=%s -> stop phase"
                                % (consecutive_failures, cid, pid, failure))
                        raise ModelBackendDown("MODEL_BACKEND_DOWN consecutive=%d last=%s"
                                               % (consecutive_failures, failure)) from exc
                elif error_class == "envelope_error":
                    # A response was received; its envelope is garbage.
                    # It is an answer: it resets every streak.
                    silence_streak = 0
                    slow_streak = 0
                    unavail_streak = 0
                    visible_streak = 0
                elif error_class == "timeout_deadline":
                    slow_streak += 1
                    if slow_streak >= SLOW_STREAK_LIMIT:
                        yield_deferred = {"deferred": True,
                                          "error_name": "MODEL_UNAVAILABLE",
                                          "reason": "%s streak=%d" % (error_class, slow_streak)}
                elif error_class in ("transport_refused", "transport_other"):
                    silence_streak += 1
                    if silence_streak >= SILENCE_STREAK_LIMIT:
                        yield_deferred = {"deferred": True,
                                          "error_name": "MODEL_UNAVAILABLE",
                                          "reason": "%s streak=%d" % (error_class, silence_streak)}
                elif error_class in ("http_429", "http_5xx_unavailable"):
                    unavail_streak += 1
                    if unavail_streak >= UNAVAIL_STREAK_LIMIT:
                        yield_deferred = {"deferred": True,
                                          "error_name": "MODEL_UNAVAILABLE",
                                          "reason": "%s streak=%d" % (error_class, unavail_streak)}
                elif error_class == "http_5xx_other":
                    pass  # never counts: point-level cluster error only
                else:
                    # http_4xx / config_error / unclassified_error
                    visible_streak += 1
                    if visible_streak >= VISIBLE_STREAK_LIMIT:
                        visible_name = ("METADATA_UNCLASSIFIED"
                                        if error_class == "unclassified_error"
                                        else "METADATA_AUTH_CONFIG")
                        raise MetadataPhaseError(
                            visible_name,
                            "%s streak=%d last=%s"
                            % (error_class, visible_streak, failure)) from exc
            else:
                if legacy_mode:
                    consecutive_failures = 0
                else:
                    silence_streak = 0
                    slow_streak = 0
                    unavail_streak = 0
                    visible_streak = 0
            # Fix-A 2026-08-20: nhip tim sau MOI diem (khong doi het cluster) de
            # watchdog stale_kill_1800s khong giet job dang chay tot.
            try:
                job.heartbeat(current_cluster=str(cid), attempted=attempted,
                              cluster_errors=len(errors))
            except Exception:
                pass
            if not res:
                errors.append(failure or "invalid_model_response")
                if yield_deferred:
                    deferred.update(yield_deferred)
                    break
                continue
            qid = "metadata_enrich__dp_%s" % pid
            payload = {"target_table": "distilled_points", "target_id": pid,
                       "suggested_subjects": res["subjects"], "suggested_tags": res["tags"],
                       "suggested_aliases": res["aliases"], "suggested_confidence": res["confidence"],
                       "old_subject": row["subject"], "evidence": (row["evidence_snippet"] or "")[:400]}
            for lock_attempt in range(20):
                stop = wait_interactive_checkpoint(job, conn, cid)
                if stop:
                    paused = stop == "paused"
                    cap_stop = stop == "stopped_by_cap"
                    break
                try:
                    conn.execute("INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                                 "payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?, 'pending', ?)",
                                 (qid, "metadata_enrich", "metadata_enrich", json.dumps(payload, ensure_ascii=False),
                                  json.dumps([row["raw_turn_id"]], ensure_ascii=False),
                                  datetime.now(timezone.utc).isoformat()))
                    conn.commit()
                    break
                except WriterBusy as exc:
                    conn.rollback()
                    # A hold may arrive after the checkpoint. Keep the model result
                    # and retry only publication after readers release the gate.
                    if lock_attempt == 19:
                        deferred = {"deferred": True, "error_name": "WRITER_BUSY",
                                    "reason": str(exc)}
                        break
                    if str(exc) != "INTERACTIVE_READER_ACTIVE":
                        time.sleep(0.05 * (lock_attempt + 1))
                except sqlite3.OperationalError as exc:
                    conn.rollback()
                    if "locked" not in str(exc).casefold() or lock_attempt == 19:
                        raise
                    time.sleep(0.05 * (lock_attempt + 1))
            if paused or cap_stop or deferred:
                break
            cands.append({"queue_id": qid, "target_id": pid, "subjects": res["subjects"],
                          "tags": res["tags"], "confidence": res["confidence"]})
            job.log("enrich dp=%s -> %s conf=%.2f" % (pid, "/".join(res["subjects"]), res["confidence"]))
        if skipped_dead:
            job.log("cluster %s: skip %d diem da soft-delete" % (cid, skipped_dead))
        # Fix-B 2026-08-20: cluster loi KHONG con raise (raise -> run_clusters bat
        # exception -> thoat CA job, 1 diem chet lam sap toan phase). Nay tra ve
        # cluster_failed trong stats: run_clusters ghi nhan roi DI TIEP cluster sau.
        cluster_failed = None
        if errors and attempted and not paused and not cap_stop and not deferred:
            cluster_failed = ("MODEL_REQUEST_FAILURES attempted=%d errors=%d first=%s"
                              % (attempted, len(errors), errors[0]))
            job.log("cluster %s FAILED (di tiep): %s" % (cid, cluster_failed))
        return cands, {"candidates": len(cands), "attempted": attempted,
                       "errors": len(errors), "paused": paused,
                       "stopped_by_cap": cap_stop,
                       "skipped_dead": skipped_dead,
                       "cluster_failed": cluster_failed, **deferred}
    return process


def _model_ready(url, timeout=8):
    """Preflight: model o `url` co san sang nhan request khong?

    Fix-D 2026-08-20: P1 metadata KHONG he kiem tra model truoc khi chay (qsleep
    loop co 'model_alive' gate, P1 thi khong). Sang 20/08 llama-server :8088 dang
    o trang thai 'Loading model' -> tra 503 cho MOI request, nhung P1 van vao
    vong lap va goi enrich_one cho tung diem; moi diem lai qua
    _fetch_with_transient_retry 5 lan x backoff <=12s ~ 30s. Ket qua: 2330 dong
    'enrich err ... 503' trong metadata.log, chay 7 tieng, khong ra mot candidate
    nao. Preflight nay bien 7 tieng vo ich thanh mot lan skip trong 8 giay.

    Tra ve (ready: bool, reason: str). Dung /v1/models tren cung host:port voi
    url chat de khong doan sai endpoint.
    """
    try:
        base = url.split("/v1/")[0] if "/v1/" in url else url.rstrip("/").removesuffix("/v1")
        probe = base.rstrip("/") + "/v1/models"
        with _u.urlopen(probe, timeout=timeout) as resp:
            if 200 <= getattr(resp, "status", 200) < 300:
                return True, ""
            return False, "http_%s" % getattr(resp, "status", "?")
    except _ue.HTTPError as exc:
        detail = ""
        try:
            detail = (exc.read() or b"")[:160].decode("utf-8", "replace")
        except Exception:
            pass
        return False, "http_%s %s" % (exc.code, detail.strip())
    except Exception as exc:
        try:
            from clm_lib.error_format import err_type_and_tail
            return False, err_type_and_tail(exc, 120)
        except ImportError:
            return False, "%s: %s" % (type(exc).__name__, str(exc)[:120])


def _failure_payload(error_name, message, job, db):
    """Build a failure payload that can never itself raise.

    ``remaining`` comes from count_metadata_remaining(db) guarded: on
    any exception it is None and a log line records the failure --
    payload emission on a failure path must never itself fail.
    """
    try:
        remaining = count_metadata_remaining(db)
    except Exception:
        remaining = None
        try:
            log_fn = getattr(job, "log", None)
            if callable(log_fn):
                log_fn("metadata failure payload: remaining count failed for %s" % error_name)
        except Exception:
            pass
    try:
        candidates = len(job.final_items)
    except Exception:
        candidates = 0
    return {"ok": False, "error_name": error_name, "error": message,
            "drained": False, "incomplete": True,
            "candidates": candidates, "remaining": remaining}


# Sprint 3: the runner's defer set (clm_qnight_runner.py, the
# _is_admission_defer gate). A printed payload with deferred=True and an
# error_name in this set is classified by the runner as a deferral (pass
# exit 75), so main exits 0 for it: rc != 0 would make _run_with_watchdog
# flatten the JSON into an "err:" string and the defer would be lost.
_RUNNER_DEFER_ERROR_NAMES = ("WRITER_BUSY", "MODEL_LOADING",
                             "MODEL_UNAVAILABLE", "REVIEW_INGEST_DEADLINE")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=500)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model-url", default=DEFAULT_URL)
    ap.add_argument("--release-after", action="store_true")
    args = ap.parse_args()
    from clm_lib.disk_pressure import writer_admission_decision
    admission = writer_admission_decision("metadata", args.db)
    if admission.get("defer"):
        print(json.dumps({"ok": True, "deferred": True, "incomplete": True,
                          "drained": False, "candidates": 0,
                          "reason": admission["reason"], "admission": admission},
                         ensure_ascii=False))
        return
    busy = other_job_running("metadata")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    # Fix-D 2026-08-20: gate model TRUOC khi build_clusters/enrich. ok=True vi day
    # la skip co ly do (model chua len), khong phai loi logic cua phase; runner se
    # thay incomplete=True + remaining>0 nen se chay lai lan sau.
    _ready, _why = _model_ready(args.model_url)
    if not _ready:
        print(json.dumps({"ok": True, "candidates": 0,
                          "skipped": "model_not_ready", "reason": _why,
                          "model_url": args.model_url,
                          "drained": False, "incomplete": True}, ensure_ascii=False))
        return
    clusters = build_clusters(args.db, args.limit)
    if not clusters:
        print(json.dumps({"ok": True, "candidates": 0, "note": "no work",
                          "remaining": 0, "drained": True, "incomplete": False}))
        return
    job = QNightJob("metadata", db=args.db)
    try:
        res = job.run_clusters(sorted(clusters.keys()), make_process_fn(args.model_url, clusters, job), track_processed=False)
        try:
            remaining = count_metadata_remaining(args.db)
            res["remaining"] = remaining
            res["drained"] = remaining == 0
            res["incomplete"] = bool(remaining)
        except Exception as bk_exc:
            try:
                log_fn = getattr(job, "log", None)
                if callable(log_fn):
                    log_fn("metadata bookkeeping: count_metadata_remaining failed (%s); keeping run_clusters outcome" % bk_exc)
            except Exception:
                pass
    except QNightYielded as y:
        # Fix-Y 2026-08-21: guard #1 o tren da chay TU LAU (truoc _model_ready va
        # build_clusters), nen mot job khac co the da claim trong khoang do.
        # run_clusters claim-then-verify phat hien va nhuong. Day KHONG phai loi:
        # in dung khuon skip cua guard #1 de runner coi la "chay lai lan sau".
        res = {"ok": False, "skipped": "job_running:%s" % y.racer,
               "race_lost_after_claim": True, "incomplete": True}
    except ModelBackendDown as exc:
        res = {"ok": False, "error": "MODEL_BACKEND_DOWN", "error_name": "MODEL_BACKEND_DOWN",
               "message": str(exc), "drained": False, "incomplete": True}
    except MetadataPhaseError as exc:
        res = _failure_payload(exc.error_name, str(exc), job, args.db)
    except Exception as exc:
        res = _failure_payload("METADATA_PHASE_ABORT", "%s: %s" % (type(exc).__name__, exc), job, args.db)
    finally:
        job.cleanup(release_after=args.release_after)
    print(json.dumps(res, ensure_ascii=False))
    if not res.get("ok", False):
        if res.get("deferred") is True and res.get("error_name") in _RUNNER_DEFER_ERROR_NAMES:
            return 0
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
